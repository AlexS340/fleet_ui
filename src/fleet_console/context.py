"""Сборка сервиса: настройки, журнал, kube, зеркало, супервизор, менеджер ревизий."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import cached_property, partial
from pathlib import Path
import shlex

import httpx
from nicegui import ui

from fleet_console.auth import Access, AccessDenied, Identity, scope_identity
from fleet_console.catalog import CatalogEntry, scan
from fleet_console.connect.gateway import Gateway, free_port, parse_target, probe
from fleet_console.connect.kube import Kube, KubeStatus, required_checks
from fleet_console.connect.supervisor import Forward, Supervisor, subprocess_spawner
from fleet_console.control import Command, StopReport, stop_run, write_agent_limit
from fleet_console.control.mlsc import set_planned_state
from fleet_console.fleetref.git import Mirror
from fleet_console.fleetref.manager import PrepareError, RevisionManager
from fleet_console.compose import DatasetFetcher
from fleet_console.compose.local_datasets import LocalDatasets
from fleet_console.guard import SleepGuard, SleepReport
from fleet_console.models import SessionManager
from fleet_console.observe import ClusterObserver, mlsc
from fleet_console.observe.argo_history import ArgoHistory
from fleet_console.runner import CommandError, Runner, SubprocessRunner
from fleet_console.runs import BenchManager
from fleet_console.settings import OVERLAY_DIR, SECRET_NAMES, Paths, Settings, aws_secret_names, read_secret, secrets_env
from fleet_console.store import Store
from fleet_console.store.db import LOCAL_OWNER

BASTION = "bastion"
KUBE_POLL_SEC = 30.0
KUBE_RETRY_SEC = 5.0  # пока API-сервер не ответил (ssh ещё поднимается) — опрашиваем чаще
GUARD_POLL_SEC = 15.0
SESSIONS_POLL_SEC = 30.0
BENCHES_POLL_SEC = 60.0


@dataclass
class AppContext:
    settings: Settings
    paths: Paths
    store: Store
    kube: Kube
    manager: RevisionManager
    supervisor: Supervisor
    observer: ClusterObserver
    kube_status: KubeStatus = field(default_factory=KubeStatus)
    http: httpx.AsyncClient = field(default_factory=httpx.AsyncClient)  # шлюз моделей и песочница
    gateways: dict[str, Gateway] = field(default_factory=dict)  # открытые пробросы к шлюзам по ключу
    port_picker: Callable[[int], int] = free_port
    guard: SleepGuard = field(default_factory=SleepGuard)
    sessions: SessionManager = field(default=None)  # type: ignore[assignment] — задаётся в build_context и в тестах
    benches: BenchManager = field(default=None)  # type: ignore[assignment]
    datasets: DatasetFetcher = field(default=None)  # type: ignore[assignment] — скачивание датасетов из S3
    _tasks: list[asyncio.Task] = field(default_factory=list)

    def catalog(self, worktree: Path) -> list[CatalogEntry]:
        return scan(worktree)

    @property
    def access(self) -> Access:
        if self.settings.auth.mode == "local":
            return Access(self.store, Identity(LOCAL_OWNER))
        identity = scope_identity(ui.context.client.request.scope)
        if identity is None:
            raise AccessDenied()
        return Access(self.store, identity)

    def user_datasets(self):
        return [dataset for dataset in self.local_datasets.all() if self.access.allows(dataset)]

    @property
    def revision(self):
        return self.manager.selected(self.access.id)

    def user_dataset(self, dataset_id: str):
        try:
            dataset = self.local_datasets.get(dataset_id)
        except (OSError, ValueError):
            raise AccessDenied() from None
        return self.access.require(dataset)

    @cached_property
    def local_datasets(self) -> LocalDatasets:
        return LocalDatasets(self.runner, self.paths, self.settings, OVERLAY_DIR, self.store.event,
                             active_runs=partial(self.store.benches, active_only=True))

    # --- шлюз моделей ----------------------------------------------------
    def open_gateway(self, key: str) -> Gateway:
        """Поднять port-forward к шлюзу под супервизором; повторный вызов возвращает уже открытый."""
        if key in self.gateways:
            return self.gateways[key]
        c = self.settings.cluster
        namespace, service, port = parse_target({"litellm": c.litellm_gateway, "nginx": c.nginx_gateway}[key])
        gateway = Gateway(key, namespace, service, port, self.port_picker(c.gateway_ports.get(key, 0)))

        async def health() -> bool:
            return await probe(self.http, gateway.health_url)

        depends_on = BASTION if self.settings.bastion.ssh_host else None
        self.supervisor.add(
            Forward(
                gateway.name, gateway.title, gateway.argv, health,
                depends_on=depends_on, hint=f"Руками: {shlex.join(gateway.argv)}", window=6,
            )
        )
        self.gateways[key] = gateway
        self.store.event("open_gateway", key, "ok", gateway.base_url)
        return gateway

    def close_gateway(self, key: str) -> None:
        gateway = self.gateways.pop(key, None)
        if gateway is None:
            return
        self.supervisor.remove(gateway.name)
        self.store.event("close_gateway", key, "ok", gateway.base_url)

    def needs_permission_check(self) -> bool:
        """Права проверяем, пока их не знаем или пока хоть одно «✗»: отказ бывает транзитным (ssh только поднялся)."""
        return not self.kube_status.permissions or bool(self.kube_status.missing_permissions)

    async def refresh_kube(self, with_permissions: bool = False) -> None:
        previous = self.kube_status
        checks = required_checks(self.settings.namespace) if with_permissions else None
        status = await self.kube.status(checks)
        if not with_permissions and previous.permissions:
            status.permissions = previous.permissions  # права не зависят от связи: показываем последние известные
            if status.missing_permissions and not status.error:
                status.error = "нет прав: " + ", ".join(status.missing_permissions)
        self.kube_status = status

    @cached_property
    def argo_history(self) -> ArgoHistory:
        return ArgoHistory(self.store.conn, self.runner, self.benches.secrets)

    @property
    def history_scope(self) -> str:
        context = self.kube_status.context or next(iter(self.settings.allowed_contexts), "")
        return f"{context}/{self.settings.namespace}"

    async def _argo_history_loop(self) -> None:
        while True:
            if self.kube_status.ready and self.kube_status.context:
                try:
                    await self.argo_history.collect(self.kube_status.context, self.settings.namespace)
                    self.argo_history.error = ""
                    continue
                except Exception as exc:  # noqa: BLE001 — один отказ API не завершает наблюдение
                    self.argo_history.error = str(exc)
            await asyncio.sleep(KUBE_RETRY_SEC)

    async def startup(self) -> None:
        self.observer.ready = lambda: self.kube_status.ready  # без API-сервера kubectl только плодит ошибки
        self._tasks = [
            asyncio.create_task(self.supervisor.run(), name="supervisor"),
            asyncio.create_task(self._kube_loop(), name="kube"),
            asyncio.create_task(self._mirror_init(), name="mirror"),
            asyncio.create_task(self.observer.loop(), name="observer"),
            asyncio.create_task(self._argo_history_loop(), name="argo-history"),
            asyncio.create_task(self._guard_loop(), name="guard"),
            asyncio.create_task(self._sessions_loop(), name="sessions"),
            asyncio.create_task(self._benches_loop(), name="benches"),
        ]
        if self.settings.auto_fetch_minutes > 0:
            self._tasks.append(asyncio.create_task(self._fetch_loop(), name="auto-fetch"))

    async def shutdown(self) -> None:
        # Задачи бенчей отменяем тоже, но их подпроцессы fleet живут в своих группах и переживут перезапуск: resume прицепится.
        pending = [*self._tasks, *self.sessions.tasks.values(), *self.benches.tasks.values(), *self.local_datasets.jobs.values()]
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        await self.supervisor.stop()
        await self.guard.stop()
        await self.http.aclose()
        self.store.close()

    # --- управление своими прогонами ------------------------------------
    @property
    def runner(self) -> Runner:
        return self.observer.runner

    async def set_agent_limit(self, run_id: str, limit: int) -> Command:
        """Записать лимит агентов прогона на submitter-под; действие и команда попадают в журнал."""
        c = self.settings.cluster
        try:
            cmd = await write_agent_limit(self.runner, self.settings.namespace, c.submitter_pod, run_id, limit)
        except CommandError as exc:
            self.store.event("agent_limit", run_id, "error", str(exc))
            raise
        self.store.event("agent_limit", run_id, "ok", f"limit={limit}; {cmd.text}")
        return cmd

    async def set_replicas(self, version_id: int, count: int) -> str:
        """Плановое число инстансов версии MLSC: реплики на лету или 0 — погасить."""
        session = next((s for s in self.sessions.sessions() if s.version_id == version_id and self.store.request(s.id)), None)
        if session:
            await self.sessions.set_replicas(session.id, count)
            return f"planned={count}"
        bench = next((b for b in self.benches.runs() if b.own_model and b.version_id == version_id and self.store.request(b.id)), None)
        c = self.settings.cluster
        try:
            token = self.observer.require_token()
            pod = await self.observer.mlsc_pod()
            configuration = await mlsc.get_configuration(self.runner, c.mlsc_namespace, pod, c.mlsc_base_url, token)
            mlsc.replica_counts(configuration, version_id)
            if bench:
                per_gpu = bench.preview.get("gpu_per_instance")
                if type(per_gpu) is not int or count < 0:
                    raise ValueError("Неизвестно число GPU на реплику")
                self.store.grow_reservation(bench.id, count * per_gpu, self.settings.quotas)
            out = await set_planned_state(self.runner, c.mlsc_namespace, pod, c.mlsc_base_url, token, version_id, count)
        except (CommandError, RuntimeError) as exc:
            self.store.event("set_replicas", str(version_id), "error", str(exc))
            raise
        self.store.event("set_replicas", str(version_id), "ok", f"planned={count}")
        return out

    async def stop_own_run(self, run_id: str, version_id: int | None = None) -> StopReport:
        """Остановка прогона по документу: лимит 0, сабмиттер, Terminate workflows, затем модель (если своя)."""
        report = await stop_run(self.runner, self.settings.namespace, self.settings.cluster.submitter_pod, run_id)
        if version_id is not None:
            try:
                await self.set_replicas(version_id, 0)
                report.steps.append(f"модели (версия {version_id}) выставлено 0 инстансов")
            except (CommandError, RuntimeError) as exc:
                report.failed.append(f"модель: {exc}")
        self.store.event("stop_run", run_id, "ok" if report.ok else "error", "; ".join(report.steps + report.failed))
        return report

    # --- бенч-прогоны ----------------------------------------------------
    async def _benches_loop(self) -> None:
        await self._wait_for_cluster()
        try:
            await self.benches.resume()
            await self.benches.restore_measurements()
        except Exception as exc:  # noqa: BLE001 — сбой возобновления одного прогона не должен ронять цикл
            self.store.event("bench_resume", "-", "error", str(exc))
        while True:
            await asyncio.sleep(BENCHES_POLL_SEC)
            try:
                await self.benches.tick()
            except Exception as exc:  # noqa: BLE001
                self.store.event("bench_tick", "-", "error", str(exc))

    # --- сессии моделей --------------------------------------------------
    async def _sessions_loop(self) -> None:
        await self._wait_for_cluster()
        await self.sessions.resume()
        while True:
            await asyncio.sleep(SESSIONS_POLL_SEC)
            try:
                await self.sessions.tick()
            except Exception as exc:  # noqa: BLE001 — таймер не должен умереть из-за одной ошибки kubectl
                self.store.event("sessions_tick", "-", "error", str(exc))

    async def _wait_for_cluster(self) -> None:
        while not self.kube_status.ready:
            await asyncio.sleep(KUBE_RETRY_SEC)

    # --- защита от сна ---------------------------------------------------
    def sleep_reasons(self) -> dict[str, str]:
        """Почему Mac не должен спать: свои прогоны с идущими задачами и живые сессии моделей."""
        own = self.store.own_runs()
        reasons = {
            r.run_name: f"прогон {r.run_name}: задач идёт {r.active}"
            for r in (self.observer.runs.data or [])
            if r.run_name in own and r.active
        }
        for s in self.sessions.sessions(active_only=True):
            reasons[f"session:{s.id}"] = f"сессия {s.model or s.recipe}: {s.status}"
        for b in self.benches.runs(active_only=True):
            reasons[f"bench:{b.id}"] = f"бенч {b.id}: {b.status}" + (f", стадия {b.stage}" if b.stage else "")
        return reasons

    async def _guard_loop(self) -> None:
        while True:
            await self.guard.update(self.sleep_reasons())
            await self.guard.refresh_battery()
            gap = self.guard.note_tick(datetime.now(timezone.utc), GUARD_POLL_SEC)
            if gap:
                try:
                    await self.after_sleep(gap)
                except Exception as exc:  # noqa: BLE001 — сводка после сна не должна ронять цикл
                    self.store.event("mac_sleep", "-", "error", str(exc))
            await asyncio.sleep(GUARD_POLL_SEC)

    async def after_sleep(self, minutes: int) -> SleepReport:
        """После пробуждения: сверить свои прогоны с кластером и собрать сводку — что завершилось, какие сессии просрочены.

        Пробросы поднимает супервизор по своей проверке здоровья; таймеры сессий и автогашение
        догоняют в своих циклах — здесь только сверка и сводка.
        """
        own = self.store.own_runs()
        before = {r.run_name: r.succeeded + r.failed for r in (self.observer.runs.data or []) if r.run_name in own}
        await self.observer.refresh()
        now = datetime.now(timezone.utc)
        lines = []
        for r in self.observer.runs.data or []:
            if r.run_name in own:
                lines.append(f"прогон {r.run_name}: завершилось задач {max(0, r.succeeded + r.failed - before.get(r.run_name, 0))}, идёт {r.active}")
        for s in self.sessions.sessions(active_only=True):
            if s.status == "ready" and s.expires_at and datetime.fromisoformat(s.expires_at) <= now:
                lines.append(f"сессия {s.model or s.recipe} просрочена: гашение по таймеру после льготного интервала, если не продлить")
        report = SleepReport(minutes, now, lines)
        self.guard.last_sleep = report
        self.store.event("mac_sleep", "-", "ok", f"Mac спал {minutes} мин" + ("; " + "; ".join(lines) if lines else ""))
        return report

    async def _kube_loop(self) -> None:
        await self.refresh_kube(with_permissions=True)
        while True:
            await asyncio.sleep(KUBE_POLL_SEC if self.kube_status.ready else KUBE_RETRY_SEC)
            await self.refresh_kube(with_permissions=self.needs_permission_check())

    async def _mirror_init(self) -> None:
        try:
            await self.manager.ensure_mirror()
            await self.manager.gc_worktrees()
            await self.manager.restore()  # последняя ревизия снова «текущая»: формы прогона и сессии работают сразу
        except PrepareError:
            pass  # текст ошибки уже в manager.progress.error, UI его покажет

    async def _fetch_loop(self) -> None:
        while True:
            await asyncio.sleep(self.settings.auto_fetch_minutes * 60)
            if self.manager.mirror.exists() and not self.manager.progress.busy:
                try:
                    await self.manager.fetch()
                except PrepareError:
                    pass


def build_context(home: Path | None = None) -> AppContext:
    paths = (Paths(home) if home is not None else Paths.for_project()).ensure()
    settings = Settings.load(paths)
    runner = SubprocessRunner(paths.subprocess_env())
    store = Store(paths.db)
    kube = Kube(runner, settings.allowed_contexts)
    mirror = Mirror(runner, paths, settings.fleet_remote)

    forwards: list[Forward] = []
    host = settings.bastion.ssh_host
    if host:
        ssh = paths.ssh_command()
        forwards.append(
            Forward(
                BASTION,
                "бастион",
                [*ssh, "-N", "-o", "BatchMode=yes", "-o", "ExitOnForwardFailure=yes", "-o", "ServerAliveInterval=15", host],
                health=kube.readyz,
                hint=f"Руками: {shlex.join([*ssh, '-N', host])}",
            )
        )
    # Проброс до Argo Server пока не делаем (решение 2026-10-21): наблюдение идёт через CRD по Kubernetes API.
    supervisor = Supervisor(forwards, partial(subprocess_spawner, env=runner.environment()), log_dir=paths.logs)

    def sync_gate() -> str | None:
        if host and supervisor.state(BASTION).status != "green":
            return "ssh-сессия к бастиону не зелёная, SOCKS пока недоступен"
        return None

    manager = RevisionManager(mirror, store, runner, paths, settings, sync_gate=sync_gate)
    observer = ClusterObserver(runner, settings, mlsc_token=lambda: read_secret(paths, "MLSC_TOKEN"))
    guard = SleepGuard(runner, subprocess_spawner, log_path=paths.logs / "caffeinate.log")
    sessions = SessionManager(
        store, runner, paths, settings, token=lambda: read_secret(paths, "MLSC_TOKEN"), mlsc_pod=observer.mlsc_pod
    )
    ctx = AppContext(settings, paths, store, kube, manager, supervisor, observer, guard=guard, sessions=sessions)
    ctx.benches = BenchManager(
        store, runner, paths, settings, secrets=lambda: secrets_env(paths, (*SECRET_NAMES, *aws_secret_names(settings.s3_read_profile))),
        mlsc_pod=observer.mlsc_pod, observer=observer,
        sessions=sessions, agent_limit=ctx.set_agent_limit, stop_tasks=lambda run_id: ctx.stop_own_run(run_id),
    )
    sessions.paused = ctx.benches.busy_sessions  # таймер сессии стоит, пока на ней идёт бенч
    ctx.datasets = DatasetFetcher(runner, paths.logs / "datasets", ctx.benches.aws_env, store.event)
    return ctx
