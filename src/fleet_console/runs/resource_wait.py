"""Возобновление выдачи после потери модели. Состояние цикла хранится в журнале прогона."""

from __future__ import annotations

import asyncio
import json
import re
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import quote, urlencode

import yaml

from fleet_console.connect.gateway import cluster_models
from fleet_console.control.runs import active_workflows, kill_submitter
from fleet_console.observe import nginx, submitter
from fleet_console.observe.argo_history import DAY, TERMINAL, lifecycle_checkpoint
from fleet_console.runner import CommandError

if TYPE_CHECKING:
    from fleet_console.compose.spec import BenchSpec
    from fleet_console.runs.manager import BenchManager
    from fleet_console.store import BenchRun


class Wait(Exception):
    """Нужно повторить наблюдение. Резерв и стадия сохраняются."""


async def route(manager: BenchManager, run: BenchRun, *, inference: bool) -> None:
    base = str(run.preview.get("gateway") or "").rstrip("/")
    if not base:
        raise ValueError("В конфиге агента отсутствует адрес шлюза")
    c = manager.settings.cluster
    ns = manager.settings.namespace
    if not inference:
        if run.inference == "nginx":
            available = (await nginx.model_replicas(manager.runner, c.mlsc_namespace, c.nginx_configmap, c.nginx_key)).get(run.model)
        else:
            available = any(m.id == run.model for m in await cluster_models(manager.runner, ns, c.submitter_pod, base))
        if not available:
            raise Wait(f"На шлюзе {run.inference} отсутствует модель {run.model}")
        return
    url = (base if base.endswith("/v1") else base + "/v1") + "/chat/completions"
    payload = {"model": run.model, "messages": [{"role": "user", "content": "OK"}], "max_tokens": 1}
    reply = await manager.runner.run(
        ["kubectl", "exec", "-i", "-n", ns, c.submitter_pod, "--", "curl", "-sS", "--globoff", "--proto", "=http,https",
         "--max-time", "30", "--write-out", "\\n%{http_code}", "-H", "Content-Type: application/json", "--data-binary", "@-", "--", url],
        stdin=json.dumps(payload), timeout=40)
    body, _, code = reply.stdout.rpartition("\n")
    if not reply.ok or code in {"404", "408", "429"} or code.startswith("5") or (
            code == "400" and "invalid model name" in body.lower()):
        raise Wait(f"Пробный запрос к модели ещё не прошёл (HTTP {code if code.isdigit() else 'не получен'})")
    if code != "200" or not json.loads(body).get("choices"):
        raise ValueError(f"Шлюз отклонил пробный запрос к модели {run.model} (HTTP {code})")


def expected_results(spec: BenchSpec, base: str) -> set[str]:
    tasks = json.loads((spec.out_dir / ".fleet" / "tasks.json").read_text())
    prefix = base.rstrip("/") + "/"
    result = set()
    for task in tasks:
        uri = task["result_s3_prefix"].rstrip("/")
        if not uri.startswith(prefix) or not re.fullmatch(r"[^/]+/[^/]+/results/[^/]+", uri[len(prefix):]) or uri in result:
            raise ValueError("Материализация содержит посторонний или повторный путь задачи")
        rel = uri[len(prefix):]
        if any(part in {".", ".."} for part in rel.split("/")):
            raise ValueError("Недопустимый путь манифеста")
        path = spec.out_dir / rel / "manifest.yaml"
        manifest = yaml.safe_load(path.read_text())
        meta = manifest.get("metadata") or {}
        if ((meta.get("annotations") or {}).get("fleet/results-s3", "").rstrip("/") != uri
                or (meta.get("labels") or {}).get("fleet/run-name") != spec.run_id):
            raise ValueError("Исходный манифест расходится с материализацией задачи")
        result.add(uri)
    if not result:
        raise ValueError("В исходной материализации отсутствуют задачи")
    return result


async def scored_results(manager: BenchManager, run_id: str, expected: set[str],
                         *, attempted: set[str] | None = None, disputed: set[str] | None = None) -> set[str]:
    """COMPLETED любой попытки и явный reward (включая 0) защищают задачу от повтора."""
    base = manager.s3_base(run_id).rstrip("/") + "/"
    scored = set()
    reports = []
    verifier_rewards = []
    uncertain = set()
    for obj in await manager.s3_objects(run_id):
        parts = obj.key.split("/")
        if len(parts) < 6 or not re.fullmatch(r"try\d+", parts[4]) or parts[2] != "results":
            continue
        uri = base + "/".join(parts[:4])
        if uri not in expected:
            raise ValueError("В S3 обнаружена попытка вне исходной материализации")
        if attempted is not None:
            attempted.add(uri)
        if parts[5:] == ["COMPLETED"]:
            scored.add(uri)
        elif parts[5:] == ["pipeline_report.json"]:
            reports.append((uri, base + obj.key))
        elif (len(parts) == 10 and parts[5:7] == ["harbor", "job"] and parts[8] == "verifier"
              and parts[9] in {"reward.txt", "reward.json"}):
            verifier_rewards.append((uri, base + obj.key))
        elif parts[-1] in {"reward.txt", "reward.json", "result.json", "results.json"} and "task" not in parts[5:]:
            uncertain.add((uri, parts[4]))
    for uri, report_uri in reports:
        if uri in scored:
            continue
        report = json.loads(await manager.s3_text(report_uri))
        if not isinstance(report, dict) or "reward" not in report:
            raise ValueError("Неизвестный формат pipeline_report.json. Проверьте результаты перед повтором")
        if type(report["reward"]) in {float, int}:
            scored.add(uri)
        elif report["reward"] is not None:
            raise ValueError("Не удалось прочитать оценку в pipeline_report.json")
        uncertain.discard((uri, report_uri.split("/")[-2]))
    for uri, reward_uri in verifier_rewards:
        if uri in scored:
            continue
        raw = await manager.s3_text(reward_uri)
        reward = float(raw) if reward_uri.endswith(".txt") else json.loads(raw)
        values = list(reward.values()) if isinstance(reward, dict) else [reward]
        if not values or any(type(value) not in {float, int} for value in values):
            raise ValueError("Не удалось прочитать оценку verifier. Проверьте результат перед повтором")
        scored.add(uri)
    if disputed and any(uri in disputed and uri not in scored for uri, _ in uncertain):
        raise Wait("В S3 есть результат спорной отправки без подтверждённой оценки")
    if any(uri not in scored for uri, _ in uncertain):
        raise ValueError("Есть файлы результата без подтверждённого итога. Нужна проверка перед повтором")
    return scored


MANIFEST_SCRIPT = Path(__file__).with_name("retry_manifests.py").read_text(encoding="utf-8")


async def submission_errors(manager: BenchManager, run_id: str) -> list[str]:
    result = await manager.runner.run(
        ["kubectl", "exec", "-n", manager.settings.namespace, manager.settings.cluster.submitter_pod,
         "--", "python3", "-c", MANIFEST_SCRIPT, f"{submitter.ROOT}/{run_id}", "errors"], timeout=120)
    if not result.ok:
        raise Wait("Не удалось прочитать спорные отправки сабмиттера")
    try:
        uris = json.loads(result.stdout)
        if not isinstance(uris, list) or any(not isinstance(uri, str) for uri in uris):
            raise ValueError
    except ValueError:
        raise Wait("Неполный список спорных отправок сабмиттера") from None
    return uris


async def verify_unsubmitted(manager: BenchManager, run: BenchRun, state: dict, errors: set[str],
                             attempted: set[str]) -> None:
    """Require continuous Argo history through a live list taken after the submitter stopped."""
    if errors & attempted:
        raise Wait("В S3 есть попытка спорной отправки без подтверждённой оценки")
    current = await manager.runner.run(["kubectl", "config", "current-context"], timeout=10)
    context = current.stdout.strip()
    if not current.ok or context not in manager.settings.allowed_contexts:
        raise Wait("Не подтверждён контекст Kubernetes для сверки отправок")
    namespace = manager.settings.namespace
    url = f"/apis/argoproj.io/v1alpha1/namespaces/{quote(namespace, safe='')}/workflows"
    query = urlencode({"labelSelector": f"fleet/run-name={run.id}"})
    live = await manager.runner.run(["kubectl", "--context", context, "get", "--raw", f"{url}?{query}"], timeout=60)
    if not live.ok:
        raise Wait("Не получен свежий список workflows для сверки отправок")
    try:
        page = json.loads(live.stdout)
        revision = page["metadata"]["resourceVersion"]
        if not revision.isdecimal() or page["metadata"].get("continue") or not isinstance(page["items"], list):
            raise ValueError
        for item in page["items"]:
            uri = item["metadata"].get("annotations", {}).get("fleet/results-s3", "").rstrip("/")
            if item.get("status", {}).get("phase") not in TERMINAL or not uri or uri in errors:
                raise Wait("В Argo есть workflow без подтверждённого результата спорной отправки")
    except (ValueError, KeyError, TypeError, AttributeError):
        raise Wait("Неполный ответ Argo при сверке спорных отправок") from None
    scope = f"{context}/{namespace}"
    checkpoint = lifecycle_checkpoint(manager.store.conn, scope)
    # Keep the first list revision while the background watcher catches up.
    scope_fence = state.setdefault("submit_fence", {})
    fence = scope_fence.setdefault(scope, int(revision))
    since = datetime.fromisoformat(run.started_at or run.created_at).timestamp()
    if (not checkpoint or not checkpoint["rv"].isdecimal() or int(checkpoint["rv"]) < fence
            or checkpoint["since"] >= since or since <= manager.clock().timestamp() - DAY):
        raise Wait("История Argo пока не подтверждает весь интервал спорных отправок")
    rows = manager.store.conn.execute("SELECT results_uri FROM argo_history WHERE scope=? AND run=?", (scope, run.id))
    if any(not uri or uri.rstrip("/") in errors for (uri,) in rows):
        raise Wait("История Argo содержит принятую отправку без подтверждённого результата")


async def reconcile(manager: BenchManager, spec: BenchSpec, state: dict, expected: set[str]) -> int:
    """Вызывается при нулевом лимите, остановленном сабмиттере и пустом наборе активных workflows."""
    attempted = set()
    errors = set(await submission_errors(manager, spec.run_id)) if state.get("submit_errors") else set()
    if not errors <= expected:
        raise ValueError("В спорных отправках найден путь вне исходной материализации")
    scored = await scored_results(manager, spec.run_id, expected, attempted=attempted, disputed=errors)
    cleared = errors - scored
    if cleared:
        await verify_unsubmitted(manager, manager.get(spec.run_id), state, cleared, attempted)
    payload = {"expected": sorted(expected), "scored": sorted(scored), "retried": state.get("retried", []),
               "cleared_errors": sorted(cleared)}
    result = await manager.runner.run(
        ["kubectl", "exec", "-i", "-n", manager.settings.namespace, manager.settings.cluster.submitter_pod,
         "--", "python3", "-c", MANIFEST_SCRIPT, f"{submitter.ROOT}/{spec.run_id}", "recover"],
        stdin=json.dumps(payload), timeout=120)
    if not result.ok:
        if "ValueError:" in result.stderr:
            raise ValueError(result.stderr.rsplit("ValueError:", 1)[1].strip()[:250])
        raise Wait("Не подтверждена сверка очереди сабмиттера")
    # Манифесты переносятся идемпотентно; журнал меняем только после ответа пода.
    data = json.loads(result.stdout)
    state["retried"] = sorted(set(state.get("retried", [])) | set(data["retried"]))
    state.pop("submit_fence", None)
    return len(expected - scored)


async def execute(manager: BenchManager, spec: BenchSpec) -> None:
    run = manager.get(spec.run_id)
    state = run.counters
    state.pop("submit_fence", None)
    ns, pod = manager.settings.namespace, manager.settings.cluster.submitter_pod
    initial = True
    expected = None
    pause_log = None

    def save(reason: str, *, limit: int | None = None) -> None:
        if reason != state.get("waiting", ""):
            manager.store.event("bench_resource", run.id, "wait" if reason else "ok", reason or "Выдача возобновлена")
        state.update(waiting=reason, at=manager.clock().isoformat())
        fields = {"agent_limit": limit} if limit is not None else {}
        manager.store.update_bench(run.id, counters_json=json.dumps(state, ensure_ascii=False), **fields)

    async def set_limit(value: int) -> None:
        row = await manager._read_submitter(run.id)
        if row is None:
            raise Wait("Каталог сабмиттера недоступен")
        if row.limit != value:
            await manager.agent_limit(run.id, value)
            row = await manager._read_submitter(run.id)
            if row is None or row.limit != value:
                raise Wait("Запись лимита не подтверждена сабмиттером")
        manager.store.update_bench(run.id, agent_limit=value)

    while True:
        try:
            if expected is None:
                try:
                    expected = await asyncio.to_thread(expected_results, spec, manager.s3_base(run.id))
                except (OSError, KeyError, TypeError, yaml.YAMLError) as exc:
                    raise ValueError("Исходные манифесты недоступны для сверки") from exc
            snap = await manager._snapshot(run.id, spec, fresh=True)
            version, sub, argo = snap["version"], snap["sub"], snap["argo"]
            if version is None:
                version = manager.observer.model_version(run.version_id)
            active = argo.active if argo else 0
            state.update(replicas=version.current if version else None, planned=version.planned if version else None,
                         queue=sub.pending if sub else None, submitted=sub.submitted if sub else None,
                         completed=sub.completed if sub else None, submitter_alive=bool(sub and sub.alive),
                         running=argo.running if argo else 0, pending_wf=argo.pending if argo else 0,
                         succeeded=argo.succeeded if argo else 0, failed=argo.failed if argo else 0)
            state["submit_errors"] = sub.submit_errors if sub else None
            if sub and sub.alive:
                state.pop("submit_fence", None)
            if not sub or not version or not version.state_known or version.version_id != run.version_id:
                raise Wait("Не подтверждено состояние сабмиттера или версии MLSC")
            if (version.current == 0 and not sub.alive and not sub.pending and not active
                    and not await active_workflows(manager.runner, ns, run.id)
                    and await scored_results(manager, run.id, expected) == expected):
                await set_limit(0)
                save("", limit=0)
                return
            if version.current == 0:
                if not state.get("outage"):
                    state.update(outage=True, retried=[])
                raise Wait(f"MLSC версия {version.version_id}: готово 0, план {version.planned}")
            try:
                await route(manager, run, inference=False)
            except Wait:
                if not state.get("outage"):
                    state.update(outage=True, retried=[])
                raise
            recovering = initial or bool(state.get("waiting")) or not sub.alive or sub.submit_errors > 0
            if recovering:
                await set_limit(0)
                if sub.alive and sub.submit_errors:
                    # A create already in flight can still accept a pending manifest.
                    # Wait until this process reports reading zero in a later loop.
                    last_line = (await submitter.log_tail(manager.runner, ns, pod, run.id, lines=1)).strip()
                    if pause_log is None:
                        pause_log = last_line
                    if last_line == pause_log or not re.match(r"^\[\d\d:\d\d:\d\d\] Лимит: 0,", last_line):
                        raise Wait("Ожидание подтверждения паузы самим сабмиттером после ошибки отправки")
                if active or await active_workflows(manager.runner, ns, run.id):
                    raise Wait("Ожидание завершения активных workflows перед сверкой попыток")
                previous_issuance = (state.get("outage") or not initial or run.agent_limit is not None
                                     or sub.submitted or sub.completed or sub.pending != len(expected))
                if sub.alive and (sub.submit_errors or (previous_issuance and not state.get("launch_pending"))):
                    state["launch_pending"] = False
                    await kill_submitter(manager.runner, ns, pod, run.id)
                    sub = await manager._read_submitter(run.id)
                    if sub is None or sub.alive or await active_workflows(manager.runner, ns, run.id):
                        raise Wait("Ожидание остановки сабмиттера и завершения workflows")
                if not sub.alive:
                    state["submit_errors"] = sub.submit_errors
                    if state.get("launch_pending"):
                        raise ValueError("Исход запуска сабмиттера неизвестен. Проверьте под перед повтором")
                    remaining = await reconcile(manager, spec, state, expected)
                    if remaining == 0:
                        save("", limit=0)
                        return
                await route(manager, run, inference=True)
                if not sub.alive:
                    state["launch_pending"] = True
                    save("Запуск проверенной очереди сабмиттера", limit=0)
                    result = await manager.runner.run(spec.argv(["system.submitter_launch"]), cwd=spec.worktree,
                                                      env=manager.env_for_fleet(), timeout=120)
                    if not result.ok:
                        raise ValueError("Не подтверждён повторный запуск сабмиттера")
                    sub = await manager._read_submitter(run.id)
                    if not sub or not sub.alive:
                        raise Wait("Ожидание подтверждения запуска сабмиттера")
                state.update(outage=False, launch_pending=False)
                pause_log = None
            limit = version.current * spec.agents_per_replica
            if recovering or sub.limit != limit:
                await set_limit(limit)
            save("", limit=limit)
            initial = False
        except (Wait, RuntimeError, OSError) as exc:
            # При потере связи прежний положительный лимит может оставаться на поде.
            reason = str(exc) if isinstance(exc, Wait) else "Недоступны свежие данные кластера"
            try:
                await set_limit(0)
            except (Wait, CommandError, RuntimeError, OSError):
                save(reason + " · пауза не подтверждена")
            else:
                save(reason + " · лимит 0 подтверждён", limit=0)
        except (ValueError, KeyError) as exc:
            try:
                await set_limit(0)
            except (Wait, RuntimeError, OSError):
                save("Ошибка конфигурации · пауза не подтверждена")
            raise ValueError(f"Требуется проверка прогона: {exc}") from exc
        await manager.sleep(manager.settings.bench.poll_seconds)
