"""Сессии моделей на FakeRunner: стадии fleet, таймер, гашение, возобновление — без кластера и fleet."""

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import yaml
import json

from fleet_console.fleetref.git import CommitInfo
from fleet_console.fleetref.manager import ReadyRevision
from fleet_console.fleetref.profile import CONFIGS_REL, Profile
from fleet_console.models import SessionError, SessionManager
from fleet_console.models.compose import SessionSpec, gpu_in, make_run_id, recipe_summary
from fleet_console.runner import FakeRunner, Result
from fleet_console.settings import Paths, Settings
from fleet_console.store import Store

SHA = "378874ba717f0fc37c2df6551351fa4d4e549eee"
T0 = datetime(2026, 10, 21, 12, 0, tzinfo=UTC)


def _override(argv: tuple[str, ...], key: str) -> str | None:
    for a, b in reversed(list(zip(argv, argv[1:]))):
        if a == "-o" and b.startswith(key + "="):
            return b.split("=", 1)[1]
    return None


class Harness:
    def __init__(self, tmp_path: Path) -> None:
        self.now = T0
        self.configuration = {"application_versions": {}, "application_version_states": {}}
        self.paths = Paths(tmp_path / "home").ensure()
        self.store = Store(self.paths.db)
        self.runner = FakeRunner()
        self.steps: list[str] = []
        self.fail: set[str] = set()
        worktree = tmp_path / "wt"
        recipe = worktree / CONFIGS_REL / "mlsc" / "model" / "glm.yaml"
        recipe.parent.mkdir(parents=True)
        recipe.write_text(
            "# @package mlsc\ndefaults:\n  - vllm_base@_here_\n  - _self_\nserved_model_name: GLM-5.3-Flash\n", encoding="utf-8"
        )
        (recipe.parent / "vllm_base.yaml").write_text(  # тип инстанса приходит из базового рецепта, как в fleet
            "create_job:\n  job:\n    instance_type_name: a100plus.8gpu.80vG.96C.1456G\n    image: fleet-vllm:0.24.0\n", encoding="utf-8"
        )
        profile = Profile(sha=SHA, layout="harbor_new", groups={"mlsc/model": ["glm"], "harbor/agent": ["openhands"], "harbor/dataset": ["cowork"]})
        self.store.upsert_revision(SHA, profile.to_dict(), "master")
        self.revision = ReadyRevision("master", CommitInfo(SHA, T0, "egorbu", "subject", True, 0), worktree, profile, False)

        def fleet(argv: tuple[str, ...]) -> Result:
            step = "preflight" if "--print-config" in argv else _override(argv, "main.run").strip("[]").split(".")[-1]
            step = {"create_job": "create_job", "start_llm": "start_llm", "check_llm_works": "check", "stop_llm": "stop"}.get(step, step)
            self.steps.append(step)
            if step in self.fail:
                return Result(argv, 1, f"{step} упал", "")  # как настоящий stream: stderr слит в stdout и в лог
            if step == "create_job":
                version_id = str(1234 + len(self.configuration["application_versions"]))
                Path(_override(argv, "mlsc.version_id_file")).write_text(version_id + "\n", encoding="utf-8")
                self.configuration["application_versions"][version_id] = {"application_name": f"fleet-console {_override(argv, 'experiment.run_id')}"}
            if step in {"start_llm", "stop"}:
                version_id = Path(_override(argv, "mlsc.version_id_file")).read_text().strip()
                n = int(_override(argv, "experiment.jobs")) if step == "start_llm" else 0
                self.configuration["application_version_states"][version_id] = {"planned": n, "current": n}
            data = {"mlsc": {"served_model_name": _override(argv, "mlsc.served_model_name"), "create_job": {"job": {"instance_type_name": "a100plus.8gpu"}}},
                    "experiment": {"jobs": int(_override(argv, "experiment.jobs")), "model_name": _override(argv, "mlsc.served_model_name")}}
            return Result(argv, 0, yaml.safe_dump(data, sort_keys=False) if step == "preflight" else f"{step} ok\n")

        self.runner.on("uv", "run", result=fleet)
        self.runner.on("osascript")
        self.runner.on("kubectl", "exec", "-i", result=lambda argv: Result(argv, 0, json.dumps(self.configuration)))

        async def pod() -> str:
            return "litellm-noauth-abc"

        settings = Settings()
        settings.quotas.user_runs = settings.quotas.total_runs = 20
        settings.quotas.user_gpus = settings.quotas.total_gpus = 160
        settings.session_grace_minutes = 10
        self.mgr = SessionManager(self.store, self.runner, self.paths, settings, token=lambda: "tok", mlsc_pod=pod, clock=lambda: self.now, platform="darwin")

    async def start(self, **kw):
        session = await self.mgr.start(self.revision, recipe="glm", model_name="GLM-5.3-Flash", replicas=2, **kw)
        await self.mgr.tasks[session.id]
        return self.mgr.get(session.id)

    def commands(self, session_id: str) -> dict[str, str]:
        return {s.stage: s.command for s in self.store.stages(session_id)}


@pytest.fixture
def h(tmp_path: Path) -> Harness:
    return Harness(tmp_path)


def test_compose_helpers(tmp_path: Path, h: Harness) -> None:
    assert make_run_id("GLM-5.3-Flash", T0).startswith("console-glm-5-3-flash-20261021-120000-")
    assert gpu_in("a100plus.8gpu.80vG.96C.1456G") == 8 and gpu_in("${mlsc.instance_types.gpu1}") == 1 and gpu_in("cpu.48C") is None
    summary = recipe_summary(h.revision.worktree, "glm")
    assert summary["served_model_name"] == "GLM-5.3-Flash" and summary["gpu_per_instance"] == 8 and summary["image"] == "fleet-vllm:0.24.0"
    assert recipe_summary(h.revision.worktree, "missing") == {}
    spec = SessionSpec("r1", Path("/wt"), Path("/runs/r1"), "glm", 2, "nginx", "a", "d", "pod-x", "GLM", ("experiment.agents_per_replica=5",))
    argv = spec.argv("stop", jobs=0)
    assert argv[:6] == ["uv", "run", "--project", "/wt", "--no-sync", "fleet"] and argv[6] == "/runs/r1/console_model.yaml"
    ov = spec.overrides("check")
    assert ov[0] == "hydra.searchpath=[file:///wt/examples/harbor_new/configs]" and ov[-1] == "main.run=[mlsc.check_llm_works]"
    assert "mlsc.create_job.job.application_name='fleet-console r1'" in ov and "mlsc.served_model_name=GLM" in ov
    assert "experiment.jobs=0" in spec.overrides("stop", jobs=0) and "experiment.agents_per_replica=5" in ov
    assert "--print-config" in spec.argv("create_job", print_config=True)


async def test_session_comes_up_through_fleet_stages(h: Harness) -> None:
    session = await h.start(ttl_minutes=60)
    assert session.status == "ready" and session.version_id == 1234 and session.stage == ""
    assert session.expires_at == (T0 + timedelta(minutes=60)).isoformat(timespec="seconds")
    assert h.steps == ["preflight", "preflight", "create_job", "start_llm", "check"]
    cmds = h.commands(session.id)
    assert "main.run=[mlsc.create_job]" in cmds["create_job"] and "main.run=[mlsc.check_llm_works]" in cmds["check"]
    assert "experiment.jobs=2" in cmds["start_llm"] and "--print-config" in cmds["preflight"] and "tok" not in cmds["create_job"]
    run_dir = Path(session.dir)
    assert (run_dir / "console_model.yaml").exists() and (run_dir / "resolved.yaml").read_text().startswith("mlsc:")
    assert (run_dir / "version_id").read_text().strip() == "1234" and (run_dir / "logs" / "check.log").exists()
    envs = [meta["env"] for argv, meta in h.runner.calls if argv[:2] == ("uv", "run")]
    assert envs[0]["MLSC_TOKEN"] == "fleet-console-dummy" and "FLEET_DATASETS_ROOT" in envs[0]  # preflight: только заглушки, токен в resolved.yaml не попадает
    assert envs[2] == {"MLSC_TOKEN": "tok"}  # стадии: только токен, остальное из окружения сервиса
    assert [s.returncode for s in h.store.stages(session.id)] == [0, 0, 0, 0]
    assert [e.action for e in h.store.events()][:2] == ["session_ready", "session_start"]


async def test_failures_before_and_after_gpu(h: Harness) -> None:
    h.fail = {"preflight"}
    with pytest.raises(SessionError, match="Preflight"):
        await h.start()
    assert h.steps == ["preflight"] and not h.mgr.sessions()
    h.fail = {"check"}
    session = await h.start()
    assert session.status == "attention" and session.version_id == 1234 and "check" in session.error and "упал" in session.error
    with pytest.raises(SessionError):
        await h.mgr.start(h.revision, recipe="nope")
    h.mgr.token = lambda: None
    with pytest.raises(SessionError):
        await h.mgr.start(h.revision, recipe="glm")


async def test_stop_replicas_extend(h: Harness) -> None:
    session = await h.start()
    h.steps.clear()
    session = await h.mgr.set_replicas(session.id, 3)
    assert session.replicas == 3 and h.steps == ["start_llm"] and "experiment.jobs=3" in h.store.stages(session.id)[-1].command
    before = session.expires_at
    session = await h.mgr.extend(session.id, 30)
    assert datetime.fromisoformat(session.expires_at) - datetime.fromisoformat(before) == timedelta(minutes=30)
    session = await h.mgr.stop(session.id)
    assert session.status == "stopped" and session.stopped_at and h.steps[-1] == "stop"
    assert "main.run=[mlsc.stop_llm]" in h.store.stages(session.id)[-1].command
    assert h.mgr.sessions(active_only=True) == [] and len(h.mgr.sessions()) == 1


async def test_timer_warns_then_stops_after_grace(h: Harness) -> None:
    session = await h.start(ttl_minutes=60)
    h.now = T0 + timedelta(minutes=59)
    await h.mgr.tick()
    assert h.mgr.get(session.id).warned == 0
    h.now = T0 + timedelta(minutes=61)
    await h.mgr.tick()
    s = h.mgr.get(session.id)
    assert s.warned == 1 and s.status == "ready"
    notified = [argv for argv, _ in h.runner.calls if argv[0] == "osascript"]
    assert len(notified) == 1 and "погашу через 10 мин" in notified[0][-1]
    await h.mgr.tick()  # повторного уведомления нет, гасить рано
    assert len([a for a, _ in h.runner.calls if a[0] == "osascript"]) == 1 and h.steps[-1] == "check"
    h.now = T0 + timedelta(minutes=72)
    await h.mgr.tick()
    assert h.mgr.get(session.id).status == "stopped" and h.steps[-1] == "stop"
    assert any(e.details == "истекло время жизни" for e in h.store.events())


async def test_resume_after_restart(h: Harness) -> None:
    ready = await h.start(extra=("mlsc.model_path=/models/custom",))
    h.store.update_session(ready.id, status="starting", stage="check")  # сервис перезапущен посреди check
    no_version = await h.start()
    h.store.update_session(no_version.id, status="starting", version_id=None)
    h.configuration["application_versions"].pop(str(no_version.version_id))
    (Path(no_version.dir) / "version_id").unlink()
    stopping = await h.start()
    h.store.update_session(stopping.id, status="stopping")
    h.configuration["application_version_states"][str(stopping.version_id)] = {"planned": 0, "current": 0}
    h.steps.clear()
    await h.mgr.resume()
    await asyncio.gather(*h.mgr.tasks.values())
    assert h.mgr.get(ready.id).status == "ready" and h.steps == []  # сохранён результат check, GPU-команды не повторяются
    assert "mlsc.model_path=/models/custom" in h.store.stages(ready.id)[-1].command
    assert h.mgr.get(no_version.id).status == "attention" and "create_job" in h.mgr.get(no_version.id).error
    assert h.mgr.get(stopping.id).status == "stopped"


async def test_interrupted_stop_keeps_reservation_until_mlsc_confirms(h: Harness) -> None:
    session = await h.start()
    h.store.update_session(session.id, status="stopping")
    state = {"planned": 0, "current": 1}
    h.configuration["application_version_states"][str(session.version_id)] = state
    h.steps.clear()
    await h.mgr.resume()
    assert "ещё активна" in h.mgr.get(session.id).error
    assert h.store.request(session.id)["state"] == "reserved"
    state["current"] = 0
    await h.mgr.tick()
    assert h.mgr.get(session.id).status == "stopped" and h.store.request(session.id)["state"] == "released"
    assert h.steps == []


async def test_start_without_model_name_allocates_unique_route(h: Harness) -> None:
    session = await h.mgr.start(h.revision, recipe="glm", model_name="", replicas=1)
    await h.mgr.tasks[session.id]
    assert h.mgr.get(session.id).model.startswith("glm-")
    assert session.id.startswith("console-glm-")  # id по рецепту, как и раньше
    assert f"mlsc.served_model_name={session.model}" in h.commands(session.id)["create_job"]


async def test_repeat_keeps_launch_options_and_config_after_restart(h: Harness) -> None:
    extra = ("++mlsc.create_job.job.job_priority_class=high", "++mlsc.create_job.job.env.MODEL_PATH='/models/my model'", "experiment.jobs=4")
    source = await h.start(ttl_minutes=75, inference="nginx", extra=extra)
    config = Path(source.dir) / "console_model.yaml"
    config.write_text(config.read_text() + "\n# настройка этой сессии\n", encoding="utf-8")
    await h.mgr.set_replicas(source.id, 5)
    assert [value for value in h.runner.calls[-1][0] if value.startswith("experiment.jobs=")][-1] == "experiment.jobs=5"
    await h.mgr.stop(source.id)
    h.store.close()
    h.mgr.store = h.store = Store(h.paths.db)
    options = h.mgr.launch_options(h.mgr.get(source.id))
    assert options == {"recipe": "glm", "model_name": "GLM-5.3-Flash", "replicas": 2, "inference": "nginx", "ttl_minutes": 75, "extra": extra}
    repeated = await h.mgr.start(h.revision, source_id=source.id, **options)
    await h.mgr.tasks[repeated.id]
    assert repeated.id != source.id and repeated.dir != source.dir
    assert h.mgr.get(repeated.id).status == "ready"
    assert (Path(repeated.dir) / "console_model.yaml").read_text() == config.read_text()
    assert h.mgr.get(source.id).status == "stopped"
    spec = await h.mgr.spec(h.mgr.get(repeated.id))
    assert spec.extra == extra and spec.version_id_file.parent == Path(repeated.dir)
    assert all(value in spec.overrides("check") for value in extra)
    assert f"{source.dir}/" not in h.commands(repeated.id)["create_job"]


@pytest.mark.parametrize("model_name", ["", "GLM-custom"])
async def test_repeat_recovers_legacy_overrides_from_original_command(h: Harness, model_name: str) -> None:
    extra = ("++mlsc.create_job.job.command='vllm serve /models/a --chat-template {x}'", "experiment.jobs=3", "++mlsc.create_job.job.job_priority_class=high")
    source = await h.mgr.start(h.revision, recipe="glm", model_name=model_name, replicas=2, extra=extra)
    await h.mgr.tasks[source.id]
    (Path(source.dir) / "launch.json").unlink()
    import shlex
    legacy = ["uv", "run", "fleet", "console_model.yaml"]
    values = ["experiment.jobs=2", "output_dir=/old/out"]
    if model_name:
        values.append(f"mlsc.served_model_name={model_name}")
    values += [*extra, "main.run=[mlsc.create_job]"]
    for value in values:
        legacy += ["-o", value]
    h.store.conn.execute("UPDATE session_stages SET command=? WHERE session_id=? AND stage='preflight'", (shlex.join(legacy), source.id))
    h.store.conn.commit()
    await h.mgr.set_replicas(source.id, 4)  # последняя команда — не исходная; пользовательский experiment.jobs надо сохранить
    options = h.mgr.launch_options(h.mgr.get(source.id))
    assert options["model_name"] == model_name and options["extra"] == extra
    spec = await h.mgr.spec(h.mgr.get(source.id))
    assert spec.extra == extra
    assert "main.run=[mlsc.check_llm_works]" == spec.overrides("check")[-1]


async def test_repeat_refuses_missing_config_or_changed_sha(h: Harness) -> None:
    from dataclasses import replace

    source = await h.start()
    with pytest.raises(SessionError, match="исходный SHA"):
        await h.mgr.start(replace(h.revision, info=replace(h.revision.info, sha="f" * 40)), recipe="glm", source_id=source.id)
    (Path(source.dir) / "console_model.yaml").unlink()
    with pytest.raises(SessionError, match="исходный конфиг"):
        await h.mgr.start(h.revision, recipe="glm", source_id=source.id)
    path = Path(source.dir) / "launch.json"
    path.write_text("{broken", encoding="utf-8")
    with pytest.raises(SessionError, match="параметры сессии"):
        h.mgr.launch_options(source)
    path.unlink()
    h.store.conn.execute("DELETE FROM session_stages WHERE session_id = ?", (source.id,))
    with pytest.raises(SessionError, match="исходной команды"):
        h.mgr.launch_options(source)


async def test_session_under_bench_is_paused_and_protected(h: Harness) -> None:
    session = await h.start(ttl_minutes=60)
    h.mgr.paused = lambda: {session.id}
    h.now = T0 + timedelta(minutes=61)
    await h.mgr.tick()
    s = h.mgr.get(session.id)
    assert s.status == "ready" and s.warned == 0 and datetime.fromisoformat(s.expires_at) == h.now + timedelta(minutes=10)  # срок сдвинут
    with pytest.raises(SessionError, match="идёт бенч"):
        await h.mgr.stop(session.id)
    assert (await h.mgr.stop(session.id, force=True)).status == "stopped"

async def test_control_rechecks_recorded_version_before_fleet(h: Harness) -> None:
    session = await h.start()
    spec = await h.mgr.spec(session)
    spec.version_id_file.write_text("999")
    prior = list(h.steps)
    with pytest.raises(SessionError, match="version_id"):
        await h.mgr.set_replicas(session.id, 2)
    assert h.steps == prior
    spec.version_id_file.write_text(str(session.version_id))
    h.configuration["application_versions"].clear()
    stopped = await h.mgr.stop(session.id)
    assert stopped.status == "stopping" and "не подтвердила" in stopped.error
    assert h.steps == prior


@pytest.mark.parametrize("restart", [False, True])
async def test_missed_stop_sent_once_after_mlsc_recovers(h: Harness, monkeypatch, restart: bool) -> None:
    session = await h.start()
    version = str(session.version_id)
    get_configuration = h.mgr._configuration
    responses = iter([TimeoutError("таймаут 60 с"), (1, 1), (0, 1), (1, 1), (0, 1), (0, 0)])

    async def poll():
        response = next(responses)
        if isinstance(response, Exception):
            raise response
        h.configuration["application_version_states"][version] = dict(zip(("planned", "current"), response))
        return await get_configuration()

    monkeypatch.setattr(h.mgr, "_configuration", poll)
    assert (await h.mgr.stop(session.id)).status == "stopping"
    assert h.steps.count("stop") == 0
    if restart:
        h.store.close()
        h.mgr.store = h.store = Store(h.paths.db)
        await h.mgr.resume()
    else:
        await h.mgr.tick()
    for _ in range(2):
        assert h.store.request(session.id)["state"] == "reserved"
        await h.mgr.tick()
    await h.mgr.tick()
    assert h.steps.count("stop") == 1
    assert h.mgr.get(session.id).status == "stopped"
    assert h.store.request(session.id)["state"] == "released"


@pytest.mark.parametrize("expired", [False, True])
async def test_transient_mlsc_read_during_check_waits_for_exact_route(h: Harness, expired: bool) -> None:
    _, original = h.runner.handlers[0]
    trace = ('  File "/wt/fleet/mlsc.py", line 133, in get_version_state\n'
             'json.decoder.JSONDecodeError: Expecting value: line 1 column 1 (char 0)')
    polls = iter([(1, 0), None, None, (1, 1), (1, 1)])
    routes = iter([False, True])
    seen = []

    def config(argv):
        state = next(polls)
        seen.append(state)
        if state is None:
            return Result(argv, 0, '{"application_versions":')
        h.configuration["application_version_states"]["1234"] = dict(zip(("planned", "current"), state))
        return Result(argv, 0, json.dumps(h.configuration))

    def fleet(argv):
        result = original(argv)
        if "--print-config" in argv:
            data = yaml.safe_load(result.stdout)
            m = data["mlsc"]
            m["check_llm_works"] = {"_target_": "fleet.check_llm_works.CheckLLMWorks", "interval": 0.001}
            m["create_job"]["job"]["worker_start_timeout_seconds"] = 60
            return Result(argv, 0, yaml.safe_dump(data))
        if _override(argv, "main.run") == "[mlsc.check_llm_works]":
            assert json.loads(config(argv).stdout)["application_version_states"]["1234"]["current"] == 0
            with pytest.raises(json.JSONDecodeError):
                json.loads(config(argv).stdout)
            if expired:
                with h.store.conn:
                    h.store.conn.execute("UPDATE session_stages SET started_at=? WHERE stage='check'", (T0.isoformat(),))
            return Result(argv, 1, trace)
        return result

    def models(argv):
        model = h.mgr.sessions()[0].model
        return Result(argv, 0, json.dumps({"data": [{"id": model if next(routes) else model + "-other"}]}))

    h.runner.handlers[0] = (("uv", "run"), fleet)
    h.runner.handlers.insert(0, (("kubectl", "exec", "-i"), config))
    h.runner.on("kubectl", "exec", "-n", result=models)
    session = await h.start()
    assert h.steps.count("create_job") == h.steps.count("start_llm") == h.steps.count("check") == 1
    if expired:
        assert session.status == "attention" and "Истёк срок" in session.error
        assert seen == [(1, 0), None]
    else:
        assert session.status == "ready" and seen == [(1, 0), None, None, (1, 1), (1, 1)]
        assert list(routes) == []


async def test_stop_recovery_checks_owner_and_incomplete_counts(h: Harness) -> None:
    session = await h.start()
    h.store.update_session(session.id, status="stopping")
    key = str(session.version_id)
    h.configuration["application_versions"][key]["application_name"] = "fleet-console another-session"
    await h.mgr.resume()
    assert "stop" not in h.steps and h.mgr.get(session.id).status == "stopping"
    h.configuration["application_version_states"][key] = {"planned": 0}
    await h.mgr.tick()
    assert h.store.request(session.id)["state"] == "reserved" and "stop" not in h.steps
