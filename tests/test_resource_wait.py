import asyncio
import json
from datetime import timedelta

import pytest
from test_benches import Harness

from fleet_console.observe.mlsc import Version
from fleet_console.observe.s3 import S3Object
from fleet_console.observe.submitter import SubmitterRun
from fleet_console.runner import Result
from fleet_console.runs import resource_wait
from fleet_console.runs.retry_manifests import recover
from fleet_console.store import BenchRun


async def test_two_evictions_restart_and_200_scores(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    spec = h.spec(wait_resource=True)
    spec.write()
    base = "s3://bucket/private/run-x"
    root = tmp_path / "pod" / spec.run_id
    for folder in ("pending", "submitted"):
        (root / folder).mkdir(parents=True)
    (root / "agents_limit").write_text("0")
    rels = [f"birdsql/terminus/results/t{i}" for i in range(200)]
    records = [{"result_s3_prefix": f"{base}/{rel}"} for rel in rels]
    for i, record in enumerate(records):
        meta = {"labels": {"fleet/run-name": spec.run_id}, "annotations": {"fleet/results-s3": record["result_s3_prefix"]}}
        manifest = json.dumps({"metadata": meta})
        (root / "pending" / f"{i}.yaml").write_text(manifest)
        local = spec.out_dir / rels[i] / "manifest.yaml"
        local.parent.mkdir(parents=True)
        local.write_text(manifest)
    (spec.out_dir / ".fleet").mkdir(parents=True, exist_ok=True)
    (spec.out_dir / ".fleet" / "tasks.json").write_text(json.dumps(records))
    bench = BenchRun(spec.run_id, "queued", h.now.isoformat(), version_id=41, wait_resource=1,
                     preview_json=json.dumps({"gateway": "http://gateway/v1", "s3": base}), model="GLM",
                     dir=str(spec.run_dir), stage="execute")
    assert h.store.enqueue(bench, 1, bench.id)
    assert h.store.admit(bench.id, h.settings.quotas)
    h.store.update_bench(bench.id, status="running")
    live, ready, connected, worker = 1, True, True, True
    scores, retries, calls = {}, [], []
    attempt_counts = {}

    async def submitter(_):
        if not connected:
            raise RuntimeError("unreachable")
        return SubmitterRun(bench.id, int((root / "agents_limit").read_text()), len(list((root / "pending").iterdir())),
                            len(list((root / "submitted").iterdir())), 0, worker, None)

    async def snapshot(*args, **kwargs):
        return {"version": Version(41, bench.id, "GLM", 1, live), "sub": await submitter(bench.id), "argo": None}

    async def limit(_, value):
        (root / "agents_limit").write_text(str(value))

    async def gateway(_manager, _run, *, inference):
        if not ready:
            raise resource_wait.Wait("Модель ещё не зарегистрирована")
        if inference:
            calls.append("probe")

    async def kill(*args):
        nonlocal worker
        worker = False

    async def command(argv, **kwargs):
        nonlocal worker
        if argv[-1] == "recover":
            data = json.loads(kwargs["stdin"])
            moved = recover(root, set(data["expected"]), set(data["scored"]), set(data["retried"]))
            retries.extend(moved)
            return Result(argv, 0, json.dumps({"retried": moved}))
        if argv[0] == "uv":
            assert not worker
            worker = True
            return Result(argv, 0)
        return Result(argv, 0, "")

    async def objects(_):
        items = []
        for i, (n, success) in attempt_counts.items():
            items.append(S3Object(f"{rels[i]}/try{n}/{'COMPLETED' if success else 'FAILED'}", 0, ""))
        return items

    def send_wave(success: int, failure: int):
        assert worker and int((root / "agents_limit").read_text()) > 0
        pending = sorted((root / "pending").glob("*.yaml"), key=lambda p: int(p.stem))
        for index, path in enumerate(pending[:success + failure]):
            i = int(path.stem)
            assert i not in scores, f"Оценённая задача отправлена повторно: {i}"
            ok = index < success
            attempt_counts[i] = (attempt_counts.get(i, (0,))[0] + 1, ok)
            if ok:
                scores[i] = i % 2
            path.rename(root / "submitted" / path.name)

    step = 0

    async def advance(_):
        nonlocal step, live, ready, connected, worker
        step += 1
        assert step <= 12
        if step == 1:
            send_wave(65, 20)
            live = 0
        elif step == 2:
            assert h.mgr.get(bench.id).agent_limit == 0
            h.now += timedelta(minutes=31)
            await h.mgr.tick()
            assert h.store.request(bench.id)["state"] == "reserved"
            raise asyncio.CancelledError
        elif step == 3:
            live, ready = 1, False
        elif step == 4:
            assert h.mgr.get(bench.id).agent_limit == 0
            ready = True
        elif step == 5:
            send_wave(50, 15)
            live, connected = 0, False
        elif step == 6:
            assert "не подтверждена" in h.mgr.get(bench.id).counters["waiting"]
            connected = True
        elif step == 7:
            assert h.mgr.get(bench.id).agent_limit == 0
            live = 1
        elif step == 8:
            send_wave(200, 0)
            worker = False
        h.now += timedelta(seconds=5)

    monkeypatch.setattr(h.mgr, "_snapshot", snapshot)
    monkeypatch.setattr(h.mgr, "_read_submitter", submitter)
    monkeypatch.setattr(h.mgr, "agent_limit", limit)
    monkeypatch.setattr(h.mgr, "s3_objects", objects)
    monkeypatch.setattr(h.mgr, "sleep", advance)
    monkeypatch.setattr(h.runner, "run", command)
    monkeypatch.setattr(resource_wait, "route", gateway)
    monkeypatch.setattr(resource_wait, "kill_submitter", kill)
    with pytest.raises(asyncio.CancelledError):
        await h.mgr._execute(bench.id, spec)
    assert h.mgr.get(bench.id).status == "running"
    spec.version_id_file.write_text("41")
    stages = []
    async def stage(run_id, saved, name):
        nonlocal live
        stages.append(name)
        if name == "stop_llm":
            live = 0
        if name == "measure":
            (spec.run_dir / "measurement.json").write_text(json.dumps({
                "run_id": run_id, "sha": bench.sha, "results": [{"leaf": "birdsql/terminus", "planned": len(scores),
                "succeeded": sum(scores.values()), "score": 50, "infra_errors": 0, "timeouts": 0, "unattempted": 0}],
            }))
        return True
    async def configuration():
        return {"application_versions": {"41": {}}, "application_version_states": {"41": {"current": live, "planned": live}}}
    monkeypatch.setattr(h.mgr, "_configuration", configuration)
    monkeypatch.setattr(h.mgr, "_stage", stage)
    await h.mgr.resume()
    await h.mgr.tasks[bench.id]
    assert h.mgr.get(bench.id).status == "done", h.mgr.get(bench.id).error
    assert stages == ["stop_llm", "measure"] and h.store.request(bench.id)["state"] == "released"
    assert len(scores) == 200 and sum(scores.values()) == 100
    assert len(retries) == 35 and set(scores) == set(range(200))
    assert h.mgr.get(bench.id).version_id == 41 and len(calls) == 3


async def test_earlier_completed_and_zero_score_are_protected(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    h.store.create_bench(BenchRun("run", "running", h.now.isoformat(), preview_json='{"s3":"s3://b/run"}'))
    a, b = "bench/a/results/t0", "bench/a/results/t1"
    expected = {"s3://b/run/" + rel for rel in (a, b)}

    async def objects(_):
        return [S3Object(f"{a}/try1/COMPLETED", 0, ""), S3Object(f"{a}/try2/FAILED", 0, ""),
                S3Object(f"{b}/try1/FAILED", 0, ""), S3Object(f"{b}/try1/pipeline_report.json", 10, "")]

    async def report(_):
        return '{"reward":0}'

    monkeypatch.setattr(h.mgr, "s3_objects", objects)
    monkeypatch.setattr(h.mgr, "s3_text", report)
    assert await resource_wait.scored_results(h.mgr, "run", expected) == expected


async def test_manual_stop_during_wait_cannot_restore_plan(tmp_path, monkeypatch):
    from unittest.mock import Mock

    from fleet_console.runs.manager import BenchError

    h = Harness(tmp_path)
    spec = h.spec(wait_resource=True)
    spec.write()
    spec.version_id_file.write_text("41")
    h.submitter = "done"
    bench = BenchRun(spec.run_id, "queued", h.now.isoformat(), version_id=41, wait_resource=1,
                     preview_json='{"gpu_per_instance":1}', dir=str(spec.run_dir), stage="execute")
    assert h.store.enqueue(bench, 1, bench.id)
    assert h.store.admit(bench.id, h.settings.quotas)
    h.store.update_bench(bench.id, status="running")
    paused = asyncio.Event()
    parked = asyncio.Event()

    async def snapshot(*args, **kwargs):
        return {"version": Version(41, bench.id, "GLM", 0, 0), "sub": SubmitterRun(bench.id, 0, 1, 0, 0, True, None), "argo": None}

    async def sleep(_):
        paused.set()
        await parked.wait()

    async def configuration():
        return {"application_versions": {"41": {"application_name": "fleet-console run-x"}},
                "application_version_states": {"41": {"planned": 0, "current": 0}}}

    async def stage(*_):
        return True

    monkeypatch.setattr(h.mgr, "_configuration", configuration)
    monkeypatch.setattr(h.mgr, "_snapshot", snapshot)
    monkeypatch.setattr(h.mgr, "sleep", sleep)
    monkeypatch.setattr(h.mgr, "_stage", stage)
    monkeypatch.setattr(resource_wait, "expected_results", lambda *_: {"s3://b/task"})
    monkeypatch.setattr(h.mgr, "s3_base", lambda _: "s3://b")
    await h.mgr.resume()
    await asyncio.wait_for(paused.wait(), timeout=2)
    access = Mock()
    access.run.side_effect = h.mgr.get
    with pytest.raises(BenchError, match="ещё не подтвердил"):
        await h.mgr.restore_waiting_plan(bench.id, access=access)
    writes = sum("set_planned_state" in str(argv) for argv, _ in h.runner.calls)
    assert writes == 1
    await h.mgr.stop(bench.id, access=access)
    assert h.mgr.get(bench.id).status == "stopped"
    await h.mgr.resume()
    with pytest.raises(BenchError, match="ожидающий прогон"):
        await h.mgr.restore_waiting_plan(bench.id, access=access)
    assert sum("set_planned_state" in str(argv) for argv, _ in h.runner.calls) == writes


@pytest.mark.parametrize(("http", "body", "error"), [
    ("200", '{"choices":[{"message":{"content":"OK"}}]}', None),
    ("400", '{"error":{"message":"Invalid model name"}}', resource_wait.Wait),
    ("403", "denied", ValueError), ("503", "unavailable", resource_wait.Wait),
])
async def test_probe_uses_exact_model_and_agent_gateway(tmp_path, http, body, error):
    h = Harness(tmp_path)
    bench = BenchRun("r", "running", h.now.isoformat(), model="model-r", preview_json='{"gateway":"http://gateway/v1"}')
    h.runner.handlers.clear()
    h.runner.on("kubectl", stdout=body + "\n" + http)
    if error:
        with pytest.raises(error):
            await resource_wait.route(h.mgr, bench, inference=True)
    else:
        await resource_wait.route(h.mgr, bench, inference=True)
    argv, meta = h.runner.calls[-1]
    assert argv[-1] == "http://gateway/v1/chat/completions" and json.loads(meta["stdin"])["model"] == "model-r"


@pytest.mark.parametrize("accepted_before_disconnect", [False, True])
async def test_reconcile_295_manifests_with_ambiguous_creates(tmp_path, monkeypatch, accepted_before_disconnect):
    from fleet_console.runs.retry_manifests import manifest_uri

    h = Harness(tmp_path)
    spec = h.spec(wait_resource=True)
    base = "s3://bucket/run"
    run = BenchRun(spec.run_id, "running", h.now.isoformat(), preview_json=json.dumps({"s3": base}))
    h.store.create_bench(run)
    root = tmp_path / "pod" / run.id
    uris = [f"{base}/bench/agent/results/t{i}" for i in range(295)]
    for i, uri in enumerate(uris):
        folder = root / ("pending" if i < 208 else "submitted" if i < 242 else "submit_errors")
        folder.mkdir(exist_ok=True, parents=True)
        (folder / f"{i}.yaml").write_text(json.dumps({"metadata": {
            "annotations": {"fleet/results-s3": uri}, "labels": {"fleet/run-name": run.id}}}))
    (root / "agents_limit").write_text("0")
    expected = set(uris)
    state = {"submit_errors": 53}
    scope = f"internal/{h.settings.namespace}"
    now = int(h.now.timestamp())
    h.store.conn.execute("INSERT INTO argo_watch VALUES(?,?,?)", (scope + "/lifecycle", "8", now - 60))
    objects = [S3Object(f"bench/agent/results/t{i}/try1/COMPLETED", 0, "") for i in range(208, 242)]
    live = []
    revision = 10

    async def s3_objects(_):
        return objects

    async def command(argv, **kwargs):
        if argv[-1] == "errors":
            errors = [manifest_uri(root, path) for path in (root / "submit_errors").glob("*.yaml")]
            return Result(argv, 0, json.dumps(errors))
        if argv[-1] == "recover":
            data = json.loads(kwargs["stdin"])
            assert set(data["cleared_errors"]) == set(uris[242:]) - set(data["scored"])
            moved = recover(root, expected, set(data["scored"]), set(data["retried"]), set(data["cleared_errors"]))
            return Result(argv, 0, json.dumps({"retried": moved}))
        if argv == ["kubectl", "config", "current-context"]:
            return Result(argv, 0, "internal")
        assert "--raw" in argv and run.id in argv[-1]
        return Result(argv, 0, json.dumps({"metadata": {"resourceVersion": str(revision)}, "items": live}))

    monkeypatch.setattr(h.mgr, "s3_objects", s3_objects)
    monkeypatch.setattr(h.runner, "run", command)

    with pytest.raises(resource_wait.Wait, match="История Argo"):
        await resource_wait.reconcile(h.mgr, spec, state, expected)
    h.store.conn.execute("UPDATE argo_watch SET rv='10'")
    revision = 12  # the cursor need only cover the first list after the submitter stopped
    h.store.conn.execute("UPDATE argo_watch SET since=?", (now + 1,))
    with pytest.raises(resource_wait.Wait):
        await resource_wait.reconcile(h.mgr, spec, state, expected)
    h.store.conn.execute("UPDATE argo_watch SET since=?", (now - 60,))
    if accepted_before_disconnect:
        live.append({"status": {"phase": "Running"}, "metadata": {"annotations": {"fleet/results-s3": uris[-1]}}})
        with pytest.raises(resource_wait.Wait, match="workflow"):
            await resource_wait.reconcile(h.mgr, spec, state, expected)
        live.clear()
        h.store.conn.execute("INSERT INTO argo_history(scope,uid,name,run,phase,finished,message,node_error,results_uri) "
                             "VALUES(?,?,?,?,?,?,?,?,?)", (scope, "uid", "wf", run.id, "Succeeded", now, "", "", uris[-1]))
        with pytest.raises(resource_wait.Wait, match="принятую отправку"):
            await resource_wait.reconcile(h.mgr, spec, state, expected)
        objects.append(S3Object("bench/agent/results/t294/try1/pipeline.log", 1, ""))
        with pytest.raises(resource_wait.Wait, match="В S3 есть попытка"):
            await resource_wait.reconcile(h.mgr, spec, state, expected)
        assert len(list((root / "submit_errors").iterdir())) == 53
        objects.append(S3Object("bench/agent/results/t294/try1/COMPLETED", 0, ""))
    assert await resource_wait.reconcile(h.mgr, spec, state, expected) == 261 - int(accepted_before_disconnect)
    assert len(list((root / "pending").iterdir())) == 261 - int(accepted_before_disconnect)
    assert not list((root / "submit_errors").iterdir())
    assert len(list((root / "submitted").iterdir())) == 34 + int(accepted_before_disconnect)
    assert set(state["retried"]) == set(uris[242:295 - int(accepted_before_disconnect)])
    assert "submit_fence" not in state


@pytest.mark.parametrize(("recoverable", "next_code"), [(True, 0), (True, 1), (False, 1)])
async def test_check_retries_only_mlsc_json_read_once(tmp_path, recoverable, next_code):
    h = Harness(tmp_path)
    spec = h.spec(wait_resource=True)
    spec.write()
    h.store.create_bench(BenchRun(spec.run_id, "running", h.now.isoformat(), stage="check", version_id=41))
    message = "in get_version_state\njson.decoder.JSONDecodeError: Expecting value" if recoverable else "bad recipe"
    h.runner.handlers.clear()
    codes = iter([1, next_code])
    h.runner.on("uv", "run", result=lambda argv: Result(argv, next(codes), message))
    assert not await h.mgr._stage(spec.run_id, spec, "check")
    assert await h.mgr._after(spec.run_id, spec, "check", False) == (next_code == 0)
    assert [s.stage for s in h.mgr.stages(spec.run_id)] == ["check"] * (2 if recoverable else 1)
    assert h.mgr.get(spec.run_id).status == ("running" if next_code == 0 else "attention")


async def test_new_submit_errors_pause_drain_relaunch_and_finish(tmp_path, monkeypatch):
    from types import SimpleNamespace

    h = Harness(tmp_path)
    spec = h.spec(wait_resource=True)
    expected = {"task"}
    h.store.create_bench(BenchRun(spec.run_id, "running", h.now.isoformat(), version_id=41))
    worker, limit, errors, active, finished = True, 0, 0, 0, False
    launches, pauses = [], []

    async def sub(_):
        return SubmitterRun(spec.run_id, limit, int(not finished and not errors), int(finished), 0, worker, None, errors)

    async def snapshot(*args, **kwargs):
        return {"version": Version(41, spec.run_id, "model", 1, 1), "sub": await sub(None),
                "argo": SimpleNamespace(active=active, running=active, pending=0, succeeded=0, failed=0)}

    async def write_limit(_, value):
        nonlocal limit
        limit = value
        if not value:
            pauses.append(True)

    async def kill(*args):
        nonlocal worker
        assert limit == active == 0
        worker = False

    async def reconcile(manager, saved_spec, state, expected_rows):
        nonlocal errors
        assert expected_rows == expected and limit == active == 0 and not worker
        assert state["submit_errors"] == errors
        errors = 0
        return int(not finished)

    async def command(argv, **kwargs):
        nonlocal worker
        if argv[0] == "uv":
            assert not worker and not limit and not errors
            worker = True
            launches.append(True)
        return Result(argv, 0)

    async def advance(_):
        nonlocal active, errors, worker, finished
        if not errors and not launches:
            assert limit == spec.agents_per_replica
            errors = active = 1
        elif active:
            assert not limit and worker and not launches
            active = 0
        else:
            assert limit == spec.agents_per_replica and worker and launches
            finished, worker = True, False

    async def gateway(*args, **kwargs):
        pass

    pause_lines = iter(["kubectl create", "[12:28:18] Лимит: 0, активных: 0. Жду 10s..."])

    async def tail(*args, **kwargs):
        assert limit == 0
        return next(pause_lines)

    monkeypatch.setattr(resource_wait.submitter, "log_tail", tail)
    monkeypatch.setattr(h.mgr, "_snapshot", snapshot)
    monkeypatch.setattr(h.mgr, "_read_submitter", sub)
    monkeypatch.setattr(h.mgr, "agent_limit", write_limit)
    monkeypatch.setattr(h.mgr, "s3_base", lambda _: "s3://bucket/run")
    monkeypatch.setattr(h.mgr, "sleep", advance)
    monkeypatch.setattr(h.runner, "run", command)
    monkeypatch.setattr(resource_wait, "expected_results", lambda *_: expected)
    monkeypatch.setattr(resource_wait, "route", gateway)
    monkeypatch.setattr(resource_wait, "kill_submitter", kill)
    monkeypatch.setattr(resource_wait, "reconcile", reconcile)
    await asyncio.wait_for(resource_wait.execute(h.mgr, spec), timeout=3)
    assert finished and len(launches) == 1 and pauses and limit == 0
