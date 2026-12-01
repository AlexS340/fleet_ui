"""Каталог, конфиги и жизненный цикл OpenRouter без сети и кластера."""

from dataclasses import replace
import json
from unittest.mock import AsyncMock, Mock

import pytest
import yaml

from fleet_console.compose import Preview
from fleet_console.compose.reuse import preset_from_run
from fleet_console.connect import openrouter as gateway
from fleet_console.fleetref.profile import CONFIGS_REL
from fleet_console.runner import FakeRunner, Result, SubprocessRunner
from fleet_console.runs import openrouter as proxy
from test_benches import Harness, RESOLVED_YAML, _steps


async def test_catalog_uses_stdin_and_reports_upstream_errors(monkeypatch):
    runner = FakeRunner()
    runner.on("curl", stdout='{"data":[{"id":"a/x"},"a/x",{"id":"b/y:free"}]}\n200')
    assert await gateway.models(runner, gateway.DEFAULT_ORIGIN, "private-key", "socks5h://localhost:1080") == ["a/x", "b/y:free"]
    argv, meta = runner.calls[0]
    assert "private-key" not in repr(argv) and meta["stdin"] == "Authorization: Bearer private-key\n"
    assert "--proxy" in argv and "--location" not in argv
    error = FakeRunner()
    error.on("curl", stdout="private-key\n403")
    with pytest.raises(ValueError, match="HTTP 403") as exc:
        await gateway.models(error, gateway.DEFAULT_ORIGIN, "private-key", "")
    assert "private-key" not in str(exc.value)
    monkeypatch.setenv("OPENROUTER_TOKEN", "private-key")
    assert "OPENROUTER_TOKEN" not in SubprocessRunner().environment()
    monkeypatch.setenv("OPENROUTER_URL", "https://example.com/v1")
    with pytest.raises(ValueError, match="без пути"):
        gateway.origin()


@pytest.fixture
def router(tmp_path):
    h = Harness(tmp_path)
    spec = h.spec(inference="openrouter", recipe="openrouter", upstream=gateway.DEFAULT_ORIGIN,
                  model_name="openai/model:free", agents_per_replica=1)
    spec.write()
    common = spec.worktree / CONFIGS_REL / "openrouter/common.yaml"
    common.parent.mkdir()
    common.write_text("token: ${oc.env:OPENROUTER_TOKEN}\ncreate_secret: {token: placeholder}\n")
    return h, spec


def test_run_and_owner_config_isolation(router):
    _, spec = router
    saved = preset_from_run(spec, spec.run_dir, name="router", sha=spec.sha)
    assert saved.inference == "openrouter" and saved.model_name == spec.model_name
    assert spec.effective_model == spec.model_name and "/" not in spec.result_model
    assert replace(spec, model_name="other/model:free").result_model != spec.result_model
    other = replace(spec, run_id="other")
    assert other.proxy_id != spec.proxy_id and other.result_model == spec.result_model
    edited = replace(spec, extra=("openrouter.upstream_url=https://untrusted.invalid",))
    owner = yaml.safe_load((proxy.write_owner(edited) / "owner.yaml").read_text())
    assert owner["openrouter"]["upstream_url"] == gateway.DEFAULT_ORIGIN
    assert "untrusted" not in str(proxy.owner_argv(edited, proxy.OWNER_STEPS))
    assert "token" not in owner["openrouter"] and "token" not in owner["openrouter"]["create_secret"]
    assert "mlsc." not in " ".join(spec.service_overrides())
    assert spec.from_json(spec.to_json()) == spec


async def test_cleanup_retries_after_partial_failure_and_checks_state(router):
    h, spec = router
    state = spec.run_dir / "proxy.json"
    h.runner.on("kubectl", "get", stdout="")
    state.write_text(json.dumps({"namespace": "vllm-proxy", "proxy_name": "other", "secret_name": "other"}))
    with pytest.raises(RuntimeError, match="Имена ресурсов"):
        await proxy.stop(h.runner, spec)
    assert state.exists()
    state.write_text(json.dumps({"namespace": "vllm-proxy", "proxy_name": f"or-px-{spec.proxy_id}",
                                 "secret_name": f"or-tok-{spec.proxy_id}"}))
    runner = FakeRunner()
    runner.on("uv", returncode=1)
    with pytest.raises(RuntimeError, match="удаление"):
        await proxy.stop(runner, spec)
    assert state.exists()
    def cleanup(argv):
        state.unlink()
        return Result(argv, 0)
    runner = FakeRunner()
    runner.on("uv", result=cleanup)
    runner.on("kubectl", "get")
    await proxy.stop(runner, spec)
    await proxy.stop(runner, spec)
    assert sum(argv[0] == "uv" for argv, _ in runner.calls) == 1


async def test_openrouter_start_to_measure_across_two_waves(router, monkeypatch):
    h, spec = router
    monkeypatch.delenv("OPENROUTER_URL", raising=False)
    from fleet_console.auth import Access, Identity
    h.store.register_user("alice")
    h.store.reserve_draft(spec.run_id, "alice", spec.sha)
    h.mgr.openrouter_keys.save("@local", "other-key")
    h.mgr.openrouter_keys.save("alice", "private-key")
    access = Access(h.store, Identity("alice"))
    h.mgr.openrouter_models = AsyncMock(return_value=[spec.model_name])
    h.settings.bench.requeue_rounds = 0
    original = next(handler for prefix, handler in h.runner.handlers if prefix == ("uv", "run"))
    launched = False
    def fleet(argv):
        if "--print-config" in argv:
            data = yaml.safe_load(RESOLVED_YAML)
            data.pop("mlsc")
            data["experiment"].update(run_id=spec.run_id, inference="openrouter", model_name=spec.model_name, agents_per_replica=1)
            data["openrouter"] = {"upstream_url": spec.upstream, "start_proxy": {"upstream_url": spec.upstream},
                                  "state_file": str(spec.run_dir / "proxy.json")}
            data["harbor_job"]["agents"][0]["model_name"] = "openai/" + spec.model_name
            data["system"]["measure_run"] = {"read_only": True}
            data["system"]["polar"] = {"topology": {"gateway": {"nodes": [
                {"inference": {"base_url": f"http://or-px-{spec.proxy_id}.vllm-proxy:8000"}}]}}}
            return Result(argv, 0, yaml.safe_dump(data))
        if _steps(argv)[0] == "openrouter.create_agent_limit":
            return Result(argv, 0)
        return original(argv)
    h.runner.handlers.insert(0, (("uv", "run"), fleet))
    async def start(*args):
        nonlocal launched
        assert not launched and args[-1] == "private-key"
        launched = True
    async def stop(*args):
        nonlocal launched
        assert h.submitter == "done" and h.argo_active == 0
        launched = False
    monkeypatch.setattr(proxy, "start", start)
    monkeypatch.setattr(proxy, "stop", stop)
    monkeypatch.setattr(proxy, "owner", lambda spec: Mock(alive=lambda: launched, log=spec.logs_dir / "proxy_owner.log"))
    wave = 0
    async def advance(_):
        nonlocal wave
        assert launched
        wave += 1
        h.argo_active = int(wave == 2)
        if wave == 3:
            h.submitter = "done"
        h.observer.runs.at = None
    h.argo_active = 1
    h.mgr.sleep = advance
    run = await h.mgr.start(spec, ref="master", preview=Preview(), access=access)
    h.mgr.openrouter_models.assert_awaited_once_with("alice")
    await h.mgr.tasks[run.id]
    run = h.mgr.get(run.id)
    assert run.status == "done", run.error
    assert run.agent_limit == 1 and run.version_id is None and not run.own_model
    assert wave == 3 and not launched and h.store.request(run.id)["gpu"] == 0
    assert [s.stage for s in h.mgr.stages(run.id)] == [
        "preflight", "materialize", "proxy_start", "upload", "launch", "execute", "proxy_stop", "measure"]
    assert all("private-key" not in str(meta) for argv, meta in h.runner.calls)

    from fleet_console.observe.s3 import S3Object
    from test_benches import NS

    failed = "b/a/results/t1"
    monkeypatch.setattr(h.mgr, "s3_objects", AsyncMock(return_value=[S3Object(failed + "/try1/FAILED", 0, "")]))
    h.runner.on("kubectl", "get", f"deployment/or-px-{spec.proxy_id}")
    h.runner.on("kubectl", "exec", "-i", "-n", NS)
    await h.mgr.retry_failed(run.id, {failed: 1})
    await h.mgr.tasks[run.id]
    retried = h.mgr.get(run.id)
    assert retried.status == "done", retried.error
    assert [s.stage for s in h.mgr.stages(run.id)][-7:] == [
        "prepare_retry", "proxy_start", "retry_limit", "launch", "execute", "proxy_stop", "measure"]


async def test_ready_owner_survives_manager_restart_until_release(router, monkeypatch):
    """Реальный отделённый процесс, который работает только с файлами tmp_path."""
    import asyncio
    import sys

    h, spec = router
    h.runner.on("kubectl", "get")
    local = SubprocessRunner()
    launches = []
    async def detach(argv, *, cwd, files, env):
        launches.append(argv)
        assert env["OPENROUTER_TOKEN"] == "test-only" and "test-only" not in str(argv)
        return await local.detach([sys.executable, "-c",
                                   "from fleet_console.runs.proxy_lifetime import WaitForRelease;"
                                   "import sys; WaitForRelease(directory=sys.argv[1]).run()", str(spec.run_dir)],
                                  files=files)
    monkeypatch.setattr(h.runner, "detach", detach)
    try:
        await asyncio.wait_for(proxy.start(h.runner, spec, "test-only"), timeout=8)
        restored = spec.from_json(spec.spec_file.read_text())
        await proxy.start(h.runner, restored, "test-only")
        assert len(launches) == 1 and proxy.owner(restored).alive()
        await proxy.stop(h.runner, restored)
        assert not proxy.owner(restored).alive()
    finally:
        (spec.run_dir / "proxy.release").touch()


@pytest.mark.parametrize(("body", "expected"), [
    ({"limit_remaining": 3.75}, "Остаток по ключу: 3,75 USD"),
    ({"limit_remaining": 0}, "Остаток по ключу: 0,00 USD"),
    ({"limit_remaining": 0.003}, "Остаток по ключу: < 0,01 USD"),
    ({"limit": None, "limit_remaining": None}, "Лимит ключа не задан"),
])
async def test_key_balance(body, expected):
    runner = FakeRunner()
    runner.on("curl", stdout=json.dumps({"data": body}) + "\n200")
    assert await gateway.balance(runner, "https://openrouter.ai", "alice-key", "") == expected
    argv, meta = runner.calls[0]
    assert argv[-1] == "https://openrouter.ai/api/v1/key"
    assert "alice-key" not in repr(argv) and meta["stdin"] == "Authorization: Bearer alice-key\n"


async def test_litellm_budget_uses_same_gateway_without_key_in_url():
    runner = FakeRunner()
    def response(argv):
        body = '{"info":{"max_budget":20,"spend":7.5,"token":"sensitive"}}\n200' if argv[-1].endswith("/key/info") else "missing\n404"
        return Result(argv, 0, body)
    runner.on("curl", result=response)
    assert await gateway.balance(runner, gateway.DEFAULT_ORIGIN, "bob-key", "") == "Остаток по ключу: 12,50 USD"
    assert all(argv[-1].startswith(gateway.DEFAULT_ORIGIN + "/") and "bob-key" not in repr(argv)
               for argv, _ in runner.calls)


def test_user_keys_are_isolated_private_and_persistent(tmp_path):
    from fleet_console.store.openrouter_keys import OpenRouterKeys

    keys = OpenRouterKeys(tmp_path)
    keys.save("alice", "alice-key")
    keys.save("bob", "bob-key")
    keys.save("alice", "replacement")
    restored = OpenRouterKeys(tmp_path)
    assert restored.get("alice") == "replacement" and restored.get("bob") == "bob-key"
    assert keys.directory.stat().st_mode & 0o777 == 0o700
    assert all(path.stat().st_mode & 0o777 == 0o600 for path in keys.directory.iterdir())
    restored.remove("alice")
    assert keys.get("alice") == "" and keys.get("bob") == "bob-key"


async def test_key_info_falls_back_on_missing_route_only():
    runner = FakeRunner()
    def response(argv):
        body = "missing\n404" if argv[-1].endswith("/key/info") else '{"data":{"limit_remaining":1.25}}\n200'
        return Result(argv, 0, body)
    runner.on("curl", result=response)
    assert await gateway.balance(runner, gateway.DEFAULT_ORIGIN, "test-key", "") == "Остаток по ключу: 1,25 USD"
    assert len(runner.calls) == 2
    denied = FakeRunner()
    denied.on("curl", stdout="private data\n401")
    with pytest.raises(ValueError, match="HTTP 401"):
        await gateway.balance(denied, gateway.DEFAULT_ORIGIN, "test-key", "")
    assert len(denied.calls) == 1
