"""Жизненный цикл отдельного процесса fleet, владеющего прокси одного прогона."""

import asyncio
import json
from pathlib import Path

import yaml

from fleet_console.compose.spec import BenchSpec
from fleet_console.connect.openrouter import origin
from fleet_console.fleetref.profile import CONFIGS_REL
from fleet_console.fleetref.sync import fleet_argv
from fleet_console.runner import Runner, StageFiles, attach

OWNER_STEPS = ["openrouter.create_secret", "openrouter.start_proxy", "openrouter.check_model",
               "console.wait", "openrouter.stop"]


def owner_argv(spec: BenchSpec, steps: list[str]) -> list[str]:
    # Токен получает только конфиг владельца, собранный без правок и overrides эксперимента.
    return fleet_argv(spec.worktree, str(spec.run_dir / "proxy" / "owner.yaml"),
                      "-o", f"experiment.run_id={spec.run_id}", "-o", f"main.run=[{','.join(steps)}]")


def write_owner(spec: BenchSpec) -> Path:
    directory = spec.run_dir / "proxy"
    directory.mkdir(exist_ok=True)
    adapter = Path(__file__).with_name("proxy_lifetime.py")
    (directory / "fleet_console_proxy.py").write_bytes(adapter.read_bytes())
    common = yaml.safe_load((spec.worktree / CONFIGS_REL / "openrouter/common.yaml").read_text())
    # Только используемые шаги. Исключаем зависимости от конфигов MLSC, Harbor, S3 и сабмиттера.
    for key in ("create_agent_limit", "monitor"):
        common.pop(key, None)
    common.pop("token")
    common["create_secret"].pop("token")
    common["create_secret"]["_target_"] = "fleet_console_proxy.create_secret"
    common.update(resource_id=spec.proxy_id, state_file=str(spec.run_dir / "proxy.json"),
                  upstream_url=spec.upstream, rewrite_v1=False)
    config = {"experiment": {"run_id": spec.run_id, "model_name": spec.model_name},
              "openrouter": common, "main": {"run": []},
              "console": {"wait": {"_target_": "fleet_console_proxy.WaitForRelease", "directory": str(spec.run_dir)}}}
    (directory / "owner.yaml").write_text(yaml.safe_dump(config, sort_keys=False))
    return directory


def owner(spec: BenchSpec) -> StageFiles:
    return StageFiles.for_stage(spec.logs_dir, "proxy_owner")


async def resources(runner: Runner, spec: BenchSpec) -> str:
    proxy = f"or-px-{spec.proxy_id}"
    result = await runner.run(["kubectl", "get", f"deployment/{proxy}", f"service/{proxy}",
                               f"secret/or-tok-{spec.proxy_id}", "-n", "vllm-proxy",
                               "--ignore-not-found", "-o", "name"], timeout=20)
    if not result.ok:
        raise RuntimeError("Не удалось проверить ресурсы прокси OpenRouter")
    return result.stdout.strip()


async def start(runner: Runner, spec: BenchSpec, token: str) -> None:
    files = owner(spec)
    ready = spec.run_dir / "proxy.ready"
    if not files.alive():
        if spec.upstream != origin():
            raise ValueError("Шлюз OpenRouter изменился. Создайте новый прогон")
        if not token:
            raise ValueError("Владелец прогона ещё не задал ключ OpenRouter в настройках")
        if await resources(runner, spec) or (spec.run_dir / "proxy.json").exists():
            raise RuntimeError("Остались ресурсы предыдущей попытки. Завершите очистку прогона")
        ready.unlink(missing_ok=True)
        (spec.run_dir / "proxy.release").unlink(missing_ok=True)
        directory = write_owner(spec)
        await runner.detach(owner_argv(spec, OWNER_STEPS), cwd=spec.worktree, files=files,
                            env={"OPENROUTER_TOKEN": token, "PYTHONPATH": str(directory)})
    async with asyncio.timeout(300):
        while files.alive():
            if ready.is_file():
                return
            await asyncio.sleep(1)
    raise RuntimeError("Процесс прокси завершился до готовности. Проверьте proxy_owner.log")


async def stop(runner: Runner, spec: BenchSpec) -> None:
    files = owner(spec)
    (spec.run_dir / "proxy.release").touch()
    if files.alive():
        try:
            await asyncio.wait_for(attach(files), timeout=30)
        except TimeoutError as exc:
            raise RuntimeError("Процесс fleet ещё завершает работу прокси") from exc
    state = spec.run_dir / "proxy.json"
    if state.exists():
        expected = {"namespace": "vllm-proxy", "proxy_name": f"or-px-{spec.proxy_id}",
                    "secret_name": f"or-tok-{spec.proxy_id}"}
        if json.loads(state.read_text()) != expected:
            raise RuntimeError("Имена ресурсов в proxy.json расходятся с ID прогона")
        result = await runner.run(owner_argv(spec, ["openrouter.stop"]), cwd=spec.worktree,
                                  env={"PYTHONPATH": str(spec.run_dir / "proxy")}, timeout=60)
        if not result.ok:
            raise RuntimeError("fleet не подтвердил удаление прокси OpenRouter")
    if await resources(runner, spec):
        raise RuntimeError("Очистка OpenRouter ещё не подтверждена кластером")
