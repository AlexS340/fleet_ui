"""Доступность реплик по каталогу LiteLLM и метрикам vLLM из его FRP-тоннелей."""

import asyncio
import json
import re
from collections import Counter

from fleet_console.connect.gateway import cluster_base_url, cluster_models, parse_target
from fleet_console.runner import CommandError, Runner
from fleet_console.settings import Settings

MODEL_LABEL = re.compile(r'(?:^|,)model_name=("(?:[^"\\]|\\.)*")')


async def live_replicas(runner: Runner, settings: Settings) -> tuple[dict[str, int], int]:
    target = settings.cluster.litellm_gateway
    namespace, _, _ = parse_target(target)
    models = await cluster_models(runner, settings.namespace, settings.cluster.submitter_pod, cluster_base_url(target))
    registered = {m.id for m in models}
    semaphore = asyncio.Semaphore(4)

    async def read(controller: int, port: int, path: str) -> str:
        url = f"/api/v1/namespaces/{namespace}/pods/tunnel-controller-{controller}:{port}/proxy/{path}"
        async with semaphore:
            result = await runner.run(["kubectl", "get", "--raw", url], timeout=6)
        if not result.ok:
            raise CommandError(result)
        return result.stdout

    async def list_ports(controller: int) -> set[int]:
        proxies = json.loads(await read(controller, 7500, "api/proxy/tcp"))["proxies"]
        if not isinstance(proxies, list):
            raise TypeError("Некорректный список тоннелей")
        return {p["conf"]["remotePort"] for p in proxies if p.get("status") == "online"
                and isinstance(p.get("conf"), dict) and type(p["conf"].get("remotePort")) is int
                and 0 < p["conf"]["remotePort"] <= 65535}

    async def names(controller: int, port: int) -> set[str]:
        labels = set()
        for line in (await read(controller, port, "metrics")).splitlines():
            if line.startswith("vllm:num_requests_running{"):
                match = MODEL_LABEL.search(line.partition("{")[2])
                if match:
                    labels.add(json.loads(match[1]))
        if not labels:
            raise ValueError("Нет метрики vLLM с именем модели")
        return labels & registered

    ports = await asyncio.gather(*(list_ports(i) for i in range(3)), return_exceptions=True)
    endpoints = [(i, p) for i, group in enumerate(ports) if isinstance(group, set) for p in group]
    results = await asyncio.gather(*(names(i, p) for i, p in endpoints), return_exceptions=True)
    counts = Counter(name for group in results if isinstance(group, set) for name in group)
    missed = sum(isinstance(entry, Exception) for entry in [*ports, *results])
    return dict(sorted(counts.items())), missed
