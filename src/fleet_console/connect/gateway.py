"""Шлюз моделей: port-forward к litellm или nginx, список моделей, сниппеты.

Проверено 2026-10-21: litellm (`litellm-argo/service/litellm-fleet`) отвечает на `GET /v1/models` без
ключа и отдаёт лимиты контекста; nginx (`vllm-proxy/service/nginx-vllm-proxy-test`) на `/v1/models`
даёт 404 — он маршрутизирует только по имени модели в запросе, его модели берём из ConfigMap upstream.

Проверка проброса к litellm — `GET /health/readiness`, как у kubelet (2026-10-22: отвечает без ключа, 503 у неготового
пода). `port-forward service/…` держится за один под, выбранный при старте; неготовый под валит проверку, супервизор
перезапускает проброс, и kubectl выбирает готовый под.
"""

from __future__ import annotations

import json
import socket
from dataclasses import dataclass

import httpx

from fleet_console.runner import CommandError, Runner

GATEWAY_KEYS = ("litellm", "nginx")


@dataclass(frozen=True)
class Gateway:
    key: str  # litellm | nginx
    namespace: str
    service: str
    remote_port: int
    local_port: int

    @property
    def name(self) -> str:
        """Имя проброса в супервизоре."""
        return f"gateway-{self.key}"

    @property
    def title(self) -> str:
        return f"шлюз {self.key}"

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.local_port}/v1"

    @property
    def health_url(self) -> str:
        """Что дёргает проверка здоровья: готовность пода у litellm, у nginx — /v1/models (404 тоже ответ)."""
        if self.key == "litellm":
            return f"http://127.0.0.1:{self.local_port}/health/readiness"
        return f"{self.base_url}/models"

    @property
    def argv(self) -> list[str]:
        return [
            "kubectl", "-n", self.namespace, "port-forward", f"service/{self.service}", f"{self.local_port}:{self.remote_port}",
        ]


@dataclass(frozen=True)
class Model:
    id: str
    max_input_tokens: int | None = None


def parse_target(text: str) -> tuple[str, str, int]:
    """«namespace/service:port» → (namespace, service, port); порт по умолчанию 80."""
    namespace, _, rest = text.strip().partition("/")
    service, _, port = rest.partition(":")
    if not namespace or not service:
        raise ValueError(f"шлюз задаётся как namespace/service[:port], получено {text!r}")
    return namespace, service, int(port or 80)


def cluster_base_url(target: str) -> str:
    namespace, service, port = parse_target(target)
    return f"http://{service}.{namespace}:{port}/v1"


def free_port(preferred: int) -> int:
    """Предпочтительный локальный порт, если свободен, иначе любой свободный."""
    for port in (preferred, 0):
        with socket.socket() as sock:
            try:
                sock.bind(("127.0.0.1", port))
                return sock.getsockname()[1]
            except OSError:
                continue
    raise OSError("не нашёл свободный локальный порт")


async def list_models(http: httpx.AsyncClient, base_url: str) -> list[Model]:
    response = await http.get(f"{base_url}/models", timeout=10)
    response.raise_for_status()
    return parse_models(response.json())


def parse_models(payload: object) -> list[Model]:
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, list) or any(
        not isinstance(item, dict) or not isinstance(item.get("id"), str) or not item["id"] for item in data
    ):
        raise ValueError("ожидался список data с идентификаторами моделей")
    return [Model(item["id"], item.get("max_input_tokens")) for item in data]


async def cluster_models(runner: Runner, namespace: str, pod: str, base_url: str) -> list[Model]:
    """Читаем тот же список из сети кластера, без локального port-forward."""
    base = base_url.rstrip("/")
    url = base + ("/models" if base.endswith("/v1") else "/v1/models")
    response = await runner.run(
        ["kubectl", "exec", "-n", namespace, pod, "--", "curl", "-fsS", "--globoff",
         "--proto", "=http,https", "--max-time", "15", "--", url], timeout=25)
    if not response.ok:
        raise CommandError(response)
    return parse_models(json.loads(response.stdout))


async def probe(http: httpx.AsyncClient, url: str) -> bool:
    """Проброс жив, если шлюз ответил по HTTP без 5xx: nginx на /v1/models даёт 404, это тоже ответ; 503 от readiness — нет."""
    try:
        response = await http.get(url, timeout=5)
    except httpx.HTTPError:
        return False
    return response.status_code < 500


def snippets(base_url: str, model: str) -> dict[str, str]:
    """Готовые запросы к проброшенному шлюзу: curl и OpenAI SDK."""
    body = json.dumps({"model": model, "messages": [{"role": "user", "content": "Привет"}]}, ensure_ascii=False)
    curl = f"curl {base_url}/chat/completions -H 'Content-Type: application/json' -d '{body}'"
    python = (
        "from openai import OpenAI\n\n"
        f'client = OpenAI(base_url="{base_url}", api_key="-")\n'
        "reply = client.chat.completions.create(\n"
        f'    model="{model}",\n'
        '    messages=[{"role": "user", "content": "Привет"}],\n'
        ")\n"
        "print(reply.choices[0].message.content)\n"
    )
    return {"curl": curl, "python": python}
