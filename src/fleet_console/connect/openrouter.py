"""Каталог настроенного шлюза OpenRouter. Bearer передаётся curl только через stdin."""

import json
import os
import re
from urllib.parse import urlsplit

from fleet_console.runner import Runner

DEFAULT_ORIGIN = "https://openrouter-proxy.sberai-rnd.ru"


def origin() -> str:
    value = os.environ.get("OPENROUTER_URL", DEFAULT_ORIGIN).rstrip("/")
    url = urlsplit(value)
    if (url.scheme != "https" or not url.hostname or url.username or url.password or url.path
            or url.query or url.fragment or not re.fullmatch(r"https://[A-Za-z0-9.-]+(:[0-9]+)?", value)):
        raise ValueError("OPENROUTER_URL должен быть HTTPS-адресом шлюза без пути")
    return value


async def models(runner: Runner, upstream: str, token: str, proxy: str) -> list[str]:
    if not token or any(ord(c) < 33 or ord(c) > 126 for c in token):
        raise ValueError("Проверьте OPENROUTER_TOKEN в окружении сервиса или secrets.env")
    cmd = ["curl", "--disable", "--silent", "--show-error", "--max-time", "12",
           "--header", "@-", "--write-out", "\\n%{http_code}"]
    if proxy:
        cmd.extend(["--proxy", proxy])
    response = await runner.run([*cmd, upstream + "/v1/models"], stdin=f"Authorization: Bearer {token}\n", timeout=15)
    if not response.ok:
        raise ValueError("Шлюз OpenRouter недоступен. Проверьте соединение и настройки бастиона")
    body, _, code = response.stdout.rpartition("\n")
    if code != "200":
        raise ValueError(f"OpenRouter /v1/models вернул HTTP {code[:3]}")
    try:
        data = json.loads(body)["data"]
        if not isinstance(data, list):
            raise TypeError
        ids = (item.get("id") if isinstance(item, dict) else item for item in data)
        return sorted({model for model in ids if isinstance(model, str) and model and model.isprintable() and "${" not in model})
    except (ValueError, KeyError, TypeError) as exc:
        raise ValueError("Некорректный ответ каталога OpenRouter") from exc


def permissions() -> list[tuple[str, str, str]]:
    checks = [(verb, resource) for resource in ("deployments.apps", "services", "secrets")
              for verb in ("get", "create", "delete")]
    return [(verb, resource, "vllm-proxy") for verb, resource in
            [*checks, ("get", "services/proxy"), ("list", "pods"), ("create", "pods/exec")]]
