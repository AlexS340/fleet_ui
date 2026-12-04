"""Каталог настроенного шлюза OpenRouter. Bearer передаётся curl только через stdin."""

import json
import math
import os
import re
from urllib.parse import urlsplit

from fleet_console.compose.reasoning import router_efforts
from fleet_console.runner import Runner

DEFAULT_ORIGIN = "https://openrouter-proxy.sberai-rnd.ru"


def origin() -> str:
    value = os.environ.get("OPENROUTER_URL", DEFAULT_ORIGIN).rstrip("/")
    url = urlsplit(value)
    if (url.scheme != "https" or not url.hostname or url.username or url.password or url.path
            or url.query or url.fragment or not re.fullmatch(r"https://[A-Za-z0-9.-]+(:[0-9]+)?", value)):
        raise ValueError("OPENROUTER_URL должен быть HTTPS-адресом шлюза без пути")
    return value


class GatewayError(ValueError):
    def __init__(self, path: str, status: str):
        self.status = status
        super().__init__(f"OpenRouter {path} вернул HTTP {status}")


async def _get(runner: Runner, upstream: str, token: str, proxy: str, path: str) -> dict:
    if not token or any(ord(c) < 33 or ord(c) > 126 for c in token):
        raise ValueError("Задайте личный ключ OpenRouter в настройках")
    cmd = ["curl", "--disable", "--silent", "--show-error", "--max-time", "12",
           "--header", "@-", "--write-out", "\\n%{http_code}"]
    if proxy:
        cmd.extend(["--proxy", proxy])
    response = await runner.run([*cmd, upstream + path], stdin=f"Authorization: Bearer {token}\n", timeout=15)
    if not response.ok:
        raise ValueError("Шлюз OpenRouter недоступен. Проверьте соединение и настройки бастиона")
    body, _, code = response.stdout.rpartition("\n")
    if code != "200":
        raise GatewayError(path, code if re.fullmatch(r"[0-9]{3}", code) else "—")
    try:
        payload = json.loads(body)
    except ValueError:
        raise ValueError("Шлюз OpenRouter вернул некорректный JSON") from None
    if not isinstance(payload, dict):
        raise ValueError("Некорректный ответ шлюза OpenRouter")  # noqa: TRY004 — ошибка данных шлюза
    return payload


async def catalog(runner: Runner, upstream: str, token: str, proxy: str) -> dict[str, tuple[str, ...]]:
    payload = await _get(runner, upstream, token, proxy, "/v1/models")
    if not isinstance(payload.get("data"), list):
        raise ValueError("Некорректный ответ каталога OpenRouter")  # noqa: TRY004 — ошибка данных шлюза
    result = {}
    has_wildcards = False
    for item in payload["data"]:
        model = item.get("id") if isinstance(item, dict) else item
        if not isinstance(model, str) or not model or not model.isprintable() or "${" in model:
            continue
        if "*" in model:
            has_wildcards = True
            continue
        if isinstance(item, dict):
            result[model] = router_efforts(item)
        else:
            result.setdefault(model, ())
    if has_wildcards and not result:
        raise ValueError("Шлюз вернул шаблоны маршрутов. В каталоге нет ID конкретных моделей")
    return dict(sorted(result.items()))


async def models(runner: Runner, upstream: str, token: str, proxy: str) -> list[str]:
    return list(await catalog(runner, upstream, token, proxy))


def _amount(value: object) -> float:
    if type(value) not in (int, float) or not math.isfinite(value):
        raise ValueError("Шлюз не сообщил остаток по ключу")
    return value


async def balance(runner: Runner, upstream: str, token: str, proxy: str) -> str:
    # Корпоративный шлюз использует виртуальные ключи LiteLLM. Оба запроса
    # остаются на настроенном origin; токен передаётся только в заголовке.
    if upstream == "https://openrouter.ai":
        paths = ("/api/v1/key",)
    elif upstream == DEFAULT_ORIGIN:
        paths = ("/key/info", "/v1/key")
    else:
        paths = ("/v1/key", "/key/info")
    for path in paths:
        try:
            payload = await _get(runner, upstream, token, proxy, path)
            break
        except GatewayError as exc:
            if exc.status not in {"404", "405"} or path == paths[-1]:
                raise
    if path == "/key/info":
        info = payload.get("info")
        if not isinstance(info, dict) or "max_budget" not in info:
            raise ValueError("Шлюз не сообщил лимит ключа")
        if info["max_budget"] is None:
            return "Лимит ключа не задан"
        remaining = _amount(info["max_budget"]) - _amount(info.get("spend"))
    else:
        data = payload.get("data")
        if not isinstance(data, dict):
            raise ValueError("Шлюз не сообщил остаток по ключу")
        if data.get("limit_remaining") is None and "limit" in data and data["limit"] is None:
            return "Лимит ключа не задан"
        remaining = _amount(data.get("limit_remaining"))
    amount = "< 0,01" if 0 < remaining < 0.01 else f"{max(0, remaining):.2f}".replace(".", ",")
    return f"Остаток по ключу: {amount} USD"


def permissions() -> list[tuple[str, str, str]]:
    checks = [(verb, resource) for resource in ("deployments.apps", "services", "secrets")
              for verb in ("get", "create", "delete")]
    return [(verb, resource, "vllm-proxy") for verb, resource in
            [*checks, ("get", "services/proxy"), ("list", "pods"), ("create", "pods/exec")]]
