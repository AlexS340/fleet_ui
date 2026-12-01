"""Шаг fleet в его venv. Держит штатный Secret и прокси до окончания очереди Console."""

import time
from pathlib import Path

from pydantic import BaseModel


class WaitForRelease(BaseModel):
    directory: Path

    def run(self) -> None:
        (self.directory / "proxy.ready").touch()
        while not (self.directory / "proxy.release").exists():
            time.sleep(1)


def create_secret(**kwargs):
    """Получить ключ только в момент создания Secret. Не выводить тело ошибки Kubernetes."""
    import os

    from fleet.openrouter import OpenRouterCreateSecret

    class SecretRunner(OpenRouterCreateSecret):
        def run(self) -> None:
            try:
                super().run()
            except Exception as exc:  # noqa: BLE001 — любая ошибка клиента может содержать тело Secret
                status = getattr(exc, "status", None)
                raise RuntimeError(f"Не удалось создать Secret OpenRouter (HTTP {status or '—'})") from None

    return SecretRunner(**kwargs, token=os.environ.pop("OPENROUTER_TOKEN"))
