"""Executed in the submitter pod. Validate the entire selection before moving manifests."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import yaml


def prepare(root: Path, failed: set[str], completed: set[str]) -> None:
    pending = root / "pending"
    submitted = root / "submitted"
    if not pending.is_dir() or not submitted.is_dir() or not failed:
        raise ValueError("Нет очереди сабмиттера или списка неудачных попыток")
    found: set[str] = set()
    moves: list[Path] = []
    for folder in (pending, submitted):
        for path in folder.glob("*.yaml"):
            meta = yaml.safe_load(path.read_text())["metadata"]
            uri = meta["annotations"]["fleet/results-s3"].rstrip("/")
            if meta["labels"]["fleet/run-name"] != root.name:
                raise ValueError("В каталоге обнаружен манифест другого прогона")
            if folder == submitted and uri in completed:
                continue
            if uri not in failed or uri in found:
                raise ValueError("Очередь сабмиттера не соответствует выбранным попыткам")
            found.add(uri)
            if folder == submitted:
                if (pending / path.name).exists():
                    raise ValueError("Конфликт имён манифестов в очереди")
                moves.append(path)
    if found != failed:
        raise ValueError(f"Не найдены манифесты для {len(failed - found)} неудачных попыток")
    for path in moves:
        path.rename(pending / path.name)


def recover(root: Path, expected: set[str], scored: set[str], retried: set[str]) -> list[str]:
    """Сверить полный состав из материализации. Применяется при остановленной выдаче."""
    if (root / "agents_limit").read_text().strip() != "0":
        raise ValueError("Для сверки необходим подтверждённый нулевой лимит")
    found = {}
    for folder in ("pending", "submitted", "completed"):
        for path in (root / folder).glob("*.yaml"):
            meta = yaml.safe_load(path.read_text())["metadata"]
            uri = meta["annotations"]["fleet/results-s3"].rstrip("/")
            if meta["labels"]["fleet/run-name"] != root.name or uri not in expected or uri in found:
                raise ValueError("Расхождение между манифестами сабмиттера и исходным прогоном")
            found[uri] = path
    if set(found) != expected or not scored <= expected:
        raise ValueError("Состав манифестов расходится с исходной материализацией")
    moves = []
    retry = []
    for uri, path in found.items():
        folder = path.parent.name
        if uri in scored and folder == "pending":
            destination = root / "submitted" / path.name
        elif uri not in scored and folder != "pending":
            if uri in retried:
                raise ValueError("Повторная попытка без оценки после восстановления модели. Проверьте конфигурацию")
            destination = root / "pending" / path.name
            retry.append(uri)
        else:
            continue
        if destination.exists() or any(target == destination for _, target in moves):
            raise ValueError("Конфликт имён манифестов при восстановлении")
        moves.append((path, destination))
    for path, target in moves:
        path.rename(target)
    return retry


if __name__ == "__main__":
    selection = json.load(sys.stdin)
    if sys.argv[2:] == ["recover"]:
        moved = recover(Path(sys.argv[1]), set(selection["expected"]), set(selection["scored"]), set(selection["retried"]))
        print(json.dumps({"retried": moved}))
    else:
        prepare(Path(sys.argv[1]), set(selection["failed"]), set(selection["completed"]))
