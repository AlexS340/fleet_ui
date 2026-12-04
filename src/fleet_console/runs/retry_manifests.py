"""Executed in the submitter pod. Validate the entire selection before moving manifests."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import yaml


def manifest_files(folder: Path):
    for path in folder.glob("*.yaml"):
        if path.name.startswith("._"):
            with path.open("rb") as source:
                if source.read(8) == bytes.fromhex("00051607 00020000"):
                    continue
        yield path


def prepare(root: Path, failed: set[str], completed: set[str]) -> None:
    pending = root / "pending"
    submitted = root / "submitted"
    if not pending.is_dir() or not submitted.is_dir() or not failed:
        raise ValueError("Нет очереди сабмиттера или списка неудачных попыток")
    found: set[str] = set()
    moves: list[Path] = []
    for folder in (pending, submitted):
        for path in manifest_files(folder):
            uri = manifest_uri(root, path)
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


def manifest_uri(root: Path, path: Path) -> str:
    meta = yaml.safe_load(path.read_text())["metadata"]
    if meta["labels"]["fleet/run-name"] != root.name:
        raise ValueError("В каталоге обнаружен манифест другого прогона")
    return meta["annotations"]["fleet/results-s3"].rstrip("/")


def recover(root: Path, expected: set[str], scored: set[str], retried: set[str],
            cleared_errors: set[str] | None = None, *, manual_retry: bool = False) -> list[str]:
    """Сверить полный состав из материализации. Применяется при остановленной выдаче."""
    if (root / "agents_limit").read_text().strip() != "0":
        raise ValueError("Для сверки необходим подтверждённый нулевой лимит")
    found = {}
    for folder in ("pending", "submitted", "completed", "submit_errors"):
        for path in manifest_files(root / folder):
            uri = manifest_uri(root, path)
            if uri not in expected or uri in found:
                raise ValueError("Расхождение между манифестами сабмиттера и исходным прогоном")
            found[uri] = path
    if set(found) != expected or not scored <= expected:
        raise ValueError("Состав манифестов расходится с исходной материализацией")
    errors = {uri for uri, path in found.items() if path.parent.name == "submit_errors"}
    if not manual_retry and errors - scored != (cleared_errors or set()):
        raise ValueError("Список спорных отправок изменился после сверки")
    moves = []
    retry = []
    for uri, path in found.items():
        folder = path.parent.name
        if manual_retry and uri in scored and folder != "completed":
            # The submitter reclaims submitted manifests when pending runs low.
            destination = root / "completed" / path.name
        elif uri in scored and folder in {"pending", "submit_errors"}:
            destination = root / "submitted" / path.name
        elif uri not in scored and folder != "pending":
            if uri in retried and folder != "submit_errors":
                raise ValueError("Повторная попытка без оценки после восстановления модели. Проверьте конфигурацию")
            destination = root / "pending" / path.name
            retry.append(uri)
        else:
            continue
        if destination.exists() or any(target == destination for _, target in moves):
            raise ValueError("Конфликт имён манифестов при восстановлении")
        moves.append((path, destination))
    for path, target in moves:
        target.parent.mkdir(exist_ok=True)
        path.rename(target)
    return retry


if __name__ == "__main__":
    root = Path(sys.argv[1])
    if sys.argv[2:] == ["errors"]:
        print(json.dumps(sorted(manifest_uri(root, p) for p in manifest_files(root / "submit_errors"))))
    else:
        selection = json.load(sys.stdin)
        if sys.argv[2:] == ["unscored"]:
            recover(root, set(selection["expected"]), set(selection["scored"]), set(), manual_retry=True)
        elif sys.argv[2:] == ["recover"]:
            moved = recover(root, set(selection["expected"]), set(selection["scored"]), set(selection["retried"]),
                            set(selection["cleared_errors"]))
            print(json.dumps({"retried": moved}))
        else:
            prepare(root, set(selection["failed"]), set(selection["completed"]))
