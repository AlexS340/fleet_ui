"""Submitter-под: по каждому прогону в /manifests/harbor_run — лимит агентов, очередь, живой ли сабмиттер.

Один `kubectl exec` со скриптом: строка на прогон, поля через табуляцию.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from fleet_console.runner import CommandError, Runner

ROOT = "/manifests/harbor_run"
SCRIPT = Path(__file__).with_name("submitter_snapshot.py").read_text(encoding="utf-8")


@dataclass(frozen=True)
class SubmitterRun:
    run_id: str
    limit: int | None  # None — файла agents_limit нет
    pending: int
    submitted: int
    completed: int
    alive: bool  # процесс submit_workflows.py этого прогона жив
    log_at: datetime | None  # mtime run_logs.txt
    submit_errors: int = 0


def parse(text: str) -> list[SubmitterRun]:
    runs = []
    for line in text.splitlines():
        if not line.strip():
            continue
        run_id, limit, p, s, c, alive, mtime, errors = (line.split("\t") + [""] * 8)[:8]
        runs.append(
            SubmitterRun(
                run_id,
                int(limit) if limit.strip().lstrip("-").isdigit() else None,
                int(p or 0),
                int(s or 0),
                int(c or 0),
                alive.strip() == "1",
                datetime.fromtimestamp(int(mtime), tz=timezone.utc) if mtime.strip().isdigit() else None,
                int(errors or 0),
            )
        )
    return sorted(runs, key=lambda r: (r.log_at is not None, r.log_at), reverse=True)


async def list_runs(runner: Runner, namespace: str, pod: str, run_id: str | None = None) -> list[SubmitterRun]:
    result = await runner.run(["kubectl", "exec", "-n", namespace, pod, "--", "python3", "-c", SCRIPT, ROOT, *([run_id] if run_id else [])], timeout=60)
    if not result.ok:
        raise CommandError(result)
    return parse(result.stdout)


async def log_tail(runner: Runner, namespace: str, pod: str, run_id: str, lines: int = 80) -> str:
    result = await runner.run(
        ["kubectl", "exec", "-n", namespace, pod, "--", "tail", "-n", str(lines), f"{ROOT}/{run_id}/run_logs.txt"], timeout=30
    )
    if not result.ok:
        raise CommandError(result)
    return result.stdout
