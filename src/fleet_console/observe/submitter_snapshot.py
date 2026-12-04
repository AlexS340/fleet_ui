"""Read-only inventory executed by python3 in the submitter pod."""

import os
import sys
from itertools import pairwise
from pathlib import Path


def alive_runs(root, proc):
    alive = set()
    for process in proc.glob("[0-9]*"):
        try:
            args = (process / "cmdline").read_bytes().rstrip(b"\0").split(b"\0")
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
        for arg, following in pairwise(args):
            if os.path.basename(arg) == b"submit_workflows.py":
                pending = Path(os.fsdecode(following))
                if pending.name == "pending" and pending.parent.parent == root:
                    alive.add(pending.parent.name)
    return alive


def yaml_count(folder):
    try:
        with os.scandir(folder) as entries:
            count = 0
            for entry in entries:
                if not entry.name.endswith(".yaml") or not entry.is_file():
                    continue
                if entry.name.startswith("._"):
                    try:
                        with open(entry.path, "rb") as source:
                            if source.read(8) == bytes.fromhex("00051607 00020000"):
                                continue
                    except FileNotFoundError:
                        continue  # the submitter moved this entry while we were counting
                count += 1
            return count
    except FileNotFoundError:
        return 0


def snapshot(root, proc, run_id=None):
    if not root.is_dir():
        return
    if run_id and (run_id in {".", ".."} or Path(run_id).name != run_id):
        raise ValueError("Invalid run directory")
    alive = alive_runs(root, proc)
    for folder in ([root / run_id] if run_id else root.iterdir()):
        if not folder.is_dir():
            continue
        try:
            limit = (folder / "agents_limit").read_text().strip()
        except FileNotFoundError:
            limit = ""
        try:
            mtime = int((folder / "run_logs.txt").stat().st_mtime)
        except FileNotFoundError:
            mtime = ""
        counts = (yaml_count(folder / name) for name in ("pending", "submitted", "completed"))
        yield (folder.name, limit, *counts, int(folder.name in alive), mtime, yaml_count(folder / "submit_errors"))


if __name__ == "__main__":
    for row in snapshot(Path(sys.argv[1]), Path("/proc"), *sys.argv[2:]):
        print(*row, sep="\t")
