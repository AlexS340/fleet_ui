"""Create the task selectors for the native harness from the pinned Fleet baseline manifest."""

import json
import sys
from pathlib import Path

COMMIT = "4a8e1061254004d9dac807054eed33fad7d1ff14"
RUNTIME = "registry.mlrnd.ru/docker-mlrnd/automationbench-runtime@sha256:665e85b6a0ef0e5773af10b0a7832a9b682fef61ca6a5ded2dc06f8c2102ed23"
DOMAINS = {"sales", "marketing", "operations", "support", "finance", "hr"}


def export(manifest_path, target):
    manifest = json.loads(manifest_path.read_text())
    rows = manifest["tasks"]
    if (manifest["upstream_commit"] != COMMIT or manifest["toolset"] != "api"
            or len(rows) != 600 or len({r["task_id"] for r in rows}) != 600
            or {r["domain"] for r in rows} != DOMAINS or not all(r["scored"] for r in rows)):
        raise ValueError("Expected 600 unique public tasks from the pinned API baseline")
    target.mkdir(parents=True, exist_ok=False)
    for row in rows:
        task_id = row["task_id"]
        domain, example = task_id.rsplit("-", 1)
        if domain != row["domain"] or not example.isdigit():
            raise ValueError(task_id)
        task = target / task_id
        (task / "environment").mkdir(parents=True)
        (task / "tests").mkdir()
        (task / "environment/Dockerfile").write_text(f"FROM {RUNTIME}\n")
        (task / "instruction.md").write_text(f"Run the upstream AutomationBench example {task_id}.\n")
        fingerprint = row["source_contract_sha256"]
        (task / "task.toml").write_text(f'''schema_version = "1.4"
source = "https://github.com/zapier/AutomationBench/tree/{COMMIT}"

[metadata]
source_contract_sha256 = "{fingerprint}"

[agent]
timeout_sec = 7200

[environment]
docker_image = "{RUNTIME}"
cpus = 2
memory_mb = 4096
storage_mb = 10240

[verifier]
timeout_sec = 120
''')
        verifier = task / "tests/test.sh"
        verifier.write_text(f'''#!/bin/sh
set -eu
python - <<'CHECK'
import json
from pathlib import Path
result = json.loads(Path("/tmp/zapier-result.json").read_text())
if (result["task_id"] != "{task_id}" or result["source_contract_sha256"] != "{fingerprint}"
        or result["task_completed_correctly"] not in (0, 1)):
    raise ValueError("Missing or mismatched native result")
path = Path("/logs/verifier/reward.json")
path.parent.mkdir(parents=True, exist_ok=True)
path.write_text(json.dumps({{"reward": result["task_completed_correctly"]}}))
CHECK
''')
        verifier.chmod(0o755)


if __name__ == "__main__":
    export(Path(sys.argv[1]), Path(sys.argv[2]))
