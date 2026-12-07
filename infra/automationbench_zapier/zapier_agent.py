"""Harbor wrapper following Fleet's CoworkStrandsAgent environment.exec pattern."""

import os
import shlex
import tomllib
from pathlib import Path

from harbor.agents.base import BaseAgent


class AutomationBenchAgent(BaseAgent):
    @staticmethod
    def name():
        return "automationbench-zapier"

    def version(self):
        return "4a8e10612540"

    def __init__(self, *, task_path, api_base, session_id, **kwargs):
        super().__init__(**kwargs)
        self.task_dir = Path(task_path)
        self.api_base = api_base
        self.polar_key = session_id

    async def setup(self, environment):
        await environment.upload_file(Path(__file__).with_name("zapier_rollout.py"), "/tmp/zapier_rollout.py")

    async def run(self, instruction, environment, context):
        metadata = tomllib.loads((self.task_dir / "task.toml").read_text())["metadata"]
        command = shlex.join([
            "/opt/adapter/.venv/bin/python", "/tmp/zapier_rollout.py",
            self.task_dir.name, metadata["source_contract_sha256"],
            self.model_name.removeprefix("openai/"), self.api_base,
        ])
        result = await environment.exec(
            command=command,
            env={"OPENAI_API_KEY": os.environ.get("POLAR_BEARER_TOKEN") or self.polar_key},
        )
        if result.return_code != 0:
            detail = (result.stderr or result.stdout or "")[-2000:]
            raise RuntimeError(f"Zapier rollout failed ({result.return_code}): {detail}")
        await environment.download_file("/tmp/zapier-result.json", self.logs_dir / "zapier-result.json")
