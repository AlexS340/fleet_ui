"""Offline regression: run in the pinned runtime with the exported tasks directory."""

import asyncio
import json
import os
import sys
import threading
import tomllib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory

from automationbench.domains import PUBLIC_DOMAINS, get_combined_dataset
from automationbench.scripts.eval import run_evaluation
from automationbench.task_contract import task_contract_sha256
from zapier_rollout import run


class Replay(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.requests.append(request)
        message = {"role": "assistant", "content": "Done"}
        if len(self.server.requests) == 1:
            calls = [
                {"type": "function", "id": f"call-{i}", "function": {
                    "name": "base64_encode", "arguments": json.dumps({"text": f"fixture-{i}"})
                }} for i in range(2)
            ]
            message = {"role": "assistant", "content": None, "tool_calls": calls}
        response = {
            "id": "fixture", "model": request["model"], "created": 1, "object": "chat.completion",
            "choices": [{"index": 0, "message": message,
                         "finish_reason": "tool_calls" if "tool_calls" in message else "stop"}],
            "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7},
        }
        body = json.dumps(response).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


async def verify(tasks, directory):
    hashes = {}
    for row in get_combined_dataset(PUBLIC_DOMAINS):
        info = json.loads(row["info"])
        domain = info["task_name"].split(".", 1)[0]
        task_id = f"{domain}-{row['example_id']}"
        assert task_id not in hashes
        hashes[task_id] = task_contract_sha256(example_id=row["example_id"], prompt=row["prompt"], info=info)
        metadata = tomllib.loads((tasks / task_id / "task.toml").read_text())["metadata"]
        assert metadata["source_contract_sha256"] == hashes[task_id], task_id
    assert len(hashes) == 600 and set(hashes) == {p.name for p in tasks.iterdir()}

    model = "openrouter/deepseek/deepseek-v4-pro"
    os.environ["OPENAI_API_KEY"] = "offline-fixture"
    with ThreadingHTTPServer(("127.0.0.1", 0), Replay) as server:
        server.requests = []
        threading.Thread(target=server.serve_forever, daemon=True).start()
        url = f"http://127.0.0.1:{server.server_port}/v1"
        export = directory / "official.json"
        try:
            await run_evaluation(
                model=model, domains=PUBLIC_DOMAINS, base_url=url, api="chat_completions", toolset="api",
                max_turns=50, tasks="finance.invoice_email_extract", max_concurrent=1,
                extra_body='{"reasoning":{"effort":"xhigh"},"temperature":1.0,"top_p":0.95}',
                export_json=str(export),
            )
            official_requests = server.requests.copy()
            server.requests.clear()
            await run("finance-4001", hashes["finance-4001"], model, url)
            assert server.requests == official_requests and len(server.requests) == 2
        finally:
            server.shutdown()
    official, = json.loads(export.read_text())["tasks"]
    native = json.loads(Path("/tmp/zapier-result.json").read_text())
    assert official["passed"] == bool(native["task_completed_correctly"])
    assert official["score"] == native["partial_credit"]
    assert official["assertion_results"] == native["_assertion_results"]


if __name__ == "__main__":
    with TemporaryDirectory() as scratch:
        asyncio.run(verify(Path(sys.argv[1]), Path(scratch)))
