"""Run one original AutomationBench Public example with the official client and rubric."""

import asyncio
import json
import sys
from pathlib import Path

from automationbench.clients import RetryingOpenAIChatCompletionsClient
from automationbench.domains import PUBLIC_DOMAINS, get_domain_dataset
from automationbench.rubric import create_rubric
from automationbench.runner import AutomationBenchEnv
from automationbench.task_contract import task_contract_sha256
from pydantic_core import to_json
from verifiers.types import ClientConfig


async def run(task_id, expected_hash, model, base_url):
    domain, example = task_id.rsplit("-", 1)
    if domain not in PUBLIC_DOMAINS:
        raise ValueError(f"Unknown public domain: {domain}")
    dataset = get_domain_dataset(domain)
    index, = [i for i, key in enumerate(dataset["example_id"]) if str(key) == example]
    row = dataset[index]
    info = json.loads(row["info"]) if isinstance(row["info"], str) else row["info"]
    fingerprint = task_contract_sha256(example_id=row["example_id"], prompt=row["prompt"], info=info)
    if fingerprint != expected_hash:
        raise ValueError(f"Input contract mismatch for {task_id}")

    env = AutomationBenchEnv(dataset=dataset.select([index]), rubric=create_rubric(), max_turns=50, toolset="api")
    client = RetryingOpenAIChatCompletionsClient(ClientConfig(api_base_url=base_url, api_key_var="OPENAI_API_KEY"))
    results = await env.evaluate(
        client=client, model=model, num_examples=-1, rollouts_per_example=1, max_concurrent=1,
        sampling_args={"extra_body": {"reasoning": {"effort": "xhigh"}, "temperature": 1.0, "top_p": 0.95}},
        state_columns=["_usage", "_perf", "_assertion_results", "_end_state"],
    )
    output, = results["outputs"]
    if output.get("error"):
        raise RuntimeError(f"AutomationBench rollout error: {output['error'].get('error', 'unknown')}")
    binary = output["metrics"]["task_completed_correctly"]
    partial = output["metrics"]["partial_credit"]
    if binary not in (0, 1) or not 0 <= partial <= 1 or binary != float(partial == 1):
        raise ValueError(f"Inconsistent AutomationBench scores for {task_id}")
    if not output.get("_assertion_results") or not output.get("_end_state"):
        raise ValueError(f"Missing evaluation evidence for {task_id}")
    artifact = {
        "task_id": task_id, "source_contract_sha256": fingerprint, "model": model,
        "task_completed_correctly": binary, "partial_credit": partial,
        **{k: output.get(k) for k in ("stop_condition", "completion", "_assertion_results", "_usage", "_perf", "_end_state")},
    }
    artifact_path = Path("/tmp/zapier-result.json")
    tmp = artifact_path.with_suffix(".tmp")
    tmp.write_bytes(to_json(artifact))
    tmp.replace(artifact_path)


if __name__ == "__main__":
    asyncio.run(run(*sys.argv[1:]))
