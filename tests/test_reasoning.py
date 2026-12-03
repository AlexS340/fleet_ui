from dataclasses import replace

import pytest

from fleet_console.compose import reasoning
from fleet_console.compose.reuse import preset_from_run
from fleet_console.compose.spec import BenchSpec
from fleet_console.connect import openrouter
from fleet_console.runner import FakeRunner


async def test_gateway_efforts_are_model_specific():
    runner = FakeRunner()
    runner.on("curl", stdout='{"data":["legacy",{"id":"a","reasoning":{"supported_efforts":null,"mandatory":true}},'
              '{"id":"b","reasoning":{"supported_efforts":["low","max","surprise"]}},'
              '{"id":"c","reasoning":{"supported_efforts":"all"}},{"id":"d","reasoning":{}}]}\n200')
    rows = await openrouter.catalog(runner, openrouter.DEFAULT_ORIGIN, "test-key", "")
    assert rows == {"legacy": (), "a": reasoning.EFFORTS[1:], "b": ("low", "max"), "c": (), "d": ()}


@pytest.mark.parametrize(("job", "expected"), [
    ({"cmd": "model_serve", "image": "fleet-deepseek-v4-flash:0.30.0"}, ("deepseek", ("low", "high"))),
    ({"cmd": "models--deepseek-ai--DeepSeek-V4-Flash-0731/ --reasoning-parser deepseek_v4 --max-model-len 393216"},
     ("deepseek", ("low", "high", "max"))),
    ({"cmd": "vllm serve models--Qwen--Qwen3.8-27B/snapshots/123"}, ("qwen", ("low", "medium", "xhigh"))),
    ({"cmd": "model_serve", "image": "fleet-glm-5.3-flash:vllm-0.32.0"}, ("glm", ("low", "high", "max"))),
    ({"cmd": "vllm serve --reasoning-parser qwen3"}, ("", ())),
])
def test_cluster_recipe(job, expected):
    assert reasoning.cluster_model(job) == expected


def test_agent_intersection_and_materialized_settings(tmp_path):
    kinds = ("uag", "openhands")
    levels = ("high", "xhigh", "max")
    agents = [{"name": "uag", "import_path": "adapters.gc_cli_external:GcCliExternal",
               "kwargs": {"gc_cli_config": {"chat_completion_kwargs": {"reasoning": {"effort": "high"}}}}},
              {"name": "openhands", "kwargs": {"reasoning_effort": "high"}}]
    resolved = {"harbor_job": {"agents": agents}}
    assert reasoning.options(resolved, levels, "openrouter") == (("high",), kinds)
    assert reasoning.applied("high", kinds, "openrouter", resolved)
    resolved["system"] = {"materialize": {"job_source": {"config": {"agents": agents[:1]}}}}
    assert not reasoning.applied("high", kinds, "openrouter", resolved)
    assert reasoning.options({"harbor_job": {"agents": [{"name": "qwen-coder"}]}}, levels, "openrouter") == ((), ())
    spec = BenchSpec("r1", tmp_path, tmp_path, tmp_path, "glm", "group", "birdsql")
    assert not any("reasoning" in o for o in spec.service_overrides())
    spec = replace(spec, inference="openrouter", reasoning_effort="high", reasoning_agents=kinds, reasoning_backend="openrouter")
    spec.write()
    assert {s for s in spec.service_overrides() if "reasoning" in s} == {
        "++harbor_job.agents.0.kwargs.gc_cli_config.chat_completion_kwargs.reasoning.effort=high",
        "++harbor_job.agents.1.kwargs.reasoning_effort=high",
    }
    assert BenchSpec.from_json(spec.to_json()) == spec
    assert preset_from_run(spec, tmp_path, name="saved", sha="abc").reasoning_effort == "high"
