import json
import sys
from types import ModuleType, SimpleNamespace

import pytest

from fleet_console.runs.private_measure import PrivateMeasureRunner


def test_adapter_uses_read_only_and_preserves_fractional_reward(tmp_path, monkeypatch):
    calls = []
    module = ModuleType("benchboard.measure")

    def measure(uri, **kwargs):
        calls.append((uri, kwargs))
        assert kwargs["read_only"] is True
        return [SimpleNamespace(summary=SimpleNamespace(
            benchmark="birdsql", framework="terminus-2", score=50, planned_tasks=3, resolved_tasks=1,
            reward_sum=1.5, error_tasks=1, timeout_tasks=0, no_attempt_tasks=0,
        ))]

    module.measure_run = measure
    monkeypatch.setitem(sys.modules, "benchboard.measure", module)
    output = tmp_path / "measurement.json"
    args = dict(run_uri="s3://private/results/model/id", run_id="id", sha="a" * 40, output_file=str(output))
    PrivateMeasureRunner(**args).run()
    data = json.loads(output.read_text())
    assert data["run_id"] == "id" and data["sha"] == "a" * 40
    assert data["results"][0]["succeeded"] == 1 and data["results"][0]["reward_sum"] == 1.5
    assert len(calls) == 1 and not output.with_suffix(".tmp").exists()
    with pytest.raises(ValueError):
        PrivateMeasureRunner(**args, read_only=False)


def test_adapter_failure_does_not_publish_partial_summary(tmp_path, monkeypatch):
    module = ModuleType("benchboard.measure")

    def fail(*args, **kwargs):
        raise RuntimeError("S3 unavailable")

    module.measure_run = fail
    monkeypatch.setitem(sys.modules, "benchboard.measure", module)
    output = tmp_path / "measurement.json"
    with pytest.raises(RuntimeError, match="S3 unavailable"):
        PrivateMeasureRunner(run_uri="s3://private/result", run_id="id", sha="a", output_file=str(output)).run()
    assert not output.exists()


def test_publication_checks_saved_measurement_including_legacy_scores():
    from fleet_console.runs.publish import check_measurement

    item = SimpleNamespace(benchmark="bird", framework="agent", score=33.333333, planned_tasks=3,
                           error_tasks=1, timeout_tasks=0, no_attempt_tasks=0, resolved_tasks=1, reward_sum=1)
    measured = [SimpleNamespace(summary=item)]
    row = {"leaf": "bird/agent", "score": 33.33, "planned": 3, "succeeded": None}
    check_measurement(measured, [row])
    for expected in ([], [dict(row, leaf="other/agent")], [dict(row, score=40)], [dict(row, infra_errors=0)]):
        with pytest.raises(ValueError, match="Замер заново"):
            check_measurement(measured, expected)


def test_published_viewer_excludes_private_artifacts_for_all_metrics():
    from fleet_console.runs.publish import public_summaries

    def metric(name):
        base = "s3://private/m/run/bench/agent"
        summary = SimpleNamespace(s3_run_path=base, summary_path=f"{base}/_viewer/{name}.json",
                                  tasks_path=f"{base}/_viewer/{name}.parquet", artifacts_path=base,
                                  config={"key": "private"})
        return summary, [SimpleNamespace(raw_result_path=base, error_reason="private", error_type="private", score=1)]

    main, tasks = metric("summary")
    result = SimpleNamespace(summary=main, tasks=tasks, derived=[metric("horizon")],
                             artifacts=SimpleNamespace(items=[{"uri": "private"}]))
    target = "s3://shared/snapshot/bench/agent"
    rows = public_summaries(result, target)
    assert rows == [main, result.derived[0][0]] and result.artifacts.items == []
    for row, entries in [(main, tasks), *result.derived]:
        assert row.s3_run_path == target and not row.config and row.artifacts_path is None
        assert row.summary_path.startswith(target + "/_viewer/") and row.tasks_path.startswith(target + "/_viewer/")
        assert not entries[0].raw_result_path and not entries[0].error_reason and not entries[0].error_type
        assert entries[0].score == 1
