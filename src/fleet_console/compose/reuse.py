"""Настройки запуска, переносимые из истории в новую форму."""

from dataclasses import replace
import json
import re
from pathlib import Path

import yaml

from fleet_console.compose.sources import parse_defaults
from fleet_console.compose.spec import BenchSpec
from fleet_console.presets import Execution, FleetRef, Preset, Resources


def config_path(name: str) -> Path:
    path = Path(name)
    if not re.fullmatch(r"(?:[\w.-]+/)*[\w.-]+\.yaml", name) or ".." in path.parts:
        raise ValueError("Недопустимый путь к YAML прогона")
    return path


def dependencies(text: str) -> dict[str, bool]:
    """Путь относительно каталога Hydra → обязательна ли ссылка. Интерполяции разрешит Fleet."""
    paths = {}
    for entry, _ in parse_defaults(text) or []:
        optional = entry.startswith("optional ")
        key = entry.removeprefix("optional ").removeprefix("override ").removeprefix("/")
        if key in {"_self_", "???"} or "${" in key or key.startswith("hydra/"):
            continue
        rel = config_path(key + ".yaml").as_posix()
        if rel in {"exp.yaml", "resolved.yaml", "owner.yaml"} or Path(rel).parts[0] in {"out", "registry", "logs", "proxy", ".fleet"}:
            raise ValueError(f"Ссылка defaults совпадает со служебным путём прогона: {rel}")
        paths[rel] = paths.get(rel, False) or not optional
    return paths


def imported_judge(document: dict, dataset: dict) -> str:
    """Atlas задаёт судью в verifier.env датасета или эксперимента."""
    model = ""
    for config in (dataset, document):
        env = (config.get("harbor_job") or {}).get("verifier", {}).get("env") or {}
        model = env.get("JUDGE_MODEL", model)
    if model == "${experiment.model_name}":
        model = (document.get("experiment") or {}).get("model_name")
    return model if isinstance(model, str) and "${" not in model else ""


def _with_overrides(spec: BenchSpec, edits: dict[str, str]) -> BenchSpec:
    keys = {key.lstrip("+") for key in edits}
    extra = [o for o in spec.extra if o.partition("=")[0].lstrip("+") not in keys]
    return replace(spec, extra=tuple(extra + [f"{k}={v}" for k, v in edits.items()]))


def imported_overrides(spec: BenchSpec, original: Preset) -> BenchSpec:
    """Поля, изменённые после импорта, перекрывают исходный YAML во всех стадиях Fleet."""
    edits = {}
    for key, current, previous in (
        ("++execution.task_limit", spec.task_limit, original.execution.task_limit),
        ("++experiment.jobs", spec.jobs, original.resources.jobs),
        ("++experiment.agents_per_replica", spec.agents_per_replica, original.resources.agents_per_replica),
        ("++experiment.repeats", spec.repeats, original.execution.repeats),
        ("++experiment.inference", spec.inference, original.inference),
        ("execution", spec.profile, original.execution.profile),
        ("harbor/agent", spec.agent, original.agent),
    ):
        if current != previous:
            edits[key] = "null" if current is None else str(current)
    if spec.repeats != original.execution.repeats:
        edits["++system.materialize.repeats"] = "${experiment.repeats}"
    if spec.launch_judge:
        refs = dependencies(original.config_files["exp.yaml"])
        if "mlsc/common.yaml" not in refs:
            edits["+mlsc@mlsc"] = "common"
        key = "mlsc/model" if any(p.startswith("mlsc/model/") for p in refs) else "+mlsc/model"
        edits[key] = spec.recipe
    elif spec.uses_mlsc and spec.recipe != original.model:
        edits["mlsc/model"] = spec.recipe
    if isinstance(spec.dataset, str) and spec.dataset != original.dataset:
        edits["harbor/dataset"] = spec.dataset
    if spec.openrouter and spec.model_name != original.model_name:
        edits["++experiment.model_name"] = json.dumps(spec.model_name)
    return _with_overrides(spec, edits)


def limit_overrides(spec: BenchSpec, resolved: dict) -> BenchSpec:
    """У датасетов с явным n_tasks привязать число задач к лимиту формы."""
    edits = {}
    datasets = (resolved.get("harbor_job") or {}).get("datasets") or []
    for index, dataset in enumerate(datasets):
        if dataset.get("n_tasks") != spec.task_limit:
            edits[f"++harbor_job.datasets.{index}.n_tasks"] = "${execution.task_limit}"
    return _with_overrides(spec, edits)


def preset_from_run(spec: BenchSpec, directory: Path, *, name: str, sha: str) -> Preset:
    """Собираем из исходных настроек, без resolved.yaml, ID, логов и адреса результатов."""
    exp = (directory / "exp.yaml").read_text(encoding="utf-8")
    config_files = {"exp.yaml": exp} if yaml.safe_load(exp) != yaml.safe_load(spec.exp_text()) else {}
    for rel in dependencies(exp):
        path = directory / config_path(rel)
        if path.is_file():
            config_files[rel] = path.read_text(encoding="utf-8")
    return Preset(
        name=name, fleet=FleetRef(ref=sha), model=spec.recipe, model_name=spec.model_name, agent=spec.agent,
        reasoning_effort=spec.reasoning_effort, wait_resource=spec.wait_resource,
        dataset=spec.dataset, inference=spec.inference, launch_judge=spec.launch_judge, resources=Resources(
            jobs=spec.jobs, agents_per_replica=spec.agents_per_replica, instance_type=spec.instance_type),
        execution=Execution(profile=spec.profile, task_limit=spec.task_limit, repeats=spec.repeats), harbor_job=spec.harbor_job,
        overrides=list(spec.extra), config_files=config_files, base_preset=spec.preset,
    )
