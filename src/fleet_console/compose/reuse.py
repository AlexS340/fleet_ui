"""Настройки запуска, переносимые из истории в новую форму."""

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
        dataset=spec.dataset, inference=spec.inference, resources=Resources(jobs=spec.jobs, agents_per_replica=spec.agents_per_replica),
        execution=Execution(profile=spec.profile, task_limit=spec.task_limit, repeats=spec.repeats), harbor_job=spec.harbor_job,
        overrides=list(spec.extra), config_files=config_files, base_preset=spec.preset,
    )
