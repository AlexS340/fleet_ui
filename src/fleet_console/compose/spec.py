"""Спецификация бенч-прогона: exp.yaml в каталоге прогона, служебные overrides, команды fleet. Ничего не запускает.

exp.yaml — обычный эксперимент fleet (defaults и значения). Всё, что привязывает его к каталогу прогона
и к стадии (searchpath, run_id, output_dir, реестр, под MLSC, main.run), уходит в командную строку: так
стадии видят друг друга, артефакты не попадают в worktree, а команду можно повторить в терминале.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime
import json
from pathlib import Path
import re
import hashlib
from uuid import uuid4
from typing import Any

import yaml

from fleet_console.fleetref.profile import CONFIGS_REL
from fleet_console.fleetref.sync import fleet_argv
from fleet_console.presets import DatasetRef
from fleet_console.compose.preview import gpu_in
from fleet_console.compose import reasoning

SLUG_RE = re.compile(r"[^a-z0-9]+")
LABEL_MAX = 63  # run_id — значение лейбла fleet/run-name
PREFIX_MAX = 45  # как default_workflow_prefix fleet: generate_name workflow + суффиксы fleet и Argo
PREFIX_RE = re.compile(r"^[a-z0-9]([a-z0-9-]*[a-z0-9])?$")


def mlsc_url_overrides(base_url: str) -> list[str]:
    """Fleet присоединяет путь API с начальным слешем к адресу из настроек Console."""
    if not base_url:
        return []
    base = base_url.rstrip("/")
    return [f"++mlsc.{step}.base_url={base}" for step in
            ("create_job", "start_llm", "stop_llm", "wait_first_litellm_job")]


def gpu_instance_types(worktree: Path) -> dict[str, int]:
    """Допустимые имена инстансов MLSC и число GPU в закреплённой ревизии."""
    path = worktree / CONFIGS_REL / "mlsc" / "intance_types.yaml"  # имя файла в Fleet
    try:
        catalog = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError):
        return {}
    types = {}
    for name in catalog.values() if isinstance(catalog, dict) else ():
        if isinstance(name, str) and re.fullmatch(r"[a-zA-Z0-9._-]+", name):
            count = gpu_in(name)
            if count:
                types[name] = count
    return types


def workflow_prefix(benchmark: str) -> str:
    """`h-<benchmark>`, годный для generate_name Argo. fleet кладёт experiment.workflow_prefix в имя workflow как есть,
    а интерполяция `h-${harbor_dataset.benchmark}` пропускает подчёркивания из реестра — сервис чистит сам."""
    slug = SLUG_RE.sub("-", benchmark.lower()).strip("-") or "bench"
    return f"h-{slug}"[:PREFIX_MAX].rstrip("-")


def prefix_problem(prefix: str) -> str:
    """Почему префикс не годится для имени workflow; пусто — годится."""
    if not PREFIX_RE.match(prefix):
        return f"«{prefix}»: допустимы только строчные латинские буквы, цифры и дефис"
    if len(prefix) > PREFIX_MAX:
        return f"«{prefix}» длиннее {PREFIX_MAX} символов"
    return ""


def make_bench_id(name: str, now: datetime, suffix: str | None = None) -> str:
    """`<имя>-<время>`: годится как лейбл k8s, S3-префикс и имя каталога; fleet суффикс не добавит (run_id передаётся)."""
    stamp = now.strftime("%Y%m%d-%H%M%S") + "-" + (suffix or uuid4().hex[:12])
    slug = SLUG_RE.sub("-", name.lower()).strip("-")[: LABEL_MAX - len(stamp) - 1].rstrip("-") or "bench"  # без «--» на стыке
    return f"{slug}-{stamp}"


def model_route(name: str, run_id: str) -> str:
    slug = SLUG_RE.sub("-", name.lower()).strip("-")[:42] or "model"
    return f"{slug}-{hashlib.sha256(run_id.encode()).hexdigest()[:16]}"


@dataclass(frozen=True)
class SessionLink:
    """Бенч на уже поднятой сессии модели: подъём и гашение пропускаются, имя и реплики — из сессии."""

    id: str
    model: str
    recipe: str
    replicas: int
    version_id: int | None = None


@dataclass(frozen=True)
class BenchSpec:
    run_id: str
    worktree: Path
    run_dir: Path
    overlay: Path  # overlay/configs сервиса
    recipe: str
    agent: str
    dataset: str | DatasetRef
    jobs: int = 1
    agents_per_replica: int = 1
    task_limit: int | None = None
    profile: str = "production"
    inference: str = "litellm"
    model_name: str = ""  # пусто — served_model_name из рецепта
    harbor_job: dict[str, Any] = field(default_factory=dict)
    extra: tuple[str, ...] = ()  # overrides из «Дополнительно» и пресета
    pod: str = ""  # живой под MLSC; пусто — из mlsc/common.yaml ревизии
    session: SessionLink | None = None
    preset: str = ""
    sha: str = ""
    dataset_source: dict[str, str] = field(default_factory=dict)  # происхождение локально импортированного набора
    isolate_model: bool = True
    read_only_measure: bool = True
    private_s3_root: str = ""
    mlsc_base_url: str = ""
    repeats: int = 1

    launch_judge: bool = False
    upstream: str = ""
    instance_type: str = ""
    wait_resource: bool = False
    reasoning_effort: str = ""
    reasoning_backend: str = ""
    reasoning_agents: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.launch_judge and (not self.oracle or not self.recipe or not self.isolate_model):
            raise ValueError("Для запуска судьи нужны режим Oracle и рецепт MLSC с отдельным именем модели")
        if self.wait_resource and (not self.uses_mlsc or self.oracle):
            raise ValueError("Ожидание ресурса доступно для модели MLSC")
        if self.oracle:
            if self.agent != "oracle" or self.session or self.jobs != 1 or self.agents_per_replica < 1:
                raise ValueError("Для Oracle нужен агент oracle и положительный лимит параллельных задач")
            if self.model_name and not re.fullmatch(r"[A-Za-z0-9_./:-]+", self.model_name):
                raise ValueError("Введите точный ID модели-судьи LiteLLM")

    @property
    def openrouter(self) -> bool:
        return self.inference == "openrouter"

    @property
    def oracle(self) -> bool:
        return self.inference == "oracle"

    @property
    def uses_mlsc(self) -> bool:
        return self.launch_judge or not (self.openrouter or self.oracle)

    @property
    def judge_model(self) -> str:
        return self.effective_model if self.launch_judge else self.model_name

    def gpu_problem(self, resolved: dict) -> str:
        if not self.instance_type or not self.uses_mlsc or self.session:
            return ""
        job = (resolved.get("mlsc") or {}).get("create_job", {}).get("job", {})
        if job.get("instance_type_name") != self.instance_type:
            return "Тип инстанса в итоговом конфиге расходится с полем «GPU на реплику»"
        count = gpu_in(self.instance_type)
        command = job.get("cmd")
        if count and isinstance(command, str) and "vllm serve" in command:
            tp = re.search(r"(?:^|\s)(?:--tensor-parallel-size|-tp)(?:\s+|=)(\d+)(?=\s|$)", command)
            if tp and int(tp[1]) > count:
                return f"В рецепте vLLM задан tensor-parallel-size={tp[1]}, выбрано GPU на реплику: {count}"
        return ""

    @property
    def proxy_id(self) -> str:
        return "r" + hashlib.sha256(self.run_id.encode()).hexdigest()[:24]

    @property
    def result_model(self) -> str:
        if self.oracle:
            return "oracle"
        return model_route(self.model_name, self.model_name) if self.openrouter else self.effective_model

    # --- пути -------------------------------------------------------------
    @property
    def exp(self) -> Path:
        return self.run_dir / "exp.yaml"

    @property
    def spec_file(self) -> Path:
        return self.run_dir / "spec.json"

    @property
    def resolved(self) -> Path:
        return self.run_dir / "resolved.yaml"

    @property
    def overrides_file(self) -> Path:
        return self.run_dir / "overrides.txt"

    @property
    def version_id_file(self) -> Path:
        return self.run_dir / "version_id"

    @property
    def registry_dir(self) -> Path:
        return self.run_dir / "registry"

    @property
    def out_dir(self) -> Path:
        return self.run_dir / "out"

    @property
    def logs_dir(self) -> Path:
        return self.run_dir / "logs"

    @property
    def dataset_label(self) -> str:
        return self.dataset if isinstance(self.dataset, str) else self.dataset.label

    def benchmark(self) -> str:
        """harbor_dataset.benchmark прогона: из пути или из файла группы в порядке поиска Hydra (каталог прогона,
        ревизия, overlay). Пусто — файла нет или в нём нет benchmark."""
        if isinstance(self.dataset, DatasetRef):
            return self.dataset.benchmark
        for directory in (self.run_dir, self.worktree / CONFIGS_REL, self.overlay):
            path = directory / "harbor" / "dataset" / f"{self.dataset}.yaml"
            if path.is_file():
                try:
                    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
                except (OSError, yaml.YAMLError):
                    return ""
                bench = (data.get("harbor_dataset") or {}).get("benchmark") if isinstance(data, dict) else None
                return str(bench or "")
        return ""

    @property
    def effective_jobs(self) -> int:
        return self.session.replicas if self.session else self.jobs

    @property
    def effective_model(self) -> str:
        if self.oracle and not self.launch_judge:
            return self.model_name or "oracle"
        if self.openrouter:
            return self.model_name
        if self.session:
            return self.session.model
        return model_route(self.model_name or self.recipe, self.run_id) if self.isolate_model else self.model_name

    # --- exp.yaml -----------------------------------------------------------
    def exp_text(self) -> str:
        head = [f"# Прогон Fleet Console: {self.run_id}" + (f" · пресет {self.preset}" if self.preset else "")]
        if self.sha:
            head.append(f"# Ревизия fleet: {self.sha}")
        head += [
            "# Обычный эксперимент fleet: список defaults и значения. Служебные overrides (hydra.searchpath,",
            "# experiment.run_id, output_dir, реестр датасетов, под MLSC, main.run) сервис передаёт в командной",
            "# строке каждой стадии: они в overrides.txt рядом и в карточке прогона. Файл можно править —",
            "# правка действует только в этом прогоне и остаётся в его журнале.",
            "defaults:",
            "  - system: cluster            # стенд: кластер, S3, Polar, определения всех шагов",
        ]
        if self.openrouter:
            head += ["  - openrouter: common", "  - mode: openrouter"]
        elif self.uses_mlsc:
            head += ["  - mlsc/common@mlsc           # общие шаги MLSC: start_llm, check, stop",
                     f"  - mlsc/model: {self.session.recipe if self.session else self.recipe}"]
        head += [
            "  - harbor/job: default        # скелет JobConfig",
            f"  - harbor/agent: {self.agent}",
        ]
        if isinstance(self.dataset, str):
            head.append(f"  - harbor/dataset: {self.dataset}")
        head += [
            "  - harbor/source: composed",
            f"  - execution: {self.profile}",
            "  - _self_",
            "",
            "output_dir: ???                # задаёт сервис: <каталог прогона>/out",
            "",
            "experiment:",
            "  run_id: ???                  # задаёт сервис: имя каталога прогона",
            ("  model_name: " + json.dumps(self.effective_model)) if not self.uses_mlsc else "  model_name: ${mlsc.served_model_name}",
            f"  jobs: {self.jobs}" + ("                      # у сессии своё число реплик: сервис переопределяет" if self.session else ""),
            f"  agents_per_replica: {self.agents_per_replica}",
            *([f"  repeats: {self.repeats}"] if self.repeats != 1 else []),
            (f"  workflow_prefix: {workflow_prefix(bench)}" + "   # h-<benchmark>, очищен сервисом: имя workflow Argo")
            if (bench := self.benchmark())
            else "  workflow_prefix: h-${harbor_dataset.benchmark}",
            f"  inference: {'litellm' if self.launch_judge else self.inference}",
            *(["  launch_judge: true"] if self.launch_judge else []),
            "",
            "execution:",
            f"  task_limit: {self.task_limit if self.task_limit else 'null'}            # null — все задачи датасета",
        ]
        body: dict[str, Any] = {}
        if self.uses_mlsc and self.model_name and not self.session:
            body["mlsc"] = {"served_model_name": self.model_name}
        harbor_job = dict(self.harbor_job)
        if self.oracle and self.judge_model:
            verifier = dict(harbor_job.get("verifier") or {})
            verifier["env"] = dict(verifier.get("env") or {}, JUDGE_MODEL="${experiment.model_name}", JUDGE_BASE_URL=self.upstream)
            harbor_job["verifier"] = verifier
        if isinstance(self.dataset, DatasetRef):
            harbor_job["datasets"] = [{"path": "${system.datasets_root}/" + self.dataset.path.strip("/"), "n_tasks": "${execution.task_limit}"}]
            body["harbor_dataset"] = {"benchmark": self.dataset.benchmark}
        if harbor_job:
            body["harbor_job"] = harbor_job
        text = "\n".join(head) + "\n"
        if body:
            text += "\n" + yaml.safe_dump(body, allow_unicode=True, sort_keys=False, width=200)
        text += "\nmain:\n  run: ???                     # задаёт сервис: шаги текущей стадии\n"
        return text

    def write(self, force: bool = False) -> Path:
        """Каталог прогона: exp.yaml (если нет или force — ручные правки не затираются), overrides.txt, fleet.sha."""
        for d in (self.run_dir, self.logs_dir, self.out_dir):
            d.mkdir(parents=True, exist_ok=True)
        if force or not self.exp.exists():
            self.exp.write_text(self.exp_text(), encoding="utf-8")
        self.overrides_file.write_text(
            "# Служебные overrides сервиса, одинаковые для всех стадий; плюс main.run=[…] на стадию.\n"
            + "\n".join(self.service_overrides())
            + "\n",
            encoding="utf-8",
        )
        if self.sha:
            (self.run_dir / "fleet.sha").write_text(self.sha + "\n", encoding="utf-8")
        self.spec_file.write_text(self.to_json(), encoding="utf-8")
        if self.read_only_measure:
            adapter = Path(__file__).resolve().parents[1] / "runs" / "private_measure.py"
            (self.run_dir / "fleet_console_measure.py").write_bytes(adapter.read_bytes())
        return self.exp

    # --- сохранение -----------------------------------------------------------
    def to_json(self) -> str:
        data = asdict(self)
        for key in ("worktree", "run_dir", "overlay"):
            data[key] = str(data[key])
        data["dataset"] = self.dataset if isinstance(self.dataset, str) else self.dataset.model_dump()
        data["extra"] = list(self.extra)
        return json.dumps(data, ensure_ascii=False, indent=1)

    @classmethod
    def from_json(cls, text: str, *, pod: str = "", session: SessionLink | None = None) -> "BenchSpec":
        """Спецификация из spec.json; под MLSC и сессия — живые, подставляются заново."""
        data = json.loads(text)
        data["worktree"], data["run_dir"], data["overlay"] = Path(data["worktree"]), Path(data["run_dir"]), Path(data["overlay"])
        if isinstance(data["dataset"], dict):
            data["dataset"] = DatasetRef.model_validate(data["dataset"])
        data["extra"] = tuple(data.get("extra") or ())
        data["reasoning_agents"] = tuple(data.get("reasoning_agents") or ())
        data.setdefault("isolate_model", False)  # прежним прогонам нельзя менять маршрут
        data.setdefault("read_only_measure", False)
        data["pod"] = pod or data.get("pod", "")
        stored = data.get("session")
        data["session"] = session or (SessionLink(**stored) if stored else None)
        return cls(**{k: v for k, v in data.items() if k in cls.__dataclass_fields__})

    # --- команды ------------------------------------------------------------
    def service_overrides(self) -> list[str]:
        values = [*self.extra, *reasoning.overrides(self.reasoning_effort, self.reasoning_agents, self.reasoning_backend),
            f"hydra.searchpath=[file://{self.worktree / CONFIGS_REL},file://{self.overlay}]",
            f"experiment.run_id={self.run_id}",
            f"output_dir={self.out_dir}",
            f"system.materialize.dataset_registry.directory={self.registry_dir}",
        ]
        if self.openrouter:
            values += [f"openrouter.resource_id={self.proxy_id}", f"openrouter.state_file={self.run_dir / 'proxy.json'}",
                       f"openrouter.upstream_url={self.upstream}", "openrouter.rewrite_v1=false"]
        if self.oracle:
            values += [
                f"++experiment.inference={'litellm' if self.launch_judge else 'oracle'}", "++experiment.jobs=1",
                f"++experiment.agents_per_replica={self.agents_per_replica}",
                "++create_agent_limit._target_=fleet.agent_limit.AgentLimitCreate",
                "++create_agent_limit.namespace=${system.namespace}", "++create_agent_limit.pod_name=${system.submitter_pod}",
                "++create_agent_limit.run_id=${experiment.run_id}", f"++create_agent_limit.initial_limit={self.agents_per_replica}",
            ]
            if not self.launch_judge:
                values.append(f"++experiment.model_name={json.dumps(self.effective_model)}")
            if self.judge_model:
                values += ["++harbor_job.verifier.env.JUDGE_MODEL=${experiment.model_name}",
                           f"++harbor_job.verifier.env.JUDGE_BASE_URL={self.upstream}"]
        if self.uses_mlsc:
            values.append(f"mlsc.version_id_file={self.version_id_file}")
            if self.instance_type and not self.session:
                if self.instance_type not in gpu_instance_types(self.worktree):
                    raise ValueError("Число GPU на реплику отсутствует в каталоге типов инстансов ревизии")
                values.append(f"mlsc.create_job.job.instance_type_name={self.instance_type}")
            if self.pod:
                values.append(f"mlsc.pod_name={self.pod}")
            values.append(f"mlsc.create_job.job.application_name='fleet-console {self.run_id}'")
            if self.session:
                values += [f"mlsc.served_model_name={self.session.model}", f"experiment.jobs={self.session.replicas}"]
            elif self.effective_model:
                values.append(f"mlsc.served_model_name={self.effective_model}")
            if self.isolate_model:
                values.append(("++" if self.launch_judge else "") + "experiment.model_name=${mlsc.served_model_name}")
        if self.wait_resource:
            values += ["++mlsc.create_agent_limit.initial_limit=0", "system.submitter_launch.max_retries=0"]
        if self.oracle or self.openrouter:
            values += [f"system.workflow_builder.model_label={self.result_model}",
                       f"system.submitter_launch.model_name={self.result_model}",
                       f"system.pod_upload.model_label={self.result_model}",
                       "system.s3_base_directory=${system.bucket}/${system.namespace}/" + self.result_model + "/" + self.run_id]
        if self.isolate_model:
            values.append(f"system.pending_dir=/manifests/harbor_run/{self.run_id}/pending")
        if self.private_s3_root:
            values.append(f"system.s3_base_directory={self.private_s3_root.rstrip('/')}/{self.result_model}/{self.run_id}")
            # Правка вложенного пути в пресете не должна отправлять артефакты в общий бакет.
            for key, suffix in (
                ("materialize.s3_base_directory", ""), ("task_artifacts_upload.s3_directory", ""),
                ("runtime_upload.s3_directory", "/scripts"), ("workflow_builder.s3_base_directory", ""),
                ("workflow_builder.polar_topology_s3", "/scripts/topology.yaml"),
                ("submitter_launch.s3_prefix", ""), ("requeue_failed.s3_prefix", ""),
            ):
                values.append(f"++system.{key}=" + "${system.s3_base_directory}" + suffix)
        if self.read_only_measure:
            values += ["++system.measure_run.read_only=true",
                       "system.measure_run._target_=fleet_console_measure.PrivateMeasureRunner",
                       "system.measure_run.run_uri=${system.s3_base_directory}",
                       f"++system.measure_run.run_id={self.run_id}", f"++system.measure_run.sha={self.sha}",
                       f"++system.measure_run.output_file={self.run_dir / 'measurement.json'}"]
        if self.uses_mlsc:
            values.extend(mlsc_url_overrides(self.mlsc_base_url))
        return values

    def overrides(self, steps: list[str]) -> list[str]:
        return [*self.service_overrides(), "main.run=[" + ",".join(steps) + "]"]

    def argv(self, steps: list[str], print_config: bool = False) -> list[str]:
        args = [str(self.exp)] + (["--print-config"] if print_config else [])
        for value in self.overrides(steps):
            args += ["-o", value]
        return fleet_argv(self.worktree, *args)

    def read_version_id(self) -> int | None:
        try:
            return int(self.version_id_file.read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            return None
