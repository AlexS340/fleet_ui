"""Уровни reasoning из каталога модели и поля соответствующих агентов Harbor."""

import re

EFFORTS = ("none", "minimal", "low", "medium", "high", "xhigh", "max")
_STANDARD = ("low", "medium", "high")
_UAG = "kwargs.gc_cli_config.chat_completion_kwargs"


def router_efforts(item: dict) -> tuple[str, ...]:
    info = item.get("reasoning")
    if not isinstance(info, dict) or "supported_efforts" not in info:
        return ()
    if "mandatory" in info and not isinstance(info["mandatory"], bool):
        return ()
    values = info["supported_efforts"]
    if values is None:
        values = EFFORTS
    if not isinstance(values, (tuple, list)):
        return ()
    return tuple(e for e in EFFORTS if e in values and (e != "none" or not info.get("mandatory")))


def cluster_model(job: dict) -> tuple[str, tuple[str, ...]]:
    """Модель из образа или команды запуска MLSC независимо от её имени на шлюзе."""
    image = str(job.get("image", "")).rsplit("/", 1)[-1]
    cmd = str(job.get("cmd", ""))
    if image == "fleet-deepseek-v4-flash:0.30.0" and "model_serve" in cmd:
        return "deepseek", ("low", "high")
    if "models--deepseek-ai--DeepSeek-V4-Flash-0731/" in cmd and "--reasoning-parser deepseek_v4" in cmd:
        length = re.search(r"--max-model-len[= ]+(\d+)", cmd)
        levels = ("low", "high", "max") if length and int(length[1]) >= 393216 else ("low", "high")
        return "deepseek", levels
    if image == "fleet-glm-5.3-flash:vllm-0.32.0" and "model_serve" in cmd:
        return "glm", ("low", "high", "max")
    if "vllm serve " in cmd and "models--Qwen--Qwen3.8-27B/snapshots/" in cmd:
        return "qwen", ("low", "medium", "xhigh")
    return "", ()


def _kind(agent: dict, resolved: dict) -> str:
    if not isinstance(agent, dict):
        return ""
    if agent.get("import_path") == "adapters.gc_cli_external:GcCliExternal":
        profile = (resolved.get("harbor_agent_profiles") or {}).get("ua_v0_3")
        return "ua_v0_3" if agent == profile else "uag"
    return "" if agent.get("import_path") or agent.get("name") == "uag" else agent.get("name", "")


def _fields(kind: str, backend: str) -> dict[str, str]:
    """Пустое значение заменяется выбранным уровнем, true включает thinking у DeepSeek."""
    if kind == "ua_v0_3":
        kind = "uag"
    if backend == "openrouter":
        if kind == "uag":
            return {_UAG + ".reasoning.effort": ""}
        if kind == "terminus-2":
            return {"kwargs.llm_call_kwargs.extra_body.reasoning.effort": ""}
        if kind in {"openhands", "codex"}:
            return {"kwargs.reasoning_effort": ""}
        if kind == "opencode":
            return {"kwargs.variant": ""}
    elif backend in {"deepseek", "qwen", "glm"}:
        if kind == "openhands" and backend in {"qwen", "glm"}:
            return {"kwargs.reasoning_effort": ""}
        if kind not in {"uag", "terminus-2"}:
            return {}
        prefix = (_UAG if kind == "uag" else "kwargs.llm_call_kwargs.extra_body") + ".chat_template_kwargs."
        fields = {prefix + "reasoning_effort": ""}
        switch = {"deepseek": "thinking", "qwen": "enable_thinking"}.get(backend)
        if switch:
            fields[prefix + switch] = "true"
        return fields
    return {}


def _jobs(resolved: dict):
    yield resolved.get("harbor_job") or {}
    materialize = (resolved.get("system") or {}).get("materialize") or {}
    if "job_source" in materialize:
        yield (materialize["job_source"] or {}).get("config") or {}
    for job in materialize.get("additional_jobs") or []:
        yield (job.get("job_source") or {}).get("config") or {}


def options(resolved: dict, model_efforts: tuple[str, ...], backend: str) -> tuple[tuple[str, ...], tuple[str, ...]]:
    agents = (resolved.get("harbor_job") or {}).get("agents") or []
    if not agents or not all(isinstance(a, dict) for a in agents):
        return (), ()
    kinds = tuple(_kind(a, resolved) for a in agents)
    if any(tuple(_kind(a, resolved) for a in job.get("agents") or []) != kinds for job in _jobs(resolved)):
        return (), ()
    levels = set(model_efforts)
    for agent, kind in zip(agents, kinds):
        if not _fields(kind, backend):
            return (), ()
        if kind in {"openhands", "codex"}:
            levels.intersection_update(_STANDARD)
        if kind == "opencode":
            # --variant имеет смысл только для варианта, объявленного у данной модели провайдера.
            provider, _, model = str(agent.get("model_name", "")).partition("/")
            cfg = (agent.get("kwargs") or {}).get("opencode_config") or {}
            variants = cfg.get("provider", {}).get(provider, {}).get("models", {}).get(model, {}).get("variants", {})
            levels.intersection_update(k for k, v in variants.items() if isinstance(v, dict) and v.get("reasoningEffort") == k)
    return tuple(e for e in EFFORTS if e in levels), kinds


def overrides(effort: str, kinds: tuple[str, ...], backend: str) -> list[str]:
    if not effort:
        return []
    if effort not in EFFORTS or not kinds or not all(_fields(k, backend) for k in kinds):
        raise ValueError("Уровень reasoning_effort недоступен для выбранных агентов")
    values = []
    for index, kind in enumerate(kinds):
        # Hydra при записи в список заменяет узел-интерполяцию словарём и теряет имя агента.
        base = "harbor_agent_profiles.ua_v0_3" if kind == "ua_v0_3" else f"harbor_job.agents.{index}"
        values.extend(f"++{base}.{key}={constant or effort}" for key, constant in _fields(kind, backend).items())
    return values


def applied(effort: str, kinds: tuple[str, ...], backend: str, resolved: dict) -> bool:
    """Сверить фактических агентов основной и дополнительных материализаций после overrides."""
    for job in _jobs(resolved):
        agents = job.get("agents") or []
        if tuple(_kind(a, resolved) for a in agents) != kinds:
            return False
        for agent, kind in zip(agents, kinds):
            for path, constant in _fields(kind, backend).items():
                value = agent
                for key in path.split("."):
                    value = value.get(key) if isinstance(value, dict) else None
                if value != (True if constant == "true" else effort):
                    return False
    return True
