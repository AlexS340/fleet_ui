"""Выбор локальных YAML и привязка файлов к прямым ссылкам defaults эксперимента."""

from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import yaml
from nicegui import ui

from fleet_console.compose.reuse import dependencies
from fleet_console.fleetref.profile import CONFIGS_REL

READ_FILES = """async event => {
    const files = Array.from(event.target.files);
    event.target.value = '';
    if (!files.length) return;
    if (files.some(f => f.size > 256 * 1024)) return emit({error: 'Файл превышает 256 КиБ'});
    if (files.reduce((sum, f) => sum + f.size, 0) > 512 * 1024)
        return emit({error: 'Выберите до 512 КиБ за раз. Остальные файлы можно добавить отдельно'});
    try {
        const decoder = new TextDecoder('utf-8', {fatal: true});
        emit({files: await Promise.all(files.map(async f => ({name: f.name, text: decoder.decode(await f.arrayBuffer())})))});
    } catch {
        emit({error: 'Не удалось прочитать YAML в кодировке UTF-8'});
    }
}"""


@dataclass
class LocalYaml:
    name: str
    text: str
    root: bool


def read_files(data: dict) -> list[LocalYaml]:
    if not isinstance(data, dict):
        raise TypeError("Выберите файлы YAML")
    if data.get("error"):
        raise ValueError(str(data["error"]))
    items = data.get("files")
    if not isinstance(items, list) or not items:
        raise ValueError("Выберите файлы YAML")
    files = []
    total = 0
    for item in items:
        name, text = item["name"], item["text"]
        if not isinstance(name, str) or Path(name).suffix.lower() not in {".yaml", ".yml"} or not isinstance(text, str):
            raise ValueError("Выберите файл .yaml или .yml")
        size = len(text.encode("utf-8"))
        total += size
        if size > 256 * 1024 or total > 512 * 1024:
            raise ValueError("До 256 КиБ на файл и 512 КиБ за один выбор")
        try:
            document = yaml.safe_load(text)
        except yaml.YAMLError as exc:
            raise ValueError(f"Ошибка YAML в {name}: {getattr(exc, 'problem', None) or exc}") from exc
        if not isinstance(document, (list, dict)):
            raise TypeError(f"{name}: ожидается YAML со словарём или списком")
        files.append(LocalYaml(name, text, isinstance(document, dict) and isinstance(document.get("defaults"), list)))
    return files


def _picker(label, handler, *, multiple=False, marker=""):
    element = ui.element("input").props('type=file accept=".yaml,.yml"').classes("hidden")
    if multiple:
        element.props("multiple")
    element.on("change", handler, js_handler=READ_FILES).mark(marker)
    button = ui.button(label, icon="upload_file").props("flat no-caps")
    button.on("click", js_handler=f"() => document.getElementById('c{element.id}').click()")
    return button


def config_upload(worktree: Path, overlay: Path, authorize: Callable, apply: Callable) -> ui.button:
    def open_files(event):
        authorize()
        try:
            files = read_files(event.args)
            names = Counter(f.name for f in files)
            roots = {i: f.name if names[f.name] == 1 else f"{f.name} (файл {i + 1})" for i, f in enumerate(files) if f.root}
            if not roots:
                raise ValueError("Выберите YAML эксперимента Fleet со списком defaults")
            root = next(iter(roots)) if len(roots) == 1 else None
            if root is not None:
                dependencies(files[root].text)
        except (ValueError, KeyError, TypeError, RecursionError) as exc:
            ui.notify(str(exc), type="negative")
            return

        # Корневой YAML без локальных зависимостей сразу открывает обычное превью.
        if len(files) == 1 and all(not required or any((base / rel).is_file() for base in (worktree / CONFIGS_REL, overlay))
                                   for rel, required in dependencies(files[0].text).items()):
            apply(files[0].name, {"exp.yaml": files[0].text})
            return

        assigned: dict[str, int] = {}
        # Все назначения живут в диалоге до применения. Отмена сохраняет предыдущий черновик.
        with ui.dialog() as dialog, ui.card().classes("w-full max-w-2xl"):
            ui.label("Конфиги прогона").classes("text-lg")
            if len(roots) > 1:
                def choose_root(e):
                    nonlocal root
                    root = e.value if e.value in roots else None
                    assigned.clear()
                    render.refresh()
                ui.select(roots, label="Корневой эксперимент", on_change=choose_root).classes("w-full")

            def attach(e, rel):
                authorize()
                try:
                    file, = read_files(e.args)
                except (ValueError, KeyError, TypeError, RecursionError) as exc:
                    ui.notify(str(exc), type="negative")
                    return
                files.append(file)
                assigned[rel] = len(files) - 1
                render.refresh()

            @ui.refreshable
            def render():
                if root is None:
                    return
                experiment = files[root]
                ui.label(f"Эксперимент · {experiment.name}").classes("text-sm break-all")
                try:
                    refs = dependencies(experiment.text)
                except ValueError as exc:
                    ui.label(str(exc)).classes("text-negative")
                    return
                counts = Counter(Path(rel).stem for rel in refs)
                bundle = {"exp.yaml": experiment.text}
                ready = True
                used = {root}
                found = {}
                for rel, required in refs.items():
                    stem = Path(rel).stem
                    choices = [i for i, f in enumerate(files) if i != root and Path(f.name).stem == stem]
                    chosen = assigned.get(rel)
                    if chosen is None and len(choices) == counts[stem] == 1 and choices[0] not in assigned.values():
                        chosen = choices[0]
                    source = next((title for base, title in ((worktree / CONFIGS_REL, "Ревизия Fleet"), (overlay, "Overlay"))
                                   if (base / rel).is_file()), "")
                    if (chosen == -1 or chosen is None and not choices) and (source or not required):
                        found[rel] = source or "Необязательная ссылка"
                        continue
                    with ui.row().classes("w-full items-center gap-x-3 gap-y-1"):
                        ui.label(rel).classes("w-full sm:flex-1 min-w-0 text-sm break-all")
                        if chosen is not None and chosen >= 0:
                            bundle[rel] = files[chosen].text
                            used.add(chosen)
                            filename = files[chosen].name
                            label = "С компьютера" if filename == Path(rel).name else f"Из файла · {filename}"
                            ui.label(label).classes("text-sm opacity-80 break-all")
                        elif choices and chosen is None:
                            ready = False
                            options = {i: f"{files[i].name} (файл {i + 1})" for i in choices}
                            if source or not required:
                                options[-1] = source or "Пропустить"
                            def choose(e, path=rel):
                                if e.value in e.sender.options:
                                    assigned[path] = e.value
                                    render.refresh()
                            ui.select(options, label="Назначить файл", on_change=choose).classes("min-w-40")
                            _picker("Добавить файл…", lambda e, path=rel: attach(e, path), marker="dependency-" + rel)
                        else:
                            ready = False
                            ui.label("Нужен файл").classes("text-sm font-medium")
                            _picker("Добавить файл…", lambda e, path=rel: attach(e, path), marker="dependency-" + rel)
                if found:
                    with ui.expansion(f"Другие зависимости · {len(found)}").props("dense").classes("w-full"):
                        for rel, origin in found.items():
                            ui.label(f"{rel} · {origin}").classes("text-sm break-all")
                unused = [f.name for i, f in enumerate(files) if i not in used]
                if unused:
                    ui.label("Вне выбранного эксперимента: " + ", ".join(unused)).classes("text-xs opacity-70 break-all")

                def finish():
                    authorize()
                    if ready and dialog.value and apply(experiment.name, bundle):
                        dialog.close()

                ui.button("Собрать превью", on_click=finish).props("unelevated no-caps").set_enabled(ready)

            render()
            ui.button("Отмена", on_click=dialog.close).props("flat no-caps")
        dialog.on("hide", dialog.delete)
        dialog.open()

    return _picker("Загрузить конфиги…", open_files, multiple=True, marker="experiment-file")
