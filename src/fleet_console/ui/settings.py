"""Страница «Настройки»: поля Settings и кнопка «Сохранить»."""

from __future__ import annotations

from nicegui import ui

from fleet_console.context import AppContext
from fleet_console.ui.header import build_header


def settings_page(ctx: AppContext) -> None:
    build_header(ctx)
    s = ctx.settings
    with ui.column().classes("w-full max-w-3xl mx-auto p-4 gap-2"):
        ui.label("Настройки").classes("text-xl")
        ui.label("Личный ключ OpenRouter").classes("text-lg")
        keys = ctx.benches.openrouter_keys
        token = ui.input("Новый API-ключ", password=True).props("autocomplete=new-password").classes("w-full")

        def refresh_key() -> None:
            present = bool(keys.get(ctx.access.id))
            key_status.set_text("Ключ сохранён" if present else "Ключ ещё не задан")
            remove_key.set_visibility(present)

        def save_key() -> None:
            try:
                keys.save(ctx.access.id, token.value or "")
            except ValueError as exc:
                ui.notify(str(exc), type="negative")
                return
            token.set_value("")
            refresh_key()

        def delete_key() -> None:
            keys.remove(ctx.access.id)
            token.set_value("")
            refresh_key()

        with ui.row().classes("items-center"):
            ui.button("Сохранить ключ", on_click=save_key).props("unelevated no-caps")
            remove_key = ui.button("Удалить ключ", on_click=delete_key).props("flat no-caps")
            key_status = ui.label().classes("text-sm")
        refresh_key()
        if not ctx.access.admin:
            return
        ui.separator()
        ui.label("Настройки сервиса").classes("text-lg")
        remote = ui.input("Remote fleet", value=s.fleet_remote).classes("w-full")
        contexts = ui.input("Разрешённые kube context, через запятую", value=", ".join(s.allowed_contexts)).classes("w-full")
        namespace = ui.input("Namespace прогонов", value=s.namespace).classes("w-full")
        ssh_host = ui.input("ssh host бастиона (пусто — сервис не управляет сессией)", value=s.bastion.ssh_host).classes("w-full")
        socks = ui.input("SOCKS-прокси для uv sync при ошибке прямого подключения", value=s.bastion.socks_proxy).classes("w-full")
        with ui.row().classes("gap-4 flex-wrap"):
            auto_fetch = ui.number("Авто-fetch, минут (0 — выключен)", value=s.auto_fetch_minutes, min=0, precision=0).classes("w-64 max-w-full")
            ttl = ui.number("TTL worktree, дней", value=s.worktree_ttl_days, min=1, precision=0)
        datasets_root = ui.input("Корень датасетов Harbor (FLEET_DATASETS_ROOT; пусто — из окружения сервиса)", value=s.datasets_root).classes("w-full")
        s3_profile = ui.input("Профиль ключей S3 для чтения из сервиса (AWS_*_<профиль>: список файлов прогона, скачивание датасетов)", value=s.s3_read_profile).classes("w-full")
        s3_write = ui.input("Профиль ключей S3 для загрузки задач и публикации в Benchboard", value=s.s3_write_profile).classes("w-full")
        with ui.row().classes("gap-4 flex-wrap"):
            requeue = ui.number("Раундов requeue упавших", value=s.bench.requeue_rounds, min=0, max=3, precision=0).classes("w-48 max-w-full")
            attention = ui.number("Автогашение без ответа, мин (0 — нет)", value=s.bench.attention_minutes, min=0, precision=0).classes("w-72 max-w-full")
            poll = ui.number("Опрос прогона, с", value=s.bench.poll_seconds, min=5, precision=0)
        with ui.expansion("Квоты и хранение результатов").classes("w-full"):
            with ui.row().classes("gap-4 flex-wrap"):
                user_runs = ui.number("Заявок на пользователя", value=s.quotas.user_runs, min=1, precision=0)
                total_runs = ui.number("Заявок всего", value=s.quotas.total_runs, min=1, precision=0)
                user_gpus = ui.number("GPU на пользователя", value=s.quotas.user_gpus, min=1, precision=0)
                total_gpus = ui.number("GPU всего", value=s.quotas.total_gpus, min=1, precision=0)
            private_s3 = ui.input("Закрытый S3-корень результатов", value=s.results.private_s3_root).classes("w-full")
            catalog = ui.input("S3-корень общего каталога Benchboard", value=s.results.benchboard_catalog).classes("w-full")
            shared_bucket = ui.checkbox("Разрешить общий бакет Fleet, если закрытый путь пуст", value=s.results.allow_shared_bucket)
            ui.label("Артефакты в общем бакете доступны тем, у кого уже есть права на чтение в S3.").classes("text-sm opacity-70")
        ui.label(
            f"Настройки: {ctx.paths.settings_file} · Данные сервиса: {ctx.paths.home}"
        ).classes("text-sm opacity-70 break-all")

        def save() -> None:
            ctx.access.require_admin()
            s.fleet_remote = remote.value.strip()
            s.allowed_contexts = [c.strip() for c in contexts.value.split(",") if c.strip()]
            s.namespace = namespace.value.strip()
            s.bastion.ssh_host = ssh_host.value.strip()
            s.bastion.socks_proxy = socks.value.strip()
            s.auto_fetch_minutes = int(auto_fetch.value or 0)
            s.worktree_ttl_days = int(ttl.value or 1)
            s.datasets_root = datasets_root.value.strip()
            s.s3_read_profile = s3_profile.value.strip() or "gcvmfleet"
            s.s3_write_profile = s3_write.value.strip() or "gcvmfleet"
            s.bench.requeue_rounds = int(requeue.value or 0)
            s.bench.attention_minutes = int(attention.value or 0)
            s.bench.poll_seconds = int(poll.value or 20)
            for name, element in (("user_runs", user_runs), ("total_runs", total_runs), ("user_gpus", user_gpus), ("total_gpus", total_gpus)):
                setattr(s.quotas, name, max(1, int(element.value or 1)))
            s.results.private_s3_root = private_s3.value.strip().rstrip("/")
            s.results.benchboard_catalog = catalog.value.strip().rstrip("/")
            s.results.allow_shared_bucket = shared_bucket.value
            s.save(ctx.paths)
            ui.notify("Сохранено. Пробросы и зеркало применят новые значения после перезапуска сервиса.")

        ui.button("Сохранить настройки сервиса", on_click=save).props("unelevated no-caps")
