"""Private, append-only discussions for journal cards."""

from datetime import datetime

from nicegui import ui


def comment_button(journal, call, report, org, kind, key, title):
    async def open_thread():
        await show_comments(journal, call, report, org, kind, key, title)

    return ui.button("Комментарии", icon="forum", on_click=open_thread).props("flat no-caps")


async def show_comments(journal, call, report, org, kind, key, title):
    busy = False
    cursor = None

    async def load(older=False, post=False):
        nonlocal busy, cursor
        if busy:
            return
        busy = True
        for item in (send, more, refresh, draft):
            item.disable()
        try:
            if post:
                await call(journal.add_comment, org, kind, key, draft.value)
                draft.set_value("")
            page = await call(journal.comments, org, kind, key, before=cursor if older else None)
            if thread.is_deleted:
                return
            if not older:
                history.clear()
                cursor = None
            with history:
                if not page["items"] and not older:
                    ui.label("Пока нет комментариев").classes("text-sm text-grey")
                for entry in page["items"]:
                    cursor = entry["id"]
                    when = datetime.fromisoformat(entry["created_at"]).astimezone()
                    name = entry["author_name"]
                    if name != entry["author"]:
                        name += f' ({entry["author"]})'
                    with ui.column().classes("w-full gap-1"):
                        with ui.row().classes("w-full gap-2 justify-between text-sm"):
                            ui.label(name).classes("font-semibold break-all")
                            ui.label(when.strftime("%d.%m.%Y %H:%M %z")).classes("opacity-75")
                        ui.label(entry["body"]).classes("whitespace-pre-wrap w-full").style("overflow-wrap:anywhere")
                    ui.separator()
            more.set_visibility(page["more"])
        except Exception as exc:
            if not thread.is_deleted:
                if isinstance(exc, PermissionError):
                    thread.close()
                report(exc)
        finally:
            busy = False
            if not thread.is_deleted:
                for item in (send, more, refresh, draft):
                    item.enable()

    with ui.dialog().classes("print-hide") as thread, ui.card().classes(
            "w-full max-w-xl gap-3 print-hide").style("background: var(--rag-surface-strong)"):
        with ui.row().classes("w-full items-center justify-between"):
            ui.label("Внутренние комментарии").classes("text-lg font-semibold")
            refresh = ui.button(icon="refresh", on_click=lambda: load()).props(
                'flat round aria-label="Обновить комментарии"').tooltip("Обновить комментарии")
        ui.label(title).classes("text-sm w-full break-words")
        with ui.column().classes("w-full overflow-auto gap-2").style("max-height:40vh"):
            history = ui.column().classes("w-full gap-3")
            more = ui.button("Показать предыдущие", on_click=lambda: load(older=True)).props("flat no-caps")
            more.set_visibility(False)
        draft = ui.textarea("Новый комментарий").classes("w-full").props("outlined rows=3 maxlength=4000")
        with ui.row().classes("w-full justify-end"):
            ui.button("Закрыть", on_click=thread.close).props("flat no-caps")
            send = ui.button("Добавить", icon="send", on_click=lambda: load(post=True)).props("no-caps")
    thread.on("hide", thread.delete)
    thread.open()
    await load()
