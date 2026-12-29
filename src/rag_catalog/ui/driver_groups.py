"""Organization directory and explicit dated confirmation of driver jobs."""

from datetime import date

from nicegui import ui

from .list_table import ListTable, display


def _columns(**fields):
    return [dict(name=k, field=k, label=v, align="left") for k, v in fields.items()]


async def manage_driver_groups(journal, call, scope):
    groups = {}
    version = 0
    loaded_day = None

    def report(error):
        ui.notify(str(error), type="negative", close_button="Закрыть")

    def selected():
        suggested.set_enabled(bool(people.selected) and all(
            r["suggestion"] and not r["review"] for r in people.selected))

    def pick_suggestions():
        people.selected = [r for r in people.filtered_rows if r["suggestion"] and not r["review"]]
        people.update()
        selected()
        if not people.selected:
            ui.notify("В этом списке нет однозначных предложений", type="info")

    async def load():
        nonlocal version, loaded_day
        version += 1
        request, day = version, since.value
        loaded_day = None
        people.rows = []
        try:
            directory = await call(journal.driver_groups, scope)
            rows = await call(journal.driver_group_roster, scope, day) if day else []
        except Exception as exc:
            if request == version:
                report(exc)
            return
        if request != version or modal.is_deleted:
            return
        groups.clear()
        groups.update({g["id"]: g["name"] for g in directory})
        catalog.rows = [dict(g, state="Архив" if g["archived"] else "Действует") for g in directory]
        if not day:
            summary.set_text("Укажите дату назначения")
            return
        for r in rows:
            r.update(current=groups.get(r["driver_group"], "Без группы"),
                     proposal=groups.get(r["suggestion"], "—"),
                     check="Проверить" if r["review"] else "Предложено" if r["suggestion"]
                     else "Назначено" if r["driver_group"] else "Нет данных")
        people.rows = rows
        loaded_day = day
        summary.set_text(f'Без группы {sum(not r["driver_group"] for r in rows)} · '
                         f'Предложено {sum(r["check"] == "Предложено" for r in rows)} · '
                         f'Проверить {sum(r["review"] for r in rows)}')

    def edit_group(row=None):
        old = row or {}

        async def save():
            apply.disable()
            try:
                await call(journal.save_driver_group, scope, name.value, group_id=old.get("id"),
                           revision=old.get("revision"), archived=archive.value, title=title.value)
                editor.close()
                await load()
            except Exception as exc:
                report(exc)
                apply.enable()

        with ui.dialog() as editor, ui.card().classes("w-[440px] max-w-full"):
            ui.label("Группа водителей" if row else "Новая группа").classes("text-lg font-semibold")
            name = ui.input("Название группы", value=old.get("name", "")).props("maxlength=80").classes("w-full")
            title = ui.input("Должность в квитке", value=old.get("title", ""),
                             placeholder="Например, машинист экскаватора").props("maxlength=100").classes("w-full")
            archive = ui.checkbox("В архиве", value=bool(old.get("archived")))
            archive.set_visibility(bool(row))
            with ui.row().classes("w-full justify-end"):
                ui.button("Отмена", on_click=editor.close).props("flat no-caps")
                apply = ui.button("Сохранить", icon="save", on_click=save).props("no-caps")
        editor.on("hide", editor.delete)
        editor.open()

    def confirm(proposals=False):
        day = loaded_day
        if not day or day != since.value:
            ui.notify("Проверьте дату и обновите список", type="warning")
            return
        chosen = list(people.selected)
        if not chosen or (proposals and any(not r["suggestion"] or r["review"] for r in chosen)):
            ui.notify("Проверьте выбранные строки", type="warning")
            return

        async def assign():
            if not proposals and choice.value is None:
                ui.notify("Выберите группу или «Без группы»", type="warning")
                return
            changes = [(r["employee"], r["suggestion"] if proposals else choice.value, r["driver_group"])
                       for r in chosen if proposals or r["driver_group"] != choice.value]
            if not changes:
                ui.notify("Эта группа уже назначена", type="info")
                return
            apply.disable()
            try:
                count = await call(journal.set_driver_groups, scope, day, changes)
                preview.close()
                ui.notify(f"Обновлено сотрудников: {count}", type="positive")
                await load()
            except Exception as exc:
                report(exc)
                apply.enable()

        with ui.dialog() as preview, ui.card().classes("w-[760px] max-w-full"):
            ui.label("Подтверждение назначений").classes("text-lg font-semibold")
            ui.label(f"Выбрано сотрудников: {len(chosen)}. С {display(day)} группа влияет на расчёт ремонта "
                     "до следующего назначения.")
            if not proposals:
                options = {r["id"]: r["name"] for r in catalog.rows if not r["archived"]}
                choice = ui.select({**options, "": "Без группы"}, label="Группа водителей",
                                   with_input=True).classes("w-full")
            columns = _columns(name="Сотрудник", current="На выбранную дату")
            if proposals:
                columns.extend(_columns(proposal="Предложение", source="Основание"))
            ListTable(rows=chosen, columns=columns, row_key="employee", pagination=10).props("wrap-cells")
            with ui.row().classes("rag-page-tools sticky bottom-0 w-full justify-end"):
                ui.button("Отмена", on_click=preview.close).props("flat no-caps")
                apply = ui.button("Подтвердить", icon="check", on_click=assign).props("no-caps")
        preview.on("hide", preview.delete)
        preview.open()

    with ui.dialog() as modal, ui.card().classes("w-[1100px] gap-3").style("max-width:96vw"):
        with ui.row().classes("w-full items-center"):
            ui.label("Группы водителей").classes("text-xl font-semibold mr-auto")
            ui.button("Закрыть", on_click=modal.close).props("flat no-caps")
        with ui.tabs().props("align=left no-caps").classes("w-full") as tabs:
            jobs = ui.tab("Назначения")
            directory = ui.tab("Справочник")
        with ui.tab_panels(tabs, value=jobs).classes("w-full bg-transparent"):
            with ui.tab_panel(jobs).classes("p-0 gap-2"):
                with ui.row().classes("items-center w-full"):
                    since = ui.input("Действует с", value=date.today().isoformat()).props("type=date stack-label")
                    since.on_value_change(load)
                    summary = ui.label().classes("rag-meta mr-auto")
                    ui.button("Выбрать предложения", icon="checklist", on_click=pick_suggestions).props(
                        "outline no-caps").tooltip("На всех страницах с учётом фильтров, кроме строк «Проверить»")
                ui.label("До подтверждения группы не меняются. Для строк «Проверить» выберите группу вручную.").classes(
                    "text-sm rag-meta")
                people = ListTable(rows=[], row_key="employee", selection="multiple", group_by="current",
                                   on_select=selected, columns=_columns(name="Сотрудник", current="Группа", since="С",
                                   proposal="Предложение", check="Статус", origin="Источник", source="Основание",
                                   categories="Категории"))
                people.props("wrap-cells")
                people.on_edit(lambda: confirm())
                with people.selection_bar():
                    ui.button("Назначить группу", icon="group", on_click=lambda: confirm()).props("outline no-caps")
                    suggested = ui.button("Применить предложения", icon="done_all",
                                          on_click=lambda: confirm(True)).props("no-caps")
            with ui.tab_panel(directory).classes("p-0 gap-2"):
                ui.button("Добавить группу", icon="add", on_click=lambda: edit_group()).props("no-caps")
                catalog = ListTable(rows=[], columns=_columns(name="Название", title="Должность в квитке", state="Статус"),
                                    row_key="id", selection="single")
                catalog.on_edit(lambda: edit_group(catalog.selected[0]))
                with catalog.selection_bar():
                    ui.button("Изменить группу", icon="edit", on_click=lambda: edit_group(
                        catalog.selected[0])).props("no-caps")
    await load()
    await modal
    modal.delete()
