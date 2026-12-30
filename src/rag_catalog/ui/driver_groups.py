"""Organization directory and explicit dated confirmation of positions."""

from datetime import date

from nicegui import ui

from rag_catalog.core.shift_operations import number
from rag_catalog.core.shift_payroll import PAY_DAYS

from .list_table import ListTable, display
from .shift_pay_reports import rub

DAY_OPTIONS = {0: "По категории", **PAY_DAYS}


def _columns(**fields):
    return [dict(name=k, field=k, label=v, align="left") for k, v in fields.items()]


def _report(error):
    ui.notify(str(error), type="negative", close_button="Закрыть")


def position_directory(journal, call, default_scope, *, organizations=None, on_saved=None):
    """Render the common position table and editor, returning a loader for the host tab."""
    version = 0
    can_price = False

    async def load():
        nonlocal version, can_price
        version += 1
        request = version
        scope = journal_field.value if journal_field else default_scope
        catalog.rows = []
        create.disable()
        if not scope:
            return
        try:
            directory = await call(journal.driver_groups, scope, terms_on=terms_date.value)
        except Exception as exc:
            if request == version:
                _report(exc)
            return
        if request != version or catalog.is_deleted:
            return
        can_price = any("terms" in g for g in directory)
        terms_date.set_visibility(can_price)
        columns = _columns(name="Должность")
        if any(g["title"] != g["name"] for g in directory):
            columns.extend(_columns(slip_title="В квитке"))
            for g in directory:
                g["slip_title"] = g["title"] if g["title"] != g["name"] else "—"
        if can_price:
            columns.extend(_columns(pay_day="День выплаты", method="Оплата", rate="За выход, ₽", start="Условия с"))
            for g in directory:
                terms = g["terms"]
                g.update(pay_day=DAY_OPTIONS[terms["pay_day"]],
                         method="За выход" if terms["per_shift"] else "Обычный расчёт",
                         rate=rub(terms["shift_cents"]) if terms["shift_cents"] else
                         "Укажите ставку" if terms["per_shift"] else "—", start=terms["since"] or "—")
        columns.extend(_columns(state="Статус"))
        catalog.columns = columns
        catalog.rows = [dict(g, state="Архив" if g["archived"] else "Действует") for g in directory]
        create.enable()

    def edit_group(row=None):
        scope = journal_field.value if journal_field else default_scope
        old = row or {}
        pricing = can_price
        original = old.get("terms", dict(pay_day=0, per_shift=False, shift_cents=None, since=""))
        as_of = terms_date.value

        def changes():
            if not pricing:
                return None
            per_shift = method.value == "shift"
            price = None
            if per_shift and rate.value.strip():
                price = int(100 * number(rate.value.strip(), 2, 9999999, "Укажите ставку за выход с точностью до копейки"))
            terms = dict(since=start.value, pay_day=pay_day.value, per_shift=per_shift, shift_cents=price)
            return None if terms == dict(original, since=as_of) else terms

        async def save():
            apply.disable()
            try:
                terms = changes()
                await call(journal.save_driver_group, scope, name.value, group_id=old.get("id"),
                           revision=old.get("revision"), archived=archive.value,
                           title=title.value if custom_title.value else name.value, terms=terms)
                editor.close()
                if terms and terms_date.value != terms["since"]:
                    terms_date.set_value(terms["since"])
                else:
                    await load()
                if on_saved:
                    await on_saved()
            except Exception as exc:
                _report(exc)
                apply.enable()

        with ui.dialog() as editor, ui.card().classes("w-[440px] max-w-full"):
            ui.label("Изменить должность" if row else "Новая должность").classes("text-lg font-semibold")
            name = ui.input("Должность", value=old.get("name", "")).props("maxlength=80").classes("w-full")
            custom_title = ui.checkbox("Другое название в квитке", value=bool(row and old["title"] != old["name"]))
            title = ui.input("Должность в квитке", value=old.get("title", ""),
                             placeholder="Например, машинист экскаватора").props("maxlength=100").classes("w-full")
            title.bind_visibility_from(custom_title, "value")
            custom_title.on_value_change(lambda e: title.set_value(name.value) if e.value and not title.value else None)
            if pricing:
                ui.separator()
                with ui.row().classes("w-full gap-3"):
                    pay_day = ui.select(DAY_OPTIONS, label="День выплаты", value=original["pay_day"]).classes("grow w-40")
                    start = ui.input("Условия с", value=as_of).props("type=date stack-label").classes("grow w-40")
                method = ui.radio({"normal": "Обычный расчёт", "shift": "За выход"},
                                  value="shift" if original["per_shift"] else "normal").props("inline")
                rate = ui.input("Ставка за выход, ₽", value=rub(original["shift_cents"]) if original["shift_cents"]
                                else "").props("inputmode=decimal").classes("w-full")
                rate.bind_visibility_from(method, "value", backward=lambda v: v == "shift")
                warning = ui.label("Пока ставка не указана, сумма за выход не рассчитана.").classes("text-sm rag-meta")
                def show_warning():
                    warning.set_visibility(method.value == "shift" and not rate.value.strip())
                method.on_value_change(show_warning)
                rate.on_value_change(show_warning)
                show_warning()
                if original["since"]:
                    ui.label(f'Показанные условия действуют с {display(original["since"])}.').classes("text-sm rag-meta")
                ui.label("Личные настройки дня выплаты и способа оплаты имеют приоритет. "
                         "Новые условия действуют с указанной даты.").classes("text-sm rag-meta")
            archive = ui.checkbox("В архиве", value=bool(old.get("archived")))
            archive.set_visibility(bool(row))
            with ui.row().classes("w-full justify-end"):
                ui.button("Отмена", on_click=editor.close).props("flat no-caps")
                apply = ui.button("Сохранить", icon="save", on_click=save).props("no-caps")
        editor.on("hide", editor.delete)
        editor.open()

    with ui.row().classes("w-full items-center"):
        journal_field = None
        if organizations and len(organizations) > 1:
            journal_field = ui.select(organizations, label="Организация журнала", value=default_scope,
                                      on_change=load).classes("grow min-w-44")
        create = ui.button("Добавить должность", icon="add", on_click=lambda: edit_group()).props("no-caps")
        create.disable()
        terms_date = ui.input("Условия на дату", value=date.today().isoformat()).props("type=date stack-label")
        terms_date.set_visibility(False)
        terms_date.on_value_change(load)
        ui.button(icon="refresh", on_click=load).props('flat aria-label="Обновить должности"').tooltip("Обновить должности")
    catalog = ListTable(rows=[], columns=_columns(name="Должность", state="Статус"),
                        row_key="id", selection="single").props("wrap-cells")
    catalog.on_edit(lambda: edit_group(catalog.selected[0]))
    with catalog.selection_bar():
        ui.button("Изменить должность", icon="edit", on_click=lambda: edit_group(
            catalog.selected[0])).props("no-caps")
    return load


async def manage_driver_groups(journal, call, scope, *, assignments=False):
    groups = {}
    version = 0
    loaded_day = None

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
                _report(exc)
            return
        if request != version or modal.is_deleted:
            return
        groups.clear()
        groups.update({g["id"]: g["name"] for g in directory if not g["archived"]})
        names = {g["id"]: g["name"] for g in directory}
        if not day:
            summary.set_text("Укажите дату назначения")
            return
        for r in rows:
            r.update(current=names.get(r["driver_group"], "Без должности"),
                     proposal=names.get(r["suggestion"], "—"),
                     check="Проверить" if r["review"] else "Предложено" if r["suggestion"]
                     else "Назначено" if r["driver_group"] else "Нет данных")
        people.rows = rows
        loaded_day = day
        summary.set_text(f'Без должности {sum(not r["driver_group"] for r in rows)} · '
                         f'Предложено {sum(r["check"] == "Предложено" for r in rows)} · '
                         f'Проверить {sum(r["review"] for r in rows)}')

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
                ui.notify("Выберите должность или «Без должности»", type="warning")
                return
            changes = [(r["employee"], r["suggestion"] if proposals else choice.value, r["driver_group"])
                       for r in chosen if proposals or r["driver_group"] != choice.value]
            if not changes:
                ui.notify("Эта должность уже назначена", type="info")
                return
            apply.disable()
            try:
                count = await call(journal.set_driver_groups, scope, day, changes)
                preview.close()
                ui.notify(f"Обновлено сотрудников: {count}", type="positive")
                await load()
            except Exception as exc:
                _report(exc)
                apply.enable()

        with ui.dialog() as preview, ui.card().classes("w-[760px] max-w-full"):
            ui.label("Подтверждение назначений").classes("text-lg font-semibold")
            ui.label(f"Выбрано сотрудников — {len(chosen)}. С {display(day)} должность влияет на расчёт ремонта, "
                     "оплату выходов и день выплаты до следующего назначения.")
            if not proposals:
                choice = ui.select({**groups, "": "Без должности"}, label="Должность",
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

    async def switch_tab(event):
        if event.value == jobs.props["name"]:
            await load()
        else:
            await load_directory()

    with ui.dialog() as modal, ui.card().classes("w-[1100px] gap-3").style("max-width:96vw"):
        with ui.row().classes("w-full items-center"):
            ui.label("Должности").classes("text-xl font-semibold mr-auto")
            ui.button("Закрыть", on_click=modal.close).props("flat no-caps")
        with ui.tabs().props("align=left no-caps").classes("w-full") as tabs:
            directory = ui.tab("Справочник")
            jobs = ui.tab("Назначения")
        with ui.tab_panels(tabs, value=jobs if assignments else directory).classes("w-full bg-transparent"):
            with ui.tab_panel(directory).classes("p-0 gap-2"):
                load_directory = position_directory(journal, call, scope)
            with ui.tab_panel(jobs).classes("p-0 gap-2"):
                with ui.row().classes("items-center w-full"):
                    since = ui.input("Действует с", value=date.today().isoformat()).props("type=date stack-label")
                    since.on_value_change(load)
                    summary = ui.label().classes("rag-meta mr-auto")
                    ui.button("Выбрать предложения", icon="checklist", on_click=pick_suggestions).props(
                        "outline no-caps").tooltip("На всех страницах с учётом фильтров, кроме строк «Проверить»")
                ui.label("До подтверждения должности не меняются. Для строк «Проверить» выберите должность вручную.").classes(
                    "text-sm rag-meta")
                people = ListTable(rows=[], row_key="employee", selection="multiple", group_by="current",
                                   on_select=selected, columns=_columns(name="Сотрудник", current="Должность", since="С",
                                   proposal="Предложение", check="Статус", origin="Источник", source="Основание",
                                   categories="Категории"))
                people.props("wrap-cells")
                people.on_edit(lambda: confirm())
                with people.selection_bar():
                    ui.button("Назначить должность", icon="work_outline", on_click=lambda: confirm()).props("outline no-caps")
                    suggested = ui.button("Применить предложения", icon="done_all",
                                          on_click=lambda: confirm(True)).props("no-caps")
        tabs.on_value_change(switch_tab)
    if assignments:
        await load()
    else:
        await load_directory()
    await modal
    modal.delete()
