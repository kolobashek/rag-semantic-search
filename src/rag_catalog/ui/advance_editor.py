"""Correct a manually issued advance without changing the employee's pay schedule."""

from datetime import date

from nicegui import ui

from rag_catalog.core.shift_operations import number
from rag_catalog.core.shift_payroll import ADVANCE_TYPES, DuplicateAdvance, payday

from .list_table import display
from .shift_pay_reports import rub, short_date, short_month


def edit_issued_advance(row, save, save_buttons):
    with ui.dialog() as modal, ui.card().classes("w-full max-w-xl gap-3"):
        with ui.column().classes("gap-1"):
            ui.label("Изменить аванс").classes("text-lg font-semibold")
            ui.label(row["name"]).classes("font-medium")
        with ui.row().classes("w-full items-center gap-3"):
            issued = ui.input("Дата выдачи", value=row["issued_on"]).props(
                f"type=date max={date.today()} stack-label").classes("flex-1 min-w-36")
            amount = ui.input("Сумма, ₽", value=rub(row["cents"])).props(
                "inputmode=decimal").classes("flex-1 min-w-28")
            channel = ui.toggle(ADVANCE_TYPES, value=row["type_id"]).props("no-caps")
        journal = ui.label().classes("rag-meta text-sm")
        ui.separator()
        with ui.row().classes("w-full items-center gap-3"):
            month = ui.input("Расчётный месяц", value=row["since"]).props(
                "type=month stack-label").classes("flex-1 min-w-40")
            payment = ui.input("Дата выплаты", value=row["pay_date"]).props(
                "type=date stack-label").classes("flex-1 min-w-36")
        with ui.column().classes("w-full gap-1"):
            preview = ui.label().classes("font-medium").props("role=status")
            ui.label("Дата выплаты относится только к этому авансу. График сотрудника не изменится.").classes(
                "rag-meta text-sm")
        basis = ui.input("Основание", value=row["basis"]).props("maxlength=300").classes("w-full")
        reason = ui.input("Причина исправления", placeholder="Необязательно").props(
            "maxlength=300").classes("w-full")
        repeat = ui.checkbox("Это отдельная повторная выдача")
        suggested = row["pay_date"]

        def update():
            repeat.set_value(False)
            repeat.set_visibility(False)
            if not issued.value:
                journal.set_text("Укажите дату выдачи.")
                preview.set_text("")
                return
            try:
                journal.set_text(f"По дате выдачи аванс попадёт в журнал за {short_month(issued.value[:7])}.")
                if not month.value or not payment.value:
                    raise ValueError
                if payment.value < issued.value:
                    preview.set_text("Дата выплаты не может быть раньше даты выдачи.")
                    return
                total = number(amount.value, 2, 999999999, "Сумма")
                before = (f"Снять удержание {rub(row['cents'])} ₽ за {short_month(row['since'])}. "
                          if month.value != row["since"] else "")
                preview.set_text(f"{before}Вычесть {total:.2f} ₽ из зарплаты за {short_month(month.value)} "
                                 f"· выплата {short_date(payment.value)}")
            except ValueError:
                preview.set_text("Проверьте даты, расчётный месяц и сумму.")

        def change_month():
            nonlocal suggested
            try:
                target = row["pay_date"] if month.value == row["since"] else payday(month.value, row["pay_day"])
            except (ValueError, OverflowError):
                update()
                return
            if not payment.value or payment.value == suggested:
                payment.set_value(target)
            suggested = target
            update()

        month.on_value_change(change_month)
        for field in (issued, payment, amount, channel, basis, reason):
            field.on_value_change(update)
        update()

        async def submit():
            try:
                await save(issued_on=issued.value, month=month.value, pay_date=payment.value, amount=amount.value,
                           channel=channel.value, basis=basis.value, reason=reason.value, allow_duplicate=repeat.value)
            except DuplicateAdvance:
                repeat.set_visibility(True)
                raise

        save_buttons(modal, submit, "Сохранить изменения")
    modal.open()


def show_advance_history(versions):
    latest = versions[-1]
    with ui.dialog() as modal, ui.card().classes("w-full max-w-xl gap-3"):
        with ui.row().classes("w-full items-center justify-between"):
            ui.label("История аванса").classes("text-lg font-semibold")
            ui.button("Закрыть", on_click=modal.close).props("flat no-caps")
        ui.label(latest["name"]).classes("font-medium")
        for row in reversed(versions):
            ui.separator()
            status = "Заменён" if row != latest else "Отменён" if row["stopped"] else "Действует"
            with ui.column().classes("w-full gap-1 break-words"):
                ui.label(f"{status} · {row['label']} · {rub(row['cents'])} ₽").classes("font-medium")
                ui.label(f"Выдан {short_date(row['issued_on'])} · зарплата за {short_month(row['since'])} "
                         f"· выплата {short_date(row['pay_date'])}")
                if row["basis"]:
                    ui.label(f"Основание — {row['basis']}")
                if row["reason"]:
                    ui.label(f"Причина исправления — {row['reason']}")
                ui.label(f"{row['actor']} · {display(row['stamp'])} UTC").classes("rag-meta text-sm")
                if row == latest and row["stopped"]:
                    ui.label(f"Отменил {row['stopped_by']} · {display(row['stopped_at'])} UTC").classes("rag-meta text-sm")
    modal.on("hide", modal.delete)
    modal.open()
