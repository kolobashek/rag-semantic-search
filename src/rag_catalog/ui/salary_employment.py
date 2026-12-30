"""Employment history shared by salary settings and the attendance sheet."""

from nicegui import ui

from rag_catalog.core.shift_payroll import MonthlyPayroll

from .shift_pay_reports import short_date, short_month


def _period_label(row):
    end = short_date(row["dismissed_on"]) if row["dismissed_on"] else "по настоящее время"
    return f"{row['employer']} · {short_date(row['hired_on'])} – {end}"


async def add_salary_employer(service, call, report, scope):
    try:
        journals = await call(service.organizations)
        if scope not in journals:
            raise PermissionError("Журнал недоступен")
    except Exception as exc:
        report(exc)
        return None

    async def submit():
        if not create.enabled:
            return
        create.disable()
        cancel.disable()
        try:
            employer = await call(service.create_employer, scope, name.value)
            dialog.submit(employer)
        except ValueError as exc:
            error.set_text(str(exc))
            error.set_visibility(True)
        except Exception as exc:
            report(exc)
        finally:
            create.enable()
            cancel.enable()

    with ui.dialog().props("persistent") as dialog, ui.card().classes("w-full max-w-md"):
        ui.label("Новая организация").classes("text-lg")
        ui.label(f"Работодатель появится в справочнике журнала «{journals[scope]}».").classes("rag-meta")
        name = ui.input("Название организации").props("autofocus maxlength=200").classes("w-full")
        name.on("keydown.enter", submit)
        error = ui.label().classes("text-negative text-sm")
        error.set_visibility(False)
        with ui.row().classes("w-full justify-end"):
            cancel = ui.button("Отмена", on_click=dialog.close).props("flat no-caps")
            create = ui.button("Добавить", icon="add", on_click=submit).props("no-caps")
    result = await dialog
    dialog.delete()
    return result


class SalaryEmploymentFields:
    def __init__(self, options, month, service, call, report, scope):
        self.options = options
        self.month = month
        self.periods = {}
        self.hint = ""

        async def create_employer():
            employer = await add_salary_employer(service, call, report, scope)
            if not employer or self.employer.is_deleted:
                return
            key = employer["id"]
            options["employers"][key] = employer["name"]
            self.employer.set_options({**self.employer.options, key: employer["name"]}, value=key)
            self.missing.set_visibility(False)

        with ui.column().classes("w-full gap-2"):
            self.period = ui.select({}, label="Период работы").classes("w-full")
            with ui.row().classes("w-full gap-2 items-center"):
                self.employer = ui.select({}, label="Работодатель", with_input=True).classes("grow w-44")
                ui.button("Добавить организацию", icon="add", on_click=create_employer).props("flat dense no-caps")
            with ui.row().classes("w-full gap-3"):
                self.start = ui.input("Дата приёма").props("type=date stack-label clearable").classes("grow w-40")
                self.end = ui.input("Дата увольнения").props("type=date stack-label clearable").classes("grow w-40")
            self.suggest = ui.button(on_click=lambda: self.start.set_value(self.hint)).props("flat dense no-caps")
            self.missing = ui.label("В этом журнале пока нет работодателей.").classes("rag-meta")
            self.period.on_value_change(self._show_period)

    def select_employee(self, employee):
        self.periods = {r["id"]: r for r in self.options["periods"].get(employee, [])}
        self.hint = self.options["hire_dates"].get(employee, "") if not self.periods else ""
        self.suggest.set_visibility(bool(self.hint))
        if self.hint:
            self.suggest.set_text(f"Взять дату приёма из карточки · {short_date(self.hint)}")
        current = next((r["id"] for r in self.periods.values() if r["hired_on"][:7] <= self.month
                        and (not r["dismissed_on"] or r["dismissed_on"][:7] >= self.month)), 0)
        choices = {k: _period_label(r) for k, r in self.periods.items()}
        self.period.set_options({**choices, 0: "Новый период работы"}, value=current)
        self.period.set_visibility(bool(self.periods))
        self._show_period()

    def _show_period(self):
        row = self.periods.get(self.period.value, {})
        employers = dict(self.options["employers"])
        if row.get("archived"):
            employers[row["employer_id"]] = row["employer"] + " (в архиве)"
        self.employer.set_options(employers, value=row.get("employer_id"))
        self.missing.set_visibility(not employers)
        self.start.set_value(row.get("hired_on", ""))
        self.end.set_value(row.get("dismissed_on", ""))

    def changes(self):
        row = self.periods.get(self.period.value)
        values = dict(employer_id=self.employer.value, hired_on=self.start.value or "", dismissed_on=self.end.value or "")
        if not row and not any(values.values()):
            return None
        if not values["employer_id"] or not values["hired_on"]:
            raise ValueError("Укажите работодателя и дату приёма")
        if row:
            if all(row[k] == v for k, v in values.items()):
                return None
            values.update(period_id=row["id"], revision=row["revision"])
        return values


async def edit_salary_employment(journal, call, report, scope, employee, month):
    service = MonthlyPayroll(journal)
    options = await call(service.employment_options, scope)
    with ui.dialog() as dialog, ui.card().classes("w-full max-w-lg"):
        ui.label("Трудоустройство").classes("text-lg")
        ui.label(f"{options['people'].get(employee, employee)} · {short_month(month)}")
        fields = SalaryEmploymentFields(options, month, service, call, report, scope)
        fields.select_employee(employee)

        async def submit():
            save.disable()
            try:
                changes = fields.changes()
                if not changes:
                    ui.notify("Нет изменений для сохранения")
                    return
                await call(service.save_employment, scope, employee, changes)
                dialog.submit(True)
            except Exception as exc:
                report(exc)
            finally:
                save.enable()

        with ui.row().classes("w-full justify-end"):
            ui.button("Отмена", on_click=dialog.close).props("flat no-caps")
            save = ui.button("Сохранить", icon="save", on_click=submit).props("no-caps")
    result = await dialog
    dialog.delete()
    return bool(result)
