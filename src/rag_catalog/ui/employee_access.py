"""Account linking and the organization administrator's employee desk."""

import json
import re
from inspect import isawaitable
from io import BytesIO

from nicegui import run, ui

from rag_catalog.core.roles import DEFAULT_EMPLOYEE_ROLE, ROLE_LABELS, manages_employees
from rag_catalog.integrations.employee_portal import dispatch_notice, employee_office_url, existing_account_instructions
from rag_catalog.integrations.max_settings import public_bot_link

from .helpers import _telegram_deeplink
from .shift_comments import show_comments
from .state import _get_auth_db
from .work_shifts_admin import employer_picker, load_shift_journal


def employee_roles_select():
    return ui.select(ROLE_LABELS, value=[DEFAULT_EMPLOYEE_ROLE], label="Роли сотрудника",
                     multiple=True).props("outlined dense use-chips").classes("w-full")


async def confirm_role_grant(roles, submit):
    if set(roles or []) - {DEFAULT_EMPLOYEE_ROLE}:
        with ui.dialog() as dialog, ui.card():
            ui.label("Назначить дополнительные права?").classes("text-lg font-semibold")
            ui.label(", ".join(ROLE_LABELS[role] for role in roles))
            with ui.row():
                ui.button("Вернуться", on_click=lambda: dialog.submit(False)).props("flat")
                ui.button("Назначить выбранные права", on_click=lambda: dialog.submit(True))
        confirmed = await dialog
        dialog.delete()
        if not confirmed:
            return
    result = submit()
    if isawaitable(result):
        await result


async def open_telegram_account(state):
    db = _get_auth_db(state)
    session = state.auth_token
    employee = await run.io_bound(db.get_user_by_session, session)
    if not employee or employee.get("must_change_password"):
        ui.notify("Войдите в рабочий кабинет с действующим паролем.", type="warning")
        return
    with ui.dialog() as dialog, ui.card().classes("w-full max-w-sm"):
        ui.label("Аккаунт Telegram").classes("text-lg font-semibold")
        if employee.get("telegram_chat_id"):
            ui.label(f"Telegram привязан к сотруднику {employee['username']}.")
            def unlink():
                if db.unlink_telegram_for_session(session_token=session):
                    ui.notify("Telegram отвязан.")
                dialog.close()
            ui.button("Отвязать Telegram", on_click=unlink).props("outline")
        else:
            result = db.create_telegram_link_token(session_token=session)
            base = state.cfg.get("telegram_bot_link") or ""
            if result.get("ok") and base:
                ui.label(f"Откройте бота из того аккаунта Telegram, который хотите привязать к {employee['username']}.")
                ui.link("Открыть бота Telegram", _telegram_deeplink(base, "link", result["token"]),
                        new_tab=True).props("rel='noopener noreferrer'")
            else:
                ui.label("Привязка сейчас недоступна.")
        ui.button("Закрыть", on_click=dialog.close).props("flat")
    dialog.on("hide", dialog.delete)
    dialog.open()


def _personal_link(url):
    with ui.context.client.content, ui.dialog() as dialog, ui.card().classes("w-full max-w-md"):
        ui.label("Передайте ссылку сотруднику лично").classes("text-lg font-semibold")
        field = ui.input("Одноразовая ссылка", value=url).props("outlined readonly").classes("w-full")
        ui.button("Выделить ссылку", on_click=lambda: field.run_method("select")).props("outline")
        ui.button("Закрыть", on_click=dialog.close).props("flat")
    dialog.on("hide", dialog.delete)
    dialog.open()


def _public_menu_link(channel, base):
    url = base + "?start=menu"
    with ui.row().classes("items-center gap-1"):
        ui.link(f"Меню в {channel}", url, new_tab=True).props("rel='noopener noreferrer'")
        label = f"Скопировать ссылку на меню в {channel}"
        ui.button(icon="content_copy").props(f'flat dense round aria-label="{label}"').tooltip(label).on(
            "click", js_handler=f"""async () => {{
                try {{
                    await navigator.clipboard.writeText({json.dumps(url)});
                    Quasar.Notify.create('Ссылка скопирована.');
                }} catch {{
                    Quasar.Notify.create('Скопируйте адрес через меню ссылки.');
                }}
            }}""")


def open_employee_desk(state):
    with ui.dialog() as dialog, ui.card().classes("w-full max-w-2xl"):
        ui.label("Сотрудники").classes("text-xl font-semibold")
        render_employee_desk(state)
        ui.button("Закрыть", on_click=dialog.close).props("flat")
    dialog.on("hide", dialog.delete)
    dialog.open()


def render_employee_desk(state):
    db = _get_auth_db(state)

    async def employee_comments(org, username, title):
        async def call(method, *args, **kwargs):
            return await run.io_bound(method, state.auth_token, *args, **kwargs)

        def report(exc):
            ui.notify(str(exc) if isinstance(exc, (ValueError, PermissionError)) else "Комментарии недоступны",
                      type="negative")

        try:
            journal = await load_shift_journal(state)
            await show_comments(journal, call, report, org, "employee", username, title)
        except Exception as exc:
            report(exc)

    def actor():
        user = db.get_user_by_session(state.auth_token)
        if user and not user.get("must_change_password") and manages_employees(user):
            return user["username"]
        return ""

    def hire_date_editor(employee, org_id):
        def save_date():
            try:
                out = db.set_employee_hire_date(
                    admin_username=actor(), username=employee["username"],
                    organization_id=org_id, hire_date=field.value or "",
                )
            except ValueError as exc:
                ui.notify(str(exc), type="warning")
                return
            if out["ok"]:
                ui.notify("Дата приёма сохранена." if field.value else "Дата приёма очищена.")
            else:
                ui.notify("Изменение недоступно.", type="warning")

        with ui.row().classes("items-center gap-2"):
            field = ui.input("Дата приёма", value=employee["hire_dates"].get(org_id, "")).props(
                "type=date outlined dense stack-label clearable")
            ui.button(icon="save", on_click=save_date).props(
                "flat round aria-label='Сохранить дату приёма'").tooltip("Сохранить дату приёма")

    @ui.refreshable
    def desk():
        admin = actor()
        if not admin:
            ui.label("Для управления сотрудниками требуется действующий доступ администратора.")
            return
        orgs = {row["id"]: row["name"] for row in db.list_employee_organizations(admin_username=admin)}
        selected = next(iter(orgs)) if len(orgs) == 1 else None
        portal = employee_office_url(state.cfg)
        channels = {"web": "Ссылка в кабинет"}
        if state.cfg.get("telegram_bot_link"):
            channels["telegram"] = "Telegram"
        max_base = public_bot_link(state.cfg)
        if max_base:
            channels["max"] = "MAX"
        telegram_base = str(state.cfg.get("telegram_bot_link") or "").strip().rstrip("/")
        if not re.fullmatch(r"https://(?:t\.me|telegram\.me)/[a-zA-Z][a-zA-Z0-9_]*", telegram_base):
            telegram_base = ""
        if telegram_base or max_base:
            ui.label("Общие ссылки для сотрудников").classes("font-semibold")
            with ui.row().classes("gap-4"):
                if telegram_base:
                    _public_menu_link("Telegram", telegram_base)
                if max_base:
                    _public_menu_link("MAX", max_base)
        if portal:
            def download_qr():
                import qrcode
                png = BytesIO()
                qrcode.make(portal).save(png, format="PNG")
                ui.download.content(png.getvalue(), "employee-access.png", media_type="image/png")

            ui.button("Скачать QR-код кабинета", icon="qr_code",
                      on_click=download_qr).props("flat")
        with ui.expansion("Пригласить сотрудника", icon="person_add").classes("w-full") as invitation:
            login = ui.input("Логин").props("outlined dense")
            name = ui.input("ФИО").props("outlined dense")
            org = ui.select(orgs, label="Организация доступа", value=selected).classes("w-full")
            employer_slot = ui.element("div").classes("w-full")
            hire_date = ui.input("Дата приёма").props("type=date outlined dense stack-label clearable")
            roles = employee_roles_select()
            channel = ui.select(channels, label="Куда ведёт приглашение", value="web").classes("w-full")
            journal = employer = None

            async def load_employers():
                nonlocal journal, employer
                if not invitation.value or journal is not None:
                    return
                try:
                    journal = await load_shift_journal(state)
                    refs = await run.io_bound(journal.references, state.auth_token)
                except Exception:
                    journal = None
                    ui.notify("Не удалось загрузить работодателей. Откройте приглашение заново.", type="warning")
                    return
                with employer_slot:
                    employer = employer_picker(org, refs)
                submit.enable()

            async def invite():
                if not actor() or not org.value or not roles.value or not re.fullmatch(
                        r"[a-z][a-z0-9._-]{2,63}", (login.value or "").strip().lower()):
                    ui.notify("Укажите организацию, роли и логин латиницей длиной от 3 до 64 символов.", type="warning")
                    return
                provider = channel.value
                if provider == "web":
                    if not portal:
                        ui.notify("Укажите публичный адрес кабинета в настройках сервера.", type="warning")
                        return
                    base = portal + "/auth/activate#token="
                else:
                    bot = state.cfg.get("telegram_bot_link") if provider == "telegram" else public_bot_link(state.cfg)
                    base = str(bot).rstrip("/") + "?start=invite_"
                submit.disable()
                try:
                    result = await run.io_bound(
                        journal.invite_employee, state.auth_token, username=login.value, provider=provider,
                        display_name=name.value or "", organization_id=org.value, roles=list(roles.value),
                        employer_id=employer.value, hire_date=hire_date.value or "",
                    )
                except (ValueError, PermissionError) as exc:
                    ui.notify(str(exc), type="warning")
                    return
                finally:
                    submit.enable()
                if result.get("ok"):
                    _personal_link(base + result["token"])
                    desk.refresh()
                else:
                    ui.notify("Проверьте логин и полномочия. Для действующего сотрудника привяжите мессенджер из его кабинета.", type="warning")

            submit = ui.button("Создать приглашение", icon="link", on_click=lambda: confirm_role_grant(roles.value, invite))
            submit.disable()
            invitation.on_value_change(load_employers)

        ui.label("Заявки на доступ").classes("text-lg font-semibold")
        pending = db.list_employee_requests(admin_username=admin)
        if not pending:
            ui.label("Ожидающих заявок нет.")
        rows = db.list_managed_employees(admin_username=admin)
        for request in pending:
            with ui.card().classes("w-full"):
                ui.label(request.get("display_name") or request.get("username") or "Сотрудник").classes("font-semibold")
                org_id = request.get("organization_id") or "default"
                provider = request.get("provider") or request.get("source") or "web"
                ui.label(f"{orgs.get(org_id, org_id)} · {channels.get(provider, provider)} · №{request['id']}")
                if request.get("phone"):
                    ui.label("Телефон из заявки: " + request["phone"])
                role_field = employee_roles_select()

                async def review(approve, req_id=request["id"], role_field=role_field):
                    if not actor() or (approve and (not role_field.value or not portal)):
                        ui.notify("Проверьте полномочия, роли и публичный адрес кабинета.", type="warning")
                        return
                    result = db.review_employee_request(admin_username=actor(), request_id=req_id,
                        approve=approve, roles=list(role_field.value or []))
                    if not result.get("ok"):
                        ui.notify("Заявка уже обработана, логин занят или действие недоступно. Для существующей записи используйте личную привязку.", type="warning")
                        return
                    token = result.get("activation_token")
                    url = portal + "/auth/activate#token=" + token if token else ""
                    text = ("Доступ к кабинету одобрен. Откройте ссылку и задайте пароль.\n" + url
                            if approve else "Ваша заявка на доступ отклонена.")
                    sent = await run.io_bound(dispatch_notice, state.cfg, {**result, "text": text})
                    if approve and url and not sent:
                        _personal_link(url)
                    desk.refresh()
                    ui.notify("Заявка обработана." + (" Сотруднику отправлено уведомление." if sent else ""))

                async def accept(review=review, role_field=role_field):
                    await confirm_role_grant(role_field.value, lambda: review(True))

                async def reject(review=review):
                    await review(False)

                with ui.row():
                    ui.button("Одобрить", icon="check", on_click=accept)
                    ui.button("Отклонить", on_click=reject).props("flat")
                matching = {u["username"]: f"{u.get('display_name') or u['username']} ({u['username']})"
                            for u in rows if u.get("status") == "active" and org_id in u.get("organization_ids", [])}
                if matching:
                    with ui.expansion("У сотрудника уже есть кабинет").classes("w-full"):
                        account = ui.select(matching, label="Существующая учётная запись", with_input=True).classes("w-full")

                        async def refer(field=account, req_id=request["id"]):
                            if not field.value:
                                ui.notify("Выберите сотрудника.", type="warning")
                                return
                            out = db.refer_employee_request(admin_username=actor(), request_id=req_id, username=field.value)
                            if not out.get("ok"):
                                ui.notify("Проверьте организацию сотрудника и состояние заявки.", type="warning")
                                return
                            sent = await run.io_bound(dispatch_notice, state.cfg, {
                                **out, "text": existing_account_instructions(out["provider"]), "open_office": True,
                            })
                            desk.refresh()
                            ui.notify("Инструкция отправлена." if sent else "Заявка обработана. Передайте сотруднику инструкцию по входу лично.")
                        ui.button("Предложить привязку", on_click=refer).props("outline")

        with ui.expansion("Организации и права сотрудников", icon="groups").classes("w-full"):
            me = db.get_user_by_session(state.auth_token) or {}
            if me.get("is_platform_admin"):
                org_name = ui.input("Название новой организации").classes("w-full")

                def add_org():
                    out = db.create_employee_organization(admin_username=actor(), name=org_name.value or "")
                    if out.get("ok"):
                        desk.refresh()
                    else:
                        ui.notify("Проверьте название и полномочия.", type="warning")

                ui.button("Добавить организацию", on_click=add_org).props("outline")
            for employee in rows:
                employee_login = employee["username"]
                with ui.expansion(employee.get("display_name") or employee_login).classes("w-full"):
                    memberships = employee.get("organization_roles", {})
                    ui.label(employee_login)
                    for key, label in orgs.items():
                        values = memberships.get(key, [])
                        ui.label(f"{label} · " + (", ".join(ROLE_LABELS[r] for r in values) or "Доступ не назначен"))
                        if key in memberships:
                            hire_date_editor(employee, key)
                            caption = f'{employee.get("display_name") or employee_login} · {label}'
                            ui.button("Комментарии", icon="forum", on_click=lambda k=key, u=employee_login, t=caption:
                                      employee_comments(k, u, t)).props("flat no-caps")
                    membership = ui.select(orgs, label="Организация", value=selected).classes("w-full")
                    edit_roles = employee_roles_select()

                    def load_roles(key, field=edit_roles, current=memberships):
                        field.set_value(list(current.get(key) or [DEFAULT_EMPLOYEE_ROLE]))

                    if selected:
                        load_roles(selected)
                    membership.on_value_change(lambda event, load=load_roles: load(event.value))

                    def save(target=employee_login, org_field=membership, role_input=edit_roles):
                        if not org_field.value or not role_input.value:
                            ui.notify("Выберите организацию и роли.", type="warning")
                            return
                        out = db.set_employee_org_roles(admin_username=actor(), username=target,
                            organization_id=org_field.value, roles=list(role_input.value))
                        if out.get("ok"):
                            desk.refresh()
                        else:
                            ui.notify("Изменение недоступно.", type="warning")

                    ui.button("Сохранить права", on_click=lambda field=edit_roles, save=save:
                              confirm_role_grant(field.value, save)).props("outline")

                    def remove_membership(target=employee_login, org_field=membership):
                        if not org_field.value:
                            ui.notify("Выберите организацию.", type="warning")
                            return
                        out = db.set_employee_org_roles(admin_username=actor(), username=target,
                            organization_id=org_field.value, roles=[])
                        if out.get("ok"):
                            desk.refresh()
                        else:
                            ui.notify("Нельзя снять последний доступ или изменить эту запись.", type="warning")

                    ui.button("Снять доступ к выбранной организации", on_click=remove_membership).props("flat")
                    if portal and employee.get("status") == "pending":
                        def renew(target=employee_login, org_field=membership):
                            out = db.create_account_activation(created_by=actor(), username=target, display_name="",
                                organization_id=org_field.value, renew_pending=True)
                            if out.get("ok"):
                                _personal_link(portal + "/auth/activate#token=" + out["token"])
                            else:
                                ui.notify("Выберите организацию. Приглашение в мессенджер обновляется в том же боте.", type="warning")
                        ui.button("Обновить ссылку в кабинет", on_click=renew).props("outline")
                    if portal and employee.get("status") == "active" and db.can_manage_employee(admin_username=admin, username=employee_login):
                        async def recover(target=employee_login, org_field=membership):
                            if not org_field.value:
                                ui.notify("Выберите организацию сотрудника.", type="warning")
                                return
                            with ui.dialog() as confirmation, ui.card():
                                ui.label(f"Восстановить доступ для {target}?")
                                ui.label("Текущие сеансы завершатся, привязки мессенджеров и старый пароль будут отозваны.")
                                ui.button("Отмена", on_click=lambda: confirmation.submit(False)).props("flat")
                                ui.button("Выдать ссылку восстановления", on_click=lambda: confirmation.submit(True))
                            accepted = await confirmation
                            confirmation.delete()
                            if accepted:
                                out = db.create_account_activation(created_by=actor(), username=target, display_name="",
                                    organization_id=org_field.value, reset_existing=True)
                                if out.get("ok"):
                                    _personal_link(portal + "/auth/activate#token=" + out["token"])
                                    desk.refresh()
                                else:
                                    ui.notify("Проверьте организацию и полномочия.", type="warning")
                        ui.button("Восстановить доступ", on_click=recover).props("outline")
                    for key, field in (("telegram", "telegram_chat_id"), ("max", "max_user_id")):
                        if employee.get(field):
                            def remove_channel(provider=key, target=employee_login):
                                out = db.reset_employee_channel(admin_username=actor(), username=target, provider=provider)
                                if out.get("ok"):
                                    desk.refresh()
                                else:
                                    ui.notify("Для отвязки недостаточно полномочий.", type="warning")
                            ui.button("Отвязать " + ("MAX" if key == "max" else "Telegram"),
                                      on_click=remove_channel).props("outline")
    desk()
