"""Employee registration, invitation and account linking through the real local web UI."""

import json
import os
import subprocess
import sys
from pathlib import Path
from urllib.parse import urlsplit

import pytest
import qrcode
from PIL import Image, ImageChops

from rag_catalog.core.user_auth_db import UserAuthDB
from rag_catalog.core.work_shifts import WorkShiftJournal
from scripts.pilot_ui_smoke import SRC, _browser_executable, _free_port, _prepare_contour, _wait_http

PORTAL = "https://office.example"
BOT = "https://t.me/employee_fixture_bot"
ORG = "Северный филиал"
ADMIN = "north-admin"


@pytest.fixture(scope="module")
def office(tmp_path_factory):
    playwright = pytest.importorskip("playwright.sync_api")
    try:
        executable = _browser_executable()
    except RuntimeError as exc:
        pytest.skip(str(exc))
    root = tmp_path_factory.mktemp("employee_web")
    contour = _prepare_contour(root, qdrant_url="")
    config = dict(contour["config"], telegram_bot_link=BOT, employee_office_url=PORTAL, max_state_dir=str(root / "max"))
    max_dir = Path(config["max_state_dir"])
    max_dir.mkdir()
    (max_dir / "bot.json").write_text(json.dumps({
        "token": "fixture-only", "secret": "x" * 32, "subscribed": True, "office_url": PORTAL,
        "bot_link": "https://max.ru/employee_fixture_bot",
    }), encoding="utf-8")
    Path(contour["config_path"]).write_text(json.dumps(config), encoding="utf-8")
    auth = UserAuthDB(config["users_db_path"])
    password = contour["password"]
    assert auth.create_employee_organization(admin_username=contour["username"], organization_id="north", name=ORG)[
        "ok"
    ]
    assert auth.admin_create_user(
        username=ADMIN,
        password=password,
        roles=["admin"],
        organization_id="north",
        platform_admin=False,
        must_change_password=False,
    )
    port = _free_port()
    url = f"http://127.0.0.1:{port}"
    env = {
        **os.environ,
        "PYTHONPATH": str(SRC),
        "RAG_CONFIG_PATH": contour["config_path"],
        "HF_HUB_OFFLINE": "1",
        "RAG_UI_SESSION_HTTPS_ONLY": "0",
        "NICEGUI_STORAGE_PATH": str(root / "nicegui"),
        "NICEGUI_SCREEN_TEST_PORT": str(port),
    }
    server = (
        "from unittest.mock import patch; "
        "patch('rag_catalog.integrations.max_api._request', side_effect=AssertionError('External MAX disabled')).start(); "
        "from rag_catalog.ui.nice_app import ui; import sys; "
        "ui.run(host='127.0.0.1',port=int(sys.argv[1]),reload=False,show=False,storage_secret='fixture')"
    )
    with (root / "web.log").open("wb") as log:
        proc = subprocess.Popen(
            [sys.executable, "-c", server, str(port)],
            cwd=root,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        try:
            _wait_http(url + "/api/ping", timeout_sec=60)
            with playwright.sync_playwright() as pw:
                browser = pw.chromium.launch(headless=True, executable_path=executable)
                try:
                    yield browser, url, auth, password
                finally:
                    browser.close()
        finally:
            proc.terminate()
            proc.wait(timeout=15)


def sign_in(page, url, username, password):
    page.goto(url + "/shifts")
    page.wait_for_function("window.did_handshake")
    page.get_by_label("Логин или email", exact=True).fill(username)
    page.get_by_label("Пароль", exact=True).fill(password)
    page.get_by_role("button", name="Войти", exact=True).click()


def activate(page, local_url, personal_link, password, username):
    assert personal_link.startswith(PORTAL + "/auth/activate#token=")
    page.goto(local_url + personal_link.removeprefix(PORTAL))
    page.get_by_label("Новый пароль", exact=False).fill(password)
    page.get_by_label("Повторите пароль").fill(password)
    page.get_by_role("button", name="Сохранить пароль").click()
    page.get_by_text("Пароль установлен. Ваш логин: " + username, exact=True).wait_for()


@pytest.fixture
def pages(office):
    browser, url, _, _ = office
    with browser.new_context() as admin, browser.new_context() as employee:
        for context in (admin, employee):
            context.route(
                "**/*",
                lambda route: (
                    route.continue_() if urlsplit(route.request.url).hostname == "127.0.0.1" else route.abort()
                ),
            )
        yield admin.new_page(), employee.new_page()


@pytest.mark.parametrize("username", [ADMIN, "pilot-smoke-admin"])
def test_header_action_contents_fit_at_common_widths(office, pages, tmp_path, username):
    _, url, _, password = office
    admin, _ = pages
    sign_in(admin, url, username, password)
    header = admin.locator(".rag-hdr-actions")
    for width in (1440, 1024, 390, 320):
        admin.set_viewport_size({"width": width, "height": 840})
        for label in ("Аккаунт MAX", "Аккаунт Telegram", "Сотрудники"):
            header.get_by_role("button", name=label, exact=True).wait_for(state="visible")
        admin.locator("header").screenshot(path=tmp_path / f"header-{width}.png")
        overflow = header.locator("button:visible").evaluate_all("""buttons => buttons.flatMap(button => {
            const box = button.getBoundingClientRect();
            const range = document.createRange();
            range.selectNodeContents(button.querySelector('.q-btn__content'));
            const outside = Array.from(range.getClientRects()).some(r =>
                r.width > 0 && (r.left < box.left - 1 || r.right > box.right + 1));
            return outside || box.left < 0 || box.right > innerWidth ? [button.outerText] : [];
        })""")
        assert not overflow, (width, overflow)


def test_browser_diagnostics_omit_text_before_sending(office, pages):
    _, url, _, _ = office
    page, _ = pages
    page.goto(url + "/search?path=private-document-fixture")
    page.wait_for_function("typeof window.ragDiagLog === 'function'")
    with page.expect_request(lambda r: r.url.endswith("/api/ui-events") and
                             r.post_data_json.get("action") == "search_schedule") as sent:
        page.evaluate("""window.ragDiagLog('search_schedule', {
            query: 'private-document-fixture', excerpt: 'private-document-fixture', results: 5
        })""")
    payload = sent.value.post_data_json
    assert set(payload) == {"action", "path", "online", "elapsed_ms", "details"}
    assert payload["path"] == "/search" and payload["details"] == {"results": 5}
    assert "private-document-fixture" not in sent.value.post_data
    assert "referer" not in sent.value.all_headers()


def test_screen_back_forward_keeps_url_and_active_screen_together(office, pages):
    _, url, _, password = office
    admin, _ = pages
    sign_in(admin, url, "pilot-smoke-admin", password)
    tabs = admin.locator(".rag-hdr-nav")
    shifts = tabs.locator("[data-rag-usage='navigation.shifts']")
    search = tabs.locator("[data-rag-usage='navigation.search']")

    def wait_for_screen(name):
        admin.wait_for_url(f"{url}/{name}")
        tabs.locator(f".active[data-rag-usage='navigation.{name}']").wait_for(timeout=10000)
        admin.locator(f'[data-rag-screen="{name}"]:visible').wait_for(timeout=10000)
        # Navigation uses the screen skeleton, not the generic busy overlay.
        admin.locator('#rag-nav-loading[data-screen]').wait_for(state="detached", timeout=10000)

    wait_for_screen("shifts")
    search.click()
    wait_for_screen("search")
    admin.evaluate("window.historyTestMarker = true")
    depth = admin.evaluate("history.length")
    search.click()
    wait_for_screen("search")
    assert admin.evaluate("history.length") == depth
    shifts.click()
    wait_for_screen("shifts")
    assert admin.evaluate("history.length") == depth + 1
    admin.go_back()
    wait_for_screen("search")
    admin.go_forward()
    wait_for_screen("shifts")
    assert admin.evaluate("window.historyTestMarker") is True


def test_all_screen_routes_and_settings_history_without_reload(office, pages):
    from playwright.sync_api import expect

    _, url, _, password = office
    page, _ = pages
    page.set_viewport_size({"width": 1440, "height": 900})
    sign_in(page, url, "pilot-smoke-admin", password)
    tabs = page.locator(".rag-hdr-nav")
    tabs.locator(".active[data-rag-usage='navigation.shifts']").wait_for()
    page.evaluate("window.historyTestMarker = true")

    def check_screen(route):
        screen, _, fragment = route.partition("#")
        expect(page).to_have_url(f"{url}/{route}", timeout=15_000)
        visible = page.locator("[data-rag-screen]:visible")
        expect(visible).to_have_count(1, timeout=15_000)
        expect(visible).to_have_attribute("data-rag-screen", screen, timeout=15_000)
        if screen == "settings":
            label = "Избранное" if fragment else "Профиль"
            expect(visible.locator(".rag-settings-nav-item.active")).to_contain_text(label)
            visible.locator(".rag-settings-content").get_by_text(label, exact=True).wait_for()
        elif screen != "stats":
            expect(tabs.locator(".active")).to_have_attribute("data-rag-usage", f"navigation.{screen}")
        expect(page.locator("#rag-nav-loading")).to_be_hidden(timeout=15_000)
        assert page.evaluate("window.historyTestMarker") is True

    routes = ["shifts", "search", "explorer", "jobs", "index", "stats", "settings", "settings#settings-favorites"]
    check_screen(routes[0])
    for route in routes[1:]:
        if route == "stats":
            page.set_viewport_size({"width": 1024, "height": 900})
            page.get_by_role("button", name="Открыть меню", exact=True).click()
            page.locator(".rag-drawer [data-rag-usage='navigation.stats']").click()
        elif route == "settings":
            page.set_viewport_size({"width": 1440, "height": 900})
            page.get_by_role("button", name="Открыть настройки", exact=True).click()
        elif route == "settings#settings-favorites":
            page.locator(".rag-settings-nav-item").get_by_text("Избранное", exact=True).click()
        else:
            tabs.locator(f"[data-rag-usage='navigation.{route}']").click()
        check_screen(route)

    for route in reversed(routes[:-1]):
        page.go_back()
        check_screen(route)
    for route in routes[1:]:
        page.go_forward()
        check_screen(route)


def test_invited_driver_only_sees_personal_telegram_and_public_qr(office, pages, tmp_path):
    _, url, auth, password = office
    admin, employee = pages
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    token = auth.create_session(username=ADMIN)
    journal.save_reference(token, "organization", "Предприятие", organization_id="north")
    sign_in(admin, url, ADMIN, password)
    admin.get_by_role("button", name="Сотрудники").click()
    desk = admin.get_by_role("dialog")
    admin.evaluate("Object.defineProperty(navigator, 'clipboard', {value: "
                   "{writeText: async text => { window.copiedMenuUrl = text; }}})")
    for channel, base in (("Telegram", BOT), ("MAX", "https://max.ru/employee_fixture_bot")):
        url_to_share = base + "?start=menu"
        assert desk.get_by_role("link", name=f"Меню в {channel}").get_attribute("href") == url_to_share
        desk.get_by_role("button", name=f"Скопировать ссылку на меню в {channel}").click()
        admin.wait_for_function("url => window.copiedMenuUrl === url", arg=url_to_share)
    desk.get_by_text("Пригласить сотрудника", exact=True).click()
    invite = desk.locator(".q-expansion-item").filter(has_text="Создать приглашение")
    assert invite.locator(".q-select").filter(has_text="Роли сотрудника").locator(
        ".q-chip__content"
    ).all_inner_texts() == ["Водитель"]
    invite.get_by_label("Логин", exact=True).fill("web-invited")
    invite.get_by_label("ФИО", exact=True).fill("Приглашённый водитель")
    invite.get_by_label("Работодатель", exact=True).click()
    admin.get_by_role("option", name="Предприятие", exact=True).click()
    invite.get_by_label("Дата приёма", exact=True).fill("2024-02-29")
    invite.get_by_role("button", name="Создать приглашение").click()
    field = admin.get_by_label("Одноразовая ссылка")
    personal_link = field.input_value()
    field.locator("xpath=ancestor::*[@role='dialog'][1]").get_by_role("button", name="Закрыть").click()
    assert auth.get_user(username="web-invited")["status"] == "pending"
    period, = journal.employment_periods(token, "north", "web-invited")
    assert (period["employer"], period["hired_on"], period["dismissed_on"]) == ("Предприятие", "2024-02-29", "")
    desk.get_by_text("Организации и права сотрудников", exact=True).click()
    desk.get_by_text("Приглашённый водитель", exact=True).click()
    date_field = desk.get_by_label("Дата приёма", exact=True).locator("visible=true")
    assert date_field.input_value() == "2024-02-29"
    date_field.fill("2025-03-15")
    desk.get_by_role("button", name="Сохранить дату приёма").click()
    admin.get_by_text("Дата приёма сохранена.", exact=True).wait_for()
    staff = {row["username"]: row for row in auth.list_managed_employees(admin_username=ADMIN)}
    assert staff["web-invited"]["hire_dates"] == {"north": "2025-03-15"}

    with admin.expect_download() as download:
        admin.get_by_role("button", name="Скачать QR-код кабинета").click()
    png = tmp_path / "public-qr.png"
    download.value.save_as(png)
    with Image.open(png) as downloaded:
        expected = qrcode.make(PORTAL).convert("RGB")
        assert downloaded.size == expected.size
        assert ImageChops.difference(downloaded.convert("RGB"), expected).getbbox() is None

    activate(employee, url, personal_link, password, "web-invited")
    assert auth.get_user(username="web-invited")["organization_roles"] == {"north": ["driver"]}
    sign_in(employee, url, "web-invited", password)
    employee.get_by_role("button", name="Аккаунт Telegram").click()
    assert not employee.get_by_role("button", name="Сотрудники").is_visible()
    link = employee.get_by_role("link", name="Открыть бота Telegram").get_attribute("href")
    assert link.startswith(BOT + "?start=link_")
    token = link.removeprefix(BOT + "?start=link_")
    assert auth.consume_telegram_start_token(token=token, telegram_chat_id="4701")["username"] == "web-invited"
    assert not auth.consume_telegram_start_token(token=token, telegram_chat_id="4702")["ok"]
    employee.get_by_role("dialog").get_by_role("button", name="Закрыть").click()
    employee.get_by_role("button", name="Аккаунт Telegram").click()
    employee.get_by_text("Telegram привязан к сотруднику web-invited.", exact=True).wait_for()


def test_admin_temporary_password_after_recovery_then_fresh_web_login(office, pages):
    browser, url, auth, password = office
    admin, employee = pages
    username = "recovery-web-driver"
    assert auth.admin_create_user(username=username, password=password, roles=["driver"])
    assert auth.create_account_activation(username=username, display_name="", created_by="pilot-smoke-admin",
                                          reset_existing=True)["ok"]
    sign_in(admin, url, "pilot-smoke-admin", password)
    admin.get_by_role("button", name="Сотрудники").wait_for()
    admin.goto(url + "/settings")
    admin.get_by_text("Пользователи", exact=True).click()
    admin.get_by_text(f"{username} · driver · pending", exact=False).click()
    admin.get_by_label("Новый временный пароль", exact=True).locator("visible=true").fill("temporary-driver-pass")
    admin.get_by_role("button", name="Сбросить пароль", exact=True).click()
    admin.get_by_text("Временный пароль установлен.", exact=False).wait_for()
    sign_in(employee, url, username, "temporary-driver-pass")
    employee.get_by_label("Текущий пароль", exact=True).fill("temporary-driver-pass")
    employee.get_by_label("Новый пароль", exact=True).fill("my-personal-driver-pass")
    employee.get_by_label("Повторите новый пароль", exact=True).fill("my-personal-driver-pass")
    employee.get_by_role("button", name="Сменить пароль").click()
    employee.get_by_role("button", name="Аккаунт Telegram").wait_for()
    with browser.new_context() as fresh:
        page = fresh.new_page()
        sign_in(page, url, username, "my-personal-driver-pass")
        page.get_by_role("button", name="Аккаунт Telegram").wait_for()
        assert not page.get_by_role("button", name="Сотрудники").is_visible()


def test_scoped_admin_approves_web_application_with_default_driver(office, pages):
    _, url, auth, password = office
    admin, employee = pages
    assert auth.submit_employee_request(
        provider="web",
        sender_id="",
        username="out-of-scope",
        display_name="Заявка другого филиала",
        organization_id="default",
    )["ok"]
    employee.goto(url + "/shifts")
    employee.get_by_role("tab", name="Зарегистрироваться").click()
    employee.get_by_label("Логин", exact=True).fill("web-applicant")
    employee.locator(".q-select:visible").filter(has_text="Организация").click()
    employee.get_by_role("option", name=ORG).click()
    employee.get_by_label("Имя", exact=True).fill("Заявка Северного филиала")
    employee.get_by_role("button", name="Отправить заявку").click()
    employee.get_by_text("Заявка отправлена администратору.", exact=True).wait_for()
    assert auth.get_user(username="web-applicant") is None

    sign_in(admin, url, ADMIN, password)
    admin.get_by_role("button", name="Сотрудники").click()
    desk = admin.get_by_role("dialog")
    applicant = desk.get_by_text("Заявка Северного филиала", exact=True)
    applicant.wait_for()
    assert not desk.get_by_text("Заявка другого филиала", exact=True).is_visible()
    card = applicant.locator("xpath=ancestor::*[contains(@class,'q-card')][1]")
    assert card.locator(".q-chip__content").all_inner_texts() == ["Водитель"]
    card.get_by_role("button", name="Одобрить").click()
    personal = admin.get_by_label("Одноразовая ссылка").input_value()
    assert auth.list_employee_requests(admin_username=ADMIN) == []
    activate(employee, url, personal, password, "web-applicant")
    account = auth.get_user(username="web-applicant")
    assert account["status"] == "active"
    assert account["organization_roles"] == {"north": ["driver"]}


def test_inviting_a_dispatcher_requires_separate_confirmation(office, pages):
    _, url, auth, password = office
    admin, _ = pages
    sign_in(admin, url, ADMIN, password)
    admin.get_by_role("button", name="Сотрудники").click()
    admin.get_by_text("Пригласить сотрудника", exact=True).click()
    invite = admin.locator(".q-expansion-item").filter(has_text="Создать приглашение")
    invite.get_by_label("Логин", exact=True).fill("web-dispatcher")
    roles = invite.locator(".q-select").filter(has_text="Роли сотрудника")
    roles.click()
    admin.get_by_role("option", name="Диспетчер").click()
    admin.keyboard.press("Escape")
    submit = invite.get_by_role("button", name="Создать приглашение")
    submit.click()
    confirmation = admin.get_by_role("dialog").filter(has_text="Назначить дополнительные права?")
    confirmation.get_by_role("button", name="Вернуться").click()
    assert auth.get_user(username="web-dispatcher") is None
    submit.click()
    confirmation.get_by_role("button", name="Назначить выбранные права").click()
    admin.get_by_label("Одноразовая ссылка").wait_for()
    pending = auth.get_user(username="web-dispatcher")
    assert pending["status"] == "pending"
    assert set(pending["organization_roles"]["north"]) == {"driver", "dispatcher"}


@pytest.mark.parametrize("disconnect", [False, True], ids=["switch-tabs", "socket-disconnect"])
def test_telegram_driver_login_returns_to_initiating_shifts_page(office, pages, monkeypatch, disconnect):
    from rag_catalog.integrations import telegram_bot

    _, url, auth, password = office
    anonymous, driver = pages
    username, sender = ("disconnected-driver", 4982) if disconnect else ("browser-telegram-driver", 4981)
    assert auth.admin_create_user(
        username=username, password=password, roles=["driver"], telegram_chat_id=str(sender), must_change_password=False
    )
    replies = []
    monkeypatch.setattr(
        telegram_bot, "send_message", lambda token, chat, text, reply_markup=None: replies.append((text, reply_markup))
    )
    monkeypatch.setattr(telegram_bot, "answer_callback_query", lambda *args: None)
    driver.goto(url + "/shifts")
    driver.get_by_role("button", name="Войти через Telegram").click()
    link = driver.locator(f'a[href^="{BOT}?start=login_"]')
    bot_url = link.get_attribute("href")
    start = bot_url.removeprefix(BOT + "?start=")
    assert link.get_attribute("target") == "_blank"
    assert urlsplit(driver.url).hostname == "127.0.0.1"
    driver.context.route(bot_url, lambda route: route.fulfill(status=200, content_type="text/html", body="Telegram"))
    with driver.expect_popup() as popup:
        link.click()
    telegram = popup.value
    telegram.bring_to_front()
    telegram.get_by_text("Telegram", exact=True).wait_for()

    private = {"chat": {"id": sender, "type": "private"}, "from": {"id": sender}}
    telegram_bot.handle_update(
        "fixture",
        auth,
        {},
        {
            "update_id": 1,
            "message": {**private, "text": "/start " + start},
        },
    )
    (button,) = [
        b for row in replies[-1][1]["inline_keyboard"] for b in row if b["text"] == "Подтвердить вход в браузере"
    ]
    assert not driver.get_by_text("Смены и путевые листы", exact=True).is_visible()
    if disconnect:
        driver.evaluate("window.socket.disconnect()")
        driver.wait_for_function("!window.socket.connected")
        # Allow this test server's three-second NiceGUI reconnect grace period to expire.
        telegram.wait_for_timeout(4000)
    telegram_bot.handle_update(
        "fixture",
        auth,
        {},
        {
            "update_id": 2,
            "callback_query": {
                "id": "local",
                "message": private,
                "from": private["from"],
                "data": button["callback_data"],
            },
        },
    )
    assert "Вход подтверждён" in replies[-1][0]
    telegram.close()
    driver.bring_to_front()
    if disconnect:
        driver.evaluate("window.socket?.connect()")
    driver.get_by_text("Смены и путевые листы", exact=True).wait_for(timeout=15000)
    driver.get_by_role("button", name="Аккаунт Telegram").click()
    driver.get_by_text(f"Telegram привязан к сотруднику {username}.", exact=True).wait_for()
    assert not driver.get_by_role("button", name="Сотрудники").is_visible()
    assert urlsplit(driver.url).path == "/shifts"
    anonymous.goto(url + "/shifts")
    anonymous.get_by_role("button", name="Войти через Telegram").wait_for()
    assert not anonymous.get_by_text("Смены и путевые листы", exact=True).is_visible()


def test_telegram_confirmation_requires_initiating_browser_and_origin(office, pages):
    _, url, auth, password = office
    other, driver = pages
    username, sender = "telegram-receipt-driver", "4983"
    assert auth.admin_create_user(
        username=username, password=password, roles=["driver"], telegram_chat_id=sender, must_change_password=False
    )
    for page in (other, driver):
        page.goto(url + "/shifts")
        page.get_by_role("button", name="Войти через Telegram").wait_for()

    endpoint = url + "/api/auth/telegram/check"
    with driver.expect_request(lambda request: request.url == endpoint and request.method == "POST") as poll:
        driver.get_by_role("button", name="Войти через Telegram").click()
    receipt = poll.value.all_headers()["x-rag-login-request"]
    headers = {"Origin": url, "X-Rag-Login-Request": receipt}
    assert driver.request.post(endpoint, headers=headers).status == 202
    assert driver.request.post(endpoint, headers={**headers, "Origin": "https://other.example"}).status == 403
    assert other.request.post(endpoint, headers=headers).status == 410

    link = driver.get_by_role("link", name="Подтвердить в Telegram").get_attribute("href")
    token = link.removeprefix(BOT + "?start=login_")
    assert auth.confirm_telegram_login(token=token, telegram_chat_id=sender)["ok"]
    assert other.request.post(endpoint, headers=headers).status == 410
    driver.get_by_text("Смены и путевые листы", exact=True).wait_for()
    other.reload()
    other.get_by_role("button", name="Войти через Telegram").wait_for()
