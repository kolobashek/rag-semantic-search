"""A UI simulation must not log a browser out of an independent web server."""
import asyncio
import os
import subprocess
import sys
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from nicegui.storage import Storage, request_contextvar

from rag_catalog.ui.auth_session import BrowserSessionStorage, _log_session_result
from scripts.pilot_ui_smoke import SRC, _browser_executable, _free_port, _prepare_contour, _wait_http


@pytest.mark.parametrize("present,modified,result", [
    (False, True, "no_cookie"),
    (True, True, "new_binding"),
    (True, False, "no_login"),
])
def test_browser_session_log_omits_cookie_and_raw_agent(caplog, present, modified, result):
    request = SimpleNamespace(
        headers={"user-agent": "Chrome/123 YaBrowser/123 private-agent"},
        cookies={"session": "private-cookie"} if present else {},
        session=SimpleNamespace(modified=modified),
    )
    context = request_contextvar.set(request)
    try:
        _log_session_result("no_login")
    finally:
        request_contextvar.reset(context)
    assert caplog.messages[-1] == f"browser_session browser=yandex result={result}"


def test_concurrent_first_requests_wait_for_the_same_loaded_session(monkeypatch):
    async def check():
        store = BrowserSessionStorage()
        loading, release = asyncio.Event(), asyncio.Event()
        loads = []

        class Data(dict):
            async def initialize(self):
                loading.set()
                await release.wait()
                self["ready"] = True

        def create(key):
            loads.append(key)
            return Data()

        monkeypatch.setattr(store, "_create_persistent_dict", create)
        first = asyncio.create_task(store._create_user_storage("one"))
        await loading.wait()
        second = asyncio.create_task(store._create_user_storage("one"))
        await asyncio.sleep(0)
        assert "one" not in store._users
        release.set()
        await asyncio.gather(first, second)
        assert store._users["one"]["ready"] and len(loads) == 1

    asyncio.run(check())


def test_cookie_restores_login_after_simulation_and_restart(tmp_path):
    playwright = pytest.importorskip("playwright.sync_api")
    try:
        executable = _browser_executable()
    except RuntimeError as exc:
        pytest.skip(str(exc))

    contour = _prepare_contour(tmp_path, qdrant_url="")
    port = _free_port()
    url = f"http://127.0.0.1:{port}"
    server_storage = tmp_path / ".nicegui"
    env = {**os.environ, "PYTHONPATH": str(SRC), "RAG_CONFIG_PATH": contour["config_path"],
           "HF_HUB_OFFLINE": "1", "NICEGUI_STORAGE_PATH": str(server_storage),
           "RAG_UI_SESSION_HTTPS_ONLY": "0", "NICEGUI_SCREEN_TEST_PORT": str(port)}
    server = ("from rag_catalog.ui.nice_app import ui; import sys; "
              "ui.run(host='127.0.0.1', port=int(sys.argv[1]), reload=False, show=False, storage_secret='fixture')")

    @contextmanager
    def running():
        with (tmp_path / "server.log").open("ab") as log:
            proc = subprocess.Popen([sys.executable, "-c", server, str(port)], env=env, cwd=tmp_path,
                                    stdout=log, stderr=subprocess.STDOUT,
                                    creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            try:
                _wait_http(url + "/api/ping", timeout_sec=45)
                yield
            finally:
                proc.terminate()
                proc.wait(timeout=15)

    with playwright.sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True, executable_path=executable)
        try:
            page = browser.new_page()
            logout = page.get_by_role("button", name="Выйти из аккаунта", exact=True)
            refresh = url + "/api/auth/session/refresh"

            def assert_renewed(response):
                cookie = (response.header_value("set-cookie") or "").lower()
                assert cookie.startswith("session=")
                assert "httponly" in cookie and "max-age=" in cookie
                assert "auth_token" not in cookie

            with running():
                page.goto(url + "/shifts")
                page.get_by_label("Логин или email", exact=True).fill("pilot-driver")
                page.get_by_label("Пароль", exact=True).fill(contour["password"])
                with page.expect_response(refresh, timeout=8000) as refreshed:
                    page.get_by_role("button", name="Войти", exact=True).click()
                assert refreshed.value.status == 204
                assert_renewed(refreshed.value)
                logout.wait_for()
                response = page.reload()
                logout.wait_for()
                assert_renewed(response)

            assert Storage.path == Path(os.environ["NICEGUI_STORAGE_PATH"])
            assert Storage.path.parent.name.startswith("rag-pytest-nicegui-")
            assert Storage.path != server_storage
            persisted = set(server_storage.glob("storage-user-*.json"))
            assert persisted
            # Simulate a separate test runner without clearing this runner's API routes.
            subprocess.run(
                [sys.executable, "-c", "from nicegui.testing.general import nicegui_reset_globals\n"
                 "with nicegui_reset_globals(): pass"],
                cwd=tmp_path, check=True, timeout=30,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
            assert all(p.is_file() for p in persisted)

            with running():
                response = page.goto(url + "/shifts")
                logout.wait_for()
                assert_renewed(response)
                assert not page.get_by_label("Пароль", exact=True).count()
                # The handshake can finish before NiceGUI delivers ragSessionActivity('active').
                # Keyboard setup runs on the same socket after that initial render command.
                page.wait_for_function(
                    "window.did_handshake && window._ragKbInit && typeof window.ragSessionActivity === 'function'"
                )
                page.get_by_role("button", name="Применить фильтры", exact=True).wait_for(timeout=8000)
                activity = []
                page.on("request", lambda req: activity.append(req.method) if req.url == refresh else None)
                page.clock.set_fixed_time(datetime.now(timezone.utc) + timedelta(minutes=61))
                with page.expect_response(refresh, timeout=8000) as heartbeat:
                    page.keyboard.press("Tab")
                assert heartbeat.value.status == 204
                assert_renewed(heartbeat.value)
                page.keyboard.press("Tab")
                request = page.context.request
                assert request.post(refresh, headers={"Origin": "https://other.invalid"}).status == 403
                assert activity == ["POST"]
                renewed = request.post(refresh, headers={"Origin": url})
                assert renewed.status == 204
                assert "set-cookie" in renewed.headers
                logout.click()
                page.get_by_label("Пароль", exact=True).wait_for()
                rejected = request.post(refresh, headers={"Origin": url})
                assert rejected.status == 401
                assert "set-cookie" not in rejected.headers
                page.reload()
                page.get_by_label("Пароль", exact=True).wait_for()
        finally:
            browser.close()
