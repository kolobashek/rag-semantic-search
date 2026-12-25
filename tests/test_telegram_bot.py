import time
import traceback
from pathlib import Path

import pytest
import requests

import telegram_bot
from telegram_bot import (
    OPEN_FILE_FEEDBACK,
    _clean_tg_text,
    _file_uri,
    _main_menu,
    _message_file_info,
    _safe_filename,
    chat_action,
    format_fact_answer,
    process_message,
    process_query,
    send_chat_action,
    send_search_results,
    set_bot_commands,
)


def test_opening_file_is_neutral_feedback() -> None:
    assert OPEN_FILE_FEEDBACK == 0


def test_tg_call_does_not_expose_token_in_transport_errors(monkeypatch) -> None:
    token = "123456789:ABC_def-ghi"

    def fail(*_args, **_kwargs):
        raise requests.ConnectTimeout(f"https://api.telegram.org/bot{token}/getUpdates")

    monkeypatch.setattr(telegram_bot.requests, "post", fail)

    with pytest.raises(RuntimeError, match="Telegram API getUpdates unavailable: ConnectTimeout") as exc_info:
        telegram_bot.tg_call(token, "getUpdates", {})

    assert token not in str(exc_info.value)


@pytest.mark.parametrize("operation", ["call", "upload", "download"])
def test_telegram_http_error_never_leaks_token_in_traceback(monkeypatch, tmp_path, operation):
    token = "123456789:private-test-token"
    response = requests.Response()
    response.status_code = 502
    response.url = f"https://api.telegram.org/bot{token}/getUpdates"
    response._content = b"Bad Gateway"
    response._content_consumed = True
    monkeypatch.setattr(telegram_bot.requests, "post", lambda *a, **kw: response)
    monkeypatch.setattr(telegram_bot.requests, "get", lambda *a, **kw: response)
    monkeypatch.setattr(telegram_bot, "send_chat_action", lambda *a, **kw: None)
    document = tmp_path / "document.txt"
    document.write_text("fixture")
    with pytest.raises(telegram_bot.TelegramAPIError, match="HTTP 502") as caught:
        if operation == "call":
            telegram_bot.tg_call(token, "getUpdates", {})
        elif operation == "upload":
            telegram_bot.send_document(token, "123", str(document))
        else:
            telegram_bot.download_file(token, "document.txt", tmp_path / "download.txt")
    assert token not in "".join(traceback.format_exception(caught.value))


@pytest.mark.parametrize("body", [b'not json', b'{"ok":false,"description":"private-test-token"}', b'[]'])
def test_telegram_invalid_responses_do_not_log_response_body(monkeypatch, body):
    token = "private-test-token"
    response = requests.Response()
    response.status_code = 200
    response._content = body
    monkeypatch.setattr(telegram_bot.requests, "post", lambda *a, **kw: response)
    with pytest.raises(telegram_bot.TelegramAPIError) as caught:
        telegram_bot.tg_call(token, "getUpdates", {})
    assert "private-test-token" not in "".join(traceback.format_exception(caught.value))


class _FakeSearcher:
    def __init__(self, fact_result=None, fact_exc=None, search_result=None, search_exc=None, answer_result=None):
        self._fact_result = fact_result
        self._fact_exc = fact_exc
        self._search_result = search_result if search_result is not None else []
        self._search_exc = search_exc
        self._answer_result = answer_result
        self.last_search_kwargs = {}
        self.fact_result_filter = None
        self.answer_result_filter = None

    def answer_fact_question(self, _q, limit=30, *, result_filter=None):
        self.fact_result_filter = result_filter
        if self._fact_exc:
            raise self._fact_exc
        return self._fact_result if self._fact_result is not None else {"ok": False}

    def search(self, *_args, **_kwargs):
        if self._search_exc:
            raise self._search_exc
        self.last_search_kwargs = dict(_kwargs)
        return self._search_result

    def answer_documents(self, *_args, **_kwargs):
        self.answer_result_filter = _kwargs.get("result_filter")
        return self._answer_result if self._answer_result is not None else {"ok": False}


class _FakeAuthDB:
    def __init__(self, out=None, user=None):
        self.out = out
        self.user = {"role": "user", **user} if user else user
        self.events = []
        self.unlinked = False
        self.registration_requests = []

    def confirm_verification(self, *, telegram_chat_id: str, code: str):
        return self.out(telegram_chat_id, code) if callable(self.out) else self.out

    def confirm_password_reset(self, *, telegram_chat_id: str, code: str):
        return self.out(telegram_chat_id, code) if callable(self.out) else self.out

    def get_user_by_telegram_chat_id(self, telegram_chat_id: str):
        return self.user

    def unlink_telegram_chat_id(self, telegram_chat_id: str):
        self.unlinked = True
        if not self.user:
            return None
        username = self.user.get("username")
        self.user = None
        return username

    def log_auth_event(self, **kwargs):
        self.events.append(kwargs)

    def consume_telegram_start_token(self, **kwargs):
        return self.out(**kwargs) if callable(self.out) else self.out


def test_process_query_reports_infra_error_from_fact() -> None:
    s = _FakeSearcher(fact_exc=ConnectionError("qdrant down"))
    out = process_query(s, "сколько весит pc300")
    assert "Ошибка инфраструктуры поиска" in out


def test_process_query_returns_fact_answer() -> None:
    s = _FakeSearcher(
        fact_result={
            "ok": True,
            "answer": "3400 кг согласно ПСМ",
            "source": {
                "filename": "ПСМ PC300.pdf",
                "full_path": r"O:\Обмен\ПСМ\PC300.pdf",
                "text_excerpt": "Масса: 3400 кг",
            },
        }
    )
    out = process_query(s, "сколько весит pc300")
    assert "3400 кг согласно ПСМ" in out
    assert "ПСМ PC300.pdf" in out


def test_process_query_fallback_results() -> None:
    s = _FakeSearcher(
        fact_result={"ok": False},
        search_result=[{"filename": "паспорт.docx", "score": 0.8, "full_path": r"O:\Обмен\паспорт.docx"}],
    )
    out = process_query(s, "паспорт")
    assert "Точный факт не извлечён" in out
    assert "паспорт.docx" in out


def test_process_query_returns_rag_answer_for_question() -> None:
    s = _FakeSearcher(
        fact_result={"ok": False},
        answer_result={
            "ok": True,
            "answer": "В документах указано, что договор действует до 2026 года.",
            "sources": [{"filename": "договор.docx", "full_path": r"O:\Обмен\договор.docx", "citation": "[S1] договор.docx · chunk 2"}],
        },
    )
    out = process_query(s, "когда действует договор?", username="ivan")
    assert "Ответ по документам:" in out
    assert "действует до 2026" in out
    assert "Источники:" in out
    assert "[S1] договор.docx" in out


def test_process_query_no_results() -> None:
    s = _FakeSearcher(fact_result={"ok": False}, search_result=[])
    out = process_query(s, "нечто редкое")
    assert out == "Ничего не найдено."


def test_interactive_search_sends_result_and_nav_buttons(monkeypatch) -> None:
    s = _FakeSearcher(
        search_result=[
            {"filename": "паспорт.pdf", "full_path": r"O:\Обмен\паспорт.pdf", "extension": ".pdf", "score": 0.9},
            {"filename": "договор.docx", "full_path": r"O:\Обмен\договор.docx", "extension": ".docx", "score": 0.8},
        ]
    )
    sent = []

    def fake_send_message(token, chat_id, text, reply_markup=None):
        sent.append({"token": token, "chat_id": chat_id, "text": text, "reply_markup": reply_markup})
        return len(sent)

    monkeypatch.setattr(telegram_bot, "send_message", fake_send_message)

    sid = send_search_results("token", s, chat_id="777", query="паспорт", username="ivan", user={"username": "ivan", "role": "user"})

    assert sid
    assert len(sent) == 3
    assert "паспорт.pdf" in sent[0]["text"]
    assert "score=" not in sent[0]["text"]
    first_keyboard = sent[0]["reply_markup"]["inline_keyboard"]
    assert first_keyboard[0][0]["text"] == "📥 Получить"
    assert first_keyboard[0][1]["text"] == "👍"
    assert first_keyboard[0][2]["text"] == "👎"
    nav_keyboard = sent[-1]["reply_markup"]["inline_keyboard"]
    assert any(button["text"] == "Ещё ↓" for row in nav_keyboard for button in row)
    assert any(button["text"] == "PDF" for row in nav_keyboard for button in row)
    assert any(button["text"] == "Уточнить запрос" for row in nav_keyboard for button in row)


def test_send_chat_action_calls_telegram_api(monkeypatch) -> None:
    calls = []
    monkeypatch.setattr(telegram_bot, "tg_call", lambda token, method, payload: calls.append((token, method, payload)) or {"ok": True})

    send_chat_action("token", "777", "typing")

    assert calls == [("token", "sendChatAction", {"chat_id": "777", "action": "typing"})]


def test_chat_action_sends_initial_action_and_stops(monkeypatch) -> None:
    calls = []
    monkeypatch.setattr(telegram_bot, "tg_call", lambda token, method, payload: calls.append((method, payload)) or {"ok": True})

    with chat_action("token", "777", "typing"):
        pass

    assert calls[0] == ("sendChatAction", {"chat_id": "777", "action": "typing"})


def test_main_menu_contains_admin_buttons() -> None:
    menu = _main_menu({"username": "admin", "role": "admin"})
    labels = [button["text"] for row in menu["keyboard"] for button in row]
    assert "Заявка" not in labels
    assert "Добавить пользователя" in labels
    assert "Заявки" in labels


def test_main_menu_hides_admin_and_request_buttons_for_regular_user() -> None:
    menu = _main_menu({"username": "ivan", "role": "user"})
    labels = [button["text"] for row in menu["keyboard"] for button in row]
    assert "Заявка" not in labels
    assert "Добавить пользователь" not in labels
    assert "Добавить пользователя" not in labels
    assert "Заявки" not in labels
    assert "Поиск" in labels


def test_main_menu_shows_request_for_unknown_user() -> None:
    menu = _main_menu(None)
    labels = [button["text"] for row in menu["keyboard"] for button in row]
    assert "Заявка" in labels
    assert "Добавить файл" not in labels


def test_set_bot_commands_hides_admin_commands_by_default(monkeypatch) -> None:
    calls = []
    monkeypatch.setattr(telegram_bot, "tg_call", lambda token, method, payload: calls.append(payload) or {"ok": True})

    set_bot_commands("token")

    commands = [item["command"] for item in calls[0]["commands"]]
    assert "requests" not in commands
    assert "add_user" not in commands


def test_safe_filename_removes_path_and_forbidden_chars() -> None:
    assert _safe_filename(r"..\secret:bad?.pdf") == "secret_bad_.pdf"
    assert _safe_filename("   ") == "telegram_file"


def test_message_file_info_document() -> None:
    info = _message_file_info(
        {
            "document": {
                "file_id": "abc",
                "file_name": r"..\invoice?.pdf",
                "file_size": 123,
            }
        }
    )
    assert info["file_id"] == "abc"
    assert info["file_name"] == "invoice_.pdf"
    assert info["kind"] == "document"


def test_message_file_info_picks_largest_photo() -> None:
    info = _message_file_info(
        {
            "photo": [
                {"file_id": "small", "file_size": 10},
                {"file_id": "large", "file_size": 20},
            ]
        }
    )
    assert info["file_id"] == "large"
    assert info["kind"] == "photo"


@pytest.fixture
def feedback_chat(monkeypatch, tmp_path):
    from rag_catalog.integrations import feedback_inbox

    calls, answers, fetched = [], [], []
    auth = _FakeAuthDB(user={"username": "owner", "status": "active", "telegram_chat_id": "71"})
    monkeypatch.setattr(feedback_inbox, "is_owner",
                        lambda cfg, user, provider, actor: provider == "telegram" and actor == "71" and user == auth.user)
    monkeypatch.setattr(telegram_bot, "send_message",
                        lambda token, chat, text, *args: answers.append((chat, text)))
    monkeypatch.setattr(telegram_bot, "get_file_info",
                        lambda token, file_id: fetched.append(file_id) or {"file_path": "media/a.bin", "file_size": 3})

    def enqueue(cfg, **params):
        destination = tmp_path / "source"
        assert params["download"](destination, 4) == 3
        assert destination.read_bytes() == b"abc"
        calls.append(params)
        return 12

    def get(url, **kwargs):
        assert url == "https://api.telegram.org/file/bottest/media/a.bin"
        assert kwargs["stream"] and not kwargs["allow_redirects"]
        response = requests.Response()
        response.status_code = 200
        response._content = b"abc"
        response._content_consumed = True
        return response

    monkeypatch.setattr(feedback_inbox, "enqueue", enqueue)
    monkeypatch.setattr(telegram_bot.requests, "get", get)
    monkeypatch.setattr(telegram_bot, "save_telegram_upload",
                        lambda **kw: pytest.fail("Private media must not go into the indexed catalog"))
    monkeypatch.setattr(telegram_bot, "send_chat_action", lambda *args: None)

    def send(*, actor=71, chat=None, **fields):
        message = {"message_id": 45, "date": 1700000000, "from": {"id": actor, "first_name": "Владелец"},
                   "chat": chat or {"id": actor, "type": "private"}, **fields}
        telegram_bot.handle_update("test", auth, {}, {"update_id": 321, "message": message})

    return send, calls, answers, fetched


@pytest.mark.parametrize(("media", "kind", "name"), [
    ({"voice": {"file_id": "item"}}, "audio", "voice.ogg"),
    ({"audio": {"file_id": "item", "file_name": "recording.mp3"}}, "audio", "recording.mp3"),
    ({"document": {"file_id": "item", "file_name": "recording", "mime_type": "audio/ogg"}}, "audio", "recording"),
    ({"document": {"file_id": "item", "mime_type": "application/ogg"}}, "audio", "document"),
    ({"document": {"file_id": "item", "file_name": "../photo.PNG", "mime_type": "application/octet-stream"}},
     "image", "photo.PNG"),
    ({"photo": [{"file_id": "item", "width": 1200, "height": 900},
                {"file_id": "preview", "width": 64, "height": 48, "file_size": 3}]}, "image", "photo.jpg"),
])
def test_private_feedback_media(feedback_chat, media, kind, name):
    send, calls, answers, fetched = feedback_chat
    send(**media, caption="Моё замечание")
    assert fetched == ["item"]
    assert answers == [("71", "Принято для Codex №12.")]
    (item,) = calls
    assert item["provider"] == "telegram" and item["sender_id"] == "71"
    assert (item["event_id"], item["item"]) == ("message:71:45", 0)
    assert (item["kind"], item["filename"]) == (kind, name)
    assert item["timestamp"] == 1700000000 and item["caption"] == "Моё замечание"
    assert not item["forwarded"] and item["author"] == "Владелец"


@pytest.mark.parametrize(("forward", "author"), [
    ({"forward_origin": {"type": "user", "sender_user": {"id": 91, "first_name": "Анна", "last_name": "И."}}}, "Анна И."),
    ({"forward_origin": {"type": "hidden_user", "sender_user_name": "Мария"}}, "Мария"),
    ({"forward_origin": {"type": "channel", "chat": {"title": "Смены"}}}, "Смены"),
    ({"forward_from": {"first_name": "Ирина"}}, "Ирина"),
    ({"forward_sender_name": "Нина"}, "Нина"),
    ({"forward_date": 1699999999}, ""),
])
def test_telegram_feedback_forward_origin_is_not_the_actor(feedback_chat, forward, author):
    send, calls, answers, _ = feedback_chat
    send(voice={"file_id": "voice"}, **forward)
    assert calls[0]["forwarded"] and calls[0]["author"] == author
    assert calls[0]["sender_id"] == answers[0][0] == "71"


def test_telegram_feedback_redelivery_is_not_downloaded_or_queued_twice(tmp_path, monkeypatch):
    from rag_catalog.integrations import feedback_inbox

    cfg = {"feedback_state_dir": str(tmp_path)}
    (tmp_path / "settings.json").write_text('{"enabled":true,"owner":"owner","telegram":"71"}')
    auth = _FakeAuthDB(user={"username": "owner", "status": "active", "telegram_chat_id": "71"})
    msg = {"chat": {"id": 71, "type": "private"}, "from": {"id": 71}, "message_id": 45,
           "voice": {"file_id": "file1"}, "forward_sender_name": "Мария", "caption": "Замечание"}
    replies, fetched = [], []
    monkeypatch.setattr(telegram_bot, "send_message", lambda token, chat, text: replies.append(text))
    monkeypatch.setattr(telegram_bot, "get_file_info",
                        lambda token, file_id: fetched.append(file_id) or {"file_path": "voice/a.oga"})
    monkeypatch.setattr(telegram_bot, "download_file", lambda token, path, dest, **kw: dest.write_bytes(b"test"))
    for update in (111, 112):
        telegram_bot.handle_update("test", auth, cfg, {"update_id": update, "message": msg})
    assert replies == ["Принято для Codex №1."] * 2 and fetched == ["file1"]
    with feedback_inbox.connect(cfg) as db:
        rows = db.execute("SELECT provider, kind, author, caption, media FROM feedback").fetchall()
    assert [tuple(row) for row in rows] == [("telegram", "audio", "Мария", "Замечание", b"test")]


def test_telegram_feedback_access_and_existing_routes(feedback_chat, monkeypatch):
    send, calls, answers, fetched = feedback_chat
    send(actor=91, voice={"file_id": "other"}, forward_from={"id": 71})
    send(chat={"id": 71, "type": "group"}, voice={"file_id": "group"})
    send(chat={"id": 91, "type": "private"}, voice={"file_id": "wrong"})
    assert not answers
    uploads = []
    monkeypatch.setattr(telegram_bot, "save_telegram_upload",
                        lambda **kw: uploads.append(kw["msg"]) or {"ok": True})
    send(photo=[{"file_id": "upload"}], caption="/upload")
    send(photo=[{"file_id": "waybill"}], caption="  /waybill 3")
    send(document={"file_id": "normal", "file_name": "doc.pdf"})
    send(actor=91, photo=[{"file_id": "other"}])
    assert len(uploads) == 4 and len(answers) == 4
    assert not calls and not fetched


def test_telegram_feedback_failure_does_not_expose_secrets_or_index_media(feedback_chat, monkeypatch, caplog):
    send, calls, answers, _ = feedback_chat

    def fail(*args):
        raise telegram_bot.TelegramAPIError("private-token/private-path")

    monkeypatch.setattr(telegram_bot, "get_file_info", fail)
    send(photo=[{"file_id": "private-file"}], caption="private-caption")
    assert not calls
    assert answers[0][0] == "71" and "Не удалось" in answers[0][1]
    assert "private-" not in caplog.text + answers[0][1]


def test_telegram_feedback_never_forwards_login_link_or_invalid_download(feedback_chat, monkeypatch):
    send, calls, answers, fetched = feedback_chat
    send(voice={"file_id": "id"}, caption="https://t.me/bot?start=login_secret")
    assert "secret" not in answers[0][1] and "Не удалось" in answers[0][1]
    monkeypatch.setattr(telegram_bot.requests, "get", lambda *a, **k: pytest.fail("unexpected download"))
    for path, size in (("../getMe", 3), ("https://outside.test/audio", 3), ("large.ogg", 5)):
        monkeypatch.setattr(telegram_bot, "get_file_info",
                            lambda *a, p=path, n=size: {"file_path": p, "file_size": n})
        send(voice={"file_id": "id"})
        assert "Не удалось" in answers[-1][1]
    assert not calls and not fetched


@pytest.mark.parametrize(("status", "length"), [(200, "5"), (200, ""), (302, "")])
def test_telegram_feedback_download_rejects_oversize_or_redirect(monkeypatch, tmp_path, status, length):
    response = requests.Response()
    response.status_code = status
    response.headers["Content-Length"] = length
    response._content = b"abcde"
    response._content_consumed = True
    monkeypatch.setattr(telegram_bot.requests, "get", lambda *args, **kwargs: response)
    destination = tmp_path / "file"
    with pytest.raises((ValueError, telegram_bot.TelegramAPIError)):
        telegram_bot.download_file("test", "media/a.bin", destination, max_bytes=4)
    assert not destination.exists() or not destination.stat().st_size


def test_process_message_verify_success() -> None:
    s = _FakeSearcher(fact_result={"ok": False}, search_result=[])
    auth = _FakeAuthDB({"ok": True, "username": "ivan"})
    out = process_message(
        searcher=s,
        auth_db=auth,
        text="/verify 123456",
        chat_id="777",
        allowed_chat_id="",
    )
    assert "подтверждён" in out
    assert "ivan" in out
    assert auth.events[-1]["event_type"] == "telegram_verify_success"


def test_process_message_verify_not_found() -> None:
    s = _FakeSearcher(fact_result={"ok": False}, search_result=[])
    auth = _FakeAuthDB({"ok": False, "reason": "not_found"})
    out = process_message(
        searcher=s,
        auth_db=auth,
        text="/verify 000000",
        chat_id="777",
        allowed_chat_id="123",
    )
    assert "Доступ запрещён" in out


def test_process_message_recover_success() -> None:
    s = _FakeSearcher(fact_result={"ok": False}, search_result=[])
    auth = _FakeAuthDB({"ok": True, "username": "ivan"})
    out = process_message(
        searcher=s,
        auth_db=auth,
        text="/recover 123456",
        chat_id="777",
        allowed_chat_id="",
    )
    assert "Код восстановления подтверждён" in out


def test_process_message_denies_search_for_unauthorized_chat() -> None:
    s = _FakeSearcher(fact_result={"ok": False}, search_result=[{"filename": "secret.pdf"}])
    auth = _FakeAuthDB(user=None)
    out = process_message(
        searcher=s,
        auth_db=auth,
        text="паспорт",
        chat_id="777",
        allowed_chat_id="",
    )
    assert "Доступ запрещён" in out
    assert s.last_search_kwargs == {}
    assert auth.events[-1]["event_type"] == "telegram_search_denied"


def test_process_message_allows_search_for_verified_user() -> None:
    s = _FakeSearcher(
        fact_result={"ok": False},
        search_result=[{"filename": "паспорт.docx", "score": 0.8, "full_path": r"O:\Обмен\паспорт.docx"}],
    )
    auth = _FakeAuthDB(user={"username": "ivan", "telegram_chat_id": "777", "status": "active"})
    out = process_message(
        searcher=s,
        auth_db=auth,
        text="паспорт",
        chat_id="777",
        allowed_chat_id="",
    )
    assert "паспорт.docx" in out
    assert s.last_search_kwargs["username"] == "ivan"
    assert auth.events[-1]["event_type"] == "telegram_search"


def test_help_hides_admin_commands_for_regular_user() -> None:
    s = _FakeSearcher(fact_result={"ok": False}, search_result=[])
    auth = _FakeAuthDB(user={"username": "ivan", "telegram_chat_id": "777", "role": "user", "status": "active"})
    out = process_message(
        searcher=s,
        auth_db=auth,
        text="/help",
        chat_id="777",
        allowed_chat_id="",
    )
    assert "Команды администратора" not in out
    assert "/add_user" not in out
    assert "/requests" not in out


def test_help_shows_admin_commands_for_admin() -> None:
    s = _FakeSearcher(fact_result={"ok": False}, search_result=[])
    auth = _FakeAuthDB(user={"username": "admin", "telegram_chat_id": "777", "role": "admin", "status": "active"})
    out = process_message(
        searcher=s,
        auth_db=auth,
        text="/help",
        chat_id="777",
        allowed_chat_id="",
    )
    assert "Команды администратора" in out
    assert "/add_user" in out
    assert "/requests" in out


def test_process_message_whoami_for_verified_user() -> None:
    s = _FakeSearcher(fact_result={"ok": False}, search_result=[])
    auth = _FakeAuthDB(user={"username": "ivan", "telegram_chat_id": "777", "role": "admin", "status": "active"})
    out = process_message(
        searcher=s,
        auth_db=auth,
        text="/whoami",
        chat_id="777",
        allowed_chat_id="",
    )
    assert "ivan" in out
    assert "Администратор" in out
    assert auth.events[-1]["event_type"] == "telegram_whoami"


def test_process_message_logout_unlinks_telegram() -> None:
    s = _FakeSearcher(fact_result={"ok": False}, search_result=[])
    auth = _FakeAuthDB(user={"username": "ivan", "telegram_chat_id": "777", "role": "user", "status": "active"})
    out = process_message(
        searcher=s,
        auth_db=auth,
        text="/logout",
        chat_id="777",
        allowed_chat_id="",
    )
    assert "отвязан" in out
    assert auth.unlinked is True
    assert auth.user is None
    assert auth.events[-1]["event_type"] == "telegram_logout"


def test_process_message_help_is_logged() -> None:
    s = _FakeSearcher(fact_result={"ok": False}, search_result=[])
    auth = _FakeAuthDB(user={"username": "ivan", "telegram_chat_id": "777", "role": "user", "status": "active"})
    out = process_message(
        searcher=s,
        auth_db=auth,
        text="/help",
        chat_id="777",
        allowed_chat_id="",
    )
    assert "Для поиска напишите" in out
    assert auth.events[-1]["event_type"] == "telegram_help"


def test_process_message_start_for_unauthorized_contains_chat_id() -> None:
    s = _FakeSearcher(fact_result={"ok": False}, search_result=[])
    auth = _FakeAuthDB(user=None)
    out = process_message(
        searcher=s,
        auth_db=auth,
        text="/start",
        chat_id="777",
        allowed_chat_id="",
    )
    assert "Ваш Telegram ID: 777" in out


def test_process_message_start_verify_payload_confirms_user() -> None:
    s = _FakeSearcher(fact_result={"ok": False}, search_result=[])
    auth = _FakeAuthDB(out={"ok": True, "username": "ivan"}, user={"username": "ivan", "telegram_chat_id": "777", "status": "active"})
    out = process_message(
        searcher=s,
        auth_db=auth,
        text="/start verify_123456",
        chat_id="777",
        allowed_chat_id="",
    )
    assert "Авторизация прошла успешно" in out
    assert "Для поиска напишите" in out


def test_process_message_start_link_payload_uses_token_flow() -> None:
    s = _FakeSearcher(fact_result={"ok": False}, search_result=[])
    auth = _FakeAuthDB(
        out={"ok": True, "purpose": "link", "username": "ivan"},
        user={"username": "ivan", "telegram_chat_id": "777", "role": "user", "status": "active"},
    )
    out = process_message(
        searcher=s,
        auth_db=auth,
        text="/start link_secret",
        chat_id="777",
        allowed_chat_id="",
        telegram_username="ivan_tg",
    )
    assert "Авторизация прошла успешно" in out


@pytest.fixture
def employee_chat(tmp_path, monkeypatch):
    from rag_catalog.core.user_auth_db import UserAuthDB

    db = UserAuthDB(str(tmp_path / "employees.db"))
    responses, notices = [], []
    cfg = {"employee_office_url": "https://office.example.com", "telegram_bot_link": "https://t.me/unit_test_bot"}
    monkeypatch.setattr(telegram_bot, "send_message",
                        lambda token, chat, text, reply_markup=None: responses.append((chat, text, reply_markup)))
    monkeypatch.setattr(telegram_bot, "answer_callback_query", lambda *args: None)
    monkeypatch.setattr(telegram_bot, "dispatch_notice", lambda cfg, notice: notices.append(notice) or True)

    def update(actor, *, text="", callback="", chat=None, kind="private", **fields):
        actor = int(actor)
        message = {"chat": {"id": chat if chat is not None else actor, "type": kind}, **fields}
        sender = {"id": actor, "first_name": "Сотрудник"}
        payload = ({"callback_query": {"id": "test", "from": sender, "message": message, "data": callback}}
                   if callback else {"message": {**message, "from": sender, "text": text}})
        start = len(responses)
        telegram_bot.handle_update("unit", db, cfg, {"update_id": start + 1, **payload})
        return responses[-1] if len(responses) > start else None

    return db, update, responses, notices


def _choose(reply, label):
    return next(b["callback_data"] for row in reply[2]["inline_keyboard"] for b in row if b["text"] == label)


def _create_staff(db, username, sender, roles):
    assert db.admin_create_user(username=username, password="local_fixture_password", telegram_chat_id=str(sender),
                                roles=roles, must_change_password=False)


def test_public_menu_deeplink_reopens_guest_and_driver_menus(employee_chat):
    db, update, _, _ = employee_chat
    update(73, text="/request")
    guest = update(73, text="/start menu")
    assert _choose(guest, "Подать заявку") == "ob:request"
    assert guest[1:] == update(73, text="/menu")[1:]
    assert update(73, text="/start menu", kind="group") is None
    _create_staff(db, "public-driver", 74, ["driver"])
    driver = update(74, text="/start menu")
    assert driver[1:] == update(74, text="/menu")[1:]
    assert "Смены" in [button["text"] for row in driver[2]["keyboard"] for button in row]


def test_driver_and_dispatcher_have_shift_features_without_catalog(employee_chat, monkeypatch):
    import rag_catalog.ui.helpers as helpers

    db, update, _, _ = employee_chat
    _create_staff(db, "driver1", 71, ["driver"])
    _create_staff(db, "dispatcher1", 72, ["dispatcher"])
    monkeypatch.setattr(helpers, "_cached_searcher_if_ready", lambda *a, **kw: pytest.fail("search must stay closed"))
    for actor, role, heading in [(71, "Водитель", "Мои смены"), (72, "Диспетчер", "Журнал смен сотрудников")]:
        answer = update(actor, text="/whoami")
        assert role in answer[1]
        labels = [b["text"] for row in answer[2]["keyboard"] for b in row]
        assert "Смены" in labels and "Каталог" not in labels and "Заявка" not in labels
        journal = update(actor, text="Смены")[1]
        assert heading in journal and "https://office.example.com/shifts" in journal
        assert "https://office.example.com/shifts" in update(actor, text="Путевой лист")[1]
        for command in ["Каталог", "/upload", "/search", "название документа"]:
            assert "закрыт" in update(actor, text=command)[1]
        assert "закрыт" in update(actor, callback="more:old")[1]
        assert "https://office.example.com/shifts" in update(actor, document={"file_id": "bad"})[1]


def test_private_login_requires_explicit_button_and_ignores_foreign_chat(employee_chat):
    db, update, _, _ = employee_chat
    _create_staff(db, "driver1", 71, ["driver"])
    challenge = db.create_telegram_login_challenge()
    private = challenge["token"]
    verifier = challenge["verifier"]
    assert update(71, text="/start login_" + private, kind="group") is None
    assert update(71, text="/start login_" + private, chat=72) is None
    reply = update(71, text="/start login_" + private)
    button = _choose(reply, "Подтвердить вход в браузере")
    assert verifier not in repr(reply)
    assert db.consume_confirmed_telegram_login(verifier=verifier)["reason"] == "pending"
    assert not update(72, chat=71, callback=button)
    assert not update(71, kind="supergroup", callback=button)
    assert db.consume_confirmed_telegram_login(verifier=verifier)["reason"] == "pending"
    assert "подтверждён" in update(71, callback=button)[1]
    assert not db.consume_confirmed_telegram_login(verifier=private)["ok"]
    assert db.consume_confirmed_telegram_login(verifier=verifier)["username"] == "driver1"
    assert not db.consume_confirmed_telegram_login(verifier=verifier)["ok"]
    assert "Подтвердить" not in update(99, text="/start login_" + private)[1]
    assert private not in repr(db.list_auth_events()) and verifier not in repr(db.list_auth_events())


def test_telegram_user_picker_creates_pending_bound_invite_only_after_confirmation(employee_chat):
    db, update, responses, notices = employee_chat
    _create_staff(db, "admin1", 11, ["admin"])
    _create_staff(db, "office1", 12, ["user"])
    contact = {"user_id": 44, "first_name": "Иван", "last_name": "Петров"}
    update(12, contact=contact)
    assert not db.get_user_by_telegram_chat_id("44")
    update(11, text="/add_user")
    pick = responses[-2][2]["keyboard"][0][0]["request_users"]
    assert pick["user_is_bot"] is False
    reply = update(11, users_shared={"request_id": pick["request_id"], "users": [contact]})
    assert "Иван Петров" in reply[1]
    assert any("✓ Водитель" == b["text"] for row in reply[2]["inline_keyboard"] for b in row)
    reply = update(11, callback=_choose(reply, "Далее"))
    assert "Водитель" in reply[1]
    reply = update(11, callback=_choose(reply, "Создать приглашение"))
    link = reply[1].split("?start=")[1]
    assert not any(r[0] == "44" for r in responses)
    assert not notices and "Временный пароль" not in repr(responses)
    assert "недоступно" in update(45, text="/start " + link)[1]
    activation = update(44, text="/start " + link)
    assert activation[2]["inline_keyboard"][0][0]["url"].startswith("https://office.example.com/auth/activate#token=")
    assert not db.get_user_by_telegram_chat_id("44")
    assert link not in repr(db.list_auth_events())


@pytest.mark.parametrize("decision,confirm_label,notice", [
    ("/approve", "Одобрить заявку", "одобрена"), ("/reject", "Да, отклонить", "отклонена"),
])
def test_telegram_approval_and_rejection_notify_requester(employee_chat, decision, confirm_label, notice):
    db, update, _, notices = employee_chat
    _create_staff(db, "admin1", 11, ["admin"])
    update(44, text="/register")
    reply = update(44, text="Иван Петров")
    reply = update(44, callback=_choose(reply, "Отправить заявку"))
    assert "ожидает" in reply[1]
    pending = db.list_employee_requests(admin_username="admin1")
    assert len(pending) == 1 and pending[0]["sender_id"] == "44"
    request_id = pending[0]["id"]
    assert "администратору" in update(45, text=f"{decision} {request_id}")[1]
    reply = update(11, text=f"{decision} {request_id}")
    if decision == "/approve":
        reply = update(11, callback=_choose(reply, "Создать новый кабинет"))
        reply = update(11, callback=_choose(reply, "Далее"))
    reply = update(11, callback=_choose(reply, confirm_label))
    assert notice in reply[1]
    assert notices[0]["reviewers"] == [[("telegram", "11")]]
    assert notices[1:] == [{"provider": "telegram", "sender_id": "44",
                        "text": f"Ваша заявка {notice}. Откройте /status для подробностей."}]
    reply = update(44, text="/status")
    if decision == "/approve":
        assert "#token=" in reply[2]["inline_keyboard"][0][0]["url"]
    else:
        assert "отклонил" in reply[1]


def test_telegram_administrator_can_choose_an_existing_profile_from_the_request(employee_chat):
    db, update, _, notices = employee_chat
    _create_staff(db, "admin1", 11, ["admin"])
    assert db.admin_create_user(username="dispatch1", display_name="Виктор", roles=["dispatcher"],
                                password="working-password", must_change_password=False)
    request = db.submit_employee_request(provider="telegram", sender_id="44", display_name="Виктор")
    decision = update(11, text=f"/approve {request['id']}")
    profiles = update(11, callback=_choose(decision, "Привязать к кабинету"))
    assert "выберите" in profiles[1].lower()
    matching = update(11, text="Виктор")
    selected = update(11, callback=_choose(matching, "dispatch1 · Виктор"))
    assert "Логин кабинета: dispatch1" in selected[1] and not notices
    update(11, callback=_choose(selected, "Подтвердить привязку к кабинету"))
    assert len(notices) == 1 and notices[0]["sender_id"] == "44" and notices[0]["open_office"]
    result = update(44, text="/status")
    assert result[1] == notices[0]["text"] and "Открыть бота Telegram" in result[1]
    assert result[2]["inline_keyboard"][0][0]["url"] == "https://office.example.com"


@pytest.mark.parametrize("button", ["more:acl", "open:acl:0", "cat:acl:pg:0"])
def test_telegram_callbacks_recheck_current_groups(employee_chat, monkeypatch, button):
    db, update, _, _ = employee_chat
    _create_staff(db, "office1", 12, ["user"])
    user = {"username": "office1", "role": "user", "group_ids": ["revoked"]}

    def restrict(cfg, current, results):
        return results if "revoked" in current["group_ids"] else []

    monkeypatch.setattr(telegram_bot, "acl_filter_results", restrict)
    monkeypatch.setattr(telegram_bot, "send_document", lambda *a, **kw: pytest.fail("revoked file"))
    sessions = telegram_bot.CATALOG_SESSIONS if button.startswith("cat:") else telegram_bot.SEARCH_SESSIONS
    monkeypatch.setitem(sessions, "acl", {"user": user, "username": "office1", "chat_id": "12", "created_at": time.time(),
                                         "cfg": {"cloud_drive_db_path": "dummy"}, "all_paths": ["closed.pdf"],
                                         "results": [{"full_path": "closed.pdf"}]})
    assert "изменился" in update(12, callback=button)[1]


@pytest.fixture
def telegram_cloud_download(employee_chat, tmp_path, monkeypatch):
    from rag_catalog.ui import helpers

    db, update, _, _ = employee_chat
    _create_staff(db, "office1", 12, ["user"])
    cfg = dict(users_db_path=str(db.db_path), catalog_path=str(tmp_path / "offline"),
               cloud_drive_db_path=str(tmp_path / "cloud.db"), cloud_drive_storage="local",
               cloud_drive_storage_root=str(tmp_path / "objects"), cloud_drive_enabled=True)
    monkeypatch.setattr(helpers, "_CD_SERVICE_CACHE", {})
    service = helpers._cd_cached_service(cfg)
    assert service is not None
    service.registry.ensure_root_folder(root_name="root", source_path=cfg["catalog_path"])
    sent = []

    def post(url, *, data, files, timeout):
        assert url.endswith("/sendDocument")
        filename, stream = files["document"][:2]
        sent.append((data["chat_id"], filename, stream.read(), Path(stream.name)))
        response = requests.Response()
        response.status_code = 200
        response._content = b'{"ok":true}'
        return response

    monkeypatch.setattr(telegram_bot, "send_chat_action", lambda *a, **kw: None)
    monkeypatch.setattr(telegram_bot.requests, "post", post)

    def publish(filename, content, member=""):
        source = tmp_path / filename
        source.write_bytes(content)
        node = service.upload_file(filename=filename, source_path=str(source))
        permission = service.grant_path_permission(subject_type="user", subject_id="office1", path=filename)
        assert not Path(node["source_path"]).exists()
        path = node["source_path"] + ("::" + member if member else "")
        # Legacy metadata can have an offline source path and empty cloud identifiers.
        result = dict(full_path=path, filename=Path(member or filename).name, cloud_file_id="", cloud_path="")
        session = dict(cfg=cfg, chat_id="12", username="office1", user=db.get_user(username="office1"),
                       created_at=time.time())
        monkeypatch.setitem(telegram_bot.SEARCH_SESSIONS, "cloud", dict(session, results=[result]))
        catalog = dict(session, all_paths=[path], items=[("f", path)])
        monkeypatch.setitem(telegram_bot.CATALOG_SESSIONS, "cloud", catalog)
        return permission["id"]

    return update, service, publish, sent


@pytest.mark.parametrize("button", ["open:cloud:0", "cat:cloud:f:0"])
def test_telegram_downloads_cloud_file_when_source_is_offline(telegram_cloud_download, button):
    update, _, publish, sent = telegram_cloud_download
    publish("Справка.pdf", b"%PDF-cloud")
    reply = update(12, callback=button)
    assert len(sent) == 1, reply
    chat_id, filename, content, path = sent[0]
    assert (chat_id, filename, content) == ("12", "Справка.pdf", b"%PDF-cloud")
    assert not path.exists()


def test_telegram_downloads_only_the_selected_archive_member(telegram_cloud_download, monkeypatch):
    from rag_catalog.core import archive_preview

    update, _, publish, sent = telegram_cloud_download
    publish("Пакет.rar", b"archive", member="Сканы/Справка.pdf")

    def extract(archive, member, target):
        assert archive.read_bytes() == b"archive"
        assert member == "Сканы/Справка.pdf"
        target.write_bytes(b"%PDF-member")

    monkeypatch.setattr(archive_preview, "_extract", extract)
    reply = update(12, callback="open:cloud:0")
    assert len(sent) == 1, reply
    chat_id, filename, content, path = sent[0]
    assert (chat_id, filename, content) == ("12", "Справка.pdf", b"%PDF-member")
    assert not path.exists()


@pytest.mark.parametrize("change", ["revoke", "replace"])
def test_telegram_rechecks_cloud_file_after_download(telegram_cloud_download, change, tmp_path, monkeypatch):
    update, service, publish, sent = telegram_cloud_download
    permission = publish("Справка.pdf", b"%PDF-original")
    download = service.storage.download_file
    downloaded = []

    def download_then_change(storage_key, target_path):
        download(storage_key, target_path)
        if change == "revoke":
            assert service.revoke_permission(permission)
        else:
            replacement = tmp_path / "new.pdf"
            replacement.write_bytes(b"%PDF-replacement")
            service.upload_file(filename="Справка.pdf", source_path=str(replacement))
        downloaded.append(target_path)

    monkeypatch.setattr(service.storage, "download_file", download_then_change)
    reply = update(12, callback="open:cloud:0")
    assert downloaded and not any(path.exists() for path in downloaded)
    assert not sent
    assert reply and reply[1]


def test_telegram_storage_error_does_not_send_local_copy_or_log_paths(telegram_cloud_download, monkeypatch, caplog):
    update, service, publish, sent = telegram_cloud_download
    publish("private.pdf", b"cloud")
    local = Path(telegram_bot.SEARCH_SESSIONS["cloud"]["results"][0]["full_path"])
    local.parent.mkdir(parents=True, exist_ok=True)
    local.write_bytes(b"stale")

    def fail(storage_key, target_path):
        raise RuntimeError(f"unavailable: {storage_key} {local}")

    monkeypatch.setattr(service.storage, "download_file", fail)
    reply = update(12, callback="open:cloud:0")
    assert not sent and "прочитать" in reply[1]
    assert "stage=prepare" in caplog.text
    assert "private.pdf" not in reply[1] + caplog.text


def test_telegram_send_error_logs_safe_http_status_and_cleans_up(telegram_cloud_download, monkeypatch, caplog):
    update, _, publish, sent = telegram_cloud_download
    publish("private.pdf", b"cloud")
    paths = []

    def fail(url, *, data, files, timeout):
        paths.append(Path(files["document"][1].name))
        response = requests.Response()
        response.status_code = 502
        response.url = "https://api.telegram.org/botprivate-test-token/sendDocument"
        return response

    monkeypatch.setattr(telegram_bot.requests, "post", fail)
    reply = update(12, callback="open:cloud:0")
    assert not sent and "отправить" in reply[1]
    assert len(paths) == 1 and not paths[0].exists()
    assert "stage=sendDocument" in caplog.text and "HTTP 502" in caplog.text
    assert "private-test-token" not in reply[1] + caplog.text


def test_telegram_checks_file_size_before_storage_download(telegram_cloud_download, monkeypatch):
    update, service, publish, sent = telegram_cloud_download
    publish("report.pdf", b"12345")
    monkeypatch.setattr(telegram_bot, "MAX_DOCUMENT_BYTES", 4)
    monkeypatch.setattr(service.storage, "download_file", lambda *args: pytest.fail("oversized download"))
    reply = update(12, callback="open:cloud:0")
    assert not sent and "50 МБ" in reply[1]


def test_telegram_catalog_without_cloud_still_sends_local_file(employee_chat, tmp_path, monkeypatch):
    db, update, _, _ = employee_chat
    _create_staff(db, "office1", 12, ["user"])
    file = tmp_path / "report.pdf"
    file.write_bytes(b"local")
    session = dict(cfg={"catalog_path": str(tmp_path)}, chat_id="12", username="office1",
                   results=[{"full_path": str(file)}], created_at=time.time())
    monkeypatch.setitem(telegram_bot.SEARCH_SESSIONS, "local", session)
    monkeypatch.setattr(telegram_bot, "send_chat_action", lambda *a, **kw: None)
    sent = []
    monkeypatch.setattr(telegram_bot, "send_document",
                        lambda token, chat, path, **kwargs: sent.append((Path(path).read_bytes(), kwargs["filename"])))
    update(12, callback="open:local:0")
    assert sent == [(b"local", "report.pdf")] and file.is_file()


# ── sanitization helpers ──────────────────────────────────────────────────

def test_clean_tg_text_strips_control_chars() -> None:
    assert _clean_tg_text("hello\x00world\x1f!") == "helloworld!"


def test_clean_tg_text_normalizes_crlf() -> None:
    assert "\r" not in _clean_tg_text("line1\r\nline2\rline3")


def test_clean_tg_text_truncates() -> None:
    long = "а" * 2000
    result = _clean_tg_text(long, max_len=100)
    assert len(result) <= 101  # 100 chars + "…"
    assert result.endswith("…")


def test_file_uri_windows_cyrillic() -> None:
    uri = _file_uri(r"O:\Обмен\Договоры\файл.pdf")
    assert uri.startswith("file:///O:/")
    assert "%D0" in uri  # кириллица закодирована


def test_file_uri_windows_spaces() -> None:
    uri = _file_uri(r"C:\My Documents\file name.pdf")
    assert "%20" in uri or "My%20Documents" in uri


def test_file_uri_empty_returns_empty() -> None:
    assert _file_uri("") == ""
    assert _file_uri(None) == ""  # type: ignore[arg-type]


def test_format_fact_answer_no_newlines_in_path() -> None:
    result = format_fact_answer({
        "answer": "3400 кг",
        "source": {
            "filename": "file\nwith\nnewlines.pdf",
            "full_path": r"O:\Обмен\file.pdf",
            "text_excerpt": "Масса:\n3400 кг",
        },
    })
    # Перевод строки допустим между полями, но не внутри имени файла
    lines = result.split("\n")
    file_line = next(l for l in lines if l.startswith("Файл:"))
    assert "\n" not in file_line


# ─── Cloud Drive ACL в боте ───────────────────────────────────────────────────

_ACL_CFG = {"cloud_drive_db_path": "cloud_drive.db", "catalog_path": r"O:\Обмен"}


def _deny_all(monkeypatch) -> None:
    import rag_catalog.ui.helpers as ui_helpers

    monkeypatch.setattr(ui_helpers, "_filter_cloud_drive_search_results", lambda cfg, user, results: [])


def _allow_only(monkeypatch, allowed_paths: set) -> None:
    import rag_catalog.ui.helpers as ui_helpers

    def _filter(cfg, user, results):
        return [item for item in results if str(item.get("full_path") or "") in allowed_paths]

    monkeypatch.setattr(ui_helpers, "_filter_cloud_drive_search_results", _filter)


def test_bot_search_results_are_filtered_by_cloud_drive_acl(monkeypatch) -> None:
    _deny_all(monkeypatch)
    s = _FakeSearcher(
        fact_result={"ok": False},
        search_result=[{"filename": "зарплаты.xlsx", "score": 0.9, "full_path": r"O:\Обмен\Кадры\зарплаты.xlsx"}],
    )

    out = process_query(s, "зарплаты", cfg=_ACL_CFG, user={"username": "ivan", "role": "user"})

    assert out == "Ничего не найдено."
    assert "зарплаты.xlsx" not in out


def test_bot_search_without_cloud_drive_keeps_results() -> None:
    s = _FakeSearcher(
        fact_result={"ok": False},
        search_result=[{"filename": "паспорт.docx", "score": 0.8, "full_path": r"O:\Обмен\паспорт.docx"}],
    )

    out = process_query(s, "паспорт", cfg={}, user={"username": "ivan", "role": "user"})

    assert "паспорт.docx" in out


def test_bot_rag_answer_is_suppressed_when_source_is_restricted(monkeypatch) -> None:
    _deny_all(monkeypatch)
    s = _FakeSearcher(
        fact_result={"ok": False},
        answer_result={
            "ok": True,
            "answer": "Оклад директора — 500 000 ₽.",
            "sources": [{"filename": "зарплаты.xlsx", "full_path": r"O:\Обмен\Кадры\зарплаты.xlsx"}],
        },
        search_result=[],
    )

    out = process_query(s, "какой оклад у директора?", cfg=_ACL_CFG, user={"username": "ivan", "role": "user"})

    assert "500 000" not in out
    assert out == "Ничего не найдено."


def test_bot_fact_answer_is_suppressed_when_source_is_restricted(monkeypatch) -> None:
    _deny_all(monkeypatch)
    s = _FakeSearcher(
        fact_result={
            "ok": True,
            "answer": "3400 кг согласно ПСМ",
            "source": {"filename": "PC300.pdf", "full_path": r"O:\Обмен\Закрытая\PC300.pdf"},
        },
        search_result=[],
    )

    out = process_query(s, "сколько весит pc300", cfg=_ACL_CFG, user={"username": "ivan", "role": "user"})

    assert "3400 кг" not in out


def test_bot_catalog_hides_documents_without_access(monkeypatch, tmp_path) -> None:
    _deny_all(monkeypatch)
    root = tmp_path / "catalog"
    (root / "Кадры").mkdir(parents=True)
    secret = root / "Кадры" / "зарплаты.xlsx"
    secret.write_text("secret", encoding="utf-8")

    cfg = {"cloud_drive_db_path": "cloud_drive.db", "catalog_path": str(root)}
    monkeypatch.setattr(telegram_bot, "_catalog_load_paths", lambda _cfg: [str(secret)])
    sent = []
    monkeypatch.setattr(
        telegram_bot,
        "send_message",
        lambda token, chat_id, text, reply_markup=None: sent.append(text) or len(sent),
    )

    telegram_bot.open_catalog("token", cfg, "777", user={"username": "ivan", "role": "user"})

    assert sent == ["Нет доступных вам документов."]
    assert telegram_bot.CATALOG_SESSIONS == {}


def test_bot_catalog_keeps_permitted_documents(monkeypatch, tmp_path) -> None:
    root = tmp_path / "catalog"
    root.mkdir(parents=True)
    allowed = root / "план.docx"
    allowed.write_text("plan", encoding="utf-8")
    _allow_only(monkeypatch, {str(allowed)})

    cfg = {"cloud_drive_db_path": "cloud_drive.db", "catalog_path": str(root)}
    monkeypatch.setattr(telegram_bot, "_catalog_load_paths", lambda _cfg: [str(allowed)])
    monkeypatch.setattr(
        telegram_bot,
        "send_message",
        lambda token, chat_id, text, reply_markup=None: 1,
    )

    telegram_bot.CATALOG_SESSIONS.clear()
    telegram_bot.open_catalog("token", cfg, "777", user={"username": "ivan", "role": "user"})

    sessions = list(telegram_bot.CATALOG_SESSIONS.values())
    assert len(sessions) == 1
    assert sessions[0]["all_paths"] == [str(allowed)]
    telegram_bot.CATALOG_SESSIONS.clear()


def test_acl_filter_fails_closed_when_helper_raises(monkeypatch) -> None:
    import rag_catalog.ui.helpers as ui_helpers

    def _boom(cfg, user, results):
        raise RuntimeError("registry down")

    monkeypatch.setattr(ui_helpers, "_filter_cloud_drive_search_results", _boom)

    assert telegram_bot.acl_filter_paths(_ACL_CFG, {"username": "ivan"}, [r"O:\Обмен\a.docx"]) == []


def test_catalog_sessions_expire_by_ttl(monkeypatch) -> None:
    telegram_bot.CATALOG_SESSIONS.clear()
    telegram_bot.CATALOG_SESSIONS["old"] = {
        "created_at": time.time() - telegram_bot.SEARCH_SESSION_TTL_SEC - 10,
        "all_paths": ["x"],
    }
    telegram_bot.CATALOG_SESSIONS["fresh"] = {"created_at": time.time(), "all_paths": ["y"]}

    telegram_bot._cleanup_search_sessions()

    assert set(telegram_bot.CATALOG_SESSIONS) == {"fresh"}
    telegram_bot.CATALOG_SESSIONS.clear()
