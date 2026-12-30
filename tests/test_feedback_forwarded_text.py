"""Private forwarded messages are data, not commands or search queries."""

import json
from unittest.mock import Mock

import pytest
from test_max_workflows import bot as bot

from rag_catalog.cli.feedback import read
from rag_catalog.integrations import feedback_inbox as inbox
from rag_catalog.integrations import feedback_worker, telegram_bot
from rag_catalog.integrations.max_api import normalize_update
from rag_catalog.integrations.max_webhook import MaxInbox

TEXT = "Ещё вопрос\nКуда добавить водителя-слесаря?"


def _enable(cfg):
    root = inbox.directory(cfg)
    root.mkdir(exist_ok=True)
    (root / "settings.json").write_text(json.dumps(dict(enabled=True, owner="chief", max=55, telegram="71")))
    return root


def _max_event(*, uid=55, text=TEXT, body=None, kind="forward"):
    message = dict(sender=dict(user_id=uid), recipient=dict(chat_type="dialog"), timestamp=1712345000000,
                   link=dict(type=kind, sender=dict(name="Екатерина", user_id=11),
                             message=dict(mid="original", text=text)))
    if body is not None:
        message["body"] = body
    return normalize_update(dict(update_type="message_created", message=message))


def test_forward_without_max_wrapper_survives_delivery_and_cli_reads_immediately(bot, tmp_path):
    _enable(bot.cfg)
    event = _max_event()
    assert event.user_id == 55 and event.text == "" and event.forwarded_text == TEXT
    assert event.forwarded_author == "Екатерина" and "слесаря" not in repr(event)
    assert event.event_id == "message_created:55:forward:1712345000000:original"
    webhook = MaxInbox(str(tmp_path / "webhook.db"))
    webhook.enqueue("test", event)
    assert webhook.deliver_one("test", bot.handle)
    assert bot.client.send_message.call_args.args == (55, "Принято для Codex №1.")
    bot.client.download_file.assert_not_called()
    assert bot.enqueue_feedback(event, bot.auth.get_user_by_max_user_id(55)) == [1]
    listing, = read(bot.cfg)
    assert listing["kind"] == "text" and listing["summary"] == TEXT and listing["state"] == "done"
    assert listing["forwarded"] and listing["author"] == "Екатерина"
    detail, = read(bot.cfg, 1)
    assert detail["recognized"] == TEXT and detail["caption"] == "" and detail["codex"] == {}
    with inbox.connect(bot.cfg) as db:
        row = db.execute("SELECT media,sent,finished,attempts FROM feedback").fetchone()
        assert row[0] is None and row[1] == 1712345000 and row[2] and row[3] == 0
    assert not feedback_worker.process_one(bot.cfg, lambda cfg: pytest.fail("No model call for text"))


def test_max_keeps_caption_separate_and_only_accepts_opted_in_forwarder(bot):
    sent = _max_event(text="/logout confirm chief", body=dict(mid="mid.1", text="Прошу посмотреть"))
    bot.handle(sent)
    assert not read(bot.cfg)
    root = _enable(bot.cfg)
    bot.handle(_max_event(uid=11))
    bot.handle(_max_event(kind="reply", body=dict(mid="direct", text="/whoami")))
    bot.handle(_max_event(body=dict(mid="command", text="/whoami")))
    assert not read(bot.cfg)
    bot.handle(sent)
    assert bot.auth.get_user_by_max_user_id(55)["username"] == "chief"
    detail, = read(bot.cfg, 1)
    assert detail["caption"] == "Прошу посмотреть" and detail["recognized"] == "/logout confirm chief"
    bot.handle(_max_event(text="/start link_private", body=dict(mid="link")))
    assert "private" not in bot.client.send_message.call_args.args[1] and len(read(bot.cfg)) == 1
    (root / "settings.json").write_text('{"enabled":false}')
    bot.handle(_max_event())
    assert len(read(bot.cfg)) == 1


@pytest.fixture
def telegram(tmp_path, monkeypatch):
    cfg = {"feedback_state_dir": str(tmp_path)}
    _enable(cfg)
    auth = Mock()
    auth.get_user_by_telegram_chat_id.return_value = dict(username="chief", status="active", telegram_chat_id="71")
    answer = Mock()
    monkeypatch.setattr(telegram_bot, "send_message", answer)
    monkeypatch.setattr(telegram_bot, "process_message", Mock(side_effect=AssertionError("Unexpected command")))
    monkeypatch.setattr(telegram_bot, "_onboarding", Mock(side_effect=AssertionError("Unexpected onboarding")))
    monkeypatch.setattr(telegram_bot, "send_search_results", Mock(side_effect=AssertionError("Unexpected search")))

    def send(text=TEXT, **params):
        msg = {"chat": {"id": 71, "type": "private"}, "from": {"id": 71}, "message_id": 45,
               "forward_origin": {"type": "hidden_user", "sender_user_name": "Екатерина"},
               "text": text, "date": 1700000000, **params}
        telegram_bot.handle_update("fake", auth, cfg, {"message": msg, "update_id": 333})
    return cfg, send, answer


def test_telegram_forwards_are_local_even_when_they_look_like_commands(telegram):
    cfg, send, answer = telegram
    send()
    send()
    assert answer.call_count == 2 and answer.call_args.args == ("fake", "71", "Принято для Codex №1.")
    send("/logout confirm chief", message_id=46, forward_origin=None, forward_from={"first_name": "Тест"})
    assert len(read(cfg)) == 2
    a, b = read(cfg, 1)[0], read(cfg, 2)[0]
    assert a["recognized"] == TEXT and a["author"] == "Екатерина" and a["provider"] == "telegram"
    assert b["recognized"] == "/logout confirm chief" and b["author"] == "Тест"
    assert a["state"] == b["state"] == "done"


def test_telegram_forward_privacy_and_failures_do_not_start_search(telegram, monkeypatch, caplog):
    cfg, send, answer = telegram
    send(chat={"id": 71, "type": "group"})
    send(chat={"id": 72, "type": "private"}, **{"from": {"id": 72}})
    assert not read(cfg) and not answer.called
    send("/start login_private")
    send("Обратите внимание https://example.org/login?token=private")
    assert not read(cfg) and "private" not in str(answer.call_args_list)
    monkeypatch.setattr(inbox, "save_forwarded_text", Mock(side_effect=RuntimeError("private")))
    send()
    assert "private" not in caplog.text and TEXT not in caplog.text
    assert not read(cfg)


def test_direct_telegram_commands_and_queries_do_not_go_to_feedback(telegram, monkeypatch):
    cfg, _, _ = telegram
    # A reply to a forwarded message is still a direct message from the owner.
    auth = Mock()
    auth.get_user_by_telegram_chat_id.return_value = dict(username="chief", status="active", telegram_chat_id="71")
    command = Mock(return_value="OK")
    monkeypatch.setattr(telegram_bot, "process_message", command)
    msg = {"chat": {"id": 71, "type": "private"}, "from": {"id": 71}, "message_id": 45,
           "reply_to_message": {"forward_origin": {"type": "user"}}, "text": "/whoami"}
    telegram_bot.handle_update("fake", auth, cfg, {"message": msg, "update_id": 33})
    assert command.call_args.kwargs["text"] == "/whoami"
    monkeypatch.setattr(telegram_bot, "_onboarding", Mock(return_value=None))
    monkeypatch.setattr(telegram_bot, "can_use_catalog", lambda _: True)
    monkeypatch.setattr(telegram_bot, "send_chat_action", lambda *args: None)
    monkeypatch.setattr("rag_catalog.ui.helpers._cached_searcher_if_ready", Mock(return_value=object()))
    search = Mock()
    monkeypatch.setattr(telegram_bot, "send_search_results", search)
    telegram_bot.handle_update("fake", auth, cfg, {"message": dict(msg, text="Путевые"), "update_id": 34})
    assert search.call_args.kwargs["query"] == "Путевые"
    assert not read(cfg)
