import asyncio
import json
import subprocess
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from filelock import FileLock

from rag_catalog.cli.feedback import read
from rag_catalog.integrations import feedback_inbox as inbox
from rag_catalog.integrations import feedback_worker as worker


@pytest.fixture
def ready(tmp_path):
    settings = dict(enabled=True, owner="owner", max="42", telegram="70")
    (tmp_path / "settings.json").write_text(json.dumps(settings))
    user = dict(username="owner", status="active", telegram_chat_id="70", max_user_id=42, display_name="User")
    auth = Mock()
    auth.get_user_by_max_user_id.return_value = auth.get_user_by_telegram_chat_id.return_value = user
    cfg = {"feedback_state_dir": str(tmp_path)}
    params = dict(user=user, provider="max", sender_id=42, event_id="message42", item=0, kind="audio",
                  filename="../outside", size=None, author="", forwarded=True, timestamp=1798186801000,
                  caption="untrusted comment", download=lambda path, limit: path.write_bytes(b"fixture"))
    return cfg, auth, params


def test_closed_by_default_and_recheck_before_download(ready):
    cfg, auth, params = ready
    good = params["user"]
    assert not inbox.is_owner({}, good, "max", 42)
    assert not inbox.is_owner(cfg, good, "telegram", 42)
    assert not inbox.is_owner(cfg, good, "unknown", 42)
    for changed in [dict(status="inactive"), dict(must_change_password=True), dict(max_user_id="17"),
                    dict(username="other", role="admin")]:
        fn = Mock()
        with pytest.raises(PermissionError):
            inbox.enqueue(cfg, **{**params, "user": {**good, **changed}, "download": fn})
        fn.assert_not_called()
    with pytest.raises(ValueError):
        inbox.enqueue(cfg, **{**params, "size": 51 * 1024**2})
    assert not read(cfg)


def test_retry_no_duplicate_and_no_credentials(ready, tmp_path, monkeypatch, caplog):
    cfg, auth, params = ready
    number = inbox.enqueue(cfg, **params)
    assert inbox.enqueue(cfg, **{**params, "download": None}) == number
    assert not (tmp_path.parent / "outside").exists()
    transcribe = Mock(return_value="test transcription")
    monkeypatch.setattr(worker.recognition, "transcribe", transcribe)
    model = Mock(side_effect=[RuntimeError("secret message"), {"summary": "done"}])
    monkeypatch.setattr(worker, "_codex", model)
    with FileLock(str(tmp_path / "worker.lock")):
        assert not worker.process_one(cfg, lambda _: auth)
    assert worker.process_one(cfg, lambda _: auth)
    first = read(cfg, number)[0]
    assert first["recognized"] == "test transcription" and first["state"] == "queued"
    assert "secret message" not in caplog.text and "untrusted comment" not in caplog.text
    assert not worker.process_one(cfg, lambda _: auth)
    with inbox.connect(cfg) as db:
        db.execute("UPDATE feedback SET available=0")
    assert worker.process_one(cfg, lambda _: auth)
    transcribe.assert_called_once()
    assert not worker.process_one(cfg, lambda _: auth)
    entry = read(cfg)[0]
    assert entry["summary"] == "done" and entry["state"] == "done"
    assert entry["forwarded"] and entry["author"] == ""
    assert {"sender", "event", "media", "recognized"}.isdisjoint(entry)
    with inbox.connect(cfg) as db:
        assert db.execute("SELECT media FROM feedback").fetchone()[0] is None


def test_revoked_binding_blocks_codex_even_after_recognition(ready, monkeypatch):
    cfg, auth, params = ready
    inbox.enqueue(cfg, **params)
    auth.get_user_by_max_user_id.side_effect = [params["user"], None]
    monkeypatch.setattr(worker.recognition, "transcribe", lambda *args: "test")
    model = Mock()
    monkeypatch.setattr(worker, "_codex", model)
    assert worker.process_one(cfg, lambda _: auth)
    assert read(cfg)[0]["state"] == "failed"
    model.assert_not_called()


def test_store_update_uses_installed_package_without_service_path(tmp_path, monkeypatch):
    old = tmp_path / "OpenAI.Codex_26.1.1.0_x64__2p2nqsd0c76g0/app/resources/codex.EXE"
    package = tmp_path / "OpenAI.Codex_26.1.2.0_x64__2p2nqsd0c76g0"
    binary = package / "app/resources/codex.exe"
    binary.parent.mkdir(parents=True)
    binary.touch()
    monkeypatch.setattr(worker, "os", SimpleNamespace(name="nt", environ={"SystemRoot": str(tmp_path)}))
    monkeypatch.setattr(worker.shutil, "which", Mock(return_value=None))
    run = Mock(return_value=SimpleNamespace(stdout=f"{package}\r\n".encode("utf-8-sig")))
    monkeypatch.setattr(subprocess, "run", run)
    assert worker._codex_executable({"codex": str(old)}) == str(binary)
    args = run.call_args.args[0]
    assert Path(args[0]).is_absolute() and "-NoProfile" in args and "-NonInteractive" in args
    assert "OpenAI.Codex_2p2nqsd0c76g0" in args[-1] and str(old) not in args[-1]
    assert worker._codex_executable({"codex": str(binary)}) == str(binary)
    run.assert_called_once()
    worker.shutil.which.assert_not_called()


def test_store_lookup_rejects_wrong_publisher_and_ambiguous_results(tmp_path, monkeypatch):
    monkeypatch.setattr(worker, "os", SimpleNamespace(name="nt", environ={"SystemRoot": str(tmp_path)}))
    other = tmp_path / "OpenAI.Codex_26.1.2.0_x64__unknown"
    binary = other / "app/resources/codex.exe"
    binary.parent.mkdir(parents=True)
    binary.touch()
    run = Mock(side_effect=[
        SimpleNamespace(stdout=str(other).encode()),
        SimpleNamespace(stdout=f"{other}\n{other}".encode()),
        subprocess.TimeoutExpired("powershell", 10),
    ])
    monkeypatch.setattr(subprocess, "run", run)
    for _ in range(3):
        assert worker._store_cli() is None


def test_cli_unavailable_is_distinguishable_and_recoverable(ready, monkeypatch):
    cfg, auth, params = ready
    number = inbox.enqueue(cfg, **params)
    monkeypatch.setattr(worker.recognition, "transcribe", lambda *args: "test")
    monkeypatch.setattr(worker.shutil, "which", lambda _: None)
    assert worker.process_one(cfg, lambda _: auth)
    failed = read(cfg, number)[0]
    assert failed["error"] == "codex.FileNotFoundError" and failed["state"] == "queued"
    with inbox.connect(cfg) as db:
        assert db.execute("SELECT media FROM feedback WHERE id=?", (number,)).fetchone()[0] == b"fixture"
    monkeypatch.setattr(worker.shutil, "which", lambda _: "codex")
    assert worker._codex_executable({}) == "codex"


def test_codex_only_receives_content_as_data(tmp_path, monkeypatch):
    response = dict.fromkeys(worker._FIELDS, "")
    response["summary"] = "received"
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "secret")
    binary = tmp_path / "codex"
    binary.touch()
    picture = tmp_path / "picture.png"

    def run(args, **kw):
        assert not ({"TELEGRAM_BOT_TOKEN", "OPENAI_API_KEY"} & kw["env"].keys())
        assert "untrusted" not in str(args) and b"untrusted" in kw["input"]
        assert "read-only" in args and "--ephemeral" in args and "--ignore-user-config" in args
        assert args[args.index("--image") + 1] == str(picture)
        assert all(args[args.index(x)-1] == "--disable" for x in ("apps", "hooks", "shell_tool", "unified_exec"))
        Path(args[args.index("-o") + 1]).write_text(json.dumps(response))

    monkeypatch.setattr(subprocess, "run", run)
    assert worker._codex({"codex": str(binary)}, "image", "ocr", "untrusted", picture) == response


def test_web_startup_drains_telegram_without_max(ready, monkeypatch):
    cfg, auth, params = ready
    inbox.enqueue(cfg, **{**params, "provider": "telegram", "sender_id": "70", "kind": "image"})
    app = SimpleNamespace(on_startup=lambda fn: setattr(app, "start", fn),
                          on_shutdown=lambda fn: setattr(app, "stop", fn))
    monkeypatch.setattr(worker.recognition, "prepare_image", lambda *args: "read image")
    monkeypatch.setattr(worker, "_codex", lambda *args: {"summary": args[2]})
    worker.register_feedback_worker(app, lambda: cfg, lambda _: auth)

    async def verify():
        await app.start()
        try:
            for _ in range(100):
                if read(cfg)[0]["state"] == "done":
                    break
                await asyncio.sleep(.02)
            assert read(cfg)[0]["summary"] == "read image"
        finally:
            await app.stop()

    asyncio.run(verify())
