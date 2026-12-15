from __future__ import annotations

import io
import json
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest

from rag_catalog.cli import launcher


@pytest.fixture(autouse=True)
def isolated_control_lock(monkeypatch, tmp_path):
    from filelock import FileLock

    from rag_catalog.cli import launcher_recovery

    monkeypatch.setattr(launcher_recovery, "control_lock", lambda cfg: FileLock(str(tmp_path / "control.lock"), timeout=0))


@pytest.mark.parametrize("command", ["restart-web", "restart-bot", "restart", "start"])
def test_missing_search_runtime_does_not_stop_or_start_services(monkeypatch, command, capsys, tmp_path):
    monkeypatch.setattr(launcher, "load_config", lambda: {
        "embedding_backend": "onnx", "telemetry_db_path": str(tmp_path / "telemetry.db"),
    })
    monkeypatch.setattr(launcher, "_runtime_dir", lambda: None)
    def missing_module(name):
        raise ImportError(f"No module named {name}")
    def forbidden(*args, **kwargs):
        raise AssertionError("Services must remain untouched")
    monkeypatch.setattr(launcher.importlib, "import_module", missing_module)
    for name in ("_stop_web", "_stop_bot", "_start_web", "_start_bot", "_start_qdrant_if_needed"):
        monkeypatch.setattr(launcher, name, forbidden)
    assert launcher.main([command]) == 1
    assert "search-runtime=not-ready" in capsys.readouterr().out


def test_search_runtime_requires_configured_provider(monkeypatch):
    modules = {"onnxruntime": SimpleNamespace(get_available_providers=lambda: ["CPUExecutionProvider"]),
               "optimum.onnxruntime": SimpleNamespace(ORTModelForFeatureExtraction=object,
                                                      ORTModelForSequenceClassification=object)}
    monkeypatch.setattr(launcher.importlib, "import_module", modules.__getitem__)
    assert launcher._search_runtime_ready({"embedding_backend": "onnx", "embedding_onnx_provider": "CPUExecutionProvider"})
    assert not launcher._search_runtime_ready({"embedding_backend": "onnx", "embedding_onnx_provider": "DmlExecutionProvider"})
    assert not launcher._search_runtime_ready({"retrieval_reranker_enabled": True, "retrieval_reranker_backend": "onnx",
                                              "retrieval_reranker_onnx_provider": "DmlExecutionProvider"})


def test_search_runtime_without_onnx_needs_no_optional_dependencies(monkeypatch):
    def forbidden(name):
        raise AssertionError("No optional imports expected")
    monkeypatch.setattr(launcher.importlib, "import_module", forbidden)
    assert launcher._search_runtime_ready({})
    assert launcher._search_runtime_ready({"embedding_backend": "onnx", "embedding_model": "ollama:local"})


def test_spawned_services_use_local_model_cache(monkeypatch, tmp_path: Path) -> None:
    captured = {}

    class Process:
        pid = 4242

    def fake_popen(*args, **kwargs):
        captured["args"] = args
        captured["kwargs"] = kwargs
        return Process()

    monkeypatch.setattr(launcher, "RUNTIME_DIR", tmp_path / "runtime")
    monkeypatch.setattr(launcher.subprocess, "Popen", fake_popen)

    pid = launcher._spawn_python_module("example.module", [], tmp_path, "web.log")

    assert pid == 4242
    env = captured["kwargs"]["env"]
    assert env["HF_HUB_OFFLINE"] == "1"
    assert env["TRANSFORMERS_OFFLINE"] == "1"


@pytest.mark.parametrize("winerror,breakaway_enabled,retry_fails", [
    (5, True, False), (5, True, True), (2, True, False), (5, False, False),
])
def test_spawn_handles_windows_job_restrictions(monkeypatch, tmp_path, winerror, breakaway_enabled, retry_fails):
    breakaway = 0x01000000
    hidden = 0x08000000
    flags = hidden | (breakaway if breakaway_enabled else 0)
    calls = []
    log = io.StringIO()
    error = OSError("Cannot create process")
    error.winerror = winerror

    def popen(command, **options):
        calls.append((command, options.copy()))
        if len(calls) == 1 or retry_fails:
            raise error
        return SimpleNamespace(pid=4242)

    monkeypatch.setattr(launcher, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(launcher, "open_run_log", lambda *args: log)
    monkeypatch.setattr(launcher, "_windows_flags", lambda: flags)
    monkeypatch.setattr(launcher.subprocess, "CREATE_BREAKAWAY_FROM_JOB", breakaway, raising=False)
    monkeypatch.setattr(launcher.subprocess, "Popen", popen)
    should_retry = winerror == 5 and breakaway_enabled
    if should_retry and not retry_fails:
        assert launcher._spawn_python_module("example.module", ["--test"], tmp_path, "web.log") == 4242
    else:
        with pytest.raises(OSError) as caught:
            launcher._spawn_python_module("example.module", ["--test"], tmp_path, "web.log")
        assert caught.value is error
    assert log.closed
    assert len(calls) == (2 if should_retry else 1)
    assert calls[0][1]["creationflags"] == flags
    if should_retry:
        assert calls[1][0] == calls[0][0]
        assert calls[1][1]["creationflags"] == hidden
        assert calls[1][1]["env"] == calls[0][1]["env"]
        assert calls[1][1]["cwd"] == calls[0][1]["cwd"]


def test_shared_runtime_dir_uses_telemetry_parent(tmp_path: Path) -> None:
    cfg = {
        "telemetry_db_path": str(tmp_path / "shared" / "rag_telemetry.db"),
        "qdrant_db_path": str(tmp_path / "qdrant"),
    }

    runtime_dir = launcher._shared_runtime_dir(cfg)

    assert runtime_dir == (tmp_path / "shared" / ".launcher_runtime")


def test_start_bot_detects_existing_process(monkeypatch, tmp_path: Path) -> None:
    cfg = {
        "telegram_enabled": True,
        "telegram_bot_token": "token",
        "qdrant_url": "http://localhost:6333",
        "telemetry_db_path": str(tmp_path / "shared" / "rag_telemetry.db"),
        "qdrant_db_path": str(tmp_path / "qdrant"),
    }
    monkeypatch.setattr(launcher, "load_config", lambda: cfg)
    monkeypatch.setattr(launcher, "_find_python_module_pid", lambda module: 4242)
    monkeypatch.setattr(launcher, "_spawn_python_module", lambda *args, **kwargs: 0)

    result = launcher._start_bot("auto")

    assert "already-up" in result
    assert "4242" in result
    assert launcher._read_pid_payload(launcher._pid_file(cfg, "bot"))["pid"] == 4242


def test_start_bot_clears_stale_pid_before_spawn(monkeypatch, tmp_path: Path) -> None:
    cfg = {
        "telegram_enabled": True,
        "telegram_bot_token": "token",
        "qdrant_url": "http://localhost:6333",
        "telemetry_db_path": str(tmp_path / "shared" / "rag_telemetry.db"),
        "qdrant_db_path": str(tmp_path / "qdrant"),
    }
    pid_file = launcher._pid_file(cfg, "bot")
    launcher._write_pid(pid_file, 1111, {"module": "rag_catalog.integrations.telegram_bot"})
    monkeypatch.setattr(launcher, "load_config", lambda: cfg)
    monkeypatch.setattr(launcher, "_pid_alive", lambda pid: int(pid) == 2222)
    monkeypatch.setattr(launcher, "_find_python_module_pid", lambda module: 0)
    monkeypatch.setattr(launcher, "_spawn_python_module", lambda *args, **kwargs: 2222)

    result = launcher._start_bot("auto")

    assert "started" in result
    assert "2222" in result
    assert launcher._read_pid_payload(pid_file)["pid"] == 2222


def test_live_foreign_process_is_treated_as_stale_pid(monkeypatch, tmp_path: Path) -> None:
    pid_file = tmp_path / "web.pid"
    launcher._write_pid(pid_file, 40580, {"module": launcher.WEB_MODULE})
    monkeypatch.setattr(launcher, "_pid_alive", lambda pid: int(pid) == 40580)
    monkeypatch.setattr(
        launcher,
        "_pid_commandline",
        lambda _pid: r'"C:\Program Files\Yandex\browser.exe" --type=renderer',
    )

    note = launcher._stale_pid_note(pid_file, "web", launcher.WEB_MODULE)

    assert note == "web.note: cleared stale pid 40580"
    assert not pid_file.exists()


def test_uninspectable_pid_is_not_changed_stopped_or_replaced(monkeypatch, tmp_path, capsys):
    from rag_catalog.cli import launcher_recovery

    cfg = {"telemetry_db_path": str(tmp_path / "t.db"), "telegram_enabled": True,
           "telegram_bot_token": "test", "qdrant_url": "http://localhost:6333"}
    monkeypatch.setattr(launcher, "load_config", lambda: cfg)
    monkeypatch.setattr(launcher, "_pid_alive", lambda pid: pid > 0)
    monkeypatch.setattr(launcher, "_pid_commandline", lambda pid: "")
    monkeypatch.setattr(launcher, "_port_open", lambda *args: False)
    for fn in ("_spawn_python_module", "_kill_pid", "_find_python_module_pid"):
        monkeypatch.setattr(launcher, fn, lambda *args: pytest.fail("unknown PID must be preserved"))
    files = [launcher._pid_file(cfg, kind) for kind in ("web", "bot")]
    for file in files:
        launcher._write_pid(file, 4567)
    before = [file.read_bytes() for file in files]
    assert "identity-unknown" in launcher._start_bot("on")
    assert "identity-unknown" in launcher._start_web(cfg, "localhost", 8080)
    assert "not stopped" in launcher._stop_bot()
    assert "not stopped" in launcher._stop_web()
    assert launcher_recovery._service_pid(cfg, "bot", launcher.BOT_MODULE) == -1
    launcher._status("localhost", 8080)
    assert "bot.process: unknown" in capsys.readouterr().out
    assert before == [file.read_bytes() for file in files]


def test_status_is_read_only_even_if_it_discovers_another_pid(monkeypatch, tmp_path):
    cfg = {"telemetry_db_path": str(tmp_path / "t.db"), "qdrant_url": ""}
    monkeypatch.setattr(launcher, "load_config", lambda: cfg)
    monkeypatch.setattr(launcher, "_pid_runs_module", lambda *args: False)
    monkeypatch.setattr(launcher, "_port_open", lambda *args: False)
    monkeypatch.setattr(launcher, "_find_python_module_pid", lambda *args: 4567)
    file = launcher._pid_file(cfg, "bot")
    launcher._write_pid(file, 1234)
    original = file.read_bytes()
    launcher._status("localhost", 8080)
    assert file.read_bytes() == original
    assert not launcher._pid_file(cfg, "web").exists()


def test_stop_web_never_kills_reused_foreign_pid(monkeypatch, tmp_path: Path) -> None:
    cfg = {
        "telemetry_db_path": str(tmp_path / "shared" / "rag_telemetry.db"),
        "qdrant_db_path": str(tmp_path / "qdrant"),
    }
    pid_file = launcher._pid_file(cfg, "web")
    launcher._write_pid(pid_file, 40580, {"module": launcher.WEB_MODULE})
    killed: list[int] = []
    monkeypatch.setattr(launcher, "load_config", lambda: cfg)
    monkeypatch.setattr(launcher, "_pid_runs_module", lambda _pid, _module: False)
    monkeypatch.setattr(launcher, "_find_python_module_pid", lambda _module: 0)
    monkeypatch.setattr(launcher, "_kill_pid", lambda pid: killed.append(pid) or True)

    result = launcher._stop_web()

    assert result == "web=not-managed"
    assert killed == []
    assert not pid_file.exists()


def test_start_bot_reports_recent_log_error_on_failure(monkeypatch, tmp_path: Path) -> None:
    cfg = {
        "telegram_enabled": True,
        "telegram_bot_token": "token",
        "qdrant_url": "http://localhost:6333",
        "telemetry_db_path": str(tmp_path / "shared" / "rag_telemetry.db"),
        "qdrant_db_path": str(tmp_path / "qdrant"),
    }
    monkeypatch.setattr(launcher, "load_config", lambda: cfg)
    monkeypatch.setattr(launcher, "_pid_alive", lambda pid: False)
    monkeypatch.setattr(launcher, "_find_python_module_pid", lambda module: 0)
    monkeypatch.setattr(launcher, "_spawn_python_module", lambda *args, **kwargs: 3333)
    monkeypatch.setattr(launcher, "_last_log_error", lambda log_name: "sqlite3.OperationalError: disk I/O error")

    result = launcher._start_bot("auto")

    assert "failed-to-start" in result
    assert "disk I/O error" in result
    assert not launcher._pid_file(cfg, "bot").exists()


def test_stop_bot_discovers_unmanaged_process(monkeypatch, tmp_path: Path) -> None:
    cfg = {
        "telemetry_db_path": str(tmp_path / "shared" / "rag_telemetry.db"),
        "qdrant_db_path": str(tmp_path / "qdrant"),
    }
    killed: list[int] = []
    monkeypatch.setattr(launcher, "load_config", lambda: cfg)
    monkeypatch.setattr(launcher, "_find_python_module_pid", lambda _module: 4242)
    monkeypatch.setattr(launcher, "_kill_pid", lambda pid: killed.append(pid) or True)

    result = launcher._stop_bot()

    assert result == "bot=stopped (pid=4242)"
    assert killed == [4242]


def test_restart_bot_does_not_restart_other_services(monkeypatch) -> None:
    events: list[str] = []
    monkeypatch.setattr(launcher, "load_config", lambda: {})
    monkeypatch.setattr(launcher, "_runtime_dir", lambda: events.append("runtime"))
    monkeypatch.setattr(launcher, "_stop_bot", lambda: events.append("stop_bot") or "bot=stopped")
    monkeypatch.setattr(
        launcher,
        "_start_bot",
        lambda mode: events.append(f"start_bot:{mode}") or "bot=started (pid=4242)",
    )

    result = launcher._restart_bot(type("Args", (), {"bot": "on"})())

    assert result == 0
    assert events == ["runtime", "stop_bot", "start_bot:on"]


@pytest.mark.parametrize("identity", [None, True])
def test_restart_bot_reports_failure_and_retains_live_pid(monkeypatch, tmp_path, capsys, identity):
    cfg = {"telemetry_db_path": str(tmp_path / "telemetry.db")}
    pid_file = launcher._pid_file(cfg, "bot")
    launcher._write_pid(pid_file, 1024, {"module": launcher.BOT_MODULE})
    original = pid_file.read_bytes()
    monkeypatch.setattr(launcher, "load_config", lambda: cfg)
    monkeypatch.setattr(launcher, "_runtime_dir", lambda: tmp_path)
    monkeypatch.setattr(launcher, "_pid_runs_module", lambda *_: identity)
    monkeypatch.setattr(launcher, "_pid_alive", lambda pid: True)
    attempts = []
    monkeypatch.setattr(launcher, "_kill_pid", lambda pid: attempts.append(pid) or False)
    monkeypatch.setattr(launcher, "_start_bot", lambda *_: pytest.fail("no second instance"))
    assert launcher.main(["restart-bot"]) == 1
    assert "PID retained" in capsys.readouterr().out
    assert attempts == ([] if identity is None else [1024])
    assert pid_file.read_bytes() == original


def test_restart_web_does_not_restart_other_services(monkeypatch) -> None:
    events: list[str] = []
    cfg = {"launcher_web_start_timeout_sec": 30}
    monkeypatch.setattr(launcher, "_runtime_dir", lambda: events.append("runtime"))
    monkeypatch.setattr(launcher, "load_config", lambda: events.append("config") or cfg)
    monkeypatch.setattr(launcher, "_stop_web", lambda: events.append("stop_web") or "web=stopped")
    monkeypatch.setattr(
        launcher,
        "_wait_port_closed",
        lambda host, port: events.append(f"wait:{host}:{port}") or True,
    )
    monkeypatch.setattr(
        launcher,
        "_start_web",
        lambda active_cfg, host, port: events.append(f"start_web:{host}:{port}") or "web=started (pid=4242)",
    )

    result = launcher._restart_web(type("Args", (), {"host": "127.0.0.1", "port": 8080})())

    assert result == 0
    assert events == ["runtime", "config", "stop_web", "wait:127.0.0.1:8080", "start_web:127.0.0.1:8080"]


@pytest.mark.parametrize("identity", [None, True])
def test_restart_web_keeps_live_pid_on_access_failure(monkeypatch, tmp_path, identity, capsys):
    cfg = {"telemetry_db_path": str(tmp_path / "telemetry.db")}
    pid_file = launcher._pid_file(cfg, "web")
    launcher._write_pid(pid_file, 1024)
    original = pid_file.read_bytes()
    monkeypatch.setattr(launcher, "load_config", lambda: cfg)
    monkeypatch.setattr(launcher, "_runtime_dir", lambda: tmp_path)
    monkeypatch.setattr(launcher, "_pid_runs_module", lambda *_: identity)
    monkeypatch.setattr(launcher, "_pid_alive", lambda pid: True)
    attempts = []
    monkeypatch.setattr(launcher, "_kill_pid", lambda pid: attempts.append(pid) or False)
    monkeypatch.setattr(launcher, "_start_web", lambda *_: pytest.fail("no second instance"))
    assert launcher.main(["restart-web"]) == 1
    assert "PID retained" in capsys.readouterr().out
    assert attempts == ([] if identity is None else [1024])
    assert pid_file.read_bytes() == original


def test_restart_web_does_not_stop_replacement_after_wait(monkeypatch, tmp_path, capsys):
    from rag_catalog.cli import launcher_recovery

    cfg = {"telemetry_db_path": str(tmp_path / "telemetry.db")}
    pid_path = launcher._pid_file(cfg, "web")
    launcher._write_pid(pid_path, 1024)

    class BusyLock:
        def __enter__(self):
            assert 0 < self.timeout <= 15
            launcher._write_pid(pid_path, 2048)

        def __exit__(self, *_):
            return False

    monkeypatch.setattr(launcher, "load_config", lambda: cfg)
    monkeypatch.setattr(launcher_recovery, "control_lock", lambda _: BusyLock())
    monkeypatch.setattr(launcher, "_restart_web", lambda *_: pytest.fail("replacement must stay up"))
    assert launcher.main(["restart-web"]) == 1
    assert "restart-deferred" in capsys.readouterr().out
    assert launcher._read_pid_payload(pid_path)["pid"] == 2048


@pytest.mark.parametrize("result", ["web=already-up (pid=123)", "web=identity-unknown (pid=123)"])
def test_restart_web_requires_a_new_instance(monkeypatch, result):
    monkeypatch.setattr(launcher, "_runtime_dir", lambda: None)
    monkeypatch.setattr(launcher, "load_config", lambda: {})
    monkeypatch.setattr(launcher, "_stop_web", lambda: "web=stopped")
    monkeypatch.setattr(launcher, "_wait_port_closed", lambda *_: True)
    monkeypatch.setattr(launcher, "_start_web", lambda *_: result)
    assert launcher._restart_web(SimpleNamespace(host="127.0.0.1", port=8080)) == 1


def test_restart_web_refuses_to_start_on_occupied_port(monkeypatch) -> None:
    monkeypatch.setattr(launcher, "_runtime_dir", lambda: None)
    monkeypatch.setattr(launcher, "load_config", lambda: {})
    monkeypatch.setattr(launcher, "_stop_web", lambda: "web=stopped")
    monkeypatch.setattr(launcher, "_wait_port_closed", lambda _host, _port: False)
    monkeypatch.setattr(
        launcher,
        "_start_web",
        lambda *_args: (_ for _ in ()).throw(AssertionError("must not start on an occupied port")),
    )

    result = launcher._restart_web(type("Args", (), {"host": "127.0.0.1", "port": 8080})())

    assert result == 1


def test_start_web_waits_longer_than_ten_seconds_under_load(monkeypatch, tmp_path: Path) -> None:
    cfg = {
        "telemetry_db_path": str(tmp_path / "shared" / "rag_telemetry.db"),
        "qdrant_db_path": str(tmp_path / "qdrant"),
    }
    probes = {"count": 0}

    def delayed_port(*_args, **_kwargs) -> bool:
        probes["count"] += 1
        return probes["count"] >= 45

    monkeypatch.setattr(launcher, "_port_open", delayed_port)
    monkeypatch.setattr(launcher, "_spawn_python_module", lambda *_args, **_kwargs: 4242)
    monkeypatch.setattr(launcher, "_pid_alive", lambda _pid: False)
    monkeypatch.setattr(launcher, "_find_python_module_pid", lambda _module: 0)
    monkeypatch.setattr(launcher.time, "sleep", lambda _seconds: None)

    result = launcher._start_web(cfg, "127.0.0.1", 8080)

    assert "web=started" in result
    assert probes["count"] == 45


def test_restart_waits_for_web_port_to_close_before_start(monkeypatch) -> None:
    events: list[str] = []
    monkeypatch.setattr(launcher, "load_config", lambda: {})

    def fake_stop(args) -> int:
        events.append("stop")
        return 0

    def fake_wait(host: str, port: int) -> bool:
        events.append(f"wait:{host}:{port}")
        return True

    def fake_start(args) -> int:
        events.append("start")
        return 0

    monkeypatch.setattr(launcher, "_stop", fake_stop)
    monkeypatch.setattr(launcher, "_wait_port_closed", fake_wait)
    monkeypatch.setattr(launcher, "_start", fake_start)

    result = launcher._restart(
        type("Args", (), {"host": "127.0.0.1", "port": 8080, "with_qdrant": False})()
    )

    assert result == 0
    assert events == ["stop", "wait:127.0.0.1:8080", "start"]


def test_support_bundle_redacts_config_and_includes_status(monkeypatch, tmp_path: Path) -> None:
    cfg = {
        "telegram_bot_token": "123456:secret",
        "cloud_drive_s3_secret_key": "secret",
        "catalog_path": r"O:\Private Catalog",
        "qdrant_db_path": str(tmp_path / "state"),
    }
    runtime_dir = tmp_path / "runtime"
    runtime_dir.mkdir()
    (runtime_dir / "web.pid").write_text('{"pid": 123}', encoding="utf-8")
    output = tmp_path / "support.zip"
    monkeypatch.setattr(launcher, "load_config", lambda: dict(cfg))
    monkeypatch.setattr(launcher, "_shared_runtime_dir", lambda _cfg: runtime_dir)
    monkeypatch.setattr(launcher, "_status", lambda host, port: print(f"status {host}:{port}"))
    log_tail = "\n".join(
        [
            'browser_event action=page details={"query":"secret query","excerpt":"document text"}',
            'ERROR failed path={"path":"O:\\\\Private Catalog\\\\Customer\\\\contract.pdf"}',
            "https://api.telegram.org/bot123456:secret/getUpdates",
        ]
    )
    monkeypatch.setattr(
        launcher,
        "read_history_tail",
        lambda name, max_chars=20000: log_tail if name == "nice_app.log" else "",
    )

    result = launcher.main(["support-bundle", "--output", str(output), "--host", "127.0.0.1", "--port", "8080"])

    assert result == 0
    with zipfile.ZipFile(output) as zf:
        names = set(zf.namelist())
        assert {"manifest.json", "config.redacted.json", "launcher_status.txt", "runtime/web.pid", "logs/nice_app.tail.log"} <= names
        redacted = json.loads(zf.read("config.redacted.json").decode("utf-8"))
        assert redacted["telegram_bot_token"] == "<redacted>"
        assert redacted["cloud_drive_s3_secret_key"] == "<redacted>"
        assert b"status 127.0.0.1:8080" in zf.read("launcher_status.txt")
        safe_log = zf.read("logs/nice_app.tail.log").decode("utf-8")
        assert "browser_event" not in safe_log
        assert "secret query" not in safe_log
        assert "document text" not in safe_log
        assert "123456:secret" not in safe_log
        assert "contract.pdf" not in safe_log
