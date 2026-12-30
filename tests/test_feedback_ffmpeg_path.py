"""The configured Store decoder can change versions without changing trust boundaries."""

import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from rag_catalog.integrations import feedback_recognition as media

OLD = "9426MICRO-STARINTERNATION.MSICenter_2.0.77.0_x64__kzh8wxbdkxb8p"
NEW = OLD.replace("2.0.77.0", "2.0.78.0")
DECODER = "DCv2/Coreliquid/ffmpeg.exe"


@pytest.fixture
def store(tmp_path, monkeypatch):
    root = tmp_path / "WindowsApps"
    monkeypatch.setattr(media, "os", SimpleNamespace(name="nt", environ={"SystemRoot": str(tmp_path)}))
    run = Mock(return_value=SimpleNamespace(returncode=0, stdout=f"{root / NEW}\r\n".encode("utf-8-sig")))
    monkeypatch.setattr(media, "_run", run)
    return root, run


def test_stale_ffmpeg_uses_registered_package_and_preserves_settings(store):
    root, run = store
    old, new = root / OLD / DECODER, root / NEW / DECODER
    new.parent.mkdir(parents=True)
    new.touch()
    settings = {"ffmpeg": str(old)}
    assert media._tool(settings, "ffmpeg") == str(new)
    assert settings == {"ffmpeg": str(old)}
    args, data, timeout = run.call_args.args
    assert Path(args[0]).is_absolute() and "-NoProfile" in args and "-NonInteractive" in args
    assert "9426MICRO-STARINTERNATION.MSICenter_kzh8wxbdkxb8p" in args[-1] and str(old) not in args[-1]
    assert data == b"" and timeout == 10
    old.parent.mkdir(parents=True)
    old.touch()
    assert media._tool(settings, "ffmpeg") == str(old)
    run.assert_called_once()


def test_no_search_for_unrelated_tools_or_packages(store):
    root, run = store
    for key, path in (("tesseract", root / OLD / DECODER),
                      ("ffmpeg", root / OLD / "other/ffmpeg.exe"),
                      ("ffmpeg", root / OLD.replace("MSICenter", "Other") / DECODER),
                      ("ffmpeg", root.parent / OLD / DECODER),
                      ("ffmpeg", Path("ffmpeg.exe"))):
        with pytest.raises(RuntimeError, match="Missing"):
            media._tool({key: str(path)}, key)
    run.assert_not_called()


def test_no_substitution_across_publishers_architectures_or_locations(store):
    root, run = store
    settings = {"ffmpeg": str(root / OLD / DECODER)}
    for target in (root / NEW.replace("kzh8wxbdkxb8p", "other"), root / NEW.replace("x64", "arm64"),
                   root / NEW.replace("MSICenter", "Other"), root.parent / "other" / NEW):
        binary = target / DECODER
        binary.parent.mkdir(parents=True)
        binary.touch()
        run.return_value.stdout = str(target).encode()
        with pytest.raises(RuntimeError, match="Missing"):
            media._tool(settings, "ffmpeg")


def test_missing_or_unreliable_store_registry_fails_closed(store):
    root, run = store
    new = root / NEW
    response = str(new).encode()
    run.side_effect = [SimpleNamespace(returncode=0, stdout=response),
                       SimpleNamespace(returncode=0, stdout=response + b"\n" + response),
                       SimpleNamespace(returncode=1, stdout=response),
                       SimpleNamespace(returncode=0, stdout=b"\xff"), RuntimeError("timeout")]
    for i in range(5):
        if i == 1:
            (new / DECODER).parent.mkdir(parents=True)
            (new / DECODER).touch()
        with pytest.raises(RuntimeError, match="Missing"):
            media._tool({"ffmpeg": str(root / OLD / DECODER)}, "ffmpeg")


@pytest.mark.skipif(os.name != "nt" or not os.getenv("RAG_TEST_STORE_FFMPEG"),
                    reason="Optional Windows Store check requires a registered MSI Center package")
def test_local_decoder_survives_version_update():
    expected = Path(os.environ["RAG_TEST_STORE_FFMPEG"])
    old = expected.parents[3] / OLD.replace("2.0.77.0", "0.0.0.0") / DECODER
    assert Path(media._tool({"ffmpeg": str(old)}, "ffmpeg")) == expected
