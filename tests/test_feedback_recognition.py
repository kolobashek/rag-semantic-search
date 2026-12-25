import shutil
import subprocess
import sys

import pytest
from PIL import Image, PngImagePlugin

from rag_catalog.integrations import feedback_recognition as media


def test_transcript_marks_doubtful_negation_and_preserves_unaligned_text():
    result = {"text": " Мне не нравится.", "segments": [{"words": [
        {"word": " Мне", "probability": 0.9},
        {"word": " не", "probability": 0.3},
        {"word": " нравится.", "probability": 0.95},
    ]}]}
    assert media._transcript(result) == "Мне ⟦не⟧ нравится."
    result["text"] = "Мне не нравится. Исправьте, пожалуйста."
    assert media._transcript(result) == "⟦Мне не нравится. Исправьте, пожалуйста.⟧"
    assert media._transcript({"text": " Верно."}) == "Верно."


@pytest.fixture
def settings():
    # Existing absolute path used only as a stand-in for mocked executables.
    return dict.fromkeys(("speech_python", "ffmpeg", "whisper_model", "tesseract"), sys.executable)


def test_audio_uses_only_pipes_and_local_model(tmp_path, settings, monkeypatch):
    source = tmp_path / "voice.ogg"
    source.write_bytes(b"OggS-audio")
    calls = []

    def run(args, **kw):
        calls.append((args, kw))
        value = b"\x01\x00" if len(calls) == 1 else " привет ".encode()
        return subprocess.CompletedProcess(args, 0, value, b"")

    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "private")
    monkeypatch.setattr(subprocess, "run", run)
    assert media.transcribe(source, settings) == "привет"
    (ffmpeg, audio), (speech, pcm) = calls
    assert ffmpeg[ffmpeg.index("-protocol_whitelist") + 1] == "pipe"
    formats = ffmpeg[ffmpeg.index("-format_whitelist") + 1].split(",")
    assert "ogg" in formats and not set(formats) & {"playlist", "hls", "concat"}
    assert ffmpeg[ffmpeg.index("-i") + 1] == "pipe:0" and ffmpeg[-1] == "pipe:1"
    assert audio["input"] == source.read_bytes() and pcm["input"] == b"\x01\x00"
    assert "-I" in speech and speech[-1] == settings["whisper_model"]
    for args, kw in calls:
        assert str(source) not in args and "TELEGRAM_BOT_TOKEN" not in kw["env"]
        assert 0 < kw["timeout"] <= 900 and kw["creationflags"] == getattr(subprocess, "CREATE_NO_WINDOW", 0)


@pytest.mark.parametrize("samples", [0, 3, 4])
def test_audio_duration_is_checked_after_decoding(tmp_path, settings, monkeypatch, samples):
    source = tmp_path / "voice.ogg"
    source.write_bytes(b"synthetic audio")
    monkeypatch.setattr(media, "_MAX_SAMPLES", 3)

    def run(args, **kwargs):
        if "-I" in args:
            assert samples == 3
            return subprocess.CompletedProcess(args, 0, b"", b"")
        assert "atrim=end_sample=4" in args[args.index("-af") + 1]
        return subprocess.CompletedProcess(args, 0, bytes(samples * 2), b"")

    monkeypatch.setattr(subprocess, "run", run)
    if samples == 3:
        assert media.transcribe(source, settings) == ""
    else:
        with pytest.raises(media.InvalidMedia):
            media.transcribe(source, settings)


def test_audio_runtime_failures_are_sanitized(tmp_path, settings, monkeypatch):
    source = tmp_path / "voice.ogg"
    source.write_bytes(b"not audio")
    settings["speech_python"] = "python"
    monkeypatch.setattr(media, "_decode_audio", lambda *_: bytes(20))
    with pytest.raises(RuntimeError, match="Missing"):
        media.transcribe(source, settings)
    settings["speech_python"] = sys.executable

    def timeout(*args, **kwargs):
        raise subprocess.TimeoutExpired("secret", 10, output=b"transcript")

    monkeypatch.setattr(subprocess, "run", timeout)
    with pytest.raises(RuntimeError) as failed:
        media.transcribe(source, settings)
    assert "secret" not in str(failed.value) and "transcript" not in str(failed.value)


def test_real_synthetic_opus_and_invalid_playlist():
    binary = shutil.which("ffmpeg")
    if not binary:
        pytest.skip("Optional local FFmpeg integration check")
    tone = subprocess.run(
        [binary, "-v", "error", "-f", "lavfi", "-i", "sine=frequency=250:duration=1",
         "-c:a", "libopus", "-f", "ogg", "pipe:1"],
        capture_output=True, timeout=15, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    if tone.returncode:
        pytest.skip("Local FFmpeg lacks the synthetic tone source or Opus encoder")
    pcm = media._decode_audio(tone.stdout, binary)
    assert len(pcm) == 2 * media._RATE and any(pcm)
    with pytest.raises(media.InvalidMedia):
        media._decode_audio(b"#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1.0,\nmissing.mp3\n#EXT-X-ENDLIST\n", binary)


def test_image_is_oriented_and_metadata_removed_without_ocr(tmp_path):
    source, output = tmp_path / "photo.jpg", tmp_path / "safe.png"
    image = Image.new("RGB", (13, 24), "red")
    exif = image.getexif()
    exif[274] = 6
    exif[270] = "private"
    image.save(source, exif=exif)
    assert media.prepare_image(source, output, {}) == ""
    with Image.open(output) as png:
        assert png.format == "PNG" and png.size == (24, 13)
        assert not png.getexif() and not png.info


def test_ocr_receives_only_clean_png(tmp_path, settings, monkeypatch):
    source, output = tmp_path / "photo.png", tmp_path / "safe.png"
    info = PngImagePlugin.PngInfo()
    info.add_text("comment", "private")
    Image.new("RGBA", (2, 3), (0, 0, 0, 0)).save(source, pnginfo=info)

    def run(args, **kw):
        assert args[1:] == ["stdin", "stdout", "-l", "rus+eng"]
        assert kw["input"] == output.read_bytes() and b"private" not in kw["input"]
        return subprocess.CompletedProcess(args, 0, "привет test\n".encode(), b"")

    monkeypatch.setattr(subprocess, "run", run)
    assert media.prepare_image(source, output, settings) == "привет test"
    with Image.open(output) as png:
        assert png.getpixel((0, 0)) == (255, 255, 255)


def test_reject_invalid_images_and_limits(tmp_path, monkeypatch):
    source, output = tmp_path / "photo.png", tmp_path / "safe.png"
    source.write_bytes(b"invalid")
    with pytest.raises(media.InvalidMedia):
        media.prepare_image(source, output, {})
    Image.new("RGB", (3, 3)).save(source)
    monkeypatch.setattr(media, "_MAX_PIXELS", 8)
    with pytest.raises(media.InvalidMedia):
        media.prepare_image(source, output, {})
    monkeypatch.setattr(media, "_MAX_PIXELS", 9)
    monkeypatch.setattr(media, "_MAX_PNG", 2)
    with pytest.raises(media.InvalidMedia):
        media.prepare_image(source, output, {})
    assert not output.exists()
