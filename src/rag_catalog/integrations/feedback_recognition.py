"""Local, bounded recognition of media from the feedback inbox."""

from __future__ import annotations

import io
import os
import re
import struct
import subprocess
import sys
from pathlib import Path


class InvalidMedia(ValueError):
    """The attachment is unsupported, corrupt or outside the inbox limits."""


_MIB = 1024 * 1024
_RATE = 16_000
_MAX_SAMPLES = 600 * _RATE
_MAX_PIXELS = 24_000_000
_MAX_PNG = 32 * _MIB
_FORMATS = "ogg,wav,flac,mp3,aac,amr,mov,mp4,m4a,3gp,3g2,mj2,matroska,webm"
_MSI_PACKAGE = re.compile(r"9426MICRO-STARINTERNATION\.MSICenter_[0-9]+(?:\.[0-9]+){3}_(x64|arm64|x86)__kzh8wxbdkxb8p", re.I)
_MSI_DECODER = Path("DCv2/Coreliquid/ffmpeg.exe")


def _read(path: Path, limit: int) -> bytes:
    try:
        with path.open("rb") as source:
            data = source.read(limit + 1)
    except OSError:
        raise RuntimeError("Cannot read feedback attachment") from None
    if not data or len(data) > limit:
        raise InvalidMedia("Empty or oversized attachment")
    return data


def _updated_ffmpeg(path: Path) -> Path | None:
    """Rebind only the version of the configured Store decoder. Never search PATH."""
    root = Path(os.environ.get("SystemRoot", ""))
    if (os.name != "nt" or not root.is_absolute() or not path.is_absolute()
            or not path.as_posix().lower().endswith("/" + _MSI_DECODER.as_posix().lower())):
        return None
    package = path.parents[2]
    old = _MSI_PACKAGE.fullmatch(package.name)
    if not old or package.parent.name.lower() != "windowsapps":
        return None
    shell = root / "System32/WindowsPowerShell/v1.0/powershell.exe"
    query = (
        "[Console]::OutputEncoding=[Text.Encoding]::UTF8; "
        "Get-AppxPackage -Name 9426MICRO-STARINTERNATION.MSICenter -ErrorAction Stop | "
        "Where-Object { $_.PackageFamilyName -eq '9426MICRO-STARINTERNATION.MSICenter_kzh8wxbdkxb8p' "
        "-and $_.Status -eq 'Ok' } | Select-Object -ExpandProperty InstallLocation"
    )
    try:
        result = _run([str(shell), "-NoProfile", "-NonInteractive", "-Command", query], b"", 10)
        locations = result.stdout.decode("utf-8-sig").strip().splitlines()
    except (RuntimeError, UnicodeError):
        return None
    if result.returncode or len(locations) != 1:
        return None
    current = Path(locations[0])
    match = _MSI_PACKAGE.fullmatch(current.name)
    if not match or match[1].lower() != old[1].lower() or current.parent != package.parent:
        return None
    return current / _MSI_DECODER


def _tool(settings: dict, key: str) -> str:
    path = Path(settings.get(key) or "")
    if key == "ffmpeg" and path.is_absolute() and not path.is_file():
        path = _updated_ffmpeg(path) or path
    if not path.is_absolute() or not path.is_file():
        raise RuntimeError("Missing local recognition dependency")
    return str(path)


def _run(args: list[str], data: bytes, timeout: int) -> subprocess.CompletedProcess:
    # Never pass bot credentials or the application's Python import path to a decoder.
    env = {k: v for k, v in os.environ.items() if k.upper() in {
        "PATH", "SYSTEMROOT", "SYSTEMDRIVE", "WINDIR", "TEMP", "TMP", "USERPROFILE",
        "LOCALAPPDATA", "APPDATA", "HOME", "TESSDATA_PREFIX",
    }}
    env["OMP_THREAD_LIMIT"] = "4"
    try:
        return subprocess.run(
            args, input=data, capture_output=True, timeout=timeout, check=False,
            env=env, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    except (OSError, ValueError, subprocess.SubprocessError):
        raise RuntimeError("Local recognition process failed or timed out") from None


def _decode_audio(data: bytes, ffmpeg: str) -> bytes:
    # Restrict both protocols and demuxers. In particular, do not interpret a
    # playlist, concat manifest, or URL as a list of files to open.
    result = _run([
        ffmpeg, "-nostdin", "-v", "error", "-xerror", "-threads", "1",
        "-protocol_whitelist", "pipe", "-format_whitelist", _FORMATS, "-i", "pipe:0",
        "-map", "0:a:0", "-vn", "-sn", "-dn", "-ac", "1",
        # Count decoded samples, not untrusted timestamps. Keep one extra
        # sample so overlong recordings are rejected instead of truncated.
        "-af", f"aresample={_RATE},atrim=end_sample={_MAX_SAMPLES + 1}",
        "-f", "s16le", "pipe:1",
    ], data, 45)
    if result.returncode:
        reason = result.stderr.lower()
        if any(s in reason for s in (
            b"invalid data", b"error while decoding", b"matches no streams", b"not on whitelist",
            b"not on the whitelist", b"end of file", b"moov atom not found", b"unknown format",
            b"could not find codec parameters", b"decoder not found", b"invalid argument",
        )):
            raise InvalidMedia("Unsupported or damaged audio")
        raise RuntimeError("Local audio decoder failed")
    pcm = result.stdout
    if not pcm or len(pcm) % 2:
        raise InvalidMedia("Missing or incomplete audio")
    if len(pcm) > 2 * _MAX_SAMPLES:
        raise InvalidMedia("Audio exceeds 10 minutes")
    return pcm


def _transcript(result: dict) -> str:
    """Mark low-confidence words without dropping text missing from the alignment."""
    text = (result.get("text") or "").strip()
    words = [w for segment in result.get("segments", ()) for w in segment.get("words", ())]
    if not text or not words:
        return text
    if "".join(w["word"] for w in words).strip() != text:
        return f"⟦{text}⟧" if any(w["probability"] < 0.4 for w in words) else text
    parts = []
    for word in words:
        raw = word["word"]
        if word["probability"] < 0.4 and raw.strip():
            raw = raw.replace(raw.strip(), f"⟦{raw.strip()}⟧")
        parts.append(raw)
    return "".join(parts).strip()


def _recognize_pcm(model: str) -> None:
    # Executed only by the isolated speech interpreter. Passing a local file
    # instead of a Whisper model identifier prevents automatic downloads.
    import numpy as np
    import torch
    import whisper

    torch.set_num_threads(4)
    audio = np.frombuffer(sys.stdin.buffer.read(), dtype="<i2").astype(np.float32) / 32768
    if not audio.size or not audio.any():
        return
    # Voice messages often start mid-syllable. Give short clips a quiet lead-in
    # without pushing any speech into a second 30-second decoding window.
    if audio.size < 29 * _RATE:
        audio = np.pad(audio, (int(0.35 * _RATE), 0))
    engine = whisper.load_model(model, device="cpu")
    result = engine.transcribe(
        audio, language="ru", task="transcribe", fp16=False, verbose=None,
        condition_on_previous_text=False, temperature=0.0, word_timestamps=True,
    )
    sys.stdout.buffer.write(_transcript(result).encode("utf-8"))


def transcribe(path: Path, settings: dict) -> str:
    """Recognize Russian speech locally. Do not copy transcript text into logs."""
    data = _read(path, 50 * _MIB)
    pcm = _decode_audio(data, _tool(settings, "ffmpeg"))
    python = _tool(settings, "speech_python")
    model = _tool(settings, "whisper_model")
    result = _run([python, "-I", "-B", str(Path(__file__).resolve()), model], pcm, 900)
    if result.returncode:
        raise RuntimeError("Local speech recognition failed")
    try:
        return result.stdout.decode("utf-8").strip()
    except UnicodeError:
        raise RuntimeError("Invalid response from local speech recognizer") from None


def _png(data: bytes) -> bytes:
    from PIL import Image, ImageOps

    try:
        with Image.open(io.BytesIO(data), formats=("JPEG", "PNG", "WEBP", "BMP", "GIF")) as source:
            if source.width * source.height > _MAX_PIXELS or max(source.size) > 16_384:
                raise InvalidMedia("Image dimensions exceed the limit")
            if getattr(source, "is_animated", False):
                raise InvalidMedia("Animated images are unsupported")
            image = ImageOps.exif_transpose(source)
            image.thumbnail((4096, 4096), Image.Resampling.LANCZOS)
            # A fresh RGB canvas carries no EXIF, ICC, comments or PNG text.
            clean = Image.new("RGB", image.size, "white")
            if "A" in image.getbands() or "transparency" in image.info:
                rgba = image.convert("RGBA")
                clean.paste(rgba, mask=rgba.getchannel("A"))
            else:
                clean.paste(image.convert("RGB"))
    except InvalidMedia:
        raise
    except (Image.DecompressionBombError, SyntaxError, ValueError, OSError, struct.error):
        raise InvalidMedia("Unsupported or damaged image") from None
    buffer = io.BytesIO()
    clean.save(buffer, format="PNG")
    if buffer.tell() > _MAX_PNG:
        raise InvalidMedia("Normalized image exceeds the limit")
    return buffer.getvalue()


def prepare_image(path: Path, output: Path, settings: dict) -> str:
    """Write a sanitized PNG even if the optional local OCR tool is unavailable."""
    try:
        png = _png(_read(path, 20 * _MIB))
        output.write_bytes(png)
    except (InvalidMedia, RuntimeError):
        raise
    except Exception:
        raise RuntimeError("Cannot prepare feedback image") from None
    try:
        binary = _tool(settings, "tesseract")
        result = _run([binary, "stdin", "stdout", "-l", "rus+eng"], png, 60)
        if not result.returncode:
            return result.stdout.decode("utf-8").strip()
    except (RuntimeError, UnicodeError):
        pass
    return ""


if __name__ == "__main__":
    _recognize_pcm(_tool({"model": sys.argv[1]}, "model"))
