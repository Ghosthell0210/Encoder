"""Pruebas unitarias para probe_url_info, selector de formato, descarga HTTP incompleta y subida paralela."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

BOT_ROOT = Path(__file__).resolve().parent.parent
if str(BOT_ROOT) not in sys.path:
    sys.path.insert(0, str(BOT_ROOT))


def _install_optional_stubs() -> None:
    """Permite ejecutar las pruebas con Python estándar aunque falten dependencias opcionales."""
    if "dotenv" not in sys.modules and importlib.util.find_spec("dotenv") is None:
        dotenv_mod = types.ModuleType("dotenv")
        dotenv_mod.load_dotenv = lambda *args, **kwargs: False  # type: ignore[attr-defined]
        sys.modules["dotenv"] = dotenv_mod

    if "aiohttp" not in sys.modules and importlib.util.find_spec("aiohttp") is None:
        aiohttp_mod = types.ModuleType("aiohttp")

        class _ClientTimeout:
            def __init__(self, *args, **kwargs) -> None:
                pass

        class _ClientSession:
            def __init__(self, *args, **kwargs) -> None:
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

        web_mod = types.ModuleType("aiohttp.web")
        web_mod.Request = object  # type: ignore[attr-defined]
        web_mod.Response = object  # type: ignore[attr-defined]
        web_mod.StreamResponse = object  # type: ignore[attr-defined]
        web_mod.Application = object  # type: ignore[attr-defined]
        web_mod.AppRunner = object  # type: ignore[attr-defined]
        web_mod.TCPSite = object  # type: ignore[attr-defined]

        aiohttp_mod.ClientTimeout = _ClientTimeout  # type: ignore[attr-defined]
        aiohttp_mod.ClientSession = _ClientSession  # type: ignore[attr-defined]
        aiohttp_mod.web = web_mod  # type: ignore[attr-defined]
        sys.modules["aiohttp"] = aiohttp_mod
        sys.modules["aiohttp.web"] = web_mod

    if "hydrogram" not in sys.modules and importlib.util.find_spec("hydrogram") is None:
        hydro_mod = types.ModuleType("hydrogram")
        hydro_mod.Client = object  # type: ignore[attr-defined]

        raw_mod = types.ModuleType("hydrogram.raw")
        raw_types = types.ModuleType("hydrogram.raw.types")
        raw_funcs = types.ModuleType("hydrogram.raw.functions")
        raw_funcs_upload = types.ModuleType("hydrogram.raw.functions.upload")
        raw_funcs_auth = types.ModuleType("hydrogram.raw.functions.auth")
        raw_funcs_msgs = types.ModuleType("hydrogram.raw.functions.messages")

        class _InputFileBig:
            def __init__(self, id: int, parts: int, name: str) -> None:
                self.id = id
                self.parts = parts
                self.name = name

        class _SaveBigFilePart:
            def __init__(self, file_id: int, file_part: int, file_total_parts: int, bytes: bytes) -> None:
                self.file_id = file_id
                self.file_part = file_part
                self.file_total_parts = file_total_parts
                self.bytes = bytes

        raw_types.InputFileBig = _InputFileBig  # type: ignore[attr-defined]
        raw_types.InputDocumentFileLocation = object  # type: ignore[attr-defined]
        raw_types.DocumentAttributeFilename = object  # type: ignore[attr-defined]
        raw_types.DocumentAttributeVideo = object  # type: ignore[attr-defined]
        raw_types.InputMediaUploadedDocument = object  # type: ignore[attr-defined]
        raw_funcs_upload.SaveBigFilePart = _SaveBigFilePart  # type: ignore[attr-defined]
        raw_funcs_upload.GetFile = object  # type: ignore[attr-defined]
        raw_funcs_auth.ExportAuthorization = object  # type: ignore[attr-defined]
        raw_funcs_auth.ImportAuthorization = object  # type: ignore[attr-defined]
        raw_funcs_msgs.SendMedia = object  # type: ignore[attr-defined]
        raw_funcs.upload = raw_funcs_upload  # type: ignore[attr-defined]
        raw_funcs.auth = raw_funcs_auth  # type: ignore[attr-defined]
        raw_funcs.messages = raw_funcs_msgs  # type: ignore[attr-defined]
        raw_mod.types = raw_types  # type: ignore[attr-defined]
        raw_mod.functions = raw_funcs  # type: ignore[attr-defined]

        errors_mod = types.ModuleType("hydrogram.errors")

        class _FloodWait(Exception):
            def __init__(self, value: int = 1) -> None:
                self.value = value

        errors_mod.AuthBytesInvalid = type("AuthBytesInvalid", (Exception,), {})  # type: ignore[attr-defined]
        errors_mod.FileMigrate = type("FileMigrate", (Exception,), {})  # type: ignore[attr-defined]
        errors_mod.FloodWait = _FloodWait  # type: ignore[attr-defined]
        errors_mod.MessageNotModified = type("MessageNotModified", (Exception,), {})  # type: ignore[attr-defined]

        file_id_mod = types.ModuleType("hydrogram.file_id")
        file_id_mod.FileId = object  # type: ignore[attr-defined]

        session_mod = types.ModuleType("hydrogram.session")
        session_mod.Auth = object  # type: ignore[attr-defined]
        session_mod.Session = object  # type: ignore[attr-defined]

        types_mod = types.ModuleType("hydrogram.types")
        types_mod.Message = object  # type: ignore[attr-defined]

        hydro_mod.raw = raw_mod  # type: ignore[attr-defined]
        sys.modules["hydrogram"] = hydro_mod
        sys.modules["hydrogram.raw"] = raw_mod
        sys.modules["hydrogram.raw.types"] = raw_types
        sys.modules["hydrogram.raw.functions"] = raw_funcs
        sys.modules["hydrogram.raw.functions.upload"] = raw_funcs_upload
        sys.modules["hydrogram.raw.functions.auth"] = raw_funcs_auth
        sys.modules["hydrogram.raw.functions.messages"] = raw_funcs_msgs
        sys.modules["hydrogram.errors"] = errors_mod
        sys.modules["hydrogram.file_id"] = file_id_mod
        sys.modules["hydrogram.session"] = session_mod
        sys.modules["hydrogram.types"] = types_mod


_install_optional_stubs()

from core import fast_transfer, uploader  # noqa: E402


class TestProbeUrlInfoRumble(unittest.IsolatedAsyncioTestCase):
    async def test_rumble_missing_vcodec_and_timeline_excluded(self) -> None:
        rumble_payload = {
            "id": "v5abcde",
            "title": "Video de prueba estilo Rumble",
            "duration": 120.0,
            "extractor_key": "Rumble",
            "formats": [
                {
                    "format_id": "timeline",
                    "format_note": "Timeline",
                    "ext": "mp4",
                    "width": 320,
                    "height": 180,
                    "url": "https://example.com/timeline.mp4",
                },
                {
                    "format_id": "timeline-vtt",
                    "ext": "jpg",
                    "width": 640,
                    "height": 360,
                    "url": "https://example.com/timeline.jpg",
                },
                {
                    "format_id": "mp4-360p",
                    "ext": "mp4",
                    "width": 640,
                    "height": 360,
                    "tbr": 700,
                    "filesize": 12_000_000,
                    "url": "https://example.com/360.mp4",
                },
                {
                    "format_id": "mp4-720p",
                    "ext": "mp4",
                    "width": 1280,
                    "height": 720,
                    "tbr": 2200,
                    "filesize": 35_000_000,
                    "url": "https://example.com/720.mp4",
                },
                {
                    "format_id": "mp4-1080p",
                    "ext": "mp4",
                    "vcodec": None,
                    "acodec": None,
                    "width": 1920,
                    "height": 1080,
                    "tbr": 4500,
                    "filesize": 72_000_000,
                    "url": "https://example.com/1080.mp4",
                },
            ],
        }
        raw_stdout = json.dumps(rumble_payload).encode("utf-8")

        with (
            patch.object(uploader, "_validate_external_url", AsyncMock(side_effect=lambda u: u)),
            patch.object(uploader, "_probe_direct_head", AsyncMock(return_value=(False, None, "", ""))),
            patch.object(uploader, "ensure_ytdlp", return_value=["yt-dlp"]),
            patch.object(uploader, "_run_ytdlp_probe", AsyncMock(return_value=(0, raw_stdout, b""))),
            patch.object(uploader, "_fill_missing_direct_format_sizes", AsyncMock(return_value=None)),
        ):
            info = await uploader.probe_url_info("https://rumble.com/v5abcde-demo.html")

        self.assertEqual([f.height for f in info.formats], [1080, 720, 360])
        self.assertEqual(len(info.formats), 3)
        self.assertTrue(info.filename.endswith(".mp4"))
        self.assertFalse(any("timeline" in f.label.lower() for f in info.formats))
        self.assertEqual(info.audio_languages, [])

    async def test_explicit_vcodec_none_is_still_excluded_as_video(self) -> None:
        payload = {
            "id": "v1",
            "title": "Audio y video",
            "duration": 60.0,
            "extractor_key": "Generic",
            "formats": [
                {
                    "format_id": "audio-only",
                    "ext": "m4a",
                    "vcodec": "none",
                    "acodec": "mp4a.40.2",
                    "abr": 128,
                    "filesize": 1_000_000,
                },
                {
                    "format_id": "video-720",
                    "ext": "mp4",
                    "height": 720,
                    "width": 1280,
                    "filesize": 20_000_000,
                },
            ],
        }
        raw_stdout = json.dumps(payload).encode("utf-8")

        with (
            patch.object(uploader, "_validate_external_url", AsyncMock(side_effect=lambda u: u)),
            patch.object(uploader, "_probe_direct_head", AsyncMock(return_value=(False, None, "", ""))),
            patch.object(uploader, "ensure_ytdlp", return_value=["yt-dlp"]),
            patch.object(uploader, "_run_ytdlp_probe", AsyncMock(return_value=(0, raw_stdout, b""))),
            patch.object(uploader, "_fill_missing_direct_format_sizes", AsyncMock(return_value=None)),
        ):
            info = await uploader.probe_url_info("https://example.com/watch?v=1")

        self.assertEqual([f.height for f in info.formats], [720])
        self.assertEqual(info.formats[0].est_bytes, 20_000_000)


class TestFormatExprAndHttpResume(unittest.IsolatedAsyncioTestCase):
    async def test_format_expr_prioritizes_resolution_and_excludes_timeline(self) -> None:
        expr = uploader._build_ytdlp_format_expr(max_height=720, audio_lang=None, audio_only_format=None)
        first_branch = expr.split("/", 1)[0]
        self.assertNotIn("[ext=webm]", first_branch)
        self.assertIn("[height<=720]", first_branch)
        self.assertIn("timeline", first_branch.lower())

        captured_extra_args: list[str] = []

        async def _fake_exec(**kwargs):
            captured_extra_args.extend(kwargs.get("extra_args") or [])
            dest_root: Path = kwargs["dest_root"]
            out_file = dest_root / "video [id].mp4"
            out_file.write_bytes(b"fake-video-bytes")
            return 0, [], False

        with (
            tempfile.TemporaryDirectory() as tmpdir,
            patch.object(uploader, "ensure_ytdlp", return_value=["yt-dlp"]),
            patch.object(uploader, "_exec_ytdlp_download", side_effect=_fake_exec),
            patch.object(uploader, "_file_has_video_stream", AsyncMock(return_value=True)),
        ):
            out = await uploader._download_with_ytdlp(
                url="https://example.com/video",
                dest_dir=Path(tmpdir),
                max_allowed_bytes=10_000_000,
                cancel_event=asyncio.Event(),
                max_height=720,
                expect_video=True,
            )
            self.assertTrue(out.exists())

        self.assertIn("-S", captured_extra_args)
        idx = captured_extra_args.index("-S")
        self.assertEqual(captured_extra_args[idx + 1], "res,fps,vcodec:vp9")

    async def test_incomplete_http_download_retries_with_range_and_reports_exact_message(self) -> None:
        # 1) Si logra completar en el segundo intento usando resume_offset, termina con éxito.
        attempts_ok: list[int] = []

        async def _partial_then_complete(**kwargs):
            attempts_ok.append(kwargs["resume_offset"])
            dest_root: Path = kwargs["dest_root"]
            target = dest_root / "demo.mp4"
            if kwargs["resume_offset"] == 0:
                target.write_bytes(b"1234")
                raise uploader._RetryableHttpError("descarga incompleta: 4 de 10")
            target.write_bytes(target.read_bytes() + b"567890")
            return target, False

        with (
            tempfile.TemporaryDirectory() as tmpdir,
            patch.object(uploader, "_stream_with_aiohttp_once", side_effect=_partial_then_complete),
            patch.object(asyncio, "sleep", AsyncMock(return_value=None)),
        ):
            res = await uploader._download_http_direct(
                url="https://example.com/demo.mp4",
                dest_dir=Path(tmpdir),
                max_allowed_bytes=1024 * 1024,
                cancel_event=asyncio.Event(),
            )
            self.assertEqual(attempts_ok, [0, 4])
            self.assertEqual(res.read_bytes(), b"1234567890")

        # 2) Si tras los reintentos sigue incompleto, falla con "descarga incompleta: X de Y".
        async def _always_incomplete(**kwargs):
            dest_root: Path = kwargs["dest_root"]
            target = dest_root / "broken.mp4"
            target.write_bytes(b"1234")
            raise uploader._RetryableHttpError("descarga incompleta: 4 de 10")

        with (
            tempfile.TemporaryDirectory() as tmpdir,
            patch.object(uploader, "_stream_with_aiohttp_once", side_effect=_always_incomplete),
            patch.object(asyncio, "sleep", AsyncMock(return_value=None)),
        ):
            with self.assertRaises(RuntimeError) as ctx:
                await uploader._download_http_direct(
                    url="https://example.com/broken.mp4",
                    dest_dir=Path(tmpdir),
                    max_allowed_bytes=1024 * 1024,
                    cancel_event=asyncio.Event(),
                )
            self.assertEqual(str(ctx.exception), "descarga incompleta: 4 de 10")


class TestFastTransferThresholdAndWorkers(unittest.IsolatedAsyncioTestCase):
    def test_threshold_is_50_mib(self) -> None:
        self.assertEqual(fast_transfer.MIN_FAST_TRANSFER_BYTES, 50 * 1024 * 1024)

    async def test_active_workers_guard_never_drops_below_two(self) -> None:
        with tempfile.NamedTemporaryFile() as tmp:
            # 4 partes de 512 KiB = 2 MiB
            tmp.write(b"x" * (4 * fast_transfer.UPLOAD_PART_SIZE))
            tmp.flush()
            file_path = Path(tmp.name)

            class _DummyStorage:
                async def dc_id(self) -> int:
                    return 1

            class _DummyClient:
                storage = _DummyStorage()

            sessions = [object(), object()]  # 2 sesiones * 2 slots = 4 workers iniciales
            call_counts: dict[int, int] = {id(s): 0 for s in sessions}

            async def _fake_invoke(sess, query):
                sid = id(sess)
                call_counts[sid] += 1
                # La sesión 0 falla 3 veces al inicio y luego ambas fallan menos o terminan
                if sid == id(sessions[0]) and call_counts[sid] <= 3:
                    raise RuntimeError("socket stall")
                return True

            with (
                patch.object(fast_transfer, "_open_media_pool", AsyncMock(return_value=sessions)),
                patch.object(fast_transfer, "_close_media_pool", AsyncMock(return_value=None)),
                patch.object(fast_transfer, "_session_invoke", side_effect=_fake_invoke),
                patch.object(asyncio, "sleep", AsyncMock(return_value=None)),
            ):
                result = await fast_transfer._fast_upload_big_file(
                    client=_DummyClient(),  # type: ignore[arg-type]
                    file_path=file_path,
                    cancel_event=asyncio.Event(),
                    workers=2,
                )
            self.assertEqual(result.parts, 4)

            # Ahora probamos cuando TODAS las sesiones fallan 4 veces y luego se recuperan:
            # al menos 2 workers NO deben retirarse y deben terminar subiendo las partes.
            attempts_per_part: dict[int, int] = {}

            async def _fake_invoke_all_flaky(sess, query):
                part = query.file_part
                attempts_per_part[part] = attempts_per_part.get(part, 0) + 1
                if attempts_per_part[part] <= 4:
                    raise RuntimeError("timeout temporal")
                return True

            with (
                patch.object(fast_transfer, "_open_media_pool", AsyncMock(return_value=sessions)),
                patch.object(fast_transfer, "_close_media_pool", AsyncMock(return_value=None)),
                patch.object(fast_transfer, "_session_invoke", side_effect=_fake_invoke_all_flaky),
                patch.object(asyncio, "sleep", AsyncMock(return_value=None)),
            ):
                result2 = await fast_transfer._fast_upload_big_file(
                    client=_DummyClient(),  # type: ignore[arg-type]
                    file_path=file_path,
                    cancel_event=asyncio.Event(),
                    workers=2,
                )
            self.assertEqual(result2.parts, 4)


if __name__ == "__main__":
    unittest.main()
