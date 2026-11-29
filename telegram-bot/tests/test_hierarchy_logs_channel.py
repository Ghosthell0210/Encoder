"""Pruebas para jerarquía /series/ -> /season/ -> /episode/, limpieza de logs y canal de resultados."""

from __future__ import annotations

import asyncio
import importlib.util
import inspect
import logging
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

BOT_ROOT = Path(__file__).resolve().parent.parent
if str(BOT_ROOT) not in sys.path:
    sys.path.insert(0, str(BOT_ROOT))


def _install_stubs() -> None:
    if "dotenv" not in sys.modules and importlib.util.find_spec("dotenv") is None:
        dotenv_mod = types.ModuleType("dotenv")
        dotenv_mod.load_dotenv = lambda *args, **kwargs: False  # type: ignore[attr-defined]
        sys.modules["dotenv"] = dotenv_mod

    if "psutil" not in sys.modules and importlib.util.find_spec("psutil") is None:
        psutil_mod = types.ModuleType("psutil")
        psutil_mod.Process = lambda *args, **kwargs: None  # type: ignore[attr-defined]
        psutil_mod.NoSuchProcess = type("NoSuchProcess", (Exception,), {})  # type: ignore[attr-defined]
        psutil_mod.AccessDenied = type("AccessDenied", (Exception,), {})  # type: ignore[attr-defined]
        sys.modules["psutil"] = psutil_mod

    if "aiosqlite" not in sys.modules and importlib.util.find_spec("aiosqlite") is None:
        aiosqlite_mod = types.ModuleType("aiosqlite")
        aiosqlite_mod.Connection = object  # type: ignore[attr-defined]
        aiosqlite_mod.Row = object  # type: ignore[attr-defined]
        sys.modules["aiosqlite"] = aiosqlite_mod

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
        class _DummyFilter:
            def __call__(self, *args, **kwargs):
                return self

            def __and__(self, other):
                return self

            def __rand__(self, other):
                return self

            def __or__(self, other):
                return self

            def __ror__(self, other):
                return self

            def __invert__(self):
                return self

        class _FiltersModule(types.ModuleType):
            def __getattr__(self, name: str):
                return _DummyFilter()

        filters_mod = _FiltersModule("hydrogram.filters")
        hydro_mod.filters = filters_mod  # type: ignore[attr-defined]

        types_mod = types.ModuleType("hydrogram.types")

        class _InlineKeyboardButton:
            def __init__(self, text: str, callback_data: str = "", url: str | None = None) -> None:
                self.text = text
                self.callback_data = callback_data
                self.url = url

        class _InlineKeyboardMarkup:
            def __init__(self, inline_keyboard) -> None:
                self.inline_keyboard = inline_keyboard

        class _InputMediaPhoto:
            def __init__(self, media, caption: str = "") -> None:
                self.media = media
                self.caption = caption

        types_mod.InlineKeyboardButton = _InlineKeyboardButton  # type: ignore[attr-defined]
        types_mod.InlineKeyboardMarkup = _InlineKeyboardMarkup  # type: ignore[attr-defined]
        types_mod.InputMediaPhoto = _InputMediaPhoto  # type: ignore[attr-defined]
        types_mod.CallbackQuery = object  # type: ignore[attr-defined]
        types_mod.Message = object  # type: ignore[attr-defined]
        types_mod.User = object  # type: ignore[attr-defined]

        errors_mod = types.ModuleType("hydrogram.errors")
        errors_mod.MessageNotModified = type("MessageNotModified", (Exception,), {})  # type: ignore[attr-defined]

        class _FloodWait(Exception):
            def __init__(self, value: int = 1) -> None:
                self.value = value

        errors_mod.FloodWait = _FloodWait  # type: ignore[attr-defined]
        errors_mod.AuthBytesInvalid = type("AuthBytesInvalid", (Exception,), {})  # type: ignore[attr-defined]
        errors_mod.FileMigrate = type("FileMigrate", (Exception,), {})  # type: ignore[attr-defined]
        errors_mod.PasswordHashInvalid = type("PasswordHashInvalid", (Exception,), {})  # type: ignore[attr-defined]
        errors_mod.PhoneCodeExpired = type("PhoneCodeExpired", (Exception,), {})  # type: ignore[attr-defined]
        errors_mod.PhoneCodeInvalid = type("PhoneCodeInvalid", (Exception,), {})  # type: ignore[attr-defined]
        errors_mod.PhoneNumberInvalid = type("PhoneNumberInvalid", (Exception,), {})  # type: ignore[attr-defined]
        errors_mod.SessionPasswordNeeded = type("SessionPasswordNeeded", (Exception,), {})  # type: ignore[attr-defined]
        errors_mod.MessageNotModified = type("MessageNotModified", (Exception,), {})  # type: ignore[attr-defined]

        raw_mod = types.ModuleType("hydrogram.raw")
        raw_types = types.ModuleType("hydrogram.raw.types")
        raw_funcs = types.ModuleType("hydrogram.raw.functions")
        raw_funcs_upload = types.ModuleType("hydrogram.raw.functions.upload")
        raw_funcs_auth = types.ModuleType("hydrogram.raw.functions.auth")
        raw_funcs_msgs = types.ModuleType("hydrogram.raw.functions.messages")
        class _InputFileBig:
            def __init__(self, id: int = 0, parts: int = 0, name: str = "", *args, **kwargs) -> None:
                self.id = id
                self.parts = parts
                self.name = name

        raw_types.InputFileBig = _InputFileBig  # type: ignore[attr-defined]
        raw_types.InputDocumentFileLocation = object  # type: ignore[attr-defined]
        raw_types.DocumentAttributeFilename = object  # type: ignore[attr-defined]
        raw_types.DocumentAttributeVideo = object  # type: ignore[attr-defined]
        class _SaveBigFilePart:
            def __init__(self, file_id: int = 0, file_part: int = 0, file_total_parts: int = 0, bytes: bytes = b"", *args, **kwargs) -> None:
                self.file_id = file_id
                self.file_part = file_part
                self.file_total_parts = file_total_parts
                self.bytes = bytes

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
        hydro_mod.raw = raw_mod  # type: ignore[attr-defined]

        file_id_mod = types.ModuleType("hydrogram.file_id")
        file_id_mod.FileId = object  # type: ignore[attr-defined]
        session_mod = types.ModuleType("hydrogram.session")
        session_mod.Auth = object  # type: ignore[attr-defined]
        session_mod.Session = object  # type: ignore[attr-defined]

        sys.modules["hydrogram"] = hydro_mod
        sys.modules["hydrogram.filters"] = filters_mod
        sys.modules["hydrogram.types"] = types_mod
        sys.modules["hydrogram.errors"] = errors_mod
        sys.modules["hydrogram.raw"] = raw_mod
        sys.modules["hydrogram.raw.types"] = raw_types
        sys.modules["hydrogram.raw.functions"] = raw_funcs
        sys.modules["hydrogram.raw.functions.upload"] = raw_funcs_upload
        sys.modules["hydrogram.raw.functions.auth"] = raw_funcs_auth
        sys.modules["hydrogram.raw.functions.messages"] = raw_funcs_msgs
        sys.modules["hydrogram.file_id"] = file_id_mod
        sys.modules["hydrogram.session"] = session_mod


_install_stubs()

from config import BotConfig  # noqa: E402
from core import job_log_capture, logger_setup, queue_manager, ui_helpers, uploader, web_sniffer  # noqa: E402
from core.ffmpeg_engine import CompressionOptions  # noqa: E402
from core.media_probe import MediaInfo  # noqa: E402
from handlers import user_handlers  # noqa: E402


async def _identity_validator(u: str) -> str:
    return u


class TestThreeLevelSeriesHierarchy(unittest.IsolatedAsyncioTestCase):
    def test_split_series_and_season_handles_dash_numbers(self) -> None:
        self.assertEqual(
            web_sniffer._split_series_and_season("Alquimia Suprema - 1"),
            ("Alquimia Suprema", 1),
        )
        self.assertEqual(
            web_sniffer._split_series_and_season("Alquimia Suprema - 2"),
            ("Alquimia Suprema", 2),
        )

    def test_series_page_detects_seasons_in_ascending_order(self) -> None:
        series_url = "https://old.donghualife.com/series/alquimia-suprema"
        candidates = [
            ("/season/alquimia-suprema-2", "Alquimia Suprema - 2"),
            ("/season/alquimia-suprema", "Alquimia Suprema - 1"),
            ("/season/otra-serie-random-5", "Otra Serie - 5"),
        ]
        seasons = web_sniffer.detect_seasons_from_candidates(
            series_url,
            "Alquimia Suprema",
            candidates,
        )
        self.assertEqual([s.number for s in seasons], [1, 2])
        self.assertEqual(
            [s.url for s in seasons],
            [
                "https://old.donghualife.com/season/alquimia-suprema",
                "https://old.donghualife.com/season/alquimia-suprema-2",
            ],
        )

        kb = ui_helpers.build_series_seasons_keyboard(
            tok="toks",
            seasons=[(s.number, s.title) for s in seasons],
            selected_height=720,
            mode_compress=False,
        )
        texts = [btn.text for row in kb.inline_keyboard for btn in row]
        self.assertIn("📚 Descargar todas las temporadas (2)", texts)
        self.assertTrue(any("Alquimia Suprema - 1" in t for t in texts))
        self.assertTrue(any("Alquimia Suprema - 2" in t for t in texts))

    def test_season_page_is_index_and_does_not_confuse_dash_2_as_episode_2(self) -> None:
        season_url = "https://old.donghualife.com/season/alquimia-suprema-2"
        self.assertTrue(web_sniffer._is_series_index_url(season_url))
        candidates = [
            ("/episode/alquimia-suprema-2-episodio-x3", "Episodio x3"),
            ("/episode/alquimia-suprema-2-episodio-x1", "Episodio x1"),
            ("/episode/alquimia-suprema-2-episodio-x2", "Episodio x2"),
        ]
        chaps = web_sniffer.detect_chapters_from_candidates(
            season_url,
            "Alquimia Suprema - 2",
            candidates,
        )
        self.assertEqual([c.number for c in chaps], [1, 2, 3])
        self.assertTrue(all(c.season == 2 for c in chaps))
        first_meta = web_sniffer.extract_series_episode_meta(
            chaps[0].url,
            chaps[0].title,
            fallback_series="Alquimia Suprema",
            fallback_season=chaps[0].season,
        )
        self.assertIsNotNone(first_meta)
        assert first_meta is not None
        self.assertEqual(first_meta.formatted_stem, "Alquimia Suprema - S02E01")

    def test_detect_parent_season_url_prefers_exact_season_match(self) -> None:
        ep_url = "https://old.donghualife.com/episode/alquimia-suprema-2-episodio-x3"
        candidates = [
            ("/season/alquimia-suprema", "Alquimia Suprema - 1"),
            ("/season/alquimia-suprema-2", "Alquimia Suprema - 2"),
        ]
        parent = web_sniffer.detect_parent_season_url(
            ep_url,
            "Alquimia Suprema - 2 Episodio x3",
            candidates,
        )
        self.assertEqual(parent, "https://old.donghualife.com/season/alquimia-suprema-2")

    async def test_episode_auto_loads_parent_season_chapters(self) -> None:
        ep_url = "https://old.donghualife.com/episode/alquimia-suprema-2-episodio-x3"
        season_url = "https://old.donghualife.com/season/alquimia-suprema-2"

        async def _fake_fetch_page(url: str, url_validator, timeout_sec: float = 8.0, session=None):
            if url == ep_url:
                return (
                    ep_url,
                    "Alquimia Suprema - 2 Episodio x3",
                    "Alquimia Suprema - 2 Episodio x3",
                    [("/season/alquimia-suprema-2", "Temporada 2")],
                )
            if url == season_url:
                return (
                    season_url,
                    "Alquimia Suprema - 2",
                    "Alquimia Suprema - 2",
                    [
                        ("/episode/alquimia-suprema-2-episodio-x3", "Episodio x3"),
                        ("/episode/alquimia-suprema-2-episodio-x1", "Episodio x1"),
                        ("/episode/alquimia-suprema-2-episodio-x2", "Episodio x2"),
                    ],
                )
            return None

        with patch.object(web_sniffer, "_fetch_parsed_html_page", side_effect=_fake_fetch_page):
            ctx = await web_sniffer.fetch_web_page_context(ep_url, _identity_validator)

        self.assertIsNotNone(ctx)
        assert ctx is not None
        self.assertEqual(ctx.season_url, season_url)
        self.assertEqual([c.number for c in ctx.chapters], [1, 2, 3])
        self.assertTrue(any(c.is_current and c.number == 3 for c in ctx.chapters))


class TestLogsAndAutoLogSuppression(unittest.TestCase):
    def test_setup_logging_silences_hydrogram_routine_info(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            log_file = logger_setup.setup_logging(Path(tmp) / "bot.log")
            self.assertTrue(log_file.parent.exists())
            for name in (
                "hydrogram",
                "hydrogram.session",
                "hydrogram.session.session",
                "hydrogram.connection",
                "hydrogram.connection.connection",
                "aiosqlite",
                "aiohttp.access",
            ):
                self.assertEqual(logging.getLogger(name).level, logging.WARNING)

    def test_benign_generic_ytdlp_warning_excluded_from_autolog(self) -> None:
        self.assertTrue(
            job_log_capture._is_benign_runtime_warning(
                "core.uploader",
                logging.WARNING,
                "yt-dlp probe avisos para https://old.donghualife.com/episode/x2: "
                "WARNING: [generic] Falling back on generic information extractor",
            )
        )
        self.assertFalse(
            job_log_capture._is_benign_runtime_warning(
                "core.uploader",
                logging.WARNING,
                "yt-dlp probe avisos para https://example.com: HTTP Error 403 Forbidden",
            )
        )

        collector, tok = job_log_capture.start_job_capture("jobtest1")
        try:
            logging.getLogger("core.uploader").warning(
                "yt-dlp probe avisos para https://old.donghualife.com/episode/x2: "
                "WARNING: [generic] Falling back on generic information extractor"
            )
            self.assertFalse(collector.has_issues)
            logging.getLogger("core.uploader").warning("Timeout real conectando al servidor remoto")
            self.assertTrue(collector.has_issues)
            self.assertEqual(collector.warning_count, 1)
        finally:
            job_log_capture.stop_job_capture("jobtest1", tok)


class TestOutputChannelRouting(unittest.IsolatedAsyncioTestCase):
    def _make_qm(self, tmp: str, output_channel: tuple[int | None, str]):
        cfg = BotConfig(
            api_id=1,
            api_hash="hash",
            bot_token="token",
            owner_id=100,
            work_dir=Path(tmp) / "work",
            data_dir=Path(tmp) / "data",
            bin_dir=Path(tmp) / "bin",
            links_dir=Path(tmp) / "links",
            workspace_dir=Path(tmp) / "ws",
            db_path=Path(tmp) / "data" / "bot.db",
        )
        db = MagicMock()
        db.get_output_channel = AsyncMock(return_value=output_channel)
        db.get_custom_thumb = AsyncMock(return_value=None)
        db.record_job_completion = AsyncMock(return_value=None)

        client = MagicMock()
        client.send_message = AsyncMock(return_value=None)
        user_session = MagicMock()
        user_session.is_connected = False
        qm = queue_manager.QueueManager(
            client=client,
            db=db,
            config=cfg,
            direct_store=MagicMock(),
            user_session=user_session,
        )
        return qm, client

    async def test_resolve_delivery_target_and_sample_bypass(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            qm, _ = self._make_qm(tmp, (-1009876543210, "Mi Canal Anime"))

            job_normal = queue_manager.CompressionJob(
                job_id="j1",
                user_id=100,
                chat_id=100,
                status_message=MagicMock(),
                filename="Serie - S01E01.mp4",
                options=CompressionOptions(),
            )
            self.assertEqual(
                await qm._resolve_delivery_target(job_normal),
                (-1009876543210, "Mi Canal Anime", True),
            )

            sample_opts = CompressionOptions(sample_duration=15.0)
            job_sample = queue_manager.CompressionJob(
                job_id="j2",
                user_id=100,
                chat_id=100,
                status_message=MagicMock(),
                filename="Serie - S01E01.mp4",
                options=sample_opts,
            )
            self.assertEqual(
                await qm._resolve_delivery_target(job_sample),
                (100, "", False),
            )

    async def test_deliver_via_telegram_posts_to_channel_and_notifies_dm(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            qm, client = self._make_qm(tmp, (-1001234567890, "Canal Resultados"))
            out_file = Path(tmp) / "Alquimia Suprema - S02E01.mp4"
            out_file.write_bytes(b"mp4bytes")

            status_msg = MagicMock()
            status_msg.delete = AsyncMock(return_value=None)
            status_msg.edit_text = AsyncMock(return_value=None)

            job = queue_manager.CompressionJob(
                job_id="j3",
                user_id=100,
                chat_id=100,
                status_message=status_msg,
                filename=out_file.name,
                options=CompressionOptions(),
            )
            updater = ui_helpers.ProgressUpdater(status_msg, interval_sec=0.0)
            media = MediaInfo(
                path=out_file,
                file_size=8,
                duration=120.0,
                width=1920,
                height=1080,
                video_codec="h264",
                fps=24.0,
                bitrate_kbps=1500,
            )

            sent_stub = MagicMock()
            sent_stub.id = 42
            sent_stub.link = ""

            with (
                patch.object(qm, "_prepare_thumbnail", AsyncMock(return_value=None)),
                patch.object(
                    queue_manager,
                    "fast_send_video_or_doc",
                    AsyncMock(return_value=sent_stub),
                ) as mock_send,
            ):
                await qm._deliver_via_telegram(
                    job=job,
                    job_dir=Path(tmp),
                    output_path=out_file,
                    input_size=16,
                    output_size=8,
                    out_media=media,
                    reduction_pct=50.0,
                    elapsed_total=3.0,
                    updater=updater,
                    cancel_kb=None,
                )

            self.assertEqual(mock_send.call_args.kwargs["chat_id"], -1001234567890)
            status_msg.delete.assert_awaited_once()
            client.send_message.assert_awaited_once()
            dm_text = client.send_message.call_args.args[1]
            self.assertIn("Canal Resultados", dm_text)
            self.assertIn("https://t.me/c/1234567890/42", dm_text)

    async def test_deliver_via_telegram_falls_back_to_dm_on_channel_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            qm, client = self._make_qm(tmp, (-1001234567890, "Canal Sin Permiso"))
            out_file = Path(tmp) / "Alquimia Suprema - S02E02.mp4"
            out_file.write_bytes(b"mp4bytes")

            status_msg = MagicMock()
            status_msg.delete = AsyncMock(return_value=None)
            status_msg.edit_text = AsyncMock(return_value=None)

            job = queue_manager.CompressionJob(
                job_id="j4",
                user_id=100,
                chat_id=555,
                status_message=status_msg,
                filename=out_file.name,
                options=CompressionOptions(),
            )
            updater = ui_helpers.ProgressUpdater(status_msg, interval_sec=0.0)
            media = MediaInfo(
                path=out_file,
                file_size=8,
                duration=120.0,
                width=1280,
                height=720,
                video_codec="h264",
                fps=24.0,
                bitrate_kbps=1000,
            )

            sent_dm = MagicMock()
            sent_dm.id = 99
            sent_dm.link = ""

            with (
                patch.object(qm, "_prepare_thumbnail", AsyncMock(return_value=None)),
                patch.object(
                    queue_manager,
                    "fast_send_video_or_doc",
                    AsyncMock(side_effect=[RuntimeError("CHAT_WRITE_FORBIDDEN"), sent_dm]),
                ) as mock_send,
            ):
                await qm._deliver_via_telegram(
                    job=job,
                    job_dir=Path(tmp),
                    output_path=out_file,
                    input_size=16,
                    output_size=8,
                    out_media=media,
                    reduction_pct=50.0,
                    elapsed_total=3.0,
                    updater=updater,
                    cancel_kb=None,
                )

            self.assertEqual(mock_send.call_count, 2)
            self.assertEqual(mock_send.call_args_list[0].kwargs["chat_id"], -1001234567890)
            self.assertEqual(mock_send.call_args_list[1].kwargs["chat_id"], 555)
            dm_text = client.send_message.call_args.args[1]
            self.assertIn("No pude publicar en tu canal configurado", dm_text)

    def test_start_and_output_channel_keyboards(self) -> None:
        start_kb = ui_helpers.build_start_keyboard(is_owner=False, auto_mode=False, leech_mode=False)
        callbacks = [btn.callback_data for row in start_kb.inline_keyboard for btn in row]
        self.assertIn("home:outchan", callbacks)

        kb_set = ui_helpers.build_output_channel_keyboard(has_channel=True)
        cbs_set = [btn.callback_data for row in kb_set.inline_keyboard for btn in row]
        self.assertIn("outchan:set", cbs_set)
        self.assertIn("outchan:clear", cbs_set)


class TestBatchAndDownloadOptimizations(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        uploader._IMPERSONATE_HOSTS.clear()

    def tearDown(self) -> None:
        uploader._IMPERSONATE_HOSTS.clear()

    async def test_impersonate_domain_remembered_between_probe_and_download(self) -> None:
        probe_calls: list[bool] = []
        dl_calls: list[bool] = []

        async def _fake_probe(base_cmd, url: str, impersonate_chrome: bool = False):
            probe_calls.append(impersonate_chrome)
            if not impersonate_chrome:
                return 1, b"", b"HTTP Error 403: Forbidden"
            return 0, b'{"title": "Alquimia Suprema - 2 Episodio x1", "formats": [{"format_id": "mp4", "vcodec": "h264", "acodec": "aac", "height": 1080, "url": "https://cdn.example/v.mp4"}]}', b""

        with tempfile.TemporaryDirectory() as tmp:
            dest_dir = Path(tmp)
            out_file = dest_dir / "ep1.mp4"

            async def _fake_dl(**kwargs):
                dl_calls.append(bool(kwargs.get("impersonate_chrome")))
                out_file.write_bytes(b"video-data")
                return 0, [], False

            cancel_ev = asyncio.Event()
            with (
                patch.object(uploader, "ensure_ytdlp", return_value=["yt-dlp"]),
                patch.object(uploader, "has_curl_cffi", return_value=True),
                patch.object(uploader, "_validate_external_url", side_effect=_identity_validator),
                patch.object(uploader, "_run_ytdlp_probe", side_effect=_fake_probe),
                patch.object(uploader, "_exec_ytdlp_download", side_effect=_fake_dl),
                patch.object(uploader, "_file_has_video_stream", AsyncMock(return_value=True)),
            ):
                await uploader.probe_url_info("https://old.donghualife.com/episode/alquimia-suprema-2-episodio-x1")
                self.assertTrue(
                    uploader._should_impersonate_host("https://old.donghualife.com/episode/alquimia-suprema-2-episodio-x5")
                )
                result_path = await uploader._download_with_ytdlp(
                    url="https://old.donghualife.com/episode/alquimia-suprema-2-episodio-x5",
                    dest_dir=dest_dir,
                    max_allowed_bytes=500 * 1024 * 1024,
                    cancel_event=cancel_ev,
                )

            self.assertEqual(probe_calls, [False, True])
            self.assertEqual(dl_calls, [True])
            self.assertEqual(result_path, out_file.resolve())

    async def test_download_with_ytdlp_recovers_from_hls_503_with_non_hls_format(self) -> None:
        recorded_fmt_exprs: list[str] = []

        with tempfile.TemporaryDirectory() as tmp:
            dest_dir = Path(tmp)
            out_file = dest_dir / "ep5.mp4"

            async def _fake_exec(**kwargs):
                recorded_fmt_exprs.append(kwargs["fmt_expr"])
                if len(recorded_fmt_exprs) == 1:
                    return (
                        1,
                        [
                            "[RumbleEmbed] v76pzja: Downloading m3u8 information",
                            "[hlsnative] Downloading m3u8 manifest",
                            "ERROR: unable to download video data: HTTP Error 503: Service Unavailable",
                        ],
                        False,
                    )
                out_file.write_bytes(b"mp4-direct-stream")
                return 0, [], False

            cancel_ev = asyncio.Event()
            with (
                patch.object(uploader, "ensure_ytdlp", return_value=["yt-dlp"]),
                patch.object(uploader, "has_curl_cffi", return_value=True),
                patch.object(uploader, "_exec_ytdlp_download", side_effect=_fake_exec),
                patch.object(uploader, "_file_has_video_stream", AsyncMock(return_value=True)),
                patch.object(uploader.asyncio, "sleep", AsyncMock(return_value=None)),
            ):
                result_path = await uploader._download_with_ytdlp(
                    url="https://old.donghualife.com/episode/alquimia-suprema-2-episodio-x5",
                    dest_dir=dest_dir,
                    max_allowed_bytes=500 * 1024 * 1024,
                    cancel_event=cancel_ev,
                )

            self.assertEqual(len(recorded_fmt_exprs), 2)
            self.assertNotIn("[protocol!^=m3u8]", recorded_fmt_exprs[0])
            self.assertIn("[protocol!^=m3u8]", recorded_fmt_exprs[1])
            self.assertEqual(result_path, out_file.resolve())

            # Subcaso: si tampoco existe formato sin m3u8, reintenta el manifiesto original tras pausa
            recorded_fmt_exprs.clear()
            out_file2 = dest_dir / "ep5_hls.mp4"

            async def _fake_exec_hls_only(**kwargs):
                recorded_fmt_exprs.append(kwargs["fmt_expr"])
                if len(recorded_fmt_exprs) == 1:
                    return 1, ["ERROR: unable to download video data: HTTP Error 503: Service Unavailable"], False
                if len(recorded_fmt_exprs) == 2:
                    return 1, ["ERROR: Requested format is not available"], False
                out_file2.write_bytes(b"hls-retry-ok")
                return 0, [], False

            with (
                patch.object(uploader, "ensure_ytdlp", return_value=["yt-dlp"]),
                patch.object(uploader, "has_curl_cffi", return_value=True),
                patch.object(uploader, "_exec_ytdlp_download", side_effect=_fake_exec_hls_only),
                patch.object(uploader, "_file_has_video_stream", AsyncMock(return_value=True)),
                patch.object(uploader.asyncio, "sleep", AsyncMock(return_value=None)),
            ):
                result_path2 = await uploader._download_with_ytdlp(
                    url="https://old.donghualife.com/episode/alquimia-suprema-2-episodio-x6",
                    dest_dir=dest_dir,
                    max_allowed_bytes=500 * 1024 * 1024,
                    cancel_event=cancel_ev,
                )

            self.assertEqual(len(recorded_fmt_exprs), 3)
            self.assertIn("[protocol!^=m3u8]", recorded_fmt_exprs[1])
            self.assertNotIn("[protocol!^=m3u8]", recorded_fmt_exprs[2])
            self.assertEqual(result_path2, out_file2.resolve())

    async def test_perform_download_skips_probe_and_falls_back_to_playwright_only_on_failure(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = BotConfig(
                api_id=1,
                api_hash="hash",
                bot_token="token",
                owner_id=100,
                work_dir=Path(tmp) / "work",
                data_dir=Path(tmp) / "data",
                bin_dir=Path(tmp) / "bin",
                links_dir=Path(tmp) / "links",
                workspace_dir=Path(tmp) / "ws",
                db_path=Path(tmp) / "data" / "bot.db",
            )
            cfg.work_dir.mkdir(parents=True, exist_ok=True)
            cfg.data_dir.mkdir(parents=True, exist_ok=True)
            qm = queue_manager.QueueManager(
                client=MagicMock(),
                db=MagicMock(),
                config=cfg,
                direct_store=MagicMock(),
                user_session=MagicMock(),
            )
            status_msg = MagicMock()
            status_msg.edit_text = AsyncMock(return_value=None)
            updater = ui_helpers.ProgressUpdater(status_msg, interval_sec=0.0)
            job_dir = Path(tmp) / "job"
            job_dir.mkdir(parents=True, exist_ok=True)
            ep_url = "https://old.donghualife.com/episode/alquimia-suprema-2-episodio-x6"

            # Caso 1: descarga directa exitosa -> no invoca probe_url_info ni sniff_web_media
            job1 = queue_manager.CompressionJob(
                job_id="opt1",
                user_id=100,
                chat_id=100,
                status_message=status_msg,
                filename="Alquimia Suprema - S02E06.mp4",
                options=CompressionOptions(),
                source_url=ep_url,
                needs_web_sniff=True,
                action_kind="download_only",
            )
            direct_file = job_dir / "ep6.mp4"
            direct_file.write_bytes(b"ok")

            with (
                patch.object(uploader, "probe_url_info", AsyncMock()) as mock_probe,
                patch.object(queue_manager, "download_from_url", AsyncMock(return_value=direct_file)) as mock_dl,
                patch.object(queue_manager, "sniff_web_media", AsyncMock()) as mock_sniff,
                patch.object(queue_manager, "is_playwright_available", return_value=True),
            ):
                res1 = await qm._perform_download(job1, job_dir, updater, None)

            self.assertEqual(res1, direct_file)
            mock_probe.assert_not_awaited()
            mock_sniff.assert_not_awaited()
            mock_dl.assert_awaited_once()

            # Caso 2: falla descarga directa -> cae a Chromium (sniff_web_media) y reintenta con stream
            job2 = queue_manager.CompressionJob(
                job_id="opt2",
                user_id=100,
                chat_id=100,
                status_message=status_msg,
                filename="Alquimia Suprema - S02E07.mp4",
                options=CompressionOptions(),
                source_url="https://old.donghualife.com/episode/alquimia-suprema-2-episodio-x7",
                needs_web_sniff=True,
                action_kind="download_only",
            )
            sniffed_file = job_dir / "master.mp4"
            sniffed_file.write_bytes(b"ok2")
            sniff_res = web_sniffer.WebSniffResult(
                page_url=job2.source_url,
                title="Ep 7",
                streams=[
                    web_sniffer.CapturedStream(
                        stream_url="https://cdn.example/ep7.m3u8",
                        kind="hls",
                        headers={"Referer": job2.source_url},
                        cookies={"cf": "1"},
                    )
                ],
                chapters=[],
            )
            with (
                patch.object(uploader, "probe_url_info", AsyncMock()) as mock_probe2,
                patch.object(
                    queue_manager,
                    "download_from_url",
                    AsyncMock(side_effect=[RuntimeError("no extractor"), sniffed_file]),
                ) as mock_dl2,
                patch.object(queue_manager, "sniff_web_media", AsyncMock(return_value=sniff_res)) as mock_sniff2,
                patch.object(queue_manager, "is_playwright_available", return_value=True),
            ):
                res2 = await qm._perform_download(job2, job_dir, updater, None)
            mock_probe2.assert_not_awaited()
            mock_sniff2.assert_awaited_once()
            self.assertEqual(mock_dl2.call_count, 2)
            self.assertEqual(mock_dl2.call_args_list[1].kwargs["url"], "https://cdn.example/ep7.m3u8")
            self.assertEqual(res2.name, "Alquimia Suprema - S02E07.mp4")
    async def test_batch_webcap_all_does_not_skip_previously_processed_chapters(self) -> None:
        callbacks: list[tuple[object, object]] = []

        class _FakeApp:
            def on_message(self, flt):
                return lambda fn: fn

            def on_callback_query(self, flt):
                def _dec(fn):
                    callbacks.append((flt, fn))
                    return fn

                return _dec

        with tempfile.TemporaryDirectory() as tmp:
            cfg = BotConfig(
                api_id=1,
                api_hash="hash",
                bot_token="token",
                owner_id=100,
                work_dir=Path(tmp) / "work",
                data_dir=Path(tmp) / "data",
                bin_dir=Path(tmp) / "bin",
                links_dir=Path(tmp) / "links",
                workspace_dir=Path(tmp) / "ws",
                db_path=Path(tmp) / "data" / "bot.db",
            )
            db = MagicMock()
            db.is_item_processed = AsyncMock(
                side_effect=lambda k: {"title": "ya procesado"} if "x1" in k or "x2" in k else None
            )

            enqueued_jobs = []
            qm = MagicMock()
            qm.has_active_dedup_key = MagicMock(side_effect=lambda k: "x3" in k)

            async def _fake_enqueue(job):
                enqueued_jobs.append(job)
                return len(enqueued_jobs)

            qm.enqueue = AsyncMock(side_effect=_fake_enqueue)

            fake_app = _FakeApp()
            user_handlers.register_user_handlers(
                app=fake_app,  # type: ignore[arg-type]
                config=cfg,
                db=db,
                queue_mgr=qm,
                live_monitor=MagicMock(),
                user_session=MagicMock(),
            )
            cb_web_capture = next(fn for _, fn in callbacks if fn.__name__ == "cb_web_capture")
            web_drafts = inspect.getclosurevars(cb_web_capture).nonlocals["web_drafts"]

            reply_msg = MagicMock()
            reply_msg.edit_text = AsyncMock(return_value=None)
            reply_msg.reply_text = AsyncMock(return_value=MagicMock())

            ch1 = web_sniffer.DetectedChapter(number=1, season=2, title="Ep 1", url="https://old.donghualife.com/episode/alquimia-suprema-2-episodio-x1")
            ch2 = web_sniffer.DetectedChapter(number=2, season=2, title="Ep 2", url="https://old.donghualife.com/episode/alquimia-suprema-2-episodio-x2")
            ch3 = web_sniffer.DetectedChapter(number=3, season=2, title="Ep 3", url="https://old.donghualife.com/episode/alquimia-suprema-2-episodio-x3")

            web_drafts["tokbatch"] = user_handlers.WebCaptureDraft(
                token="tokbatch",
                user_id=100,
                user_label="User",
                chat_id=100,
                page_url="https://old.donghualife.com/season/alquimia-suprema-2",
                title="Alquimia Suprema - 2",
                filename="Alquimia Suprema.mp4",
                url_info=None,
                sniff_result=web_sniffer.WebSniffResult(
                    page_url="https://old.donghualife.com/season/alquimia-suprema-2",
                    title="Alquimia Suprema - 2",
                    streams=[],
                    chapters=[ch2, ch3, ch1],
                ),
                selected_height=720,
                mode_compress=False,
                options=CompressionOptions(),
                message=reply_msg,
                series_name="Alquimia Suprema",
                series_season=2,
            )

            query = MagicMock()
            query.data = "webcap:tokbatch:all"
            query.from_user = MagicMock()
            query.from_user.id = 100
            query.answer = AsyncMock(return_value=None)

            await cb_web_capture(fake_app, query)

            # x1 y x2 estaban en processed_history pero NO se omiten; solo x3 (ya activo en cola) se omite
            self.assertEqual(len(enqueued_jobs), 2)
            self.assertEqual([j.filename for j in enqueued_jobs], ["Alquimia Suprema - S02E01.mp4", "Alquimia Suprema - S02E02.mp4"])
            db.is_item_processed.assert_not_awaited()
            edited_txt = reply_msg.edit_text.call_args.args[0]
            self.assertIn("Encolados:** `2` capítulos", edited_txt)
            self.assertIn("Omitidos (ya activos en cola):** `1`", edited_txt)

    def test_parse_and_direct_select_natural_cap_list(self) -> None:
        chapters = [
            web_sniffer.DetectedChapter(
                number=n,
                season=1,
                title=f"Episodio {n}",
                url=f"https://old.donghualife.com/episode/serie-ep-{n}",
            )
            for n in range(1, 71)
        ]

        for expr in (
            "cap 1,5,26,67",
            "cap1, 5, 26, 67",
            "caps: 1, 5, 26 y 67",
            "x1, x5, x26, x67",
            "capítulos 1, 5, 26, 67",
        ):
            chosen = web_sniffer.parse_episode_range(expr, chapters)
            self.assertEqual([c.number for c in chosen], [1, 5, 26, 67], msg=f"Falló expr={expr!r}")
            self.assertTrue(web_sniffer.looks_like_episode_selection_text(expr), msg=f"No detectó={expr!r}")

        mixed = web_sniffer.parse_episode_range("cap 1, 5 - 7, 26, 67", chapters)
        self.assertEqual([c.number for c in mixed], [1, 5, 6, 7, 26, 67])
        self.assertFalse(web_sniffer.looks_like_episode_selection_text("hola que tal"))
        self.assertFalse(web_sniffer.looks_like_episode_selection_text("https://old.donghualife.com/episode/x1"))


    def test_sanitize_summary_for_owner_vs_other_user(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = BotConfig(
                api_id=1,
                api_hash="hash",
                bot_token="token",
                owner_id=100,
                work_dir=Path(tmp) / "work",
                data_dir=Path(tmp) / "data",
                bin_dir=Path(tmp) / "bin",
                links_dir=Path(tmp) / "links",
                workspace_dir=Path(tmp) / "ws",
                db_path=Path(tmp) / "data" / "bot.db",
            )
            qm = queue_manager.QueueManager(
                client=MagicMock(),
                db=MagicMock(),
                config=cfg,
                direct_store=MagicMock(),
                user_session=MagicMock(),
            )
            summary = (
                "✅ **Compresión Completada**\n"
                "────────────────────\n"
                "├ **Archivo:** `Alquimia Suprema - S02E19.mp4`\n"
                "├ **Peso:** `300 MiB` → `200 MiB` (`-33.3%`)\n"
                "├ **Video:** `1920×1080` · `H264` · `07:12`\n"
                "├ **Motor Pro:** `Libx264`\n"
                "├ **Consumo pico:** RAM `329 MiB` · CPU `100%` · Disco `291 MiB`\n"
                "└ **Tiempo total:** `00:46`"
            )
            owner_res = qm._sanitize_summary_for_user(summary, 100)
            self.assertIn("Consumo pico", owner_res)
            self.assertIn("Motor Pro", owner_res)

            other_res = qm._sanitize_summary_for_user(summary, 200)
            self.assertNotIn("Consumo pico", other_res)
            self.assertNotIn("Motor Pro", other_res)
            self.assertIn("Archivo", other_res)
            self.assertIn("Tiempo total", other_res)
            self.assertTrue(other_res.strip().endswith("└ **Tiempo total:** `00:46`"))


if __name__ == "__main__":
    unittest.main()
