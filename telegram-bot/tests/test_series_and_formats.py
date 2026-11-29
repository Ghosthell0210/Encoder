"""Pruebas para extracción automática de serie/temporada/capítulo, capítulos por serie y plantilla sin [id]."""

from __future__ import annotations

import asyncio
import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

BOT_ROOT = Path(__file__).resolve().parent.parent
if str(BOT_ROOT) not in sys.path:
    sys.path.insert(0, str(BOT_ROOT))


def _install_stubs() -> None:
    if importlib.util.find_spec("dotenv") is None and "dotenv" not in sys.modules:
        dotenv_mod = types.ModuleType("dotenv")
        dotenv_mod.load_dotenv = lambda *args, **kwargs: False  # type: ignore[attr-defined]
        sys.modules["dotenv"] = dotenv_mod

    if importlib.util.find_spec("aiosqlite") is None and "aiosqlite" not in sys.modules:
        aiosqlite_mod = types.ModuleType("aiosqlite")
        aiosqlite_mod.Connection = object  # type: ignore[attr-defined]
        aiosqlite_mod.Row = object  # type: ignore[attr-defined]
        sys.modules["aiosqlite"] = aiosqlite_mod

    if importlib.util.find_spec("aiohttp") is None and "aiohttp" not in sys.modules:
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

    if importlib.util.find_spec("hydrogram") is None and "hydrogram" not in sys.modules:
        hydro_mod = types.ModuleType("hydrogram")
        hydro_mod.Client = object  # type: ignore[attr-defined]

        types_mod = types.ModuleType("hydrogram.types")

        class _InlineKeyboardButton:
            def __init__(self, text: str, callback_data: str = "", url: str | None = None) -> None:
                self.text = text
                self.callback_data = callback_data
                self.url = url

        class _InlineKeyboardMarkup:
            def __init__(self, inline_keyboard) -> None:
                self.inline_keyboard = inline_keyboard

        types_mod.InlineKeyboardButton = _InlineKeyboardButton  # type: ignore[attr-defined]
        types_mod.InlineKeyboardMarkup = _InlineKeyboardMarkup  # type: ignore[attr-defined]
        types_mod.Message = object  # type: ignore[attr-defined]

        errors_mod = types.ModuleType("hydrogram.errors")
        errors_mod.MessageNotModified = Exception  # type: ignore[attr-defined]
        errors_mod.FloodWait = Exception  # type: ignore[attr-defined]

        sys.modules["hydrogram"] = hydro_mod
        sys.modules["hydrogram.types"] = types_mod
        sys.modules["hydrogram.errors"] = errors_mod


_install_stubs()

from core import ui_helpers, uploader, web_sniffer  # noqa: E402


class TestSeriesExtractionAndChapters(unittest.TestCase):
    def test_donghualife_episode_slug_and_title_extraction(self) -> None:
        meta = web_sniffer.extract_series_episode_meta(
            "https://old.donghualife.com/episode/alquimia-suprema-2-episodio-x1",
            html_title="as2c_1 [v75s1xa]",
        )
        # Cuando el título HTML del embed no contiene información de episodio pero el slug sí,
        # el slug extrae serie, temporada 2 y episodio 1 sin confundirse con as2c_1.
        meta_slug = web_sniffer.extract_series_episode_meta(
            "https://old.donghualife.com/episode/alquimia-suprema-2-episodio-x1",
            html_title="Alquimia Suprema 2 Episodio x1 - DonghuaLife",
        )
        self.assertIsNotNone(meta_slug)
        assert meta_slug is not None
        self.assertEqual(meta_slug.series_name, "Alquimia Suprema")
        self.assertEqual(meta_slug.season, 2)
        self.assertEqual(meta_slug.episode, 1)
        self.assertEqual(meta_slug.formatted_stem, "Alquimia Suprema - S02E01")

        # Incluso sin título HTML, el slug basta para producir el nombre exacto.
        meta_url_only = web_sniffer.extract_series_episode_meta(
            "https://old.donghualife.com/episode/alquimia-suprema-2-episodio-x1",
        )
        self.assertIsNotNone(meta_url_only)
        assert meta_url_only is not None
        self.assertEqual(meta_url_only.formatted_stem, "Alquimia Suprema - S02E01")

        # Cuando el título HTML del embed es críptico (as2c_1 [v75s1xa]), el slug manda
        self.assertIsNotNone(meta)
        assert meta is not None
        self.assertEqual(meta.formatted_stem, "Alquimia Suprema - S02E01")

    def test_strip_bracketed_id_removes_v75s1xa(self) -> None:
        self.assertEqual(
            web_sniffer.strip_bracketed_id("as2c_1 [v75s1xa].mp4"),
            "as2c_1.mp4",
        )
        self.assertEqual(
            web_sniffer.strip_bracketed_id("Alquimia Suprema - S02E01 [v75s1xa]"),
            "Alquimia Suprema - S02E01",
        )

    def test_series_index_detects_chapters_and_ignores_sidebar_noise(self) -> None:
        series_url = "https://old.donghualife.com/anime/alquimia-suprema-2"
        candidates = [
            ("/episode/alquimia-suprema-2-episodio-x1", "Episodio x1"),
            ("/episode/alquimia-suprema-2-episodio-x2", "Episodio x2"),
            ("/episode/alquimia-suprema-2-episodio-x10", "Episodio x10"),
            ("/episode/otra-serie-random-episodio-x99", "Otra Serie Episodio x99"),
            ("/anime/alquimia-suprema-2", "Alquimia Suprema 2"),
        ]
        chaps = web_sniffer.detect_chapters_from_candidates(
            series_url,
            "Alquimia Suprema 2",
            candidates,
        )
        self.assertEqual([c.number for c in chaps], [1, 2, 10])
        self.assertFalse(any("otra-serie" in c.url for c in chaps))

    def test_web_capture_keyboard_for_series_without_root_video(self) -> None:
        kb = ui_helpers.build_web_capture_keyboard(
            tok="tok123",
            url_info=None,
            selected_height=None,
            mode_compress=False,
            chapters_count=12,
            has_current_video=False,
        )
        texts = [btn.text for row in kb.inline_keyboard for btn in row]
        self.assertIn("📚 Descargar todos (12 caps)", texts)
        self.assertIn("🔢 Elegir capítulos (ej. 1,5,26)", texts)
        self.assertNotIn("🎬 Solo este capítulo", texts)


class TestYtdlpTemplateNoBracketId(unittest.IsolatedAsyncioTestCase):
    async def test_exec_ytdlp_download_omits_bracket_id_template(self) -> None:
        captured_cmd: list[str] = []

        class _FakeStdout:
            async def readline(self) -> bytes:
                return b""

        class _FakeProc:
            returncode = 0
            stdout = _FakeStdout()

            async def wait(self) -> int:
                return 0

            def terminate(self) -> None:
                pass

            def kill(self) -> None:
                pass

        async def _fake_exec(*cmd, **kwargs):
            captured_cmd.extend(cmd)
            return _FakeProc()

        with patch.object(asyncio, "create_subprocess_exec", side_effect=_fake_exec):
            rc, _, _ = await uploader._exec_ytdlp_download(
                base_cmd=["yt-dlp"],
                url="https://example.com/v",
                dest_root=Path("/tmp"),
                max_allowed_bytes=10_000_000,
                fmt_expr="bv*+ba/b",
                cancel_event=asyncio.Event(),
                on_progress=None,
            )
        self.assertEqual(rc, 0)
        o_idx = captured_cmd.index("-o")
        self.assertNotIn("[%(id)", captured_cmd[o_idx + 1])


if __name__ == "__main__":
    unittest.main()
