"""Monitor en segundo plano de canales en vivo (/canales) con anti-duplicados."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import secrets
from pathlib import Path

from hydrogram import Client

from config import BotConfig
from core.database import Database, WatchedChannelRecord, make_canonical_item_key
from core.ffmpeg_engine import CompressionOptions
from core.queue_manager import ActionKind, CompressionJob, QueueManager
from core.ui_helpers import DIVIDER, build_live_recording_keyboard
from core.uploader import probe_channel_live_status

logger = logging.getLogger(__name__)


class LiveChannelMonitor:
    """Sondea canales seguidos periódicamente e inicia grabación DVR sin intervención."""

    def __init__(
        self,
        client: Client,
        config: BotConfig,
        db: Database,
        queue_mgr: QueueManager,
    ) -> None:
        self.client = client
        self.config = config
        self.db = db
        self.queue_mgr = queue_mgr
        self._task: asyncio.Task[None] | None = None
        self._running = False
        self._check_lock = asyncio.Lock()

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._poll_loop())
        logger.debug(
            "Monitor de canales en vivo iniciado (intervalo=%ss).",
            self.config.live_monitor_interval_sec,
        )

    async def stop(self) -> None:
        self._running = False
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def heal_task(self) -> str | None:
        if not self._running:
            return None
        if self._task is not None and not self._task.done():
            return None
        reason = "tarea detenida inesperadamente"
        if self._task is not None and not self._task.cancelled():
            exc = self._task.exception()
            if exc is not None:
                reason = f"{type(exc).__name__}: {exc}"
        self._task = asyncio.create_task(self._poll_loop())
        logger.warning("Auto-reparación: reiniciado LiveChannelMonitor (%s).", reason)
        return f"Monitor /canales reiniciado ({reason[:120]})"

    async def _poll_loop(self) -> None:
        try:
            await asyncio.sleep(20)
            while self._running:
                try:
                    await self.check_all_channels()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.warning("Error durante sondeo de canales en vivo", exc_info=True)
                await asyncio.sleep(self.config.live_monitor_interval_sec)
        except asyncio.CancelledError:
            return

    async def check_all_channels(self) -> int:
        async with self._check_lock:
            channels = await self.db.list_watched_channels(only_enabled=True)
            started = 0
            for ch in channels:
                if not self._running:
                    break
                try:
                    ok, _ = await self._check_single_channel(ch)
                    if ok:
                        started += 1
                except Exception as exc:
                    logger.warning("Fallo comprobando canal %s (%s): %s", ch.id, ch.channel_url, exc)
                await asyncio.sleep(1.5)
            return started

    async def check_channel_now(self, channel_id: int) -> tuple[bool, str]:
        ch = await self.db.get_watched_channel(channel_id)
        if ch is None:
            return False, "Ese canal seguido no existe."
        async with self._check_lock:
            return await self._check_single_channel(ch)

    async def _load_user_opts(self, user_id: int) -> CompressionOptions:
        user_rec = await self.db.get_user(user_id)
        saved_dict = await self.db.get_default_options(user_id)
        return CompressionOptions.from_saved_dict(
            saved_dict,
            watermark_text=user_rec.watermark_text if user_rec else "",
            watermark_pos=user_rec.watermark_pos if user_rec else "br",
            send_as_document=user_rec.send_as_document if user_rec else False,
        )

    @staticmethod
    def _safe_filename(title: str, ch_name: str) -> str:
        raw = title or ch_name or "directo"
        clean = "".join(c if c.isalnum() or c in " -_.()[]" else "_" for c in raw).strip(" .")
        stem = (clean or "directo")[:84]
        if Path(stem).suffix.lower() not in {".mp4", ".mkv", ".ts"}:
            return f"{stem}.mp4"
        return stem

    async def _check_single_channel(self, ch: WatchedChannelRecord) -> tuple[bool, str]:
        info = await probe_channel_live_status(ch.channel_url)
        detected_name = str(info.get("channel_name") or "").strip()

        if not info.get("is_live"):
            await self.db.update_channel_check_state(
                ch.id,
                channel_name=detected_name or None,
            )
            return False, "El canal no está emitiendo en directo en este momento."

        live_id = str(info.get("live_id") or "").strip()
        live_url = str(info.get("live_url") or ch.channel_url).strip()
        title = str(info.get("title") or "Directo en vivo").strip()
        extractor_key = str(info.get("extractor_key") or "").strip()
        ch_name = detected_name or ch.channel_name or "Canal"

        dedup_key = make_canonical_item_key(live_url, media_id=live_id, extractor=extractor_key)

        already_same_id = bool(live_id and ch.last_live_id and ch.last_live_id == live_id)
        already_history = await self.db.is_item_processed(dedup_key)
        already_active = self.queue_mgr.has_active_dedup_key(dedup_key)

        await self.db.update_channel_check_state(
            ch.id,
            last_live_id=live_id or None,
            channel_name=ch_name,
        )

        if already_same_id or already_history is not None or already_active:
            return (
                False,
                f"Directo de `{ch_name[:32]}` ya fue grabado o está en cola (`{live_id or 'activo'}`).",
            )

        opts = await self._load_user_opts(ch.user_id)
        action_kind: ActionKind = (
            "record_live_compress" if ch.post_action == "compress" else "record_live_raw"
        )
        post_label = "🎬 Comprimir al acabar" if ch.post_action == "compress" else "📤 Subir tal cual"
        res_label = f"{ch.max_height}p" if ch.max_height else "Mejor calidad"
        job_id = secrets.token_hex(4)

        status_msg = await self.client.send_message(
            ch.chat_id,
            f"🔴 **Directo Detectado Automáticamente**\n"
            f"`{DIVIDER}`\n"
            f"├ **Canal:** `{ch_name[:48]}`\n"
            f"├ **Título:** `{title[:60]}`\n"
            f"├ **Calidad:** `{res_label}` · **Al terminar:** `{post_label}`\n"
            f"└ **Trabajo:** `{job_id}` · Iniciando captura DVR...",
            reply_markup=build_live_recording_keyboard(job_id),
            disable_web_page_preview=True,
        )

        job = CompressionJob(
            job_id=job_id,
            user_id=ch.user_id,
            user_label=ch_name[:28],
            chat_id=ch.chat_id,
            status_message=status_msg,
            filename=self._safe_filename(title, ch_name),
            options=opts,
            source_url=live_url,
            download_max_height=ch.max_height,
            expected_size=1500 * 1024 * 1024,
            action_kind=action_kind,
            expect_video=True,
            try_dvr=True,
            dedup_key=dedup_key,
        )
        pos = await self.queue_mgr.enqueue(job)
        logger.info(
            "Directo detectado en %s (%s) -> job %s (#%d, dedup=%s)",
            ch_name,
            live_url[:60],
            job_id,
            pos,
            dedup_key,
        )
        return True, f"🔴 Directo detectado en `{ch_name[:32]}` · Grabación `{job_id}` (#{pos})."
