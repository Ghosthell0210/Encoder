"""Gestor de cola FIFO asíncrona, guardia de disco, herramientas FFmpeg,
caché de sesión, telemetría /live y Auto-Log automático de incidencias.

Si el archivo resultante pesa ≤ 1990 MiB → sube nativamente a Telegram con Hydrogram.
Si pesa 2–4 GB y hay cuenta Premium vinculada → sube vía cuenta Premium.
Si pesa > 1990 MiB sin Premium → sube por streaming al proveedor de enlaces y ofrece
re-compresión en 1 toque a 1900 MB (2-Pass).
"""

from __future__ import annotations

import aiohttp
import asyncio
import contextlib
import gc
import hashlib
import logging
import math
import secrets
import shutil
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from hydrogram import Client
from hydrogram.types import InlineKeyboardButton, InlineKeyboardMarkup, InputMediaPhoto, Message

from config import (
    TELEGRAM_MAX_UPLOAD_BYTES,
    TELEGRAM_PREMIUM_MAX_UPLOAD_BYTES,
    BotConfig,
)
from core.archive_tools import (
    ArchivePasswordRequiredError,
    ArchiveWrongPasswordError,
    extract_archive,
    is_video_file,
    strip_archive_suffix,
    unique_dest_dir,
)
from core.database import Database
from core.fast_transfer import fast_download_media, fast_send_video_or_doc
from core.ffmpeg_engine import (
    CompressionOptions,
    EncodeProgress,
    JobCancelledError,
    compress_video,
    extract_thumbnail,
)
from core.host_extractors import CHROME_UA, ResolvedHostDownload
from core.job_log_capture import JobIssueCollector, start_job_capture, stop_job_capture
from core.logger_setup import read_last_log_lines  # noqa: F401
from core.media_probe import (
    MediaInfo,
    format_mediainfo_report,
    probe_audio_duration,
    probe_media,
)
from core.media_tools import (
    RAW_STREAM_PART_BYTES,
    copy_file_slice,
    extract_audio,
    generate_hd_screenshots,
    generate_screenshot_grid,
    remux_video,
    split_video_for_telegram,
)
from core.resource_monitor import (
    JobResourceMetrics,
    JobResourceMonitor,
    fast_dir_bytes,
)
from core.torrent_downloader import (
    TorrentDownloadResult,
    download_torrent_or_magnet,
    is_magnet_link,
    is_torrent_url,
)
from core.ui_helpers import (
    DIVIDER,
    ProgressUpdater,
    build_job_cancel_keyboard,
    build_large_file_link_keyboard,
    build_live_recording_keyboard,
    build_over2gb_choice_keyboard,
    human_bytes,
    human_duration,
    progress_bar,
    safe_caption,
)
from core.uploader import (
    DirectLinkStore,
    _validate_external_url,
    download_from_url,
    record_livestream,
    upload_large_file,
)
from core.user_session import UserSessionManager
from core.web_sniffer import (
    is_playwright_available,
    sanitize_filename_stem,
    sniff_web_media,
    strip_bracketed_id,
)

logger = logging.getLogger(__name__)

ActionKind = Literal[
    "compress",
    "download_only",
    "record_live_raw",
    "record_live_compress",
    "mediainfo",
    "screenshots_grid",
    "screenshots_hd",
    "remux_mp4",
    "remux_mkv",
    "extract_opus",
    "extract_mp3",
    "split_parts",
    "split_raw_stream",
    "split_raw_stream_gofile",
    "deliver_split",
    "deliver_link",
    "save_to_workspace",
    "extract_to_workspace",
]


@dataclass(slots=True)
class RecompressSource:
    token: str
    user_id: int
    chat_id: int
    source_chat_id: int | None
    source_message_id: int | None
    source_url: str | None
    filename: str
    base_options: CompressionOptions
    user_label: str = ""
    created_at: float = field(default_factory=time.time)


@dataclass(slots=True)
class PendingOver2GBDelivery:
    token: str
    user_id: int
    chat_id: int
    status_message: Message
    pending_dir: Path
    output_path: Path
    input_size: int
    output_size: int
    out_media: MediaInfo
    reduction_pct: float
    elapsed_total: float
    filename: str
    options: CompressionOptions
    source_chat_id: int | None
    source_message_id: int | None
    source_url: str | None
    user_label: str = ""
    encode_notes: list[str] = field(default_factory=list)
    record_stats: bool = True
    created_at: float = field(default_factory=time.time)


@dataclass(slots=True)
class ActiveSessionInfo:
    session_id: str
    user_id: int
    user_label: str
    filename: str
    created_at: float


@dataclass(slots=True)
class CompressionJob:
    job_id: str
    user_id: int
    chat_id: int
    status_message: Message
    filename: str
    options: CompressionOptions
    source_message: Message | None = None
    source_url: str | None = None
    download_max_height: int | None = None
    expected_size: int = 0
    session_id: str | None = None
    keep_cached_source: bool = False
    user_label: str = ""
    action_kind: ActionKind = "compress"
    expect_video: bool = False
    audio_lang: str | None = None
    embed_subs: bool = False
    sub_langs: str | None = None
    source_is_direct: bool = False
    over_2gb_mode: Literal["auto", "link", "split"] = "auto"
    resolved_host: ResolvedHostDownload | None = None
    local_source_path: Path | None = None
    is_torrent: bool = False
    archive_password: str | None = None
    custom_headers: dict[str, str] = field(default_factory=dict)
    custom_cookies: dict[str, str] = field(default_factory=dict)
    dedup_key: str = ""
    try_dvr: bool = True
    needs_web_sniff: bool = False
    precomputed_file: Path | None = None
    precomputed_dir: Path | None = None
    precomputed_input_size: int = 0
    precomputed_media: MediaInfo | None = None
    precomputed_reduction_pct: float = 0.0
    precomputed_elapsed: float = 0.0
    precomputed_notes: list[str] = field(default_factory=list)
    precomputed_record_stats: bool = True
    on_media_probed: Callable[[MediaInfo], Awaitable[None]] | None = None
    created_at: float = field(default_factory=time.time)
    started_at: float | None = None
    phase: str = "En cola"
    progress_pct: float = 0.0
    progress_detail: str = ""
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    stop_event: asyncio.Event = field(default_factory=asyncio.Event)
    active_proc: asyncio.subprocess.Process | None = None

    @property
    def action_badge(self) -> str:
        mapping = {
            "download_only": "Leech Torrent" if self.is_torrent else "Descarga Directa",
            "record_live_raw": "Directo DVR (Tal cual)",
            "record_live_compress": "Directo DVR + Comprimir",
            "mediainfo": "MediaInfo",
            "screenshots_grid": "Cuadrícula 3×3",
            "screenshots_hd": "4 Capturas HD",
            "remux_mp4": "Remux MP4",
            "remux_mkv": "Remux MKV",
            "extract_opus": "Audio Opus",
            "extract_mp3": "Audio MP3",
            "split_parts": "Dividir Partes",
            "split_raw_stream": "Partes .001 (Telegram)",
            "split_raw_stream_gofile": "Partes .001 (GoFile)",
            "deliver_split": "Partes Telegram",
            "deliver_link": "Enlace >2 GB",
            "save_to_workspace": "Guardar en /ls",
            "extract_to_workspace": "Descomprimir en /ls",
        }
        if self.action_kind in mapping:
            return mapping[self.action_kind]
        if self.options.sample_duration:
            return f"Muestra 15s · {self.options.codec_display_label()}"
        return self.options.codec_display_label()


def dir_size_bytes(path: Path) -> int:
    return fast_dir_bytes(path)


class QueueManager:
    def __init__(
        self,
        client: Client,
        config: BotConfig,
        db: Database,
        direct_store: DirectLinkStore,
        user_session: UserSessionManager,
    ) -> None:
        self.client = client
        self.config = config
        self.db = db
        self.direct_store = direct_store
        self.user_session = user_session

        self.bot_started_at: float = time.time()
        self._queue: asyncio.Queue[CompressionJob] = asyncio.Queue()
        self._pending: list[CompressionJob] = []
        self._active: dict[str, CompressionJob] = {}
        self._all_jobs: dict[str, CompressionJob] = {}
        self._recompress_sources: dict[str, RecompressSource] = {}
        self._pending_over2gb: dict[str, PendingOver2GBDelivery] = {}
        self._session_cache: dict[str, Path] = {}
        self._session_cache_ts: dict[str, float] = {}
        self._cache_locks: dict[str, asyncio.Lock] = {}
        self._sessions_provider: Callable[[], list[ActiveSessionInfo]] | None = None

        self._workers: list[asyncio.Task[None]] = []
        self._maint_task: asyncio.Task[None] | None = None
        self._running = False
        self._concurrency_limit = config.max_concurrent_jobs
        self._active_cond = asyncio.Condition()

    def set_sessions_provider(
        self,
        provider: Callable[[], list[ActiveSessionInfo]],
    ) -> None:
        self._sessions_provider = provider

    def get_active_sessions_snapshot(self) -> list[ActiveSessionInfo]:
        if self._sessions_provider is None:
            return []
        try:
            return self._sessions_provider()
        except Exception:
            return []

    def get_active_job_pids(self) -> dict[str, int]:
        pids: dict[str, int] = {}
        for jid, job in self._active.items():
            proc = job.active_proc
            if proc is not None and proc.returncode is None and proc.pid:
                pids[jid] = proc.pid
        return pids

    async def start(self) -> None:
        self._running = True
        self.bot_started_at = time.time()
        saved_conc = int(
            await self.db.get_setting("max_concurrent_jobs", str(self.config.max_concurrent_jobs))
        )
        self._concurrency_limit = max(1, min(2, saved_conc))
        for idx in range(2):
            self._workers.append(asyncio.create_task(self._worker_loop(idx + 1)))
        self._maint_task = asyncio.create_task(self._maintenance_loop())
        logger.debug(
            "Cola iniciada (concurrencia=%s, hilos totales=%s).",
            self._concurrency_limit,
            self.config.max_cpu_threads,
        )

    async def stop(self) -> None:
        self._running = False
        await self.cancel_all()
        if self._maint_task is not None:
            self._maint_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._maint_task
            self._maint_task = None
        for task in self._workers:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._workers.clear()

    async def check_and_heal_workers(self) -> list[str]:
        """Detecta y reinicia workers FIFO o la tarea de mantenimiento si cayeron."""
        if not self._running:
            return []
        events: list[str] = []

        if len(self._workers) < 2:
            while len(self._workers) < 2:
                idx = len(self._workers)
                self._workers.append(asyncio.create_task(self._worker_loop(idx + 1)))
                events.append(f"Worker #{idx + 1} creado")
        else:
            for idx, task in enumerate(list(self._workers)):
                if task.done():
                    reason = "finalizó sin aviso"
                    if not task.cancelled():
                        exc = task.exception()
                        if exc is not None:
                            reason = f"{type(exc).__name__}: {exc}"
                    self._workers[idx] = asyncio.create_task(self._worker_loop(idx + 1))
                    events.append(f"Worker #{idx + 1} reiniciado ({reason[:100]})")

        if self._maint_task is None or self._maint_task.done():
            reason = "finalizó sin aviso"
            if self._maint_task is not None and not self._maint_task.cancelled():
                exc = self._maint_task.exception()
                if exc is not None:
                    reason = f"{type(exc).__name__}: {exc}"
            self._maint_task = asyncio.create_task(self._maintenance_loop())
            events.append(f"Mantenimiento reiniciado ({reason[:100]})")

        if events:
            logger.warning("Auto-reparación QueueManager: %s", " | ".join(events))
        return events

    async def _maintenance_loop(self) -> None:
        """Limpieza periódica en segundo plano: cachés expirados (>1h) y GC ligero en reposo."""
        while self._running:
            try:
                await asyncio.sleep(600)
                now = time.time()
                open_sids = {s.session_id for s in self.get_active_sessions_snapshot()}
                expired_sids = [
                    sid
                    for sid, ts in list(self._session_cache_ts.items())
                    if (now - ts > 3600) and (sid not in open_sids) and not self._session_in_use(sid)
                ]
                for sid in expired_sids:
                    await asyncio.to_thread(self.release_session_cache, sid)
                if expired_sids:
                    logger.debug("Mantenimiento: liberados %d cachés de sesión expirados.", len(expired_sids))

                # Limpiar tokens de re-compresión > 24h
                for tok in [k for k, v in list(self._recompress_sources.items()) if now - v.created_at > 86400]:
                    self._recompress_sources.pop(tok, None)

                # Limpiar entregas >2 GB pendientes sin respuesta > 2h
                for tok in [k for k, v in list(self._pending_over2gb.items()) if now - v.created_at > 7200]:
                    pending_item = self._pending_over2gb.pop(tok, None)
                    if pending_item:
                        await asyncio.to_thread(shutil.rmtree, pending_item.pending_dir, True)
                        with contextlib.suppress(Exception):
                            await pending_item.status_message.edit_text(
                                f"⌛ **Elección >2 GB expirada** (`{pending_item.filename[:48]}`). Temporales liberados."
                            )

                if not self._active and not self._pending:
                    gc.collect()
            except asyncio.CancelledError:
                break
            except Exception:
                logger.warning("Error menor en tarea de mantenimiento", exc_info=True)

    async def set_concurrency(self, limit: int) -> None:
        limit = max(1, min(2, limit))
        self._concurrency_limit = limit
        await self.db.set_setting("max_concurrent_jobs", limit)
        async with self._active_cond:
            self._active_cond.notify_all()

    @property
    def concurrency_limit(self) -> int:
        return self._concurrency_limit

    def threads_per_job(self) -> int:
        return max(1, self.config.max_cpu_threads // self._concurrency_limit)

    def get_recompress_source(self, token: str) -> RecompressSource | None:
        now = time.time()
        expired = [k for k, v in self._recompress_sources.items() if now - v.created_at > 86400]
        for k in expired:
            self._recompress_sources.pop(k, None)
        return self._recompress_sources.get(token)

    def get_pending_over2gb(self, token: str) -> PendingOver2GBDelivery | None:
        return self._pending_over2gb.get(token)

    def pop_pending_over2gb(self, token: str) -> PendingOver2GBDelivery | None:
        return self._pending_over2gb.pop(token, None)

    def _session_in_use(self, session_id: str, exclude_job_id: str | None = None) -> bool:
        for j in self._all_jobs.values():
            if j.session_id == session_id and j.job_id != exclude_job_id:
                return True
        return False

    def has_cached_source(self, session_id: str | None) -> bool:
        if not session_id:
            return False
        cached = self._session_cache.get(session_id)
        return cached is not None and cached.exists() and cached.stat().st_size > 0

    def has_or_pending_cache(self, session_id: str | None) -> bool:
        if not session_id:
            return False
        return self.has_cached_source(session_id) or self._session_in_use(session_id)

    def release_session_cache(self, session_id: str | None, exclude_job_id: str | None = None) -> None:
        if not session_id:
            return
        if self._session_in_use(session_id, exclude_job_id=exclude_job_id):
            return
        self._session_cache.pop(session_id, None)
        self._session_cache_ts.pop(session_id, None)
        self._cache_locks.pop(session_id, None)
        cache_dir = self.config.work_dir / "_cache" / session_id
        shutil.rmtree(cache_dir, ignore_errors=True)

    def _effective_free_bytes(self) -> int:
        """Calcula el espacio realmente usable respetando disco físico y presupuesto."""
        usage = shutil.disk_usage(self.config.work_dir)
        reserve_bytes = int(self.config.disk_reserve_gb * (1024**3))
        max_bot_bytes = int(self.config.max_disk_gb * (1024**3))
        used_by_bot = (
            fast_dir_bytes(self.config.work_dir)
            + fast_dir_bytes(self.config.links_dir)
            + fast_dir_bytes(self.config.workspace_dir)
        )
        available_in_budget = max_bot_bytes - used_by_bot - reserve_bytes
        available_os = usage.free - reserve_bytes
        return max(0, min(available_in_budget, available_os))

    async def effective_tg_limit_bytes(self, user_id: int) -> int:
        if self.user_session.is_connected and self.user_session.is_premium:
            dump_id_raw = await self.db.get_setting("dump_chat_id", str(self.config.dump_chat_id or 0))
            dump_chat_id = int(dump_id_raw) if dump_id_raw.lstrip("-").isdigit() else 0
            if dump_chat_id != 0 or user_id == self.config.owner_id:
                return TELEGRAM_PREMIUM_MAX_UPLOAD_BYTES
        return TELEGRAM_MAX_UPLOAD_BYTES

    def can_split_for_bytes(
        self,
        file_size: int,
        is_existing: bool = True,
        needs_merge: bool = False,
        is_compress: bool = False,
    ) -> bool:
        """Comprueba si el disco libre real soporta segmentar sin pérdida un archivo >2 GB."""
        if file_size <= 0:
            return False
        avail = self._effective_free_bytes()
        if is_existing:
            needed = int(file_size * 1.05) + (150 * 1024 * 1024)
        else:
            factor = 2.20 if (is_compress or needs_merge) else 2.10
            needed = int(file_size * factor) + (150 * 1024 * 1024)
        return avail >= needed

    def check_disk_budget(
        self,
        incoming_bytes: int,
        already_cached: bool = False,
        light_tool: bool = False,
        needs_merge: bool = False,
        single_part_stream: bool = False,
        live_recording: bool = False,
    ) -> tuple[bool, str]:
        """Verifica espacio libre real del sistema y presupuesto de disco del contenedor."""
        if live_recording:
            estimated_need = 1024 * 1024 * 1024
        elif single_part_stream:
            part_margin = min(
                max(incoming_bytes, 150 * 1024 * 1024), RAW_STREAM_PART_BYTES
            ) + (256 * 1024 * 1024)
            estimated_need = part_margin if already_cached else (incoming_bytes + part_margin)
        else:
            if light_tool:
                factor = 0.2 if already_cached else (2.05 if needs_merge else 1.15)
            else:
                factor = 1.15 if already_cached else 2.2
            estimated_need = max(int(incoming_bytes * factor), 150 * 1024 * 1024)

        effective_free = self._effective_free_bytes()

        if effective_free < estimated_need:
            return (
                False,
                f"Espacio temporal insuficiente (disponible: {human_bytes(effective_free)}, "
                f"necesario aprox.: {human_bytes(estimated_need)}). Espera a que terminen otros trabajos o ejecuta /purge.",
            )
        return True, ""

    def has_active_dedup_key(self, dedup_key: str) -> bool:
        clean = (dedup_key or "").strip()
        if not clean:
            return False
        return any(
            j.dedup_key == clean and not j.cancel_event.is_set()
            for j in self._all_jobs.values()
        )

    async def enqueue(self, job: CompressionJob) -> int:
        self._pending.append(job)
        self._all_jobs[job.job_id] = job
        await self._queue.put(job)
        return len(self._pending)

    def get_queue_snapshot(self) -> tuple[list[CompressionJob], list[CompressionJob]]:
        return list(self._active.values()), list(self._pending)

    async def request_stop_job(self, job_id: str, requester_id: int) -> tuple[bool, str]:
        job = self._all_jobs.get(job_id)
        if not job:
            return False, "Esa grabación ya terminó o no existe."
        if requester_id != job.user_id and requester_id != self.config.owner_id:
            return False, "Solo el dueño de la grabación o el admin puede detenerla."
        if job in self._pending:
            return await self.cancel_job(job_id, requester_id)
        job.stop_event.set()
        return True, f"Finalizando grabación `{job_id}` y uniendo archivo..."

    async def cancel_job(self, job_id: str, requester_id: int) -> tuple[bool, str]:
        job = self._all_jobs.get(job_id)
        if not job:
            return False, "Ese trabajo ya terminó o no existe."
        if requester_id != job.user_id and requester_id != self.config.owner_id:
            return False, "Solo el dueño del trabajo o el administrador puede cancelarlo."

        job.cancel_event.set()
        if job.active_proc and job.active_proc.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                job.active_proc.terminate()
        if job in self._pending:
            self._pending.remove(job)
            self._all_jobs.pop(job_id, None)
            with contextlib.suppress(Exception):
                await job.status_message.edit_text(f"🛑 Trabajo `{job_id}` cancelado antes de iniciar.")
        return True, f"Cancelación solicitada para `{job_id}`."

    async def cancel_all(self) -> int:
        count = 0
        for job in list(self._all_jobs.values()):
            job.cancel_event.set()
            if job.active_proc and job.active_proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    job.active_proc.terminate()
            count += 1
        self._pending.clear()
        return count

    def purge_inactive_temp(self) -> int:
        active_ids = set(self._active.keys())
        active_sessions = {j.session_id for j in self._all_jobs.values() if j.session_id}
        self._pending_over2gb.clear()
        removed = 0
        if self.config.work_dir.exists():
            for child in self.config.work_dir.iterdir():
                if child.name == "_cache" and child.is_dir():
                    for sdir in child.iterdir():
                        if sdir.name not in active_sessions:
                            shutil.rmtree(sdir, ignore_errors=True)
                            self._session_cache.pop(sdir.name, None)
                            self._session_cache_ts.pop(sdir.name, None)
                            self._cache_locks.pop(sdir.name, None)
                            removed += 1
                    continue
                if child.name not in active_ids:
                    if child.is_dir():
                        shutil.rmtree(child, ignore_errors=True)
                    else:
                        with contextlib.suppress(OSError):
                            child.unlink()
                    removed += 1
        removed += self.direct_store.purge_all()
        return removed

    async def _worker_loop(self, worker_num: int) -> None:
        while self._running:
            job = await self._queue.get()
            try:
                if job.cancel_event.is_set():
                    self._all_jobs.pop(job.job_id, None)
                    continue

                async with self._active_cond:
                    while len(self._active) >= self._concurrency_limit:
                        await self._active_cond.wait()
                    if job in self._pending:
                        self._pending.remove(job)
                    self._active[job.job_id] = job

                await self._process_job(job, worker_num)
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error inesperado en worker #%s", worker_num)
            finally:
                self._active.pop(job.job_id, None)
                self._all_jobs.pop(job.job_id, None)
                async with self._active_cond:
                    self._active_cond.notify_all()
                self._queue.task_done()

    async def _send_auto_log_to_owner(
        self,
        job: CompressionJob,
        collector: JobIssueCollector,
        outcome: str,
        fatal_error: str = "",
    ) -> None:
        """Envía automáticamente al dueño cualquier error o aviso no fatal capturado en el trabajo."""
        if not collector.has_issues and not fatal_error:
            return
        if fatal_error and collector.error_count == 0:
            collector.add("ERROR", "queue_manager", fatal_error)

        if await self.db.get_setting("error_alerts", "1") != "1":
            return

        metadata = {
            "Estado": outcome,
            "Usuario": f"{job.user_label or job.user_id} ({job.user_id})",
            "Acción": job.action_badge,
            "Archivo": job.filename[:100],
            "Última fase": job.phase,
            "Duración": human_duration(time.time() - (job.started_at or job.created_at)),
        }
        job_logs_dir = self.config.data_dir / "job_logs"
        report_path = await asyncio.to_thread(collector.save_report, job_logs_dir, metadata, 30)

        icon = "❌" if outcome == "Fallido" else "⚠️"
        header = (
            f"{icon} **Auto-Log · `{job.job_id}` ({outcome})**\n"
            f"`{DIVIDER}`\n"
            f"├ **Usuario:** `{job.user_label or job.user_id}` (`{job.user_id}`)\n"
            f"├ **Archivo:** `{job.filename[:52]}`\n"
            f"├ **Acción / Fase:** `{job.action_badge}` · `{job.phase}`\n"
            f"└ **Incidencias:** `{collector.error_count}` errores · `{collector.warning_count}` avisos"
        )

        snippet = "\n".join(collector.entries[-10:])
        with contextlib.suppress(Exception):
            if len(collector.entries) <= 8 and len(snippet) <= 850:
                safe_snip = snippet.replace("```", "'''")
                await self.client.send_message(
                    self.config.owner_id,
                    f"{header}\n\n```\n{safe_snip}\n```",
                )
            else:
                await self.client.send_document(
                    chat_id=self.config.owner_id,
                    document=str(report_path),
                    caption=safe_caption(header, 1000),
                )

    async def _process_job(self, job: CompressionJob, worker_num: int) -> None:
        job.started_at = time.time()
        job_dir = self.config.work_dir / job.job_id
        job_dir.mkdir(parents=True, exist_ok=True)
        updater = ProgressUpdater(job.status_message, interval_sec=self.config.progress_interval_sec)
        cancel_kb = build_job_cancel_keyboard(job.job_id)

        collector, log_token = start_job_capture(job.job_id)
        monitor = JobResourceMonitor(watch_dirs=[job_dir], interval_sec=1.0)
        monitor.start()
        metrics: JobResourceMetrics | None = None
        outcome = "Completado"
        fatal_error = ""
        input_size = 0

        def _reg_proc(proc: asyncio.subprocess.Process | None) -> None:
            job.active_proc = proc

        try:
            # 0a. Despacho directo si ya existe archivo generado pendiente de elección >2 GB
            if job.action_kind in {"deliver_split", "deliver_link"} and job.precomputed_file is not None:
                pre_path = job.precomputed_file
                if not pre_path.exists():
                    raise RuntimeError("El archivo temporal pendiente ya fue limpiado o expiró.")
                input_size = job.precomputed_input_size or pre_path.stat().st_size
                out_size = pre_path.stat().st_size
                out_media = job.precomputed_media or await probe_media(pre_path)
                metrics = await monitor.stop()
                if job.action_kind == "deliver_split":
                    can_split = await asyncio.to_thread(self.can_split_for_bytes, out_size, True)
                    if can_split:
                        await self._deliver_split_parts(
                            job=job,
                            job_dir=job_dir,
                            source_path=pre_path,
                            input_size=input_size,
                            total_output_size=out_size,
                            out_media=out_media,
                            reduction_pct=job.precomputed_reduction_pct,
                            elapsed_total=job.precomputed_elapsed,
                            updater=updater,
                            cancel_kb=cancel_kb,
                            reg_proc=_reg_proc,
                            delete_source_after=True,
                            metrics=metrics,
                            encode_notes=job.precomputed_notes,
                            record_stats=job.precomputed_record_stats,
                        )
                    else:
                        await updater.update(
                            "⚠️ **Espacio justo para dividir en partes**\nSubiendo por **Enlace (>2 GB)** directamente...",
                            reply_markup=cancel_kb,
                            force=True,
                        )
                        await self._deliver_via_link(
                            job=job,
                            output_path=pre_path,
                            input_size=input_size,
                            output_size=out_size,
                            out_media=out_media,
                            reduction_pct=job.precomputed_reduction_pct,
                            elapsed_total=job.precomputed_elapsed,
                            updater=updater,
                            cancel_kb=cancel_kb,
                            metrics=metrics,
                            encode_notes=job.precomputed_notes,
                        )
                else:
                    await self._deliver_via_link(
                        job=job,
                        output_path=pre_path,
                        input_size=input_size,
                        output_size=out_size,
                        out_media=out_media,
                        reduction_pct=job.precomputed_reduction_pct,
                        elapsed_total=job.precomputed_elapsed,
                        updater=updater,
                        cancel_kb=cancel_kb,
                        metrics=metrics,
                        encode_notes=job.precomputed_notes,
                    )
                outcome = "Completado con avisos" if collector.has_issues else "Completado"
                return

            # 0b. Guardia de disco no bloqueante
            already_cached = self.has_cached_source(job.session_id) or (job.local_source_path is not None)
            light_tool = job.action_kind in {
                "download_only",
                "mediainfo",
                "screenshots_grid",
                "screenshots_hd",
                "extract_opus",
                "extract_mp3",
                "split_parts",
                "save_to_workspace",
                "extract_to_workspace",
            }
            needs_merge = (
                (job.action_kind in {"download_only", "split_parts"})
                and bool(job.source_url)
                and not job.is_torrent
                and job.expect_video
            ) or (job.over_2gb_mode == "split" and not already_cached)
            ok_disk, disk_msg = await asyncio.to_thread(
                self.check_disk_budget,
                job.expected_size,
                already_cached,
                light_tool,
                needs_merge,
                job.action_kind in {"split_raw_stream", "split_raw_stream_gofile"},
                job.action_kind in {"record_live_raw", "record_live_compress"},
            )
            if not ok_disk:
                outcome = "Sin espacio"
                await updater.update(f"⚠️ **Espacio insuficiente en disco**\n{disk_msg}", force=True)
                return

            # 0c. Flujo especial BitTorrent / Magnet P2P
            if job.is_torrent:
                await self._process_torrent_job(
                    job=job,
                    job_dir=job_dir,
                    updater=updater,
                    cancel_kb=cancel_kb,
                    monitor=monitor,
                    reg_proc=_reg_proc,
                )
                outcome = "Completado con avisos" if collector.has_issues else "Completado"
                return

            # 0d. Grabación de directo DVR / tiempo real
            if job.action_kind in {"record_live_raw", "record_live_compress"}:
                if not job.source_url:
                    raise RuntimeError("No hay enlace de directo para grabar.")
                job.phase = "Grabando Directo (DVR)"
                job.progress_pct = 0.0
                live_kb = build_live_recording_keyboard(job.job_id)
                post_lbl = (
                    "🎬 Comprimir al acabar"
                    if job.action_kind == "record_live_compress"
                    else "📤 Subir tal cual"
                )
                res_lbl = f"{job.download_max_height}p" if job.download_max_height else "Mejor calidad"
                await updater.update(
                    f"🔴 **Grabando Directo en Vivo**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Directo:** `{job.filename[:56]}`\n"
                    f"├ **Modo:** `{'DVR desde inicio' if job.try_dvr else 'Tiempo real'}` · `{res_lbl}`\n"
                    f"└ **Al terminar:** `{post_lbl}` · Conectando stream...",
                    reply_markup=live_kb,
                    force=True,
                )

                live_mode_note = "DVR desde el inicio" if job.try_dvr else "En tiempo real"

                async def _live_stage(stage: str) -> None:
                    nonlocal live_mode_note
                    if stage == "live_realtime":
                        live_mode_note = "Tiempo real (DVR completo no disponible)"
                        await updater.update(
                            f"🔴 **Grabando Directo en Tiempo Real**\n"
                            f"`{DIVIDER}`\n"
                            f"├ **Directo:** `{job.filename[:56]}`\n"
                            f"└ El servidor no permite retroceder el DVR; grabando desde ahora...",
                            reply_markup=live_kb,
                            force=True,
                        )
                    elif stage == "finalizing":
                        job.phase = "Uniendo grabación"
                        await updater.update(
                            f"🔄 **Finalizando y Uniendo Directo**\n"
                            f"`{DIVIDER}`\n"
                            f"└ Cerrando stream y empaquetando el archivo final...",
                            reply_markup=cancel_kb,
                            force=True,
                        )
                    elif stage == "disk_stop":
                        job.phase = "Cierre por límite de disco"
                        await updater.update(
                            f"⚠️ **Disco Límite — Guardando Directo**\n"
                            f"`{DIVIDER}`\n"
                            f"└ Deteniendo grabación de forma segura para conservar todo lo grabado...",
                            reply_markup=cancel_kb,
                            force=True,
                        )

                async def _live_progress(cur_bytes: int, elapsed_sec: float) -> None:
                    spd = cur_bytes / max(elapsed_sec, 1.0)
                    free_now = self._effective_free_bytes()
                    job.progress_detail = f"{human_bytes(cur_bytes)} · {human_duration(elapsed_sec)}"
                    await updater.update(
                        f"🔴 **Grabando Directo ({live_mode_note})**\n"
                        f"`{DIVIDER}`\n"
                        f"├ **Archivo:** `{job.filename[:52]}`\n"
                        f"├ **Tiempo grabado:** `{human_duration(elapsed_sec)}` · **Peso:** `{human_bytes(cur_bytes)}`\n"
                        f"├ **Tasa:** `{human_bytes(spd)}/s` · **Disco libre:** `{human_bytes(free_now)}`\n"
                        f"└ **Al acabar:** `{post_lbl}` *(pulsa ⏹ para finalizar cuando quieras)*",
                        reply_markup=live_kb,
                    )

                input_path = await record_livestream(
                    url=job.source_url,
                    dest_dir=job_dir / "live",
                    cancel_event=job.cancel_event,
                    stop_event=job.stop_event,
                    get_free_bytes=self._effective_free_bytes,
                    on_progress=_live_progress,
                    on_stage=_live_stage,
                    max_height=job.download_max_height,
                    try_dvr=job.try_dvr,
                    custom_headers=job.custom_headers or None,
                    custom_cookies=job.custom_cookies or None,
                    register_proc=_reg_proc,
                )
                monitor.add_watch_path(input_path.parent)
                if job.cancel_event.is_set():
                    raise JobCancelledError("Grabación cancelada.")
                input_size = input_path.stat().st_size

                if job.action_kind == "record_live_raw":
                    job.phase = "Verificando grabación"
                    try:
                        media = await probe_media(input_path)
                    except Exception:
                        media = MediaInfo(
                            path=input_path,
                            file_size=input_size,
                            duration=0.0,
                            width=0,
                            height=0,
                            video_codec="",
                            fps=0.0,
                            bitrate_kbps=0,
                        )
                    elapsed_total = time.time() - (job.started_at or time.time())
                    metrics = await monitor.stop()
                    live_summary = (
                        f"🔴 **Grabación de Directo Completada**\n"
                        f"`{DIVIDER}`\n"
                        f"├ **Archivo:** `{input_path.name[:72]}`\n"
                        f"├ **Peso:** `{human_bytes(input_size)}`\n"
                        f"├ **Video:** `{media.width}×{media.height}` · `{media.video_codec.upper() or 'MP4'}` · `{human_duration(media.duration)}`\n"
                        f"├ **Consumo pico:** RAM `{human_bytes(metrics.peak_ram_bytes)}` · CPU `{metrics.peak_cpu_pct:.0f}%` · Disco `{human_bytes(metrics.peak_disk_bytes)}`\n"
                        f"└ **Tiempo total:** `{human_duration(elapsed_total)}`"
                    )
                    await self._deliver_output(
                        job=job,
                        job_dir=job_dir,
                        output_path=input_path,
                        input_size=input_size,
                        output_size=input_size,
                        out_media=media,
                        reduction_pct=0.0,
                        elapsed_total=elapsed_total,
                        updater=updater,
                        cancel_kb=cancel_kb,
                        metrics=metrics,
                        custom_summary=live_summary,
                        record_stats=False,
                        reg_proc=_reg_proc,
                    )
                    outcome = "Completado con avisos" if collector.has_issues else "Completado"
                    return
            else:
                # 1. Descarga de origen (o reutilización desde caché/workspace local)
                job.phase = "Descargando"
                job.progress_pct = 0.0
                input_path = await self._download_source(job, job_dir, updater, cancel_kb)
                if job.local_source_path is None:
                    monitor.add_watch_path(input_path.parent)

                if job.cancel_event.is_set():
                    raise JobCancelledError("Trabajo cancelado.")

                input_size = input_path.stat().st_size

            # ── Guardar o Descomprimir en Workspace (/ls) ─────────────────────
            if job.action_kind == "save_to_workspace":
                job.phase = "Guardando en /ls"
                dest_path = self._unique_workspace_file(input_path.name)
                if job.local_source_path is not None:
                    await asyncio.to_thread(shutil.copy2, input_path, dest_path)
                else:
                    await asyncio.to_thread(shutil.move, str(input_path), str(dest_path))
                metrics = await monitor.stop()
                elapsed = time.time() - (job.started_at or time.time())
                rel = dest_path.relative_to(self.config.workspace_dir.resolve()).as_posix()
                ls_kb = InlineKeyboardMarkup(
                    [[InlineKeyboardButton("📂 Abrir /ls", callback_data="ls:openroot")]]
                )
                await updater.update(
                    f"📁 **Guardado en Workspace (`/ls`)**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Archivo:** `{dest_path.name[:60]}`\n"
                    f"├ **Ruta:** `/ls` (`{rel[:60]}`)\n"
                    f"├ **Peso:** `{human_bytes(dest_path.stat().st_size)}`\n"
                    f"└ **Tiempo:** `{human_duration(elapsed)}`",
                    reply_markup=ls_kb,
                    force=True,
                )
                return

            if job.action_kind == "extract_to_workspace":
                job.phase = "Descomprimiendo"
                await updater.update(
                    f"📦 **Descomprimiendo Archivo**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Archivo:** `{input_path.name[:56]}`\n"
                    f"└ **Peso:** `{human_bytes(input_size)}` · Analizando estructura...",
                    reply_markup=cancel_kb,
                    force=True,
                )
                free_b = await asyncio.to_thread(self._effective_free_bytes)
                extract_dest = unique_dest_dir(
                    self.config.workspace_dir.resolve(),
                    strip_archive_suffix(input_path.name),
                )
                ext_t0 = time.monotonic()

                async def _ext_progress(done_b: int, total_b: int) -> None:
                    elapsed_ext = max(0.2, time.monotonic() - ext_t0)
                    speed_bps = done_b / elapsed_ext
                    if total_b > 0:
                        pct = min(99.9, (done_b / total_b) * 100.0)
                        rem_sec = max(0.0, (total_b - done_b) / max(speed_bps, 1.0))
                        job.progress_pct = pct
                        job.progress_detail = f"{human_bytes(done_b)} / {human_bytes(total_b)}"
                        body = (
                            f"📦 **Descomprimiendo en `/ls`**\n"
                            f"{progress_bar(pct)}\n"
                            f"├ **Archivo:** `{input_path.name[:52]}`\n"
                            f"├ **Extraído:** `{human_bytes(done_b)}` / `{human_bytes(total_b)}`\n"
                            f"└ **Velocidad:** `{human_bytes(speed_bps)}/s` · ETA: `{human_duration(rem_sec)}`"
                        )
                    else:
                        job.progress_detail = f"{human_bytes(done_b)} extraídos"
                        body = (
                            f"📦 **Descomprimiendo en `/ls`**\n"
                            f"`{DIVIDER}`\n"
                            f"├ **Archivo:** `{input_path.name[:52]}`\n"
                            f"├ **Extraído:** `{human_bytes(done_b)}`\n"
                            f"└ **Velocidad:** `{human_bytes(speed_bps)}/s`"
                        )
                    await updater.update(body, reply_markup=cancel_kb)

                try:
                    ext_res = await extract_archive(
                        archive_path=input_path,
                        dest_dir=extract_dest,
                        max_free_bytes=free_b,
                        bin_dir=self.config.bin_dir,
                        password=job.archive_password,
                        cancel_event=job.cancel_event,
                        on_progress=_ext_progress,
                    )
                except (ArchivePasswordRequiredError, ArchiveWrongPasswordError) as exc:
                    raise RuntimeError(
                        f"{exc} Abre `/ls` y usa `🔑 Con contraseña` sobre `{input_path.name[:40]}`."
                    ) from exc

                metrics = await monitor.stop()
                elapsed = time.time() - (job.started_at or time.time())
                rel_folder = ext_res.dest_dir.relative_to(self.config.workspace_dir.resolve()).as_posix()
                vid_count = sum(1 for p in ext_res.extracted_files if is_video_file(p))
                ls_kb = InlineKeyboardMarkup(
                    [[InlineKeyboardButton("📂 Explorar en /ls", callback_data="ls:openroot")]]
                )
                await updater.update(
                    f"✅ **Archivo Descomprimido en `/ls`**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Carpeta:** `{rel_folder[:60]}`\n"
                    f"├ **Extraídos:** `{len(ext_res.extracted_files)}` archivos (`{vid_count}` videos)\n"
                    f"├ **Tamaño total:** `{human_bytes(ext_res.total_bytes)}`\n"
                    f"└ **Tiempo:** `{human_duration(elapsed)}` · Usa `/ls` para comprimir o enviar.",
                    reply_markup=ls_kb,
                    force=True,
                )
                return

            if job.action_kind in {"split_raw_stream", "split_raw_stream_gofile"}:
                metrics = await monitor.stop()
                target_dest: Literal["telegram", "gofile"] = (
                    "gofile" if job.action_kind == "split_raw_stream_gofile" else "telegram"
                )
                await self._deliver_raw_stream_parts(
                    job=job,
                    job_dir=job_dir,
                    source_path=input_path,
                    input_size=input_size,
                    updater=updater,
                    cancel_kb=cancel_kb,
                    metrics=metrics,
                    target=target_dest,
                )
                outcome = "Completado con avisos" if collector.has_issues else "Completado"
                return

            # ── Audio directo descargado por URL (yt-dlp -x) ──────────────────
            audio_exts = {".opus", ".mp3", ".m4a", ".ogg", ".oga", ".aac", ".flac", ".wav"}
            if job.action_kind in {"extract_opus", "extract_mp3"} and input_path.suffix.lower() in audio_exts:
                target_fmt: Literal["opus", "mp3"] = "opus" if job.action_kind == "extract_opus" else "mp3"
                audio_dur = await probe_audio_duration(input_path)
                metrics = await monitor.stop()
                elapsed = time.time() - (job.started_at or time.time())
                audio_size = input_path.stat().st_size
                await updater.update(
                    f"📦 **Subiendo Audio ({target_fmt.upper()})**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Archivo:** `{input_path.name[:56]}`\n"
                    f"└ **Peso:** `{human_bytes(audio_size)}` · Enviando a Telegram...",
                    reply_markup=cancel_kb,
                    force=True,
                )
                target_chat_id, target_title, is_ext_ch = await self._resolve_delivery_target(job)
                fallback_note = ""
                try:
                    sent_audio = await self.client.send_audio(
                        chat_id=target_chat_id,
                        audio=str(input_path),
                        duration=int(round(audio_dur)),
                        title=input_path.stem[:64],
                        file_name=input_path.name,
                    )
                except Exception as exc:
                    if not is_ext_ch:
                        raise
                    logger.warning("Fallo enviando audio al canal destino %s (%s); enviando al DM.", target_chat_id, exc)
                    sent_audio = await self.client.send_audio(
                        chat_id=job.chat_id,
                        audio=str(input_path),
                        duration=int(round(audio_dur)),
                        title=input_path.stem[:64],
                        file_name=input_path.name,
                    )
                    is_ext_ch = False
                    target_chat_id = job.chat_id
                    fallback_note = "\n⚠️ *No pude publicar en tu canal; enviado aquí.*"
                with contextlib.suppress(Exception):
                    await job.status_message.delete()
                lang_note = f"\n├ **Idioma:** `{job.audio_lang}`" if job.audio_lang else ""
                dest_line = self._channel_delivery_line(is_ext_ch, target_chat_id, target_title, sent_audio)
                await self.client.send_message(
                    job.chat_id,
                    f"🎵 **Audio Directo ({target_fmt.upper()})**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Archivo:** `{input_path.name[:68]}`{lang_note}\n"
                    f"├ **Peso:** `{human_bytes(audio_size)}` · **Duración:** `{human_duration(audio_dur)}`\n"
                    f"{dest_line}"
                    f"└ **Tiempo:** `{human_duration(elapsed)}`{fallback_note}",
                    disable_web_page_preview=True,
                )
                outcome = "Completado con avisos" if collector.has_issues else "Completado"
                return

            # ── Descarga directa sin recomprimir (Leech) ──────────────────────
            if job.action_kind == "download_only":
                job.phase = "Verificando archivo"
                await updater.update(
                    f"🔍 **Verificando Archivo Descargado**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Archivo:** `{input_path.name[:56]}`\n"
                    f"└ **Peso:** `{human_bytes(input_size)}` · Preparando envío...",
                    reply_markup=cancel_kb,
                    force=True,
                )
                media: MediaInfo
                try:
                    media = await probe_media(input_path)
                except Exception as exc:
                    if job.expect_video:
                        logger.warning("Leech esperaba video pero ffprobe falló (%s): %s", input_path.name, exc)
                        raise RuntimeError(
                            "El archivo descargado no contiene una pista de video válida (posible audio huérfano o descarga incompleta)."
                        ) from exc
                    media = MediaInfo(
                        path=input_path,
                        file_size=input_size,
                        duration=0.0,
                        width=0,
                        height=0,
                        video_codec="",
                        fps=0.0,
                        bitrate_kbps=0,
                    )
                is_video_file = (
                    media.width > 0
                    and media.height > 0
                    and input_path.suffix.lower() in {".mp4", ".mkv", ".mov", ".webm", ".m4v", ".avi"}
                )
                if job.expect_video and not is_video_file:
                    raise RuntimeError(
                        "El archivo descargado no contiene una pista de video válida."
                    )
                # Entregar siempre /leech como Documento intacto (listo para Reproductor MX)
                job.options.send_as_document = True
                elapsed_total = time.time() - (job.started_at or time.time())
                metrics = await monitor.stop()
                is_audio_only = input_path.suffix.lower() in audio_exts
                subs_tag = f" · `{len(media.subtitle_tracks)} subs`" if media.subtitle_tracks else ""
                media_line = (
                    f"├ **Video:** `{media.width}×{media.height}` · `{media.video_codec.upper()}` · `{human_duration(media.duration)}`{subs_tag} (`Documento`)\n"
                    if is_video_file
                    else (
                        "├ **Tipo:** `Audio directo (Documento)`\n"
                        if is_audio_only
                        else "├ **Tipo:** `Archivo directo (Documento)`\n"
                    )
                )
                dl_summary = (
                    f"⬇️ **Leech / Descarga Completada**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Archivo:** `{input_path.name[:72]}`\n"
                    f"├ **Peso:** `{human_bytes(input_size)}`\n"
                    f"{media_line}"
                    f"├ **Consumo pico:** RAM `{human_bytes(metrics.peak_ram_bytes)}` · CPU `{metrics.peak_cpu_pct:.0f}%` · Disco `{human_bytes(metrics.peak_disk_bytes)}`\n"
                    f"└ **Tiempo total:** `{human_duration(elapsed_total)}`"
                )
                await self._deliver_output(
                    job=job,
                    job_dir=job_dir,
                    output_path=input_path,
                    input_size=input_size,
                    output_size=input_size,
                    out_media=media,
                    reduction_pct=0.0,
                    elapsed_total=elapsed_total,
                    updater=updater,
                    cancel_kb=cancel_kb,
                    metrics=metrics,
                    custom_summary=dl_summary,
                    record_stats=False,
                    reg_proc=_reg_proc,
                )
                outcome = "Completado con avisos" if collector.has_issues else "Completado"
                return

            # 2. Inspección completa con ffprobe
            job.phase = "Analizando"
            job.progress_pct = 0.0
            await updater.update(
                f"🔍 **Analizando Video**\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{input_path.name[:56]}`\n"
                f"└ **Peso:** `{human_bytes(input_size)}`",
                reply_markup=cancel_kb,
                force=True,
            )
            media = await probe_media(input_path)
            if job.on_media_probed is not None:
                with contextlib.suppress(Exception):
                    await job.on_media_probed(media)

            # ── Herramienta: Dividir en partes <1.9 GB sin pérdida ────────────
            if job.action_kind == "split_parts":
                metrics = await monitor.stop()
                if input_size <= TELEGRAM_MAX_UPLOAD_BYTES:
                    await updater.update(
                        f"ℹ️ **No necesita división**\n"
                        f"`{DIVIDER}`\n"
                        f"└ `{input_path.name[:56]}` pesa `{human_bytes(input_size)}` (ya cabe en 1 solo envío de Telegram).",
                        force=True,
                    )
                    outcome = "Completado"
                    return
                can_split = await asyncio.to_thread(self.can_split_for_bytes, input_size, True)
                if not can_split:
                    avail = await asyncio.to_thread(self._effective_free_bytes)
                    need_b = int(input_size * 1.05) + (150 * 1024 * 1024)
                    outcome = "Sin espacio"
                    await updater.update(
                        f"⚠️ **Espacio insuficiente para dividir**\n"
                        f"`{DIVIDER}`\n"
                        f"├ **Archivo:** `{human_bytes(input_size)}`\n"
                        f"├ **Disponible real:** `{human_bytes(avail)}`\n"
                        f"└ **Necesario:** `{human_bytes(need_b)}` · Usa Link >2 GB o ejecuta `/purge`.",
                        force=True,
                    )
                    return
                await self._deliver_split_parts(
                    job=job,
                    job_dir=job_dir,
                    source_path=input_path,
                    input_size=input_size,
                    total_output_size=input_size,
                    out_media=media,
                    reduction_pct=0.0,
                    elapsed_total=time.time() - (job.started_at or time.time()),
                    updater=updater,
                    cancel_kb=cancel_kb,
                    reg_proc=_reg_proc,
                    delete_source_after=(not job.keep_cached_source and job.local_source_path is None),
                    metrics=metrics,
                    record_stats=False,
                )
                outcome = "Completado con avisos" if collector.has_issues else "Completado"
                return

            # ── Despacho de Herramientas Rápidas ──────────────────────────────
            if job.action_kind == "mediainfo":
                metrics = await monitor.stop()
                card_md, plain_txt = format_mediainfo_report(media, human_bytes, human_duration, DIVIDER)
                if len(card_md) > 3800 or len(media.audio_tracks) > 8 or len(media.subtitle_tracks) > 8:
                    txt_path = job_dir / f"{media.path.stem[:60]}_mediainfo.txt"
                    txt_path.write_text(plain_txt, encoding="utf-8")
                    await updater.update(card_md[:3800], force=True)
                    await self.client.send_document(
                        chat_id=job.chat_id,
                        document=str(txt_path),
                        caption=f"📄 MediaInfo completo de `{media.path.name[:64]}`",
                    )
                else:
                    await updater.update(card_md, force=True)
                outcome = "Completado con avisos" if collector.has_issues else "Completado"
                return

            if job.action_kind == "screenshots_grid":
                job.phase = "Generando cuadrícula 3×3"
                await updater.update(
                    f"🖼 **Generando Cuadrícula 3×3**\n"
                    f"`{DIVIDER}`\n"
                    f"└ Extrayendo 9 fotogramas con marcas de tiempo...",
                    reply_markup=cancel_kb,
                    force=True,
                )
                grid_path = await generate_screenshot_grid(
                    media=media,
                    out_dir=job_dir / "ss",
                    cancel_event=job.cancel_event,
                    register_proc=_reg_proc,
                )
                metrics = await monitor.stop()
                elapsed = time.time() - (job.started_at or time.time())
                await self.client.send_photo(
                    chat_id=job.chat_id,
                    photo=str(grid_path),
                    caption=safe_caption(
                        f"🖼 **Cuadrícula 3×3**\n"
                        f"`{DIVIDER}`\n"
                        f"├ **Archivo:** `{media.path.name[:60]}`\n"
                        f"├ **Video:** `{media.width}×{media.height}` · `{media.video_codec.upper()}` · `{human_duration(media.duration)}`\n"
                        f"└ **Tiempo:** `{human_duration(elapsed)}`"
                    ),
                )
                with contextlib.suppress(Exception):
                    await job.status_message.delete()
                outcome = "Completado con avisos" if collector.has_issues else "Completado"
                return

            if job.action_kind == "screenshots_hd":
                job.phase = "Extrayendo 4 capturas HD"
                await updater.update(
                    f"📸 **Extrayendo 4 Capturas HD**\n"
                    f"`{DIVIDER}`\n"
                    f"└ Capturando fotogramas en calidad original...",
                    reply_markup=cancel_kb,
                    force=True,
                )
                shots = await generate_hd_screenshots(
                    media=media,
                    out_dir=job_dir / "ss_hd",
                    cancel_event=job.cancel_event,
                    register_proc=_reg_proc,
                    count=4,
                )
                metrics = await monitor.stop()
                media_group = [
                    InputMediaPhoto(
                        media=str(path),
                        caption=(f"📸 `{media.path.name[:52]}` · Capturas HD ({ts})" if idx == 0 else ""),
                    )
                    for idx, (path, ts) in enumerate(shots)
                ]
                await self.client.send_media_group(chat_id=job.chat_id, media=media_group)
                with contextlib.suppress(Exception):
                    await job.status_message.delete()
                outcome = "Completado con avisos" if collector.has_issues else "Completado"
                return

            if job.action_kind in {"extract_opus", "extract_mp3"}:
                fmt: Literal["opus", "mp3"] = "opus" if job.action_kind == "extract_opus" else "mp3"
                job.phase = f"Extrayendo audio ({fmt.upper()})"
                await updater.update(
                    f"🎵 **Extrayendo Audio ({fmt.upper()})**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Archivo:** `{media.path.name[:56]}`\n"
                    f"└ **Bitrate:** `{job.options.audio_bitrate_k}k`",
                    reply_markup=cancel_kb,
                    force=True,
                )
                audio_path = await extract_audio(
                    media=media,
                    out_dir=job_dir / "audio",
                    audio_format=fmt,
                    cancel_event=job.cancel_event,
                    register_proc=_reg_proc,
                    audio_mode=job.options.audio_mode,
                    bitrate_k=job.options.audio_bitrate_k,
                    custom_name=job.options.custom_output_name,
                )
                metrics = await monitor.stop()
                elapsed = time.time() - (job.started_at or time.time())
                audio_size = audio_path.stat().st_size
                target_chat_id, target_title, is_ext_ch = await self._resolve_delivery_target(job)
                fallback_note = ""
                try:
                    sent_audio = await self.client.send_audio(
                        chat_id=target_chat_id,
                        audio=str(audio_path),
                        duration=int(round(media.duration)),
                        title=audio_path.stem[:64],
                        file_name=audio_path.name,
                    )
                except Exception as exc:
                    if not is_ext_ch:
                        raise
                    logger.warning("Fallo enviando audio al canal destino %s (%s); enviando al DM.", target_chat_id, exc)
                    sent_audio = await self.client.send_audio(
                        chat_id=job.chat_id,
                        audio=str(audio_path),
                        duration=int(round(media.duration)),
                        title=audio_path.stem[:64],
                        file_name=audio_path.name,
                    )
                    is_ext_ch = False
                    target_chat_id = job.chat_id
                    fallback_note = "\n⚠️ *No pude publicar en tu canal; enviado aquí.*"
                with contextlib.suppress(Exception):
                    await job.status_message.delete()
                dest_line = self._channel_delivery_line(is_ext_ch, target_chat_id, target_title, sent_audio)
                audio_summary = (
                    f"🎵 **Audio Extraído ({fmt.upper()})**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Archivo:** `{audio_path.name[:68]}`\n"
                    f"├ **Peso:** `{human_bytes(audio_size)}` · **Duración:** `{human_duration(media.duration)}`\n"
                    f"{dest_line}"
                    f"├ **Consumo pico:** RAM `{human_bytes(metrics.peak_ram_bytes)}` · CPU `{metrics.peak_cpu_pct:.0f}%`\n"
                    f"└ **Tiempo:** `{human_duration(elapsed)}`{fallback_note}"
                )
                audio_summary = self._sanitize_summary_for_user(audio_summary, job.user_id)
                await self.client.send_message(
                    job.chat_id,
                    audio_summary,
                    disable_web_page_preview=True,
                )
                outcome = "Completado con avisos" if collector.has_issues else "Completado"
                return

            if job.action_kind in {"remux_mp4", "remux_mkv"}:
                target_fmt: Literal["mp4", "mkv"] = "mp4" if job.action_kind == "remux_mp4" else "mkv"
                job.phase = f"Remux a {target_fmt.upper()}"
                await updater.update(
                    f"🔄 **Remux Rápido a {target_fmt.upper()}**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Archivo:** `{media.path.name[:56]}`\n"
                    f"└ Copiando flujo sin recomprimir video...",
                    reply_markup=cancel_kb,
                    force=True,
                )
                output_path, remux_note = await remux_video(
                    media=media,
                    out_dir=job_dir / "remux",
                    target_format=target_fmt,
                    cancel_event=job.cancel_event,
                    register_proc=_reg_proc,
                    custom_name=job.options.custom_output_name,
                    strip_metadata=job.options.strip_metadata,
                    meta_title=job.options.meta_title,
                    meta_artist=job.options.meta_artist,
                )
                output_size = output_path.stat().st_size
                out_media = await probe_media(output_path)
                elapsed_total = time.time() - (job.started_at or time.time())
                metrics = await monitor.stop()

                remux_summary = (
                    f"🔄 **Remux Completado ({target_fmt.upper()})**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Archivo:** `{output_path.name[:72]}`\n"
                    f"├ **Peso:** `{human_bytes(output_size)}` · **Video:** `{out_media.width}×{out_media.height}` · `{out_media.video_codec.upper()}`\n"
                    f"├ **Detalle:** `{remux_note}`\n"
                    f"├ **Consumo pico:** RAM `{human_bytes(metrics.peak_ram_bytes)}` · CPU `{metrics.peak_cpu_pct:.0f}%` · Disco `{human_bytes(metrics.peak_disk_bytes)}`\n"
                    f"└ **Tiempo total:** `{human_duration(elapsed_total)}`"
                )
                await self._deliver_output(
                    job=job,
                    job_dir=job_dir,
                    output_path=output_path,
                    input_size=input_size,
                    output_size=output_size,
                    out_media=out_media,
                    reduction_pct=0.0,
                    elapsed_total=elapsed_total,
                    updater=updater,
                    cancel_kb=cancel_kb,
                    metrics=metrics,
                    custom_summary=remux_summary,
                    record_stats=False,
                )
                outcome = "Completado con avisos" if collector.has_issues else "Completado"
                return

            # ── Flujo de Compresión (AV1 / H.265 / H.264 / Sample 15s) ───────
            external_sub_path: Path | None = None
            if job.options.external_sub_file_id:
                sub_ext = Path(job.options.external_sub_name or "sub.srt").suffix.lower()
                if sub_ext not in {".srt", ".ass", ".ssa", ".vtt"}:
                    sub_ext = ".srt"
                sub_dest = job_dir / f"ext_sub{sub_ext}"
                dl_sub = await self.client.download_media(
                    job.options.external_sub_file_id,
                    file_name=str(sub_dest),
                )
                if dl_sub and Path(dl_sub).exists():
                    external_sub_path = Path(dl_sub)

            if job.options.sample_duration and job.options.sample_duration > 0:
                effective_dur = min(job.options.sample_duration, media.duration)
            elif job.options.trim_start is not None or job.options.trim_end is not None:
                t_start = max(0.0, job.options.trim_start or 0.0)
                t_end = min(job.options.trim_end, media.duration) if job.options.trim_end else media.duration
                effective_dur = max(1.0, t_end - t_start)
            else:
                effective_dur = media.duration

            threads = self.threads_per_job()
            job.phase = "Muestra 15s" if job.options.sample_duration else "Codificando"
            job.progress_pct = 0.0
            encode_start = time.monotonic()

            async def _on_encode_progress(prog: EncodeProgress) -> None:
                job.progress_pct = prog.percent
                job.progress_detail = f"{prog.speed} · {prog.fps:.1f} fps"
                elapsed = max(1.0, time.monotonic() - encode_start)
                eta = (elapsed / max(prog.percent, 0.5)) * (100.0 - prog.percent) if prog.percent > 1 else 0
                text = (
                    f"⚙️ **{prog.pass_label}**\n"
                    f"`{progress_bar(prog.percent)}`\n"
                    f"├ **Velocidad:** `{prog.speed}` · **FPS:** `{prog.fps:.1f}`\n"
                    f"├ **Progreso:** `{human_duration(prog.out_time_sec)} / {human_duration(effective_dur)}`\n"
                    f"├ **Tamaño:** `{human_bytes(prog.current_size_bytes)}` · **ETA:** `{human_duration(eta)}`\n"
                    f"└ **Trabajo:** `{job.job_id}` · `{threads} hilos` (W#{worker_num})"
                )
                await updater.update(text, reply_markup=cancel_kb)

            encode_notes: list[str] = []
            output_path = await compress_video(
                media=media,
                output_dir=job_dir / "out",
                opts=job.options,
                threads=threads,
                cancel_event=job.cancel_event,
                on_progress=_on_encode_progress,
                register_proc=_reg_proc,
                external_sub_path=external_sub_path,
                notes_out=encode_notes,
            )

            output_size = output_path.stat().st_size
            out_media = await probe_media(output_path)
            elapsed_total = time.time() - (job.started_at or time.time())
            reduction_pct = ((input_size - output_size) / max(input_size, 1)) * 100.0

            metrics = await monitor.stop()
            logger.info(
                "Consumo trabajo %s (%s): RAM pico=%s (prom=%s) | CPU pico=%.1f%% (prom=%.1f%%) | Disco pico=%s",
                job.job_id,
                output_path.name,
                human_bytes(metrics.peak_ram_bytes),
                human_bytes(metrics.avg_ram_bytes),
                metrics.peak_cpu_pct,
                metrics.avg_cpu_pct,
                human_bytes(metrics.peak_disk_bytes),
            )

            codec_tag = job.options.codec_display_label()
            if not job.options.sample_duration:
                try:
                    await self.db.record_job_metrics(
                        job_id=job.job_id,
                        filename=output_path.name,
                        codec=codec_tag,
                        resolution=f"{out_media.width}x{out_media.height}",
                        input_bytes=input_size,
                        output_bytes=output_size,
                        duration_sec=out_media.duration,
                        elapsed_sec=elapsed_total,
                        peak_ram_bytes=metrics.peak_ram_bytes,
                        avg_ram_bytes=metrics.avg_ram_bytes,
                        peak_cpu_pct=metrics.peak_cpu_pct,
                        avg_cpu_pct=metrics.avg_cpu_pct,
                        peak_disk_bytes=metrics.peak_disk_bytes,
                    )
                except Exception:
                    logger.warning("No se pudieron guardar las métricas del trabajo %s", job.job_id, exc_info=True)

            if job.options.sample_duration:
                est_full_bytes = output_size * (media.duration / max(out_media.duration, 1.0))
                sample_summary = (
                    f"🎞 **Muestra Lista ({int(round(out_media.duration))}s)**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Peso muestra:** `{human_bytes(output_size)}`\n"
                    f"├ **Estimado completo:** `~{human_bytes(est_full_bytes)}` (orig: `{human_bytes(input_size)}`)\n"
                    f"├ **Calidad:** `{out_media.width}×{out_media.height}` · `{codec_tag}` · CRF `{job.options.crf}`\n"
                    f"├ **Consumo pico:** RAM `{human_bytes(metrics.peak_ram_bytes)}` · CPU `{metrics.peak_cpu_pct:.0f}%` · Disco `{human_bytes(metrics.peak_disk_bytes)}`\n"
                    f"└ **Tiempo:** `{human_duration(elapsed_total)}`\n\n"
                    "*(Tu panel de configuración sigue abierto arriba.)*"
                )
                await self._deliver_via_telegram(
                    job=job,
                    job_dir=job_dir,
                    output_path=output_path,
                    input_size=input_size,
                    output_size=output_size,
                    out_media=out_media,
                    reduction_pct=reduction_pct,
                    elapsed_total=elapsed_total,
                    updater=updater,
                    cancel_kb=cancel_kb,
                    custom_caption=sample_summary,
                    record_stats=False,
                    metrics=metrics,
                )
                outcome = "Completado con avisos" if collector.has_issues else "Completado"
                return

            await self._deliver_output(
                job=job,
                job_dir=job_dir,
                output_path=output_path,
                input_size=input_size,
                output_size=output_size,
                out_media=out_media,
                reduction_pct=reduction_pct,
                elapsed_total=elapsed_total,
                updater=updater,
                cancel_kb=cancel_kb,
                metrics=metrics,
                encode_notes=encode_notes,
                reg_proc=_reg_proc,
            )
            outcome = "Completado con avisos" if collector.has_issues else "Completado"

        except JobCancelledError:
            outcome = "Cancelado"
            await updater.update(f"🛑 **Trabajo `{job.job_id}` cancelado.** Archivos temporales limpiados.", force=True)
        except Exception as exc:
            outcome = "Fallido"
            fatal_error = f"{type(exc).__name__}: {exc}"
            logger.exception("Error procesando trabajo %s (fase=%s, archivo=%s)", job.job_id, job.phase, job.filename)
            logs_hint = "\n\n💡 *El Auto-Log se guardó y envió al dueño; también puedes usar `/logs`.*" if job.user_id == self.config.owner_id else ""
            await updater.update(
                f"❌ **Error en Trabajo `{job.job_id}`**\n"
                f"`{DIVIDER}`\n"
                f"├ **Fase:** `{job.phase}`\n"
                f"└ **Detalle:** `{str(exc)[:550]}`{logs_hint}",
                force=True,
            )
        finally:
            if metrics is None:
                with contextlib.suppress(Exception):
                    await monitor.stop()
            stop_job_capture(job.job_id, log_token)
            if (
                outcome in {"Completado", "Completado con avisos"}
                and job.dedup_key
                and not job.options.sample_duration
                and job.action_kind not in {"mediainfo", "screenshots_grid", "screenshots_hd"}
            ):
                with contextlib.suppress(Exception):
                    await self.db.record_processed_item(
                        item_key=job.dedup_key,
                        title=job.filename,
                        source_url=job.source_url or "",
                        file_size=input_size,
                        action_kind=job.action_kind,
                    )
            if outcome != "Cancelado":
                await self._send_auto_log_to_owner(job, collector, outcome, fatal_error)
            await asyncio.to_thread(shutil.rmtree, job_dir, True)
            if job.precomputed_dir is not None:
                await asyncio.to_thread(shutil.rmtree, job.precomputed_dir, True)
            if job.session_id and not job.keep_cached_source:
                await asyncio.to_thread(self.release_session_cache, job.session_id, job.job_id)
            if input_size >= 200 * 1024 * 1024 or job.options.codec == "libsvtav1":
                gc.collect()

    async def _deliver_output(
        self,
        job: CompressionJob,
        job_dir: Path,
        output_path: Path,
        input_size: int,
        output_size: int,
        out_media: MediaInfo,
        reduction_pct: float,
        elapsed_total: float,
        updater: ProgressUpdater,
        cancel_kb: Any,
        metrics: JobResourceMetrics | None = None,
        custom_summary: str | None = None,
        record_stats: bool = True,
        encode_notes: list[str] | None = None,
        reg_proc: Callable[[asyncio.subprocess.Process | None], None] | None = None,
    ) -> None:
        dump_id_raw = await self.db.get_setting("dump_chat_id", str(self.config.dump_chat_id or 0))
        dump_chat_id = int(dump_id_raw) if dump_id_raw.lstrip("-").isdigit() else 0
        can_use_premium = (
            output_size <= TELEGRAM_PREMIUM_MAX_UPLOAD_BYTES
            and self.user_session.is_connected
            and self.user_session.is_premium
            and (dump_chat_id != 0 or job.user_id == self.config.owner_id)
        )

        if output_size <= TELEGRAM_MAX_UPLOAD_BYTES:
            await self._deliver_via_telegram(
                job=job,
                job_dir=job_dir,
                output_path=output_path,
                input_size=input_size,
                output_size=output_size,
                out_media=out_media,
                reduction_pct=reduction_pct,
                elapsed_total=elapsed_total,
                updater=updater,
                cancel_kb=cancel_kb,
                custom_caption=custom_summary,
                record_stats=record_stats,
                metrics=metrics,
                encode_notes=encode_notes,
            )
            return

        if can_use_premium:
            await self._deliver_via_premium_account(
                job=job,
                job_dir=job_dir,
                output_path=output_path,
                input_size=input_size,
                output_size=output_size,
                out_media=out_media,
                reduction_pct=reduction_pct,
                elapsed_total=elapsed_total,
                dump_chat_id=dump_chat_id,
                updater=updater,
                cancel_kb=cancel_kb,
                custom_caption=custom_summary,
                record_stats=record_stats,
                metrics=metrics,
                encode_notes=encode_notes,
            )
            return

        is_splittable_video = (
            out_media.width > 0 and out_media.height > 0 and out_media.duration > 0
        )
        can_split = (
            await asyncio.to_thread(self.can_split_for_bytes, output_size, True)
            if is_splittable_video
            else False
        )

        if job.over_2gb_mode == "split" and can_split:
            await self._deliver_split_parts(
                job=job,
                job_dir=job_dir,
                source_path=output_path,
                input_size=input_size,
                total_output_size=output_size,
                out_media=out_media,
                reduction_pct=reduction_pct,
                elapsed_total=elapsed_total,
                updater=updater,
                cancel_kb=cancel_kb,
                reg_proc=reg_proc or (lambda _p: None),
                delete_source_after=(
                    job.local_source_path is None
                    and (not job.keep_cached_source or output_path.parent != (self.config.work_dir / "_cache" / (job.session_id or "")))
                ),
                metrics=metrics,
                encode_notes=encode_notes,
                record_stats=record_stats,
            )
            return

        if job.over_2gb_mode == "auto" and can_split:
            tok = secrets.token_hex(6)
            pending_dir = self.config.work_dir / f"_over2gb_{tok}"
            pending_dir.mkdir(parents=True, exist_ok=True)
            staged_path = pending_dir / output_path.name
            is_shared_cache = bool(
                job.local_source_path is not None
                or (
                    job.session_id
                    and str(output_path.resolve()).startswith(str((self.config.work_dir / "_cache").resolve()))
                )
            )
            if is_shared_cache:
                await asyncio.to_thread(shutil.copy2, output_path, staged_path)
            else:
                await asyncio.to_thread(shutil.move, str(output_path), str(staged_path))

            avail_now = await asyncio.to_thread(self._effective_free_bytes)
            est_parts = max(2, (output_size + (1820 * 1024 * 1024 - 1)) // (1820 * 1024 * 1024))
            self._pending_over2gb[tok] = PendingOver2GBDelivery(
                token=tok,
                user_id=job.user_id,
                chat_id=job.chat_id,
                status_message=job.status_message,
                pending_dir=pending_dir,
                output_path=staged_path,
                input_size=input_size,
                output_size=output_size,
                out_media=out_media,
                reduction_pct=reduction_pct,
                elapsed_total=elapsed_total,
                filename=job.filename,
                options=job.options.clone(),
                source_chat_id=job.source_message.chat.id if job.source_message else None,
                source_message_id=job.source_message.id if job.source_message else None,
                source_url=job.source_url,
                user_label=job.user_label,
                encode_notes=list(encode_notes or []),
                record_stats=record_stats,
            )
            await updater.update(
                f"📦 **Archivo >2 GB Listo (`{human_bytes(output_size)}`)**\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{staged_path.name[:56]}`\n"
                f"├ **Partes estimadas:** `~{est_parts}` partes de `<1.90 GB` (sin pérdida)\n"
                f"└ **Disco disponible:** `{human_bytes(avail_now)}` · Elige cómo recibirlo:",
                reply_markup=build_over2gb_choice_keyboard(tok),
                force=True,
            )
            return

        await self._deliver_via_link(
            job=job,
            output_path=output_path,
            input_size=input_size,
            output_size=output_size,
            out_media=out_media,
            reduction_pct=reduction_pct,
            elapsed_total=elapsed_total,
            updater=updater,
            cancel_kb=cancel_kb,
            metrics=metrics,
            encode_notes=encode_notes,
        )

    async def _deliver_split_parts(
        self,
        job: CompressionJob,
        job_dir: Path,
        source_path: Path,
        input_size: int,
        total_output_size: int,
        out_media: MediaInfo,
        reduction_pct: float,
        elapsed_total: float,
        updater: ProgressUpdater,
        cancel_kb: Any,
        reg_proc: Callable[[asyncio.subprocess.Process | None], None],
        delete_source_after: bool = True,
        metrics: JobResourceMetrics | None = None,
        encode_notes: list[str] | None = None,
        record_stats: bool = True,
    ) -> None:
        job.phase = "Dividiendo en partes (<1.9 GB)"
        job.progress_pct = 0.0
        await updater.update(
            f"✂️ **Dividiendo Video (<1.90 GB) sin pérdida**\n"
            f"`{DIVIDER}`\n"
            f"├ **Archivo:** `{source_path.name[:56]}`\n"
            f"└ **Peso total:** `{human_bytes(total_output_size)}` · Segmentando con `-c copy`...",
            reply_markup=cancel_kb,
            force=True,
        )

        parts = await split_video_for_telegram(
            source_path=source_path,
            duration=out_media.duration,
            out_dir=job_dir / "parts",
            cancel_event=job.cancel_event,
            register_proc=reg_proc,
            max_part_bytes=TELEGRAM_MAX_UPLOAD_BYTES,
            target_part_bytes=1820 * 1024 * 1024,
            custom_name=job.options.custom_output_name,
            delete_source_after=delete_source_after,
        )

        target_chat_id, target_title, is_ext_ch = await self._resolve_delivery_target(job)
        last_sent_msg: Any = None
        fallback_note = ""
        total_parts = len(parts)
        for idx, part_path in enumerate(parts, start=1):
            if job.cancel_event.is_set():
                raise JobCancelledError("Subida cancelada.")
            part_size = part_path.stat().st_size
            part_media = await probe_media(part_path)
            thumb_path = await self._prepare_thumbnail(
                job.user_id, part_path, part_media.duration, job_dir / f"thumb_{idx}"
            )
            job.phase = f"Subiendo Parte {idx}/{total_parts}"
            up_start = time.monotonic()

            async def _part_progress(current: int, total: int, _idx: int = idx, _start: float = up_start) -> None:
                if job.cancel_event.is_set():
                    raise JobCancelledError("Subida cancelada.")
                elapsed = max(0.5, time.monotonic() - _start)
                speed_bps = current / elapsed
                pct = (current / max(total, 1)) * 100.0
                job.progress_pct = pct
                job.progress_detail = f"P{_idx}/{total_parts} · {human_bytes(speed_bps)}/s"
                eta = (total - current) / max(speed_bps, 1.0)
                await updater.update(
                    f"⬆️ **Subiendo Parte `{_idx}/{total_parts}`**\n"
                    f"`{progress_bar(pct)}`\n"
                    f"├ **Archivo:** `{part_path.name[:50]}`\n"
                    f"├ **Subido:** `{human_bytes(current)}` / `{human_bytes(total)}`\n"
                    f"└ **Velocidad:** `{human_bytes(speed_bps)}/s` · **ETA:** `{human_duration(eta)}`",
                    reply_markup=cancel_kb,
                )

            await updater.update(
                f"📦 **Subiendo Parte `{idx}/{total_parts}`**\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{part_path.name[:56]}`\n"
                f"└ **Peso:** `{human_bytes(part_size)}` · Duración `{human_duration(part_media.duration)}`",
                reply_markup=cancel_kb,
                force=True,
            )

            try:
                last_sent_msg = await fast_send_video_or_doc(
                    client=self.client,
                    chat_id=target_chat_id,
                    file_path=part_path,
                    duration=int(round(part_media.duration)),
                    width=part_media.width,
                    height=part_media.height,
                    thumb_path=thumb_path,
                    caption=f"📦 Parte {idx}/{total_parts} · {human_bytes(part_size)} · {human_duration(part_media.duration)}",
                    send_as_doc=True,
                    cancel_event=job.cancel_event,
                    on_progress=_part_progress,
                    workers=self.config.fast_transfer_workers,
                )
            except JobCancelledError:
                raise
            except Exception as exc:
                if not is_ext_ch:
                    raise
                logger.warning("Fallo enviando parte al canal destino %s (%s); usando DM.", target_chat_id, exc)
                is_ext_ch = False
                target_chat_id = job.chat_id
                fallback_note = "\n⚠️ *No pude publicar en tu canal; enviado aquí.*"
                last_sent_msg = await fast_send_video_or_doc(
                    client=self.client,
                    chat_id=job.chat_id,
                    file_path=part_path,
                    duration=int(round(part_media.duration)),
                    width=part_media.width,
                    height=part_media.height,
                    thumb_path=thumb_path,
                    caption=f"📦 Parte {idx}/{total_parts} · {human_bytes(part_size)} · {human_duration(part_media.duration)}",
                    send_as_doc=True,
                    cancel_event=job.cancel_event,
                    on_progress=_part_progress,
                    workers=self.config.fast_transfer_workers,
                )
            with contextlib.suppress(OSError):
                part_path.unlink()

        if record_stats:
            await self.db.record_job_completion(input_size, total_output_size, delivered_via_link=False)
        with contextlib.suppress(Exception):
            await job.status_message.delete()

        notes_line = (
            f"├ **Motor Pro:** `{' · '.join(encode_notes)}`\n"
            if encode_notes
            else ""
        )
        usage_line = (
            f"├ **Consumo pico:** RAM `{human_bytes(metrics.peak_ram_bytes)}` · CPU `{metrics.peak_cpu_pct:.0f}%` · Disco `{human_bytes(metrics.peak_disk_bytes)}`\n"
            if metrics is not None
            else ""
        )
        sign = "-" if reduction_pct >= 0 else "+"
        weight_line = (
            f"├ **Peso:** `{human_bytes(total_output_size)}`\n"
            if input_size == total_output_size
            else f"├ **Peso:** `{human_bytes(input_size)}` → `{human_bytes(total_output_size)}` (`{sign}{abs(reduction_pct):.1f}%`)\n"
        )
        dest_line = self._channel_delivery_line(is_ext_ch, target_chat_id, target_title, last_sent_msg)
        await self.client.send_message(
            job.chat_id,
            f"📱 **Entrega en `{total_parts}` Partes Completada**\n"
            f"`{DIVIDER}`\n"
            f"├ **Archivo base:** `{source_path.name[:64]}`\n"
            f"{weight_line}"
            f"├ **Video:** `{out_media.width}×{out_media.height}` · `{human_duration(out_media.duration)}` (`Documento · Reproductor MX`)\n"
            f"{dest_line}"
            f"{notes_line}"
            f"{usage_line}"
            f"└ **Tiempo total:** `{human_duration(elapsed_total)}`{fallback_note}",
            disable_web_page_preview=True,
        )

    async def _deliver_raw_stream_parts(
        self,
        job: CompressionJob,
        job_dir: Path,
        source_path: Path,
        input_size: int,
        updater: ProgressUpdater,
        cancel_kb: Any,
        metrics: JobResourceMetrics | None = None,
        target: Literal["telegram", "gofile"] = "telegram",
    ) -> None:
        part_bytes = RAW_STREAM_PART_BYTES
        total_parts = max(1, math.ceil(input_size / part_bytes))
        pad_w = max(3, len(str(total_parts)))
        orig_name = source_path.name
        global_hasher = hashlib.sha256()
        total_verified_bytes = 0
        # (part_name, chunk_len, sha256_hex, url, provider)
        gofile_links: list[tuple[str, int, str, str, str]] = []
        raw_target_chat_id, target_title, is_ext_ch = await self._resolve_delivery_target(job)
        last_raw_msg: Any = None
        fallback_note = ""
        if target == "telegram":
            last_raw_chat_id = raw_target_chat_id
        else:
            last_raw_chat_id = job.chat_id

        for idx in range(1, total_parts + 1):
            if job.cancel_event.is_set():
                raise JobCancelledError("Envío en partes cancelado.")
            if not source_path.is_file():
                raise RuntimeError("El archivo original desapareció antes de terminar.")

            offset = (idx - 1) * part_bytes
            chunk_len = min(part_bytes, input_size - offset)
            part_name = f"{orig_name}.{idx:0{pad_w}d}"
            part_path = job_dir / part_name

            avail_now = await asyncio.to_thread(self._effective_free_bytes)
            need_now = chunk_len + (100 * 1024 * 1024)
            if avail_now < need_now:
                raise RuntimeError(
                    f"Espacio libre insuficiente para preparar la parte {idx}/{total_parts} "
                    f"(libre: {human_bytes(avail_now)}, necesario: {human_bytes(need_now)}). "
                    "El archivo original se conservó intacto."
                )

            job.phase = f"Preparando Parte {idx}/{total_parts}"
            job.progress_pct = 0.0
            slice_t0 = time.monotonic()

            async def _slice_progress(
                written: int, total_c: int, _idx: int = idx, _name: str = part_name, _t0: float = slice_t0
            ) -> None:
                if job.cancel_event.is_set():
                    raise JobCancelledError("Envío en partes cancelado.")
                el = max(0.2, time.monotonic() - _t0)
                spd = written / el
                pct = (written / max(total_c, 1)) * 100.0
                job.progress_pct = pct
                job.progress_detail = f"Cortando {_idx}/{total_parts} · {human_bytes(spd)}/s"
                await updater.update(
                    f"✂️ **Preparando Parte `{_idx}/{total_parts}` → {target_label}**\n"
                    f"`{progress_bar(pct)}`\n"
                    f"├ **Segmento:** `{_name[:52]}`\n"
                    f"├ **Leído + SHA-256:** `{human_bytes(written)}` / `{human_bytes(total_c)}`\n"
                    f"└ **Disco:** `{human_bytes(spd)}/s` · Original intacto hasta finalizar",
                    reply_markup=cancel_kb,
                )

            try:
                await updater.update(
                    f"✂️ **Preparando Parte `{idx}/{total_parts}` → {target_label}**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Segmento:** `{part_name[:56]}`\n"
                    f"└ **Tamaño tramo:** `{human_bytes(chunk_len)}` · Extrayendo y calculando SHA-256...",
                    reply_markup=cancel_kb,
                    force=True,
                )
                _, part_sha = await copy_file_slice(
                    source_path=source_path,
                    dest_path=part_path,
                    offset=offset,
                    length=chunk_len,
                    cancel_event=job.cancel_event,
                    on_progress=_slice_progress,
                    global_hasher=global_hasher,
                )

                job.phase = f"Subiendo Parte {idx}/{total_parts} ({target_label})"
                job.progress_pct = 0.0
                up_start = time.monotonic()

                async def _up_progress(
                    current: int, total: int, _idx: int = idx, _name: str = part_name, _start: float = up_start
                ) -> None:
                    if job.cancel_event.is_set():
                        raise JobCancelledError("Subida cancelada.")
                    elapsed = max(0.5, time.monotonic() - _start)
                    speed_bps = current / elapsed
                    pct = (current / max(total, 1)) * 100.0
                    eta = (total - current) / max(speed_bps, 1.0)
                    job.progress_pct = pct
                    job.progress_detail = f"P{_idx}/{total_parts} ({target_label}) · {human_bytes(speed_bps)}/s"
                    await updater.update(
                        f"⬆️ **Subiendo Parte `{_idx}/{total_parts}` → {target_label}**\n"
                        f"`{progress_bar(pct)}`\n"
                        f"├ **Archivo:** `{_name[:52]}`\n"
                        f"├ **Subido:** `{human_bytes(current)}` / `{human_bytes(total)}`\n"
                        f"└ **Velocidad:** `{human_bytes(speed_bps)}/s` · **ETA:** `{human_duration(eta)}`",
                        reply_markup=cancel_kb,
                    )

                await updater.update(
                    f"📦 **Subiendo Parte `{idx}/{total_parts}` → {target_label}**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Archivo:** `{part_name[:56]}`\n"
                    f"├ **SHA-256:** `{part_sha[:24]}…`\n"
                    f"└ **Peso:** `{human_bytes(chunk_len)}` · Se borrará este temporal al completar...",
                    reply_markup=cancel_kb,
                    force=True,
                )

                if target == "gofile":
                    res = await upload_large_file(
                        file_path=part_path,
                        preferred_provider="gofile",
                        config=self.config,
                        direct_store=self.direct_store,
                        cancel_event=job.cancel_event,
                        on_progress=_up_progress,
                    )
                    gofile_links.append((part_name, chunk_len, part_sha, res.url, res.provider))
                else:
                    try:
                        last_raw_msg = await fast_send_video_or_doc(
                            client=self.client,
                            chat_id=last_raw_chat_id,
                            file_path=part_path,
                            duration=0,
                            width=0,
                            height=0,
                            thumb_path=None,
                            caption=(
                                f"🧩 Parte {idx}/{total_parts} · {part_name}\n"
                                f"📦 {human_bytes(chunk_len)} · SHA-256: {part_sha}"
                            ),
                            send_as_doc=True,
                            cancel_event=job.cancel_event,
                            on_progress=_up_progress,
                            workers=self.config.fast_transfer_workers,
                        )
                    except JobCancelledError:
                        raise
                    except Exception as exc:
                        if not is_ext_ch:
                            raise
                        logger.warning("Fallo enviando parte raw al canal %s (%s); usando DM.", last_raw_chat_id, exc)
                        is_ext_ch = False
                        last_raw_chat_id = job.chat_id
                        fallback_note = "\n⚠️ *No pude publicar en tu canal; enviado aquí.*"
                        last_raw_msg = await fast_send_video_or_doc(
                            client=self.client,
                            chat_id=job.chat_id,
                            file_path=part_path,
                            duration=0,
                            width=0,
                            height=0,
                            thumb_path=None,
                            caption=(
                                f"🧩 Parte {idx}/{total_parts} · {part_name}\n"
                                f"📦 {human_bytes(chunk_len)} · SHA-256: {part_sha}"
                            ),
                            send_as_doc=True,
                            cancel_event=job.cancel_event,
                            on_progress=_up_progress,
                            workers=self.config.fast_transfer_workers,
                        )
                total_verified_bytes += chunk_len
            finally:
                with contextlib.suppress(OSError):
                    part_path.unlink(missing_ok=True)

        if total_verified_bytes != input_size:
            raise RuntimeError(
                f"Verificación final fallida ({total_verified_bytes} != {input_size} bytes); el original no fue eliminado."
            )
        global_sha = global_hasher.hexdigest()

        # Solo tras confirmar 100% de las partes y bytes, liberar el original
        deleted_orig = False
        with contextlib.suppress(OSError):
            source_path.unlink(missing_ok=True)
            deleted_orig = not source_path.exists()

        await self.db.record_job_completion(
            input_size, input_size, delivered_via_link=(target == "gofile")
        )
        with contextlib.suppress(Exception):
            await job.status_message.delete()

        elapsed_total = time.time() - (job.started_at or time.time())
        clean_note = (
            "Archivo original eliminado (espacio liberado)"
            if deleted_orig
            else "No se pudo borrar el original"
        )
        usage_line = (
            f"├ **Consumo pico:** RAM `{human_bytes(metrics.peak_ram_bytes)}` · CPU `{metrics.peak_cpu_pct:.0f}%` · Disco `{human_bytes(metrics.peak_disk_bytes)}`\n"
            if metrics is not None
            else ""
        )

        if target == "gofile":
            header = (
                f"☁️ **Entrega en `{total_parts}` Partes GoFile Completada**\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{orig_name[:64]}`\n"
                f"├ **Peso total:** `{human_bytes(input_size)}` · **Partes:** `{total_parts}` (`≤ 1.85 GiB` c/u)\n"
                f"├ **SHA-256 Global:** `{global_sha}`\n"
                f"├ **Limpieza:** `{clean_note}`\n"
                f"{usage_line}"
                f"├ **Tiempo total:** `{human_duration(elapsed_total)}`\n"
                f"└ **Unir y verificar:** `cat \"{orig_name}\".* > \"{orig_name}\"` · `sha256sum`\n\n"
            )
            link_lines = [
                f"{i}. `{p_name}` (`{human_bytes(p_len)}`)\n"
                f"   🔗 {p_url} *(via {p_prov})*\n"
                f"   🔐 `SHA-256: {p_sha}`"
                for i, (p_name, p_len, p_sha, p_url, p_prov) in enumerate(gofile_links, start=1)
            ]
            full_msg = header + "\n".join(link_lines)
            if len(full_msg) <= 3900:
                await self.client.send_message(
                    job.chat_id,
                    full_msg,
                    disable_web_page_preview=True,
                )
            else:
                safe_stem = orig_name[:50].rstrip(". ") or "archivo"
                txt_path = job_dir / f"{safe_stem}_enlaces_sha256.txt"
                plain_lines = [
                    f"Archivo: {orig_name} ({human_bytes(input_size)})",
                    f"SHA-256 Global: {global_sha}",
                    "",
                ]
                for i, (p_name, p_len, p_sha, p_url, p_prov) in enumerate(gofile_links, start=1):
                    plain_lines.append(f"{i}. {p_name} ({human_bytes(p_len)}) [{p_prov}]")
                    plain_lines.append(f"   URL: {p_url}")
                    plain_lines.append(f"   SHA-256: {p_sha}")
                txt_path.write_text("\n".join(plain_lines), encoding="utf-8")
                await self.client.send_document(
                    chat_id=job.chat_id,
                    document=str(txt_path),
                    caption=(
                        f"☁️ {total_parts} Partes GoFile · {orig_name[:48]}\n"
                        f"SHA-256 Global: {global_sha}"
                    ),
                )
                with contextlib.suppress(OSError):
                    txt_path.unlink(missing_ok=True)
            return

        dest_line = self._channel_delivery_line(is_ext_ch, last_raw_chat_id, target_title, last_raw_msg)
        split_summary = (
            f"🧩 **Entrega en `{total_parts}` Partes Telegram Completada**\n"
            f"`{DIVIDER}`\n"
            f"├ **Archivo:** `{orig_name[:64]}`\n"
            f"├ **Peso total:** `{human_bytes(input_size)}` · **Partes:** `{total_parts}` (`≤ 1.85 GiB` c/u)\n"
            f"├ **SHA-256 Global:** `{global_sha}`\n"
            f"├ **Limpieza:** `{clean_note}`\n"
            f"{dest_line}"
            f"{usage_line}"
            f"├ **Tiempo total:** `{human_duration(elapsed_total)}`\n"
            f"└ **Unir y verificar:** `7-Zip` / `WinRAR` o `cat \"{orig_name}\".* > \"{orig_name}\"`{fallback_note}"
        )
        split_summary = self._sanitize_summary_for_user(split_summary, job.user_id)
        await self.client.send_message(
            job.chat_id,
            split_summary,
            disable_web_page_preview=True,
        )

    async def _deliver_via_premium_account(
        self,
        job: CompressionJob,
        job_dir: Path,
        output_path: Path,
        input_size: int,
        output_size: int,
        out_media: MediaInfo,
        reduction_pct: float,
        elapsed_total: float,
        dump_chat_id: int,
        updater: ProgressUpdater,
        cancel_kb: Any,
        custom_caption: str | None = None,
        record_stats: bool = True,
        metrics: JobResourceMetrics | None = None,
        encode_notes: list[str] | None = None,
    ) -> None:
        assert self.user_session.client is not None
        job.phase = "Preparando subida (Premium)"
        job.progress_pct = 0.0

        await updater.update(
            f"⭐ **Preparando Subida (Premium)**\n"
            f"`{DIVIDER}`\n"
            f"├ **Archivo:** `{output_path.name[:56]}`\n"
            f"└ **Peso:** `{human_bytes(output_size)}` · Generando miniatura y conectando sesión...",
            reply_markup=cancel_kb,
            force=True,
        )

        thumb_path = await self._prepare_thumbnail(
            job.user_id, output_path, out_media.duration, job_dir
        )

        job.phase = "Subiendo (Premium)"
        up_start = time.monotonic()

        async def _up_progress(current: int, total: int) -> None:
            if job.cancel_event.is_set():
                raise JobCancelledError("Subida cancelada.")
            elapsed = max(0.5, time.monotonic() - up_start)
            speed_bps = current / elapsed
            pct = (current / max(total, 1)) * 100.0
            job.progress_pct = pct
            job.progress_detail = f"{human_bytes(speed_bps)}/s"
            eta = (total - current) / max(speed_bps, 1.0)
            await updater.update(
                f"⭐ **Subiendo (Premium 2–4 GB)**\n"
                f"`{progress_bar(pct)}`\n"
                f"├ **Subido:** `{human_bytes(current)}` / `{human_bytes(total)}`\n"
                f"└ **Velocidad:** `{human_bytes(speed_bps)}/s` · **ETA:** `{human_duration(eta)}`",
                reply_markup=cancel_kb,
            )
        orig_caption = (
            safe_caption(job.source_message.caption)
            if job.source_message and job.source_message.caption
            else ""
        )
        if custom_caption is not None:
            summary_msg = custom_caption
        else:
            sign = "-" if reduction_pct >= 0 else "+"
            notes_line = (
                f"├ **Motor Pro:** `{' · '.join(encode_notes)}`\n"
                if encode_notes
                else ""
            )
            usage_line = (
                f"├ **Consumo pico:** RAM `{human_bytes(metrics.peak_ram_bytes)}` · CPU `{metrics.peak_cpu_pct:.0f}%` · Disco `{human_bytes(metrics.peak_disk_bytes)}`\n"
                if metrics is not None
                else ""
            )
            summary_msg = (
                f"✅ **Compresión Completada (Premium)**\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{output_path.name[:72]}`\n"
                f"├ **Peso:** `{human_bytes(input_size)}` → `{human_bytes(output_size)}` (`{sign}{abs(reduction_pct):.1f}%`)\n"
                f"├ **Video:** `{out_media.width}×{out_media.height}` · `{job.options.codec_display_label()}` · `{human_duration(out_media.duration)}`\n"
                f"{notes_line}"
                f"{usage_line}"
                f"└ **Tiempo total:** `{human_duration(elapsed_total)}`"
            )
            summary_msg = self._sanitize_summary_for_user(summary_msg, job.user_id)

        target_peer: int | str = dump_chat_id if dump_chat_id != 0 else "me"
        send_as_doc = job.options.send_as_document or output_path.suffix.lower() == ".mkv"

        sent_msg = await fast_send_video_or_doc(
            client=self.user_session.client,
            chat_id=target_peer,
            file_path=output_path,
            duration=int(round(out_media.duration)),
            width=out_media.width,
            height=out_media.height,
            thumb_path=thumb_path,
            caption=orig_caption,
            send_as_doc=send_as_doc,
            cancel_event=job.cancel_event,
            on_progress=_up_progress,
            workers=self.config.fast_transfer_workers,
        )

        target_chat_id, target_title, is_ext_ch = await self._resolve_delivery_target(job)
        if dump_chat_id != 0:
            copied_msg: Any = None
            fallback_note = ""
            try:
                copied_msg = await self.client.copy_message(
                    chat_id=target_chat_id,
                    from_chat_id=dump_chat_id,
                    message_id=sent_msg.id,
                )
            except Exception as exc:
                if not is_ext_ch:
                    raise
                logger.warning("Fallo copiando Premium al canal destino %s (%s); usando DM.", target_chat_id, exc)
                is_ext_ch = False
                target_chat_id = job.chat_id
                fallback_note = "\n⚠️ *No pude publicar en tu canal; enviado aquí.*"
                copied_msg = await self.client.copy_message(
                    chat_id=job.chat_id,
                    from_chat_id=dump_chat_id,
                    message_id=sent_msg.id,
                )
            with contextlib.suppress(Exception):
                await job.status_message.delete()
            dest_line = self._channel_delivery_line(is_ext_ch, target_chat_id, target_title, copied_msg)
            final_summary = self._inject_channel_line(summary_msg, dest_line) + fallback_note
            await self.client.send_message(job.chat_id, final_summary, disable_web_page_preview=True)
        else:
            await updater.update(
                f"⭐ **Enviado a Mensajes Guardados**\n\n{summary_msg}",
                force=True,
            )

        if record_stats:
            await self.db.record_job_completion(input_size, output_size, delivered_via_link=False)

    def _unique_workspace_file(self, filename: str) -> Path:
        root = self.config.workspace_dir.resolve()
        root.mkdir(parents=True, exist_ok=True)
        clean = "".join(c if c.isalnum() or c in " -_.()[]" else "_" for c in (filename or "archivo.bin")).strip(" .") or "archivo.bin"
        candidate = root / clean[:100]
        if not candidate.exists():
            return candidate
        stem = candidate.stem[:84]
        suffix = candidate.suffix
        for idx in range(1, 100):
            alt = root / f"{stem}_{idx}{suffix}"
            if not alt.exists():
                return alt
        return root / f"{stem}_{secrets.token_hex(3)}{suffix}"

    async def _process_torrent_job(
        self,
        job: CompressionJob,
        job_dir: Path,
        updater: ProgressUpdater,
        cancel_kb: Any,
        monitor: JobResourceMonitor,
        reg_proc: Callable[[asyncio.subprocess.Process | None], None],
    ) -> None:
        bt_source: str | Path
        in_dir = job_dir / "in"
        in_dir.mkdir(parents=True, exist_ok=True)

        if job.source_message is not None:
            job.phase = "Descargando .torrent"
            bt_source = await fast_download_media(
                client=self.client,
                message=job.source_message,
                dest_path=in_dir / (Path(job.filename).name or "source.torrent"),
                cancel_event=job.cancel_event,
                workers=self.config.fast_transfer_workers,
            )
        elif job.source_url and not is_magnet_link(job.source_url):
            job.phase = "Descargando .torrent"
            bt_source = await download_from_url(
                url=job.source_url,
                dest_dir=in_dir,
                max_allowed_bytes=32 * 1024 * 1024,
                cancel_event=job.cancel_event,
                gofile_token=self.config.gofile_token,
                expect_video=False,
                pre_resolved_host=job.resolved_host,
            )
        else:
            bt_source = job.source_url or ""

        torrent_out = job_dir / "bt_data"
        monitor.add_watch_path(torrent_out)
        dl_start = time.monotonic()

        async def _bt_stage(stage: str, name: str, total_b: int) -> None:
            if stage == "metadata":
                job.phase = "Metadatos P2P"
                await updater.update(
                    f"🧲 **Conectando a Red P2P (Magnet)**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Nombre:** `{name[:56]}`\n"
                    f"└ Buscando pares y metadatos...",
                    reply_markup=cancel_kb,
                    force=True,
                )
            elif stage == "downloading":
                job.phase = "Descargando Torrent"
                await updater.update(
                    f"🧲 **Descargando Torrent**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Nombre:** `{name[:56]}`\n"
                    f"└ **Tamaño:** `{human_bytes(total_b) if total_b else 'Desconocido'}`",
                    reply_markup=cancel_kb,
                    force=True,
                )

        async def _bt_progress(done: int, wanted: int, rate: float, peers: int, seeds: int) -> None:
            pct = (done / wanted * 100.0) if wanted > 0 else 0.0
            job.progress_pct = pct
            job.progress_detail = f"{human_bytes(rate)}/s · P:{peers}/S:{seeds}"
            eta = ((wanted - done) / max(rate, 1.0)) if wanted > done and rate > 0 else 0.0
            await updater.update(
                f"🧲 **Descargando Torrent**\n"
                f"`{progress_bar(pct)}`\n"
                f"├ **Progreso:** `{human_bytes(done)}` / `{human_bytes(wanted) if wanted else '?'}`\n"
                f"├ **Velocidad:** `{human_bytes(rate)}/s` · **ETA:** `{human_duration(eta)}`\n"
                f"└ **Pares:** `{peers}` · **Semillas:** `{seeds}`",
                reply_markup=cancel_kb,
            )

        res: TorrentDownloadResult = await download_torrent_or_magnet(
            source=bt_source,
            dest_dir=torrent_out,
            get_free_bytes=self._effective_free_bytes,
            cancel_event=job.cancel_event,
            on_progress=_bt_progress,
            on_stage=_bt_stage,
        )

        elapsed_total = time.time() - (job.started_at or time.time())
        metrics = await monitor.stop()

        if len(res.files) > 1:
            if len(res.files) > 6:
                ws_folder = unique_dest_dir(self.config.workspace_dir.resolve(), res.name)
                await asyncio.to_thread(shutil.move, str(res.root_dir), str(ws_folder))
                rel = ws_folder.relative_to(self.config.workspace_dir.resolve()).as_posix()
                ls_kb = InlineKeyboardMarkup(
                    [[InlineKeyboardButton("📂 Explorar en /ls", callback_data="ls:openroot")]]
                )
                await updater.update(
                    f"🧲 **Torrent Multi-Archivo Guardado en `/ls`**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Carpeta:** `{rel[:60]}`\n"
                    f"├ **Archivos:** `{len(res.files)}` (`{human_bytes(res.total_bytes)}`)\n"
                    f"└ **Tiempo:** `{human_duration(elapsed_total)}` · Usa `/ls` para descomprimir, comprimir o enviar.",
                    reply_markup=ls_kb,
                    force=True,
                )
                return

            total_f = len(res.files)
            for idx, fpath in enumerate(res.files, start=1):
                if job.cancel_event.is_set():
                    raise JobCancelledError("Trabajo cancelado.")
                fsize = fpath.stat().st_size
                try:
                    fmedia = await probe_media(fpath)
                except Exception:
                    fmedia = MediaInfo(
                        path=fpath,
                        file_size=fsize,
                        duration=0.0,
                        width=0,
                        height=0,
                        video_codec="",
                        fps=0.0,
                        bitrate_kbps=0,
                    )
                job.options.send_as_document = True
                summary_i = (
                    f"🧲 **Torrent ({idx}/{total_f})**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Archivo:** `{fpath.name[:68]}`\n"
                    f"├ **Peso:** `{human_bytes(fsize)}`\n"
                    f"└ **Torrent:** `{res.name[:56]}`"
                )
                await self._deliver_output(
                    job=job,
                    job_dir=job_dir / f"bt_part_{idx}",
                    output_path=fpath,
                    input_size=fsize,
                    output_size=fsize,
                    out_media=fmedia,
                    reduction_pct=0.0,
                    elapsed_total=elapsed_total,
                    updater=updater,
                    cancel_kb=cancel_kb,
                    metrics=metrics,
                    custom_summary=summary_i,
                    record_stats=False,
                    reg_proc=reg_proc,
                )
            return

        single_file = res.files[0]
        single_size = single_file.stat().st_size
        try:
            media = await probe_media(single_file)
        except Exception:
            media = MediaInfo(
                path=single_file,
                file_size=single_size,
                duration=0.0,
                width=0,
                height=0,
                video_codec="",
                fps=0.0,
                bitrate_kbps=0,
            )
        job.options.send_as_document = True
        is_vid = media.width > 0 and media.height > 0 and single_file.suffix.lower() in {".mp4", ".mkv", ".mov", ".webm", ".m4v", ".avi"}
        media_line = (
            f"├ **Video:** `{media.width}×{media.height}` · `{media.video_codec.upper()}` · `{human_duration(media.duration)}` (`Documento`)\n"
            if is_vid
            else "├ **Tipo:** `Archivo Torrent (Documento)`\n"
        )
        bt_summary = (
            f"🧲 **Leech Torrent Completado**\n"
            f"`{DIVIDER}`\n"
            f"├ **Archivo:** `{single_file.name[:72]}`\n"
            f"├ **Peso:** `{human_bytes(single_size)}`\n"
            f"{media_line}"
            f"├ **Consumo pico:** RAM `{human_bytes(metrics.peak_ram_bytes)}` · CPU `{metrics.peak_cpu_pct:.0f}%` · Disco `{human_bytes(metrics.peak_disk_bytes)}`\n"
            f"└ **Tiempo total:** `{human_duration(elapsed_total)}`"
        )
        await self._deliver_output(
            job=job,
            job_dir=job_dir,
            output_path=single_file,
            input_size=single_size,
            output_size=single_size,
            out_media=media,
            reduction_pct=0.0,
            elapsed_total=elapsed_total,
            updater=updater,
            cancel_kb=cancel_kb,
            metrics=metrics,
            custom_summary=bt_summary,
            record_stats=False,
            reg_proc=reg_proc,
        )

    async def _download_source(
        self,
        job: CompressionJob,
        job_dir: Path,
        updater: ProgressUpdater,
        cancel_kb: Any,
    ) -> Path:
        if job.local_source_path is not None:
            if not job.local_source_path.exists():
                raise RuntimeError(f"El archivo `{job.local_source_path.name}` ya no existe en /ls.")
            return job.local_source_path

        # Extracción directa de audio desde URL sin caché previo: bajar solo audio sin contaminar caché de video
        if (
            job.action_kind in {"extract_opus", "extract_mp3"}
            and job.source_url
            and not job.source_is_direct
            and not self.has_cached_source(job.session_id)
        ):
            return await self._perform_download(job, job_dir / "in", updater, cancel_kb)

        if job.session_id:
            lock = self._cache_locks.setdefault(job.session_id, asyncio.Lock())
            async with lock:
                cached = self._session_cache.get(job.session_id)
                if cached is not None and cached.exists() and cached.stat().st_size > 0:
                    self._session_cache_ts[job.session_id] = time.time()
                    logger.debug("Reutilizando video desde caché de sesión %s: %s", job.session_id, cached.name)
                    await updater.update(
                        f"⚡ **Video Listo en Caché Local**\n"
                        f"`{DIVIDER}`\n"
                        f"├ **Archivo:** `{cached.name[:56]}`\n"
                        f"└ Sin re-descargar · iniciando `{job.action_badge}`...",
                        reply_markup=cancel_kb,
                        force=True,
                    )
                    return cached

                cache_dir = self.config.work_dir / "_cache" / job.session_id
                cache_dir.mkdir(parents=True, exist_ok=True)
                downloaded = await self._perform_download(job, cache_dir, updater, cancel_kb)
                self._session_cache[job.session_id] = downloaded
                self._session_cache_ts[job.session_id] = time.time()
                return downloaded

        return await self._perform_download(job, job_dir / "in", updater, cancel_kb)

    async def _perform_download(
        self,
        job: CompressionJob,
        dest_dir: Path,
        updater: ProgressUpdater,
        cancel_kb: Any,
    ) -> Path:
        dl_start = time.monotonic()

        async def _dl_progress(current: int, total: int) -> None:
            if job.cancel_event.is_set():
                raise JobCancelledError("Descarga cancelada.")
            elapsed = max(0.5, time.monotonic() - dl_start)
            speed_bps = current / elapsed
            pct = (current / total * 100.0) if total > 0 else 0.0
            job.progress_pct = pct
            job.progress_detail = f"{human_bytes(speed_bps)}/s"
            eta = ((total - current) / max(speed_bps, 1.0)) if total > current else 0.0
            bar_str = progress_bar(pct) if total > 0 else f"Descargados {human_bytes(current)}"
            dl_title = (
                "🎵 **Descargando Audio Directo**"
                if job.action_kind in {"extract_opus", "extract_mp3"} and job.source_url and not job.source_is_direct
                else (
                    "⬇️ **Descargando Archivo (Leech)**"
                    if job.action_kind == "download_only"
                    else "⬇️ **Descargando Video**"
                )
            )
            await updater.update(
                f"{dl_title}\n"
                f"`{bar_str}`\n"
                f"├ **Progreso:** `{human_bytes(current)}` / `{human_bytes(total) if total else 'Desc.'}`\n"
                f"└ **Velocidad:** `{human_bytes(speed_bps)}/s` · **ETA:** `{human_duration(eta)}`",
                reply_markup=cancel_kb,
            )

        async def _dl_stage(stage: str) -> None:
            if stage == "merging":
                job.phase = "Fusionando pistas"
                await updater.update(
                    f"🔄 **Fusionando Video y Audio**\n"
                    f"`{DIVIDER}`\n"
                    f"└ Uniendo pistas descargadas en el contenedor final...",
                    reply_markup=cancel_kb,
                    force=True,
                )
            elif stage == "remuxing":
                job.phase = "Ensamblando video"
                await updater.update(
                    f"🔄 **Ensamblando Archivo Final**\n"
                    f"`{DIVIDER}`\n"
                    f"└ Empaquetando audio/subtítulos en el contenedor...",
                    reply_markup=cancel_kb,
                    force=True,
                )

        if job.source_url:
            effective_free = await asyncio.to_thread(self._effective_free_bytes)
            max_allow_merge = int(effective_free * 0.48)
            max_allow_single = (
                int(effective_free * 0.85)
                if job.action_kind in {"download_only", "extract_opus", "extract_mp3"}
                else max_allow_merge
            )
            if max_allow_merge < 50 * 1024 * 1024:
                raise RuntimeError(
                    f"Espacio libre insuficiente para descargar ({human_bytes(effective_free)} disponibles). Ejecuta /purge."
                )

            audio_only_fmt: Literal["opus", "mp3"] | None = None
            if job.action_kind == "extract_opus" and not job.source_is_direct:
                audio_only_fmt = "opus"
            elif job.action_kind == "extract_mp3" and not job.source_is_direct:
                audio_only_fmt = "mp3"

            dl_url = job.source_url
            dl_headers = dict(job.custom_headers)
            dl_cookies = dict(job.custom_cookies)

            async def _run_download(
                target_url: str,
                target_headers: dict[str, str],
                target_cookies: dict[str, str],
            ) -> Path:
                return await download_from_url(
                    url=target_url,
                    dest_dir=dest_dir,
                    max_allowed_bytes=max_allow_single,
                    cancel_event=job.cancel_event,
                    on_progress=_dl_progress,
                    max_height=job.download_max_height,
                    gofile_token=self.config.gofile_token,
                    max_ytdlp_bytes=max_allow_merge,
                    expect_video=False
                    if audio_only_fmt
                    else (
                        job.expect_video
                        or (job.action_kind not in {"download_only", "save_to_workspace", "extract_to_workspace"})
                    ),
                    on_stage=_dl_stage,
                    audio_lang=job.audio_lang,
                    embed_subs=job.embed_subs and job.action_kind == "download_only",
                    sub_langs=job.sub_langs,
                    audio_only_format=audio_only_fmt,
                    pre_resolved_host=job.resolved_host,
                    custom_headers=target_headers or None,
                    custom_cookies=target_cookies or None,
                )

            # Intentar primero descarga directa vía yt-dlp (rápida, ligera, sin consumo de RAM de navegador)
            try:
                downloaded_path = await _run_download(dl_url, dl_headers, dl_cookies)
            except (JobCancelledError, asyncio.CancelledError):
                raise
            except Exception as direct_exc:
                if job.cancel_event.is_set():
                    raise JobCancelledError("Descarga cancelada.") from direct_exc

                err_str = str(direct_exc)

                # Detección de capítulos exclusivos VIP / Patreon en la web de origen
                is_vip_blocked = False
                if any(x in err_str.lower() for x in ("unsupported url", "no extractor", "403")):
                    try:
                        async with aiohttp.ClientSession(
                            timeout=aiohttp.ClientTimeout(total=5.0),
                            headers={"User-Agent": CHROME_UA},
                        ) as _chk_sess:
                            async with _chk_sess.get(job.source_url) as _chk_resp:
                                if _chk_resp.status == 200:
                                    _chk_html = await _chk_resp.text(errors="replace")
                                    if "patreon-restricted" in _chk_html or "miembro vip" in _chk_html.lower():
                                        is_vip_blocked = True
                    except Exception:
                        pass

                if is_vip_blocked:
                    raise RuntimeError(
                        f"El capítulo `{job.filename[:48]}` es exclusivo para miembros VIP/Patreon en la web de origen."
                    ) from direct_exc

                if not job.needs_web_sniff or "espacio" in err_str.lower():
                    raise

                if not is_playwright_available():
                    with contextlib.suppress(Exception):
                        from core.ffmpeg_bootstrap import ensure_playwright_chromium
                        await asyncio.to_thread(ensure_playwright_chromium)

                if not is_playwright_available():
                    raise RuntimeError(
                        f"La descarga directa de `{job.filename[:48]}` falló en yt-dlp ({err_str[:90]}), "
                        "y el navegador headless (Playwright) no está disponible en este servidor."
                    ) from direct_exc

                logger.info(
                    "Descarga directa yt-dlp falló para %s (%s); interceptando stream con Chromium...",
                    job.filename[:48] or job.job_id,
                    err_str[:120],
                )
                job.phase = "Capturando stream web"
                await updater.update(
                    f"🌐 **Abriendo Página del Capítulo (Chromium)**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Objetivo:** `{job.filename[:56]}`\n"
                    f"└ Interceptando stream fresco del reproductor...",
                    reply_markup=cancel_kb,
                    force=True,
                )
                sniff = await sniff_web_media(job.source_url, _validate_external_url)
                if not sniff.streams:
                    raise RuntimeError(
                        f"No se detectó ningún video reproducible en `{job.filename[:48]}`."
                    ) from direct_exc
                best_stream = sniff.streams[0]
                chosen_url = best_stream.stream_url
                if job.download_max_height and best_stream.variants:
                    matched = [
                        v for v in best_stream.variants if v.height <= job.download_max_height
                    ]
                    chosen_var = matched[0] if matched else best_stream.variants[0]
                    chosen_url = chosen_var.url
                dl_url = chosen_url
                dl_headers = dict(best_stream.headers or sniff.page_headers)
                dl_cookies = dict(best_stream.cookies or sniff.cookies)
                downloaded_path = await _run_download(dl_url, dl_headers, dl_cookies)
            # Aplicar nombre limpio (Serie - S01E01 / sin [id] / evitar nombres genéricos master.mp4)
            target_stem = ""
            if job.options.custom_output_name.strip():
                target_stem = sanitize_filename_stem(job.options.custom_output_name, max_len=110)
            elif (
                (job.needs_web_sniff or dl_headers)
                and job.filename
                and downloaded_path.stem.lower().startswith(("master", "index", "playlist", "chunklist"))
            ):
                target_stem = sanitize_filename_stem(
                    strip_bracketed_id(Path(job.filename).stem),
                    max_len=110,
                )
            else:
                cleaned_dl_stem = sanitize_filename_stem(
                    strip_bracketed_id(downloaded_path.stem),
                    max_len=110,
                )
                if cleaned_dl_stem and cleaned_dl_stem != downloaded_path.stem:
                    target_stem = cleaned_dl_stem

            if target_stem and target_stem != downloaded_path.stem:
                renamed = downloaded_path.with_name(f"{target_stem}{downloaded_path.suffix}")
                if not renamed.exists():
                    with contextlib.suppress(OSError):
                        downloaded_path.rename(renamed)
                        downloaded_path = renamed
            job.filename = downloaded_path.name
            return downloaded_path

        assert job.source_message is not None
        dest_dir.mkdir(parents=True, exist_ok=True)
        return await fast_download_media(
            client=self.client,
            message=job.source_message,
            dest_path=dest_dir / Path(job.filename).name,
            cancel_event=job.cancel_event,
            on_progress=_dl_progress,
            workers=self.config.fast_transfer_workers,
        )

    def _sanitize_summary_for_user(self, summary: str, user_id: int) -> str:
        if user_id == self.config.owner_id:
            return summary
        lines = summary.splitlines()
        filtered: list[str] = []
        for line in lines:
            low = line.lower()
            if any(k in low for k in ("consumo pico", "motor pro", "estimado completo", "detalle:")):
                continue
            filtered.append(line)
        if filtered and filtered[-1].startswith("├ "):
            filtered[-1] = "└ " + filtered[-1][2:]
        return "\n".join(filtered)

    def _sanitize_summary_for_user(self, summary: str, user_id: int) -> str:
        if user_id == self.config.owner_id:
            return summary
        lines = summary.splitlines()
        filtered: list[str] = []
        for line in lines:
            low = line.lower()
            if any(k in low for k in ("consumo pico", "motor pro", "estimado completo", "detalle:")):
                continue
            filtered.append(line)
        if filtered and filtered[-1].startswith("├ "):
            filtered[-1] = "└ " + filtered[-1][2:]
        return "\n".join(filtered)

    async def _prepare_thumbnail(
        self,
        user_id: int,
        video_path: Path,
        duration: float,
        job_dir: Path,
    ) -> str | None:
        custom_thumb_id = await self.db.get_custom_thumb(user_id)
        if custom_thumb_id:
            custom_path = job_dir / "custom_thumb.jpg"
            try:
                dl = await self.client.download_media(custom_thumb_id, file_name=str(custom_path))
                if dl and Path(dl).exists():
                    return str(dl)
            except Exception as exc:
                logger.warning("No se pudo descargar la miniatura personalizada: %s", exc)

        auto_thumb = await extract_thumbnail(video_path, job_dir / "auto_thumb.jpg", duration)
        return str(auto_thumb) if auto_thumb else None

    async def _deliver_via_telegram(
        self,
        job: CompressionJob,
        job_dir: Path,
        output_path: Path,
        input_size: int,
        output_size: int,
        out_media: MediaInfo,
        reduction_pct: float,
        elapsed_total: float,
        updater: ProgressUpdater,
        cancel_kb: Any,
        custom_caption: str | None = None,
        record_stats: bool = True,
        metrics: JobResourceMetrics | None = None,
        encode_notes: list[str] | None = None,
    ) -> None:
        job.phase = "Preparando subida"
        job.progress_pct = 0.0

        await updater.update(
            f"📦 **Preparando Subida a Telegram**\n"
            f"`{DIVIDER}`\n"
            f"├ **Archivo:** `{output_path.name[:56]}`\n"
            f"└ **Peso:** `{human_bytes(output_size)}` · Generando miniatura y conectando subida...",
            reply_markup=cancel_kb,
            force=True,
        )

        thumb_path = await self._prepare_thumbnail(
            job.user_id, output_path, out_media.duration, job_dir
        )

        job.phase = "Subiendo a Telegram"
        up_start = time.monotonic()

        async def _up_progress(current: int, total: int) -> None:
            if job.cancel_event.is_set():
                raise JobCancelledError("Subida cancelada.")
            elapsed = max(0.5, time.monotonic() - up_start)
            speed_bps = current / elapsed
            pct = (current / max(total, 1)) * 100.0
            job.progress_pct = pct
            job.progress_detail = f"{human_bytes(speed_bps)}/s"
            eta = (total - current) / max(speed_bps, 1.0)
            await updater.update(
                f"⬆️ **Subiendo a Telegram**\n"
                f"`{progress_bar(pct)}`\n"
                f"├ **Subido:** `{human_bytes(current)}` / `{human_bytes(total)}`\n"
                f"└ **Velocidad:** `{human_bytes(speed_bps)}/s` · **ETA:** `{human_duration(eta)}`",
                reply_markup=cancel_kb,
            )

        video_caption = (
            ""
            if job.options.sample_duration
            else (
                safe_caption(job.source_message.caption)
                if job.source_message and job.source_message.caption
                else ""
            )
        )

        if custom_caption is not None:
            summary_msg = custom_caption
        else:
            sign = "-" if reduction_pct >= 0 else "+"
            notes_line = (
                f"├ **Motor Pro:** `{' · '.join(encode_notes)}`\n"
                if encode_notes
                else ""
            )
            usage_line = (
                f"├ **Consumo pico:** RAM `{human_bytes(metrics.peak_ram_bytes)}` · CPU `{metrics.peak_cpu_pct:.0f}%` · Disco `{human_bytes(metrics.peak_disk_bytes)}`\n"
                if metrics is not None
                else ""
            )
            summary_msg = (
                f"✅ **Compresión Completada**\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{output_path.name[:72]}`\n"
                f"├ **Peso:** `{human_bytes(input_size)}` → `{human_bytes(output_size)}` (`{sign}{abs(reduction_pct):.1f}%`)\n"
                f"├ **Video:** `{out_media.width}×{out_media.height}` · `{job.options.codec_display_label()}` · `{human_duration(out_media.duration)}`\n"
                f"{notes_line}"
                f"{usage_line}"
                f"└ **Tiempo total:** `{human_duration(elapsed_total)}`"
            )
            summary_msg = self._sanitize_summary_for_user(summary_msg, job.user_id)

        send_as_doc = job.options.send_as_document or output_path.suffix.lower() == ".mkv"
        target_chat_id, target_title, is_ext_ch = await self._resolve_delivery_target(job)
        fallback_note = ""
        try:
            sent_msg = await fast_send_video_or_doc(
                client=self.client,
                chat_id=target_chat_id,
                file_path=output_path,
                duration=int(round(out_media.duration)),
                width=out_media.width,
                height=out_media.height,
                thumb_path=thumb_path,
                caption=video_caption,
                send_as_doc=send_as_doc,
                cancel_event=job.cancel_event,
                on_progress=_up_progress,
                workers=self.config.fast_transfer_workers,
            )
        except JobCancelledError:
            raise
        except Exception as exc:
            if not is_ext_ch:
                raise
            logger.warning(
                "No se pudo enviar resultado al canal destino %s (%s); reenviando al chat privado.",
                target_chat_id,
                exc,
            )
            is_ext_ch = False
            target_chat_id = job.chat_id
            fallback_note = "\n⚠️ *No pude publicar en tu canal configurado; lo envié aquí.*"
            sent_msg = await fast_send_video_or_doc(
                client=self.client,
                chat_id=job.chat_id,
                file_path=output_path,
                duration=int(round(out_media.duration)),
                width=out_media.width,
                height=out_media.height,
                thumb_path=thumb_path,
                caption=video_caption,
                send_as_doc=send_as_doc,
                cancel_event=job.cancel_event,
                on_progress=_up_progress,
                workers=self.config.fast_transfer_workers,
            )

        if record_stats:
            await self.db.record_job_completion(input_size, output_size, delivered_via_link=False)
        with contextlib.suppress(Exception):
            await job.status_message.delete()
        dest_line = self._channel_delivery_line(is_ext_ch, target_chat_id, target_title, sent_msg)
        final_summary = self._inject_channel_line(summary_msg, dest_line) + fallback_note
        with contextlib.suppress(Exception):
            await self.client.send_message(
                job.chat_id,
                final_summary,
                disable_web_page_preview=True,
            )

    async def _resolve_delivery_target(self, job: CompressionJob) -> tuple[int, str, bool]:
        """Devuelve (target_chat_id, channel_title, is_external_channel) respetando muestras 15s en DM."""
        if job.options.sample_duration:
            return job.chat_id, "", False
        out_ch_id, out_title = await self.db.get_output_channel(job.user_id)
        if out_ch_id is not None and out_ch_id != 0 and out_ch_id != job.chat_id:
            return out_ch_id, (out_title or str(out_ch_id)), True
        return job.chat_id, "", False

    @staticmethod
    def _channel_delivery_line(
        is_external: bool,
        target_chat_id: int,
        target_title: str,
        sent_msg: Any,
    ) -> str:
        if not is_external:
            return ""
        post_link = getattr(sent_msg, "link", None) or ""
        if not post_link:
            msg_id = getattr(sent_msg, "id", None)
            ch_str = str(target_chat_id)
            if msg_id and ch_str.startswith("-100"):
                post_link = f"https://t.me/c/{ch_str[4:]}/{int(msg_id)}"
        safe_title = (target_title or str(target_chat_id)).replace("`", "")[:48]
        if post_link:
            return f"├ **Canal destino:** `{safe_title}` · [Ver archivo]({post_link})\n"
        return f"├ **Canal destino:** `{safe_title}`\n"

    @staticmethod
    def _inject_channel_line(summary_msg: str, dest_line: str) -> str:
        if not dest_line:
            return summary_msg
        if "\n└ " in summary_msg:
            return summary_msg.replace("\n└ ", f"\n{dest_line}└ ", 1)
        return f"{summary_msg}\n{dest_line.rstrip()}"

    async def _deliver_via_link(
        self,
        job: CompressionJob,
        output_path: Path,
        input_size: int,
        output_size: int,
        out_media: MediaInfo,
        reduction_pct: float,
        elapsed_total: float,
        updater: ProgressUpdater,
        cancel_kb: Any,
        metrics: JobResourceMetrics | None = None,
        encode_notes: list[str] | None = None,
    ) -> None:
        job.phase = "Subiendo enlace (>2 GB)"
        job.progress_pct = 0.0
        preferred = await self.db.get_setting("large_file_uploader", self.config.large_file_uploader)
        up_start = time.monotonic()

        await updater.update(
            f"☁️ **Subiendo Video (>2 GB)**\n"
            f"`{DIVIDER}`\n"
            f"├ **Peso:** `{human_bytes(output_size)}`\n"
            f"└ Generando enlace de descarga directa...",
            reply_markup=cancel_kb,
            force=True,
        )

        async def _link_progress(current: int, total: int) -> None:
            elapsed = max(0.5, time.monotonic() - up_start)
            speed_bps = current / elapsed
            pct = (current / max(total, 1)) * 100.0
            job.progress_pct = pct
            job.progress_detail = f"{human_bytes(speed_bps)}/s"
            eta = (total - current) / max(speed_bps, 1.0)
            await updater.update(
                f"☁️ **Subiendo Enlace Directo (>2 GB)**\n"
                f"`{progress_bar(pct)}`\n"
                f"├ **Subido:** `{human_bytes(current)}` / `{human_bytes(total)}`\n"
                f"└ **Velocidad:** `{human_bytes(speed_bps)}/s` · **ETA:** `{human_duration(eta)}`",
                reply_markup=cancel_kb,
            )

        result = await upload_large_file(
            file_path=output_path,
            preferred_provider=preferred,
            config=self.config,
            direct_store=self.direct_store,
            cancel_event=job.cancel_event,
            on_progress=_link_progress,
        )

        is_video_out = out_media.width > 0 and out_media.height > 0 and out_media.duration > 0
        recomp_token = ""
        if is_video_out:
            recomp_token = secrets.token_hex(6)
            recomp_opts = job.options.clone()
            recomp_opts.target_mb = 1900.0
            recomp_opts.sample_duration = None
            self._recompress_sources[recomp_token] = RecompressSource(
                token=recomp_token,
                user_id=job.user_id,
                chat_id=job.chat_id,
                source_chat_id=job.source_message.chat.id if job.source_message else None,
                source_message_id=job.source_message.id if job.source_message else None,
                source_url=job.source_url,
                filename=job.filename,
                base_options=recomp_opts,
                user_label=job.user_label,
            )

        sign = "-" if reduction_pct >= 0 else "+"
        notes_line = (
            f"├ **Motor Pro:** `{' · '.join(encode_notes)}`\n"
            if encode_notes
            else ""
        )
        usage_line = (
            f"├ **Consumo pico:** RAM `{human_bytes(metrics.peak_ram_bytes)}` · CPU `{metrics.peak_cpu_pct:.0f}%` · Disco `{human_bytes(metrics.peak_disk_bytes)}`\n"
            if metrics is not None
            else ""
        )
        weight_line = (
            f"├ **Peso:** `{human_bytes(output_size)}`\n"
            if input_size == output_size
            else f"├ **Peso:** `{human_bytes(input_size)}` → `{human_bytes(output_size)}` (`{sign}{abs(reduction_pct):.1f}%`)\n"
        )
        media_line = (
            f"├ **Video:** `{out_media.width}×{out_media.height}` · `{job.options.codec_display_label()}` · `{human_duration(out_media.duration)}`\n"
            if is_video_out
            else "├ **Tipo:** `Archivo directo (>2 GB)`\n"
        )
        title_str = "🔗 **Video Listo (Enlace >2 GB)**" if is_video_out else "🔗 **Archivo Listo (Enlace >2 GB)**"
        text = (
            f"{title_str}\n"
            f"`{DIVIDER}`\n"
            f"├ **Archivo:** `{output_path.name[:64]}`\n"
            f"{weight_line}"
            f"{media_line}"
            f"├ **Proveedor:** `{result.provider}`\n"
            f"{notes_line}"
            f"{usage_line}"
            f"└ **Tiempo total:** `{human_duration(elapsed_total)}`\n\n"
            f"📥 **Enlace:** {result.url}\n"
            f"ℹ️ *{result.expires_note}*"
        )

        if is_video_out:
            await self.db.record_job_completion(input_size, output_size, delivered_via_link=True)
            kb = build_large_file_link_keyboard(result.url, recomp_token)
        else:
            kb = InlineKeyboardMarkup([[InlineKeyboardButton("⬇ Descargar Archivo (>2 GB)", url=result.url)]])
        await updater.update(
            text,
            reply_markup=kb,
            force=True,
        )
