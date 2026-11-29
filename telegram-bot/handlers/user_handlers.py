"""Manejadores de usuario: inicio interactivo, guía organizada, recepción de videos/enlaces,
menús inline (AV1/H.265/H.264, FPS, Opus, Metadatos, Herramientas rápidas), Modo Lotes (/auto),
Muestra 15s, subtítulos externos, /mediainfo y /ss."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import re
import secrets
import shutil
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal
from urllib.parse import urlparse

import aiohttp
from hydrogram import Client, filters
from hydrogram.errors import FloodWait
from hydrogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message, User

from config import BotConfig
from core.archive_tools import (
    WorkspaceEntry,
    is_archive_file,
    list_workspace_dir,
    resolve_workspace_path,
)
from core.database import Database, WatchedChannelRecord, make_canonical_item_key
from core.ffmpeg_engine import CompressionOptions, parse_timestamp
from core.host_extractors import HostExtractionError, ResolvedHostDownload, identify_file_host
from core.live_monitor import LiveChannelMonitor
from core.media_probe import MediaInfo, probe_media
from core.media_tools import RAW_STREAM_PART_BYTES
from core.queue_manager import ActionKind, ActiveSessionInfo, CompressionJob, QueueManager
from core.torrent_downloader import is_magnet_link, is_torrent_url
from core.ui_helpers import (
    DIVIDER,
    build_advanced_keyboard,
    build_archive_action_keyboard,
    build_back_home_keyboard,
    build_channel_detail_keyboard,
    build_channels_list_keyboard,
    build_dedup_prompt_keyboard,
    build_extras_keyboard,
    build_job_cancel_keyboard,
    build_live_recording_keyboard,
    build_live_url_keyboard,
    build_ls_item_keyboard,
    build_ls_keyboard,
    build_main_config_keyboard,
    build_output_channel_keyboard,
    build_over2gb_url_choice_keyboard,
    build_presets_keyboard,
    build_series_seasons_keyboard,
    build_start_keyboard,
    build_target_size_keyboard,
    build_tools_keyboard,
    build_tracks_keyboard,
    build_url_audio_lang_keyboard,
    build_url_quality_keyboard,
    build_web_capture_keyboard,
    format_draft_summary,
    human_bytes,
    human_duration,
)
from core.uploader import (
    UrlFormatOption,
    UrlProbeInfo,
    _validate_external_url,
    is_non_video_filename,
    probe_channel_live_status,
    probe_url_info,
)
from core.user_session import UserSessionManager
from core.web_sniffer import (
    DetectedChapter,
    DetectedSeason,
    SeriesEpisodeMeta,
    WebPageContext,
    WebSniffResult,
    extract_series_episode_meta,
    fetch_season_chapters,
    fetch_web_page_context,
    is_playwright_available,
    looks_like_episode_selection_text,
    parse_episode_range,
    sanitize_filename_stem,
    sniff_web_media,
    strip_bracketed_id,
)

logger = logging.getLogger(__name__)

VIDEO_EXTENSIONS = {".mp4", ".mkv", ".mov", ".avi", ".webm", ".m4v", ".flv", ".ts", ".wmv"}
SUBTITLE_EXTENSIONS = {".srt", ".ass", ".ssa", ".vtt"}
URL_REGEX = re.compile(r"^(?:https?://\S+|magnet:\?xt=urn:[a-z0-9]+:[a-z0-9]{16,}\S*)$", re.IGNORECASE)
VALID_TOOL_KINDS: set[str] = {
    "mediainfo",
    "split_parts",
    "screenshots_grid",
    "screenshots_hd",
    "remux_mp4",
    "remux_mkv",
    "extract_opus",
    "extract_mp3",
}


@dataclass(slots=True)
class DraftSession:
    session_id: str
    user_id: int
    user_label: str
    chat_id: int
    config_message: Message
    filename: str
    file_size: int | None
    duration: float | None
    width: int | None
    height: int | None
    options: CompressionOptions
    source_message: Message | None = None
    source_url: str | None = None
    local_source_path: Path | None = None
    url_info: UrlProbeInfo | None = None
    download_max_height: int | None = None
    selected_audio_lang: str | None = None
    embed_subs: bool = False
    over_2gb_mode: Literal["auto", "link", "split"] = "auto"
    url_menu_return_to: str = "main"
    media: MediaInfo | None = None
    dedup_key: str = ""
    chapters: list[DetectedChapter] = field(default_factory=list)
    series_meta: SeriesEpisodeMeta | None = None
    created_at: float = field(default_factory=time.time)


@dataclass(slots=True)
class LiveDraft:
    token: str
    user_id: int
    user_label: str
    chat_id: int
    url: str
    title: str
    filename: str
    url_info: UrlProbeInfo
    selected_height: int | None
    post_action: Literal["raw", "compress"]
    options: CompressionOptions
    message: Message
    dedup_key: str = ""
    created_at: float = field(default_factory=time.time)


@dataclass(slots=True)
class WebCaptureDraft:
    token: str
    user_id: int
    user_label: str
    chat_id: int
    page_url: str
    title: str
    filename: str
    url_info: UrlProbeInfo | None
    sniff_result: WebSniffResult
    selected_height: int | None
    mode_compress: bool
    options: CompressionOptions
    message: Message
    has_current_video: bool = True
    series_name: str = ""
    series_season: int = 1
    dedup_key: str = ""
    created_at: float = field(default_factory=time.time)


@dataclass(slots=True)
class SeriesSeasonsDraft:
    token: str
    user_id: int
    user_label: str
    chat_id: int
    page_url: str
    series_name: str
    seasons: list[DetectedSeason]
    selected_height: int | None
    mode_compress: bool
    options: CompressionOptions
    message: Message
    created_at: float = field(default_factory=time.time)


@dataclass(slots=True)
class DedupDraft:
    token: str
    user_id: int
    user_label: str
    chat_id: int
    url: str
    force_leech: bool
    dedup_key: str
    prompt_message: Message
    created_at: float = field(default_factory=time.time)


@dataclass(slots=True)
class ArchiveDraft:
    token: str
    user_id: int
    user_label: str
    chat_id: int
    filename: str
    file_size: int
    source_message: Message | None = None
    source_url: str | None = None
    resolved_host: ResolvedHostDownload | None = None
    prompt_message: Message | None = None
    created_at: float = field(default_factory=time.time)


@dataclass(slots=True)
class LsViewState:
    token: str
    user_id: int
    chat_id: int
    rel_path: str
    entries: list[WorkspaceEntry]
    page: int = 0
    message: Message | None = None
    created_at: float = field(default_factory=time.time)


def _format_user_label(user: User | None) -> str:
    if not user:
        return "Usuario"
    if user.username:
        return f"@{user.username}"
    full = " ".join(p for p in (user.first_name, user.last_name) if p).strip()
    return full[:28] or f"ID {user.id}"


def _is_video_document(message: Message) -> bool:
    doc = message.document
    if not doc:
        return False
    mime = (doc.mime_type or "").lower()
    if mime.startswith("video/"):
        return True
    name = (doc.file_name or "").lower()
    return Path(name).suffix in VIDEO_EXTENSIONS


def _is_subtitle_document(message: Message) -> bool:
    doc = message.document
    if not doc:
        return False
    name = (doc.file_name or "").lower()
    return Path(name).suffix in SUBTITLE_EXTENSIONS


def _is_torrent_document(message: Message) -> bool:
    doc = message.document
    if not doc:
        return False
    mime = (doc.mime_type or "").lower()
    name = (doc.file_name or "").lower()
    return mime == "application/x-bittorrent" or name.endswith(".torrent")


def _is_archive_document(message: Message) -> bool:
    doc = message.document
    if not doc:
        return False
    name = doc.file_name or ""
    if not name:
        return False
    return is_archive_file(Path(name))


def _extract_video_meta(message: Message) -> tuple[str, int | None, float | None, int | None, int | None] | None:
    if message.video:
        v = message.video
        return (
            v.file_name or f"video_{message.id}.mp4",
            v.file_size,
            float(v.duration) if v.duration else None,
            v.width,
            v.height,
        )
    if message.document and _is_video_document(message):
        d = message.document
        return (
            d.file_name or f"video_{message.id}.mkv",
            d.file_size,
            None,
            None,
            None,
        )
    return None


def _format_saved_preset_line(opts: CompressionOptions) -> str:
    codec = opts.codec_display_label()
    res = f"{opts.max_height}p" if opts.max_height else "Orig"
    fps = f" {opts.target_fps}fps" if opts.target_fps else ""
    if opts.target_mb:
        mode = f"2-Pass {opts.target_mb:.0f} MB"
    elif opts.codec == "libsvtav1":
        mode = f"CRF {opts.crf}"
    else:
        mode = f"CRF {opts.crf} ({opts.speed})"
    acodec = "Copy" if opts.audio_codec == "copy" else ("Opus" if opts.audio_codec == "libopus" else "AAC")
    return f"`{codec}` · `{res}{fps}` · `{mode}` · `{acodec} {opts.audio_bitrate_k}k`"


def register_user_handlers(
    app: Client,
    config: BotConfig,
    db: Database,
    queue_mgr: QueueManager,
    user_session: UserSessionManager,
    live_monitor: LiveChannelMonitor | None = None,
) -> None:
    sessions: dict[str, DraftSession] = {}
    archive_drafts: dict[str, ArchiveDraft] = {}
    ls_views: dict[str, LsViewState] = {}
    live_drafts: dict[str, LiveDraft] = {}
    web_drafts: dict[str, WebCaptureDraft] = {}
    series_drafts: dict[str, SeriesSeasonsDraft] = {}
    dedup_drafts: dict[str, DedupDraft] = {}
    # user_id -> (session_or_token, mode)
    awaiting_input: dict[int, tuple[str, str]] = {}

    def _cleanup_old_sessions() -> None:
        now = time.time()
        expired = [sid for sid, s in sessions.items() if now - s.created_at > 3600]
        for sid in expired:
            sessions.pop(sid, None)
            queue_mgr.release_session_cache(sid)
        for tok in [k for k, d in archive_drafts.items() if now - d.created_at > 3600]:
            archive_drafts.pop(tok, None)
        for tok in [k for k, v in ls_views.items() if now - v.created_at > 7200]:
            ls_views.pop(tok, None)
        for tok in [k for k, v in live_drafts.items() if now - v.created_at > 3600]:
            live_drafts.pop(tok, None)
        for tok in [k for k, v in web_drafts.items() if now - v.created_at > 3600]:
            web_drafts.pop(tok, None)
        for tok in [k for k, v in series_drafts.items() if now - v.created_at > 3600]:
            series_drafts.pop(tok, None)
        for tok in [k for k, v in dedup_drafts.items() if now - v.created_at > 1800]:
            dedup_drafts.pop(tok, None)

    def _export_open_sessions() -> list[ActiveSessionInfo]:
        _cleanup_old_sessions()
        return [
            ActiveSessionInfo(
                session_id=s.session_id,
                user_id=s.user_id,
                user_label=s.user_label,
                filename=s.filename,
                created_at=s.created_at,
            )
            for s in sessions.values()
        ]

    queue_mgr.set_sessions_provider(_export_open_sessions)

    async def _check_access(message: Message) -> bool:
        user = message.from_user
        if not user:
            return False
        if await db.is_authorized(user.id, config.owner_id):
            await db.ensure_user_profile(user.id, user.username or "")
            return True
        await message.reply_text(
            "🔒 **Acceso Restringido**\n"
            f"`{DIVIDER}`\n"
            "Este bot funciona en modo lista blanca.\n"
            f"└ **Tu ID:** `{user.id}`\n\n"
            "Compártelo con el administrador para recibir acceso."
        )
        return False

    async def _load_user_options(user_id: int) -> tuple[CompressionOptions, bool]:
        user_rec = await db.get_user(user_id)
        saved_dict = await db.get_default_options(user_id)
        opts = CompressionOptions.from_saved_dict(
            saved_dict,
            watermark_text=user_rec.watermark_text if user_rec else "",
            watermark_pos=user_rec.watermark_pos if user_rec else "br",
            send_as_document=user_rec.send_as_document if user_rec else False,
        )
        auto_mode = bool(user_rec.auto_mode) if user_rec else False
        return opts, auto_mode

    async def _is_leech_mode(user_id: int) -> bool:
        return (await db.get_setting(f"leech_mode:{user_id}", "0")) == "1"

    async def _set_leech_mode(user_id: int, enabled: bool) -> None:
        await db.set_setting(f"leech_mode:{user_id}", "1" if enabled else "0")

    async def _render_home_text(user_id: int) -> tuple[str, bool, bool]:
        opts, auto_mode = await _load_user_options(user_id)
        leech_mode = await _is_leech_mode(user_id)
        out_ch_id, out_ch_title = await db.get_output_channel(user_id)
        active, pending = queue_mgr.get_queue_snapshot()
        auto_tag = "ACTIVADO" if auto_mode else "Manual"
        leech_tag = "ON (Solo descargar)" if leech_mode else "OFF (Encoder)"
        out_tag = (
            f"{out_ch_title or out_ch_id} ({out_ch_id})"
            if out_ch_id
            else "Chat privado del bot"
        )
        text = (
            "🎬 **HydroCompress Bot**\n"
            f"`{DIVIDER}`\n"
            "Envíame cualquier **video**, **archivo** (hasta 2 GB) o **enlace** (`YouTube`, `TikTok`, `Instagram`, `X` o descarga directa) para comprimirlo en **AV1 / H.265 / H.264**, usar herramientas rápidas o bajarlo sin comprimir con `/leech`.\n\n"
            "⚙️ **Tu Perfil**\n"
            f"├ **Modo Lotes:** `{auto_tag}`\n"
            f"├ **Modo Leech:** `{leech_tag}`\n"
            f"├ **Canal resultados:** `{out_tag[:52]}`\n"
            f"├ **Ajuste base:** {_format_saved_preset_line(opts)}\n"
            f"├ **Marca de agua:** `{opts.watermark_text or 'Ninguna'}`\n"
            f"└ **Cola actual:** `{len(active)}/{queue_mgr.concurrency_limit}` activos · `{len(pending)}` en espera\n\n"
            "💡 *Usa el menú `/` abajo o los botones rápidos.*"
        )
        return text, auto_mode, leech_mode

    def _render_help_text(is_owner: bool) -> str:
        lines = [
            "📖 **Guía de Comandos**",
            f"`{DIVIDER}`",
            "",
            "🎬 **Compresión, Leech y Herramientas**",
            "├ `/start` — Menú principal interactivo",
            "├ `/leech [url|magnet]` — Bajar sin comprimir (o activar **Modo Leech**)",
            "├ `/canal [id|@canal|off]` — Elegir un canal donde enviar los resultados",
            "├ `/canales [url]` — Seguir canales en vivo (grabación DVR automática + anti-duplicados)",
            "├ `/ls [carpeta]` — Explorar archivos del servidor, **descomprimir** (`.rar`/`.zip`/`.7z`/`.tar`), comprimir o enviar",
            "├ `/extract [url] [clave]` — Descargar y descomprimir directo en `/ls` (o responde a un `.rar`/`.zip`)",
            "├ `/auto` — Activar/desactivar **Modo Lotes** automático",
            "├ `/mediainfo` — Ficha técnica completa (responde a un video)",
            "├ `/ss` — Cuadrícula 3×3 de capturas (responde a un video)",
            "├ `/queue` — Ver cola y trabajos activos",
            "└ `/stats` — Total comprimido y espacio ahorrado",
            "",
            "🌐 **Fuentes soportadas en enlaces**",
            "├ **Servidores:** MediaFire, Pixeldrain, GoFile, Buzzheavier, Google Drive, Dropbox, Krakenfiles, 1Fichier, Qiwi, Bunkr",
            "├ **Redes y Directos DVR:** YouTube, Twitch, Kick, TikTok, Instagram, X, Facebook, Vimeo (con retroceso `--live-from-start`)",
            "├ **Streaming Web (Chromium):** Captura `.m3u8`/`.mp4` ocultos en reproductores JS y detecta capítulos (`Cap 2, 3, 4...`)",
            "└ **P2P y Directos:** `magnet:?`, archivos/URLs `.torrent`, enlaces HTTP directos (`.mp4`, `.rar`, `.zip`, `.pdf`)",
            "",
            "🎨 **Personalización**",
            "├ `/setthumb` — Fijar miniatura (responde a una foto)",
            "├ `/delthumb` — Volver a miniatura automática",
            "├ `/setwatermark <txt>` — Fijar marca de agua",
            "├ `/delwatermark` — Quitar marca de agua",
            "└ `/id` — Mostrar tu ID numérico",
        ]
        if is_owner:
            lines.extend(
                [
                    "",
                    "🛡 **Administración (Dueño)**",
                    "├ `/live` — Ver quién usa el bot, CPU y RAM en vivo",
                    "├ `/admin` — Panel del servidor, Auto-Log y recursos",
                    "├ `/usage [reset]` — Consumo real de RAM, CPU y disco por video",
                    "├ `/logs [n|errors|file]` — Ver o bajar `bot.log`",
                    "├ `/update` — Actualizar desde GitHub y reiniciar",
                    "├ `/users` · `/adduser <id>` · `/deluser <id>`",
                    "├ `/purge` · `/cancelall` — Limpiar temporales / detener cola",
                    "└ `/login` · `/logout` · `/setdump <id>`",
                ]
            )
        lines.extend(
            [
                "",
                "💡 *En cada video tienes **AV1 / H.265 / H.264**, **Audio Opus**, **FPS**, **Metadatos**, **Remux MKV↔MP4**, **Extraer Audio**, **Screenshots** y **Muestra 15s** con caché compartido.*",
            ]
        )
        return "\n".join(lines)

    def _render_queue_text() -> str:
        active, pending = queue_mgr.get_queue_snapshot()
        lines = [
            "📋 **Estado de la Cola**",
            f"`{DIVIDER}`",
            f"├ **Capacidad:** `{len(active)}/{queue_mgr.concurrency_limit}` activos · `{queue_mgr.threads_per_job()}` hilos/trabajo",
            f"└ **En espera:** `{len(pending)}`",
        ]
        if active:
            lines.append("")
            lines.append("⚙️ **En ejecución**")
            for idx, j in enumerate(active):
                branch = "└" if idx == len(active) - 1 else "├"
                elapsed = human_duration(time.time() - (j.started_at or j.created_at))
                pct = f" {j.progress_pct:.0f}%" if j.progress_pct > 0 else ""
                lines.append(
                    f"{branch} `{j.job_id}` · `{j.action_badge}` · `{j.filename[:30]}` ({j.phase}{pct}, {elapsed})"
                )
        else:
            lines.append("\n• Sin trabajos activos en este momento.")

        if pending:
            lines.append("")
            lines.append(f"⏳ **Siguiente en cola ({len(pending)})**")
            shown = pending[:10]
            for idx, j in enumerate(shown, start=1):
                branch = "└" if idx == len(shown) else "├"
                lines.append(f"{branch} `{idx}.` `{j.job_id}` · `{j.action_badge}` · `{j.filename[:32]}`")
        return "\n".join(lines)

    async def _render_stats_text() -> str:
        st = await db.get_stats()
        pct = (st.total_saved_bytes / max(st.total_input_bytes, 1)) * 100.0
        return (
            "📊 **Estadísticas Globales**\n"
            f"`{DIVIDER}`\n"
            f"├ **Videos comprimidos:** `{st.total_jobs}`\n"
            f"├ **Entregas >2 GB (enlace):** `{st.total_link_deliveries}`\n"
            f"├ **Entrada procesada:** `{human_bytes(st.total_input_bytes)}`\n"
            f"├ **Salida generada:** `{human_bytes(st.total_output_bytes)}`\n"
            f"└ **Espacio ahorrado:** `{human_bytes(st.total_saved_bytes)}` (`-{pct:.1f}%`)"
        )

    async def _enqueue_auto_job(
        message: Message,
        user_id: int,
        user_label: str,
        filename: str,
        file_size: int | None,
        opts: CompressionOptions,
        source_message: Message | None = None,
        source_url: str | None = None,
        download_max_height: int | None = None,
        dedup_key: str = "",
    ) -> None:
        job_id = secrets.token_hex(4)
        status_msg = await message.reply_text(
            f"⚡ **Modo Lotes** · Encolando `{job_id}`...",
            quote=True,
        )
        job = CompressionJob(
            job_id=job_id,
            user_id=user_id,
            user_label=user_label,
            chat_id=message.chat.id,
            status_message=status_msg,
            filename=filename,
            options=opts,
            source_message=source_message,
            source_url=source_url,
            download_max_height=download_max_height,
            expected_size=file_size or (500 * 1024 * 1024),
            dedup_key=dedup_key,
        )
        pos = await queue_mgr.enqueue(job)
        with contextlib.suppress(Exception):
            await status_msg.edit_text(
                f"⚡ **Modo Lotes · En cola (#{pos})**\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{filename[:56]}`\n"
                f"├ **Ajuste:** {_format_saved_preset_line(opts)}\n"
                f"└ **Trabajo:** `{job_id}` · `{queue_mgr.threads_per_job()}` hilos\n\n"
                "*(Usa `/auto` para volver al modo manual)*",
                reply_markup=build_job_cancel_keyboard(job_id),
            )

    def _resolve_sub_langs(url_info: UrlProbeInfo | None) -> str | None:
        if not url_info or not url_info.subtitle_langs:
            return None
        if any(c.lower().startswith(("es", "en")) for c in url_info.subtitle_langs):
            return "es.*,es,en.*,en"
        return ",".join(url_info.subtitle_langs[:3])

    async def _compute_over_2gb_flags(session: DraftSession) -> tuple[bool, bool]:
        est_size = (
            session.file_size
            or (session.url_info.direct_bytes if session.url_info else None)
            or 0
        )
        tg_limit = await queue_mgr.effective_tg_limit_bytes(session.user_id)
        if est_size <= tg_limit:
            return False, True
        already_cached = queue_mgr.has_cached_source(session.session_id)
        needs_merge = bool(session.url_info and session.url_info.formats)
        can_split = await asyncio.to_thread(
            queue_mgr.can_split_for_bytes,
            est_size,
            already_cached,
            needs_merge,
        )
        return True, can_split

    async def _enqueue_leech_job(
        message: Message,
        user_id: int,
        user_label: str,
        filename: str,
        file_size: int | None,
        opts: CompressionOptions,
        source_url: str | None = None,
        source_message: Message | None = None,
        download_max_height: int | None = None,
        status_message: Message | None = None,
        expect_video: bool = False,
        audio_lang: str | None = None,
        embed_subs: bool = False,
        sub_langs: str | None = None,
        source_is_direct: bool = False,
        over_2gb_mode: Literal["auto", "link", "split"] = "auto",
        resolved_host: ResolvedHostDownload | None = None,
        is_torrent: bool = False,
        dedup_key: str = "",
    ) -> None:
        job_id = secrets.token_hex(4)
        status_msg = status_message or await message.reply_text(
            f"{'🧲 **Torrent' if is_torrent else '⬇️ **Leech'} · Encolando `{job_id}`...**",
            quote=True,
        )
        job = CompressionJob(
            job_id=job_id,
            user_id=user_id,
            user_label=user_label,
            chat_id=message.chat.id,
            status_message=status_msg,
            filename=filename,
            options=opts,
            source_message=source_message,
            source_url=source_url,
            download_max_height=download_max_height,
            expected_size=file_size or (500 * 1024 * 1024),
            action_kind="download_only",
            expect_video=expect_video,
            audio_lang=audio_lang,
            embed_subs=embed_subs,
            sub_langs=sub_langs,
            source_is_direct=source_is_direct,
            over_2gb_mode=over_2gb_mode,
            resolved_host=resolved_host,
            is_torrent=is_torrent,
            dedup_key=dedup_key,
        )
        pos = await queue_mgr.enqueue(job)
        res_note = f" (`{download_max_height}p`)" if download_max_height else ""
        size_note = f" · ~`{human_bytes(file_size)}`" if file_size else ""
        subs_note = " · `Subs MKV`" if embed_subs else ""
        lang_note = f" · `Audio {audio_lang}`" if audio_lang else ""
        title_badge = "🧲 **Torrent · En Cola (#{pos})**" if is_torrent else "⬇️ **Leech · En Cola (#{pos})**"
        with contextlib.suppress(Exception):
            await status_msg.edit_text(
                f"{title_badge.format(pos=pos)}\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{filename[:56]}`{res_note}{size_note}\n"
                f"├ **Modo:** `{'Descarga P2P' if is_torrent else 'Sin recomprimir'}`{lang_note}{subs_note}\n"
                f"└ **Trabajo:** `{job_id}`",
                reply_markup=build_job_cancel_keyboard(job_id),
            )

    async def _enqueue_workspace_job(
        message: Message,
        user_id: int,
        user_label: str,
        filename: str,
        file_size: int | None,
        action_kind: Literal["save_to_workspace", "extract_to_workspace"],
        source_message: Message | None = None,
        source_url: str | None = None,
        local_source_path: Path | None = None,
        resolved_host: ResolvedHostDownload | None = None,
        archive_password: str | None = None,
        status_message: Message | None = None,
    ) -> None:
        opts, _ = await _load_user_options(user_id)
        job_id = secrets.token_hex(4)
        verb = "Descomprimir en /ls" if action_kind == "extract_to_workspace" else "Guardar en /ls"
        status_msg = status_message or await message.reply_text(
            f"📦 **{verb} · Encolando `{job_id}`...**",
            quote=True,
        )
        job = CompressionJob(
            job_id=job_id,
            user_id=user_id,
            user_label=user_label,
            chat_id=message.chat.id,
            status_message=status_msg,
            filename=filename,
            options=opts,
            source_message=source_message,
            source_url=source_url,
            local_source_path=local_source_path,
            resolved_host=resolved_host,
            expected_size=file_size or (300 * 1024 * 1024),
            action_kind=action_kind,
            archive_password=archive_password,
            source_is_direct=True,
        )
        pos = await queue_mgr.enqueue(job)
        with contextlib.suppress(Exception):
            await status_msg.edit_text(
                f"📦 **{verb} · En Cola (#{pos})**\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{filename[:56]}`\n"
                f"└ **Trabajo:** `{job_id}`",
                reply_markup=build_job_cancel_keyboard(job_id),
            )

    def _build_live_draft_text(draft: LiveDraft) -> str:
        res_lbl = f"{draft.selected_height}p" if draft.selected_height else "Mejor automática"
        act_lbl = "🎬 Comprimir al acabar" if draft.post_action == "compress" else "📤 Subir tal cual"
        dvr_note = (
            "Sí (`--live-from-start` + unión en vivo)"
            if draft.url_info.dvr_supported
            else "Intentar DVR + tiempo real"
        )
        return (
            f"🔴 **Directo en Vivo Detectado**\n"
            f"`{DIVIDER}`\n"
            f"├ **Título:** `{draft.title[:62]}`\n"
            f"├ **DVR desde inicio:** `{dvr_note}`\n"
            f"├ **Calidad:** `{res_lbl}`\n"
            f"└ **Al terminar:** `{act_lbl}`\n\n"
            "Elige calidad y qué hacer cuando termine la transmisión *(o pulsa 📡 para seguir el canal automáticamente)*:"
        )

    def _build_web_capture_text(draft: WebCaptureDraft) -> str:
        st0 = draft.sniff_result.streams[0] if draft.sniff_result.streams else None
        if st0 is not None:
            kind_lbl = {"hls": "HLS (.m3u8)", "dash": "DASH (.mpd)", "direct": "Video Directo"}.get(
                st0.kind, st0.kind.upper()
            )
            stream_line = f"├ **Stream:** `{kind_lbl}` (`{len(draft.sniff_result.streams)}` detectados)"
            header_title = "🌐 **Video Web Capturado (Chromium)**"
        elif draft.has_current_video:
            stream_line = "├ **Origen:** `Reproductor web (yt-dlp / Embed)`"
            header_title = "📚 **Serie y Capítulos Detectados**"
        else:
            stream_line = "├ **Origen:** `Página de serie (sin reproductor directo)`"
            header_title = "📚 **Serie Detectada (Descarga en Lote)**"
        res_lbl = f"{draft.selected_height}p" if draft.selected_height else "Mejor automática"
        mode_lbl = "🎬 Comprimir" if draft.mode_compress else "⬇️ Solo Descargar"
        lines = [
            header_title,
            f"`{DIVIDER}`",
            f"├ **Título:** `{draft.title[:62]}`",
            stream_line,
            f"├ **Calidad:** `{res_lbl}` · **Modo:** `{mode_lbl}`",
        ]
        chaps = draft.sniff_result.chapters
        if len(chaps) > 1:
            multi_season = len({c.season for c in chaps}) > 1
            lines.append(f"└ **Capítulos detectados:** `{len(chaps)}`")
            lines.append("")
            lines.append("📚 **Lista de Capítulos**")
            for idx, ch in enumerate(chaps[:10], start=1):
                mark = " 👈" if ch.is_current else ""
                num_val = f"{ch.number}" if ch.number is not None else f"#{idx}"
                num_tag = f"T{ch.season} Cap {num_val}" if multi_season else f"Cap {num_val}"
                lines.append(f"├ `{num_tag}` · `{ch.title[:40]}`{mark}")
            if len(chaps) > 10:
                lines.append(f"├ *...y {len(chaps) - 10} capítulos más*")
            lines.append("└ 💡 *Escribe `cap 1,5,26,67`, `2-6` o pulsa un botón abajo.*")
        else:
            lines.append("└ **Capítulos:** `Video único`")
        return "\n".join(lines)

    def _build_series_seasons_text(draft: SeriesSeasonsDraft) -> str:
        res_lbl = f"{draft.selected_height}p" if draft.selected_height else "Mejor automática"
        mode_lbl = "🎬 Comprimir" if draft.mode_compress else "⬇️ Solo Descargar"
        lines = [
            "📚 **Serie con Varias Temporadas Detectada**",
            f"`{DIVIDER}`",
            f"├ **Serie:** `{draft.series_name[:60]}`",
            f"├ **Temporadas:** `{len(draft.seasons)}` (ordenadas `1 → {len(draft.seasons)}`)",
            f"└ **Calidad:** `{res_lbl}` · **Modo:** `{mode_lbl}`",
            "",
            "Elige una temporada concreta o descarga todas en orden ascendente:",
        ]
        return "\n".join(lines)

    async def _enqueue_web_chapters(
        draft: WebCaptureDraft,
        chapters: list[DetectedChapter],
        reply_target: Message,
    ) -> tuple[int, int]:
        queued = 0
        skipped_dup = 0
        ordered_chapters = sorted(
            chapters,
            key=lambda c: (
                c.season if c.season > 0 else draft.series_season,
                c.number if c.number is not None else 999999,
                c.url,
            ),
        )
        st0 = draft.sniff_result.streams[0] if draft.sniff_result.streams else None
        action_kind: ActionKind = "compress" if draft.mode_compress else "download_only"
        for ch in ordered_chapters:
            chap_key = make_canonical_item_key(ch.url)
            if queue_mgr.has_active_dedup_key(chap_key):
                skipped_dup += 1
                continue

            is_current_ep = ch.is_current or (
                make_canonical_item_key(ch.url) == make_canonical_item_key(draft.page_url)
            )
            use_cached_sniff = is_current_ep and (st0 is not None)
            dl_url = ch.url
            dl_headers: dict[str, str] = {}
            dl_cookies: dict[str, str] = {}
            needs_sniff = not (use_cached_sniff or (is_current_ep and draft.url_info is not None))

            if use_cached_sniff and st0 is not None:
                if (
                    st0.kind == "direct"
                    and draft.selected_height
                    and draft.url_info is not None
                    and draft.selected_height in draft.url_info.variant_urls
                ):
                    dl_url = draft.url_info.variant_urls[draft.selected_height]
                else:
                    dl_url = st0.stream_url
                if draft.url_info is not None:
                    dl_headers = dict(draft.url_info.custom_headers)
                    dl_cookies = dict(draft.url_info.custom_cookies)

            eff_season = ch.season if ch.season > 0 else draft.series_season
            ch_meta = extract_series_episode_meta(
                page_url=ch.url,
                html_title=ch.title,
                fallback_series=draft.series_name or draft.title,
                fallback_season=eff_season,
            )
            if ch_meta and ch_meta.formatted_stem:
                clean_stem = ch_meta.formatted_stem
            else:
                ep_num_tag = f"S{max(1, eff_season):02d}E{ch.number:02d}" if ch.number is not None else "Capitulo"
                base_clean = sanitize_filename_stem(
                    strip_bracketed_id(draft.series_name or ch.title or draft.title),
                    max_len=84,
                )
                clean_stem = f"{base_clean} - {ep_num_tag}" if base_clean else ep_num_tag
            fname = f"{clean_stem}.mp4"
            ch_opts = draft.options.clone()
            ch_opts.custom_output_name = clean_stem

            job_id = secrets.token_hex(4)
            msg_text = (
                f"📚 **Capítulo En Cola · `{job_id}`**\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{fname[:56]}`\n"
                f"└ **Modo:** `{'Comprimir' if draft.mode_compress else 'Solo Descargar'}` · "
                f"`{f'{draft.selected_height}p' if draft.selected_height else 'Mejor auto'}`"
            )
            msg_kb = build_job_cancel_keyboard(job_id)
            st_msg: Message | None = None
            for attempt in range(3):
                try:
                    st_msg = await reply_target.reply_text(msg_text, reply_markup=msg_kb)
                    break
                except FloodWait as fw:
                    wait_sec = float(getattr(fw, "value", 2) or 2) + 0.5
                    if attempt >= 2 or wait_sec > 30:
                        raise
                    await asyncio.sleep(wait_sec)
            assert st_msg is not None
            job = CompressionJob(
                job_id=job_id,
                user_id=draft.user_id,
                user_label=draft.user_label,
                chat_id=draft.chat_id,
                status_message=st_msg,
                filename=fname,
                options=ch_opts,
                source_url=dl_url,
                download_max_height=draft.selected_height,
                expected_size=(st0.size_bytes if st0 and is_current_ep else None) or (450 * 1024 * 1024),
                action_kind=action_kind,
                expect_video=True,
                custom_headers=dl_headers,
                custom_cookies=dl_cookies,
                needs_web_sniff=needs_sniff,
                dedup_key=chap_key,
            )
            await queue_mgr.enqueue(job)
            queued += 1
            if len(ordered_chapters) > 5 and queued < len(ordered_chapters):
                await asyncio.sleep(0.06)
        return queued, skipped_dup

    async def _apply_web_chapter_selection(
        sid: str,
        wdraft: WebCaptureDraft,
        raw_expr: str,
        user_msg: Message,
    ) -> bool:
        chosen_chaps = parse_episode_range(raw_expr, wdraft.sniff_result.chapters)
        if not chosen_chaps:
            return False
        web_drafts.pop(sid, None)
        with contextlib.suppress(Exception):
            await user_msg.delete()
        queued, skipped = await _enqueue_web_chapters(wdraft, chosen_chaps, wdraft.message)
        ordered_nums = sorted(
            (c.number for c in chosen_chaps if c.number is not None),
        )
        if ordered_nums:
            caps_preview = ", ".join(str(n) for n in ordered_nums[:20])
            if len(ordered_nums) > 20:
                caps_preview += f" (+{len(ordered_nums) - 20})"
        else:
            caps_preview = raw_expr.strip()[:48]
        dup_note = f"\n♻️ **Omitidos (ya activos en cola):** `{skipped}`" if skipped else ""
        with contextlib.suppress(Exception):
            await wdraft.message.edit_text(
                f"📚 **Capítulos Seleccionados Encolados**\n"
                f"`{DIVIDER}`\n"
                f"├ **Capítulos:** `{caps_preview}`\n"
                f"├ **Encolados:** `{queued}` capítulos\n"
                f"└ **Modo:** `{'Comprimir' if wdraft.mode_compress else 'Solo Descargar'}`"
                f"{dup_note}"
            )
        return True

    async def _handle_url_request(
        message: Message,
        user_id: int,
        user_label: str,
        url_text: str,
        force_leech: bool = False,
        bypass_dedup: bool = False,
    ) -> None:
        _cleanup_old_sessions()
        opts, auto_mode = await _load_user_options(user_id)
        leech_mode = await _is_leech_mode(user_id)
        is_leech = force_leech or leech_mode

        # 0. Enlace magnet:? o .torrent directo -> cola P2P inmediata
        if is_magnet_link(url_text) or is_torrent_url(url_text):
            bt_name = "Descarga Magnet" if is_magnet_link(url_text) else (Path(urlparse(url_text).path).name or "archivo.torrent")
            await _enqueue_leech_job(
                message=message,
                user_id=user_id,
                user_label=user_label,
                filename=bt_name,
                file_size=None,
                opts=opts,
                source_url=url_text,
                is_torrent=True,
            )
            return

        parsed = urlparse(url_text)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            if force_leech:
                await message.reply_text("❌ Enlace inválido. Envía una URL `http://`, `https://` o `magnet:?`.")
            return

        early_dedup_key = make_canonical_item_key(url_text)
        if not bypass_dedup:
            prev_rec = await db.is_item_processed(early_dedup_key)
            if prev_rec is not None:
                tok = secrets.token_hex(5)
                prompt = await message.reply_text(
                    f"♻️ **Enlace Ya Procesado (Anti-Duplicados)**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Archivo previo:** `{prev_rec.title[:56] or 'Video / Archivo'}`\n"
                    f"├ **Acción previa:** `{prev_rec.action_kind or 'completado'}`\n"
                    f"└ ¿Quieres procesarlo otra vez de todas formas?",
                    reply_markup=build_dedup_prompt_keyboard(tok),
                    quote=True,
                )
                dedup_drafts[tok] = DedupDraft(
                    token=tok,
                    user_id=user_id,
                    user_label=user_label,
                    chat_id=message.chat.id,
                    url=url_text,
                    force_leech=force_leech,
                    dedup_key=early_dedup_key,
                    prompt_message=prompt,
                )
                return

        raw_name = Path(parsed.path).name or "video_enlace.mp4"
        maybe_non_video = is_non_video_filename(raw_name) or (identify_file_host(url_text) is not None)
        page_ctx: WebPageContext | None = None
        if not maybe_non_video:
            page_ctx = await fetch_web_page_context(url_text, _validate_external_url)

        early_series = (
            page_ctx.series_meta
            if page_ctx and page_ctx.series_meta
            else extract_series_episode_meta(url_text, page_ctx.title if page_ctx else "")
        )
        # Si es ficha /series/... con 1 sola temporada y sin capítulos locales, cargar su /season/ automáticamente
        if (
            page_ctx is not None
            and not maybe_non_video
            and (early_series is None or early_series.episode is None)
            and len(page_ctx.seasons) == 1
            and len(page_ctx.chapters) <= 1
        ):
            s0 = page_ctx.seasons[0]
            _, s_chaps = await fetch_season_chapters(
                season_url=s0.url,
                url_validator=_validate_external_url,
                season_num=s0.number,
            )
            if s_chaps:
                page_ctx.chapters = s_chaps

        # Si es ficha /series/... con múltiples temporadas (2+), abrir selector de temporada o Todas
        if (
            page_ctx is not None
            and not maybe_non_video
            and (early_series is None or early_series.episode is None)
            and len(page_ctx.seasons) >= 2
        ):
            tok = secrets.token_hex(5)
            series_title = (
                (early_series.series_name if early_series and early_series.series_name else "")
                or page_ctx.title
                or sanitize_filename_stem(raw_name, max_len=80)
                or "Serie"
            )
            s_draft = SeriesSeasonsDraft(
                token=tok,
                user_id=user_id,
                user_label=user_label,
                chat_id=message.chat.id,
                page_url=page_ctx.page_url,
                series_name=series_title,
                seasons=list(page_ctx.seasons),
                selected_height=opts.max_height,
                mode_compress=not is_leech,
                options=opts,
                message=await message.reply_text("🔎 **Analizando temporadas...**", quote=True),
            )
            series_drafts[tok] = s_draft
            with contextlib.suppress(Exception):
                await s_draft.message.edit_text(
                    _build_series_seasons_text(s_draft),
                    reply_markup=build_series_seasons_keyboard(
                        tok=tok,
                        seasons=[(s.number, s.title) for s in s_draft.seasons],
                        selected_height=s_draft.selected_height,
                        mode_compress=s_draft.mode_compress,
                    ),
                )
            return

        is_series_batch_page = bool(
            page_ctx and len(page_ctx.chapters) > 1 and (early_series is None or early_series.episode is None)
        )

        if auto_mode and not is_leech and not maybe_non_video and not is_series_batch_page:
            auto_name = raw_name
            if early_series and early_series.episode is not None and early_series.formatted_stem:
                ext = Path(raw_name).suffix if Path(raw_name).suffix.lower() in VIDEO_EXTENSIONS else ".mp4"
                auto_name = f"{early_series.formatted_stem}{ext}"
                opts.custom_output_name = early_series.formatted_stem
            await _enqueue_auto_job(
                message=message,
                user_id=user_id,
                user_label=user_label,
                filename=auto_name,
                file_size=None,
                opts=opts,
                source_url=url_text,
                download_max_height=opts.max_height,
                dedup_key=early_dedup_key,
            )
            return

        probe_msg = await message.reply_text(
            (
                "⬇️ **Analizando enlace (Leech)...**\nConsultando archivo, resoluciones y peso..."
                if is_leech
                else "🔎 **Analizando enlace...**\nConsultando archivo, resoluciones y pesos disponibles..."
            ),
            quote=True,
        )

        url_info: UrlProbeInfo | None = None
        probe_err = ""
        if not is_series_batch_page:
            try:
                url_info = await probe_url_info(url_text, gofile_token=config.gofile_token)
            except HostExtractionError as exc:
                logger.warning("Servidor de archivos bloqueado o no disponible (%s): %s", url_text, exc)
                with contextlib.suppress(Exception):
                    await probe_msg.edit_text(f"❌ {exc}")
                return
            except RuntimeError as exc:
                err_txt = str(exc)
                if any(
                    kw in err_txt.lower()
                    for kw in ("privada", "locales", "http://", "resolver", "reservadas")
                ):
                    logger.warning("URL bloqueada por validación (%s): %s", url_text, err_txt)
                    with contextlib.suppress(Exception):
                        await probe_msg.edit_text(f"❌ {err_txt}")
                    return
                logger.warning("No se pudo pre-analizar URL %s: %s", url_text, err_txt)
                probe_err = err_txt
                url_info = None
            except Exception as exc:
                logger.exception("Fallo inesperado analizando URL %s", url_text)
                probe_err = str(exc) or exc.__class__.__name__
                url_info = None

        dedup_key = make_canonical_item_key(
            url_text,
            media_id=url_info.media_id if url_info else None,
            extractor=url_info.extractor_key if url_info else None,
        )
        if not bypass_dedup and dedup_key != early_dedup_key and not (url_info and url_info.is_live):
            prev_rec2 = await db.is_item_processed(dedup_key)
            if prev_rec2 is not None:
                tok = secrets.token_hex(5)
                dedup_drafts[tok] = DedupDraft(
                    token=tok,
                    user_id=user_id,
                    user_label=user_label,
                    chat_id=message.chat.id,
                    url=url_text,
                    force_leech=force_leech,
                    dedup_key=dedup_key,
                    prompt_message=probe_msg,
                )
                with contextlib.suppress(Exception):
                    await probe_msg.edit_text(
                        f"♻️ **Video Ya Procesado (Anti-Duplicados)**\n"
                        f"`{DIVIDER}`\n"
                        f"├ **Título previo:** `{prev_rec2.title[:56] or (url_info.title if url_info else raw_name)}`\n"
                        f"└ ¿Quieres descargarlo/comprimirlo nuevamente?",
                        reply_markup=build_dedup_prompt_keyboard(tok),
                    )
                return

        # Directo en vivo detectado -> menú DVR dedicado (Tal cual vs Comprimir al acabar)
        if url_info is not None and url_info.is_live:
            tok = secrets.token_hex(5)
            sel_h: int | None = None
            if opts.max_height and url_info.formats:
                for fmt in url_info.formats:
                    if fmt.height <= opts.max_height:
                        sel_h = fmt.height
                        break
            if sel_h is None and url_info.formats:
                sel_h = url_info.formats[0].height
            live_d = LiveDraft(
                token=tok,
                user_id=user_id,
                user_label=user_label,
                chat_id=message.chat.id,
                url=url_text,
                title=url_info.title or "Directo en vivo",
                filename=url_info.filename or "directo.mp4",
                url_info=url_info,
                selected_height=sel_h,
                post_action="raw" if is_leech else "compress",
                options=opts,
                message=probe_msg,
                dedup_key=dedup_key,
            )
            live_drafts[tok] = live_d
            with contextlib.suppress(Exception):
                await probe_msg.edit_text(
                    _build_live_draft_text(live_d),
                    reply_markup=build_live_url_keyboard(
                        tok, url_info.formats, live_d.selected_height, live_d.post_action
                    ),
                )
            return

        series_meta = (
            page_ctx.series_meta
            if page_ctx and page_ctx.series_meta
            else extract_series_episode_meta(
                url_text,
                (page_ctx.title if page_ctx and page_ctx.title else (url_info.title if url_info else "")),
            )
        )
        detected_chapters: list[DetectedChapter] = list(page_ctx.chapters) if page_ctx else []

        # Fallback a navegador headless Chromium (Playwright) o vista de serie por capítulos
        has_probe_video = bool(
            url_info is not None and (url_info.is_direct or url_info.formats)
        )
        should_sniff = not maybe_non_video and not has_probe_video
        sniff_res: WebSniffResult | None = None
        if should_sniff and is_playwright_available() and len(detected_chapters) <= 1:
            with contextlib.suppress(Exception):
                await probe_msg.edit_text(
                    "🌐 **Abriendo página en Chromium headless...**\n"
                    "Detectando streams (`.m3u8`/`.mp4`), calidades y capítulos disponibles..."
                )
            try:
                sniff_res = await sniff_web_media(url_text, _validate_external_url)
            except Exception as exc:
                logger.warning("Playwright web sniffer falló para %s: %s", url_text[:80], exc)
                if not probe_err:
                    probe_err = str(exc)

        if sniff_res and len(sniff_res.chapters) > len(detected_chapters):
            detected_chapters = list(sniff_res.chapters)
        if sniff_res and sniff_res.series_meta and (series_meta is None or series_meta.episode is None):
            series_meta = sniff_res.series_meta

        has_sniff_streams = bool(sniff_res and sniff_res.streams)
        if has_sniff_streams or (not has_probe_video and len(detected_chapters) > 1):
            web_info: UrlProbeInfo | None = None
            sel_h: int | None = None
            raw_web_title = (
                (sniff_res.title if sniff_res else "")
                or (page_ctx.title if page_ctx else "")
                or (series_meta.series_name if series_meta else "")
                or raw_name
            )
            if has_sniff_streams and sniff_res is not None:
                best_st = sniff_res.streams[0]
                fmt_opts = [
                    UrlFormatOption(
                        height=v.height,
                        width=v.width,
                        label=f"{v.height}p",
                        fps=v.fps,
                        est_bytes=None,
                        is_approx=True,
                    )
                    for v in best_st.variants
                ]
                var_map = {v.height: v.url for v in best_st.variants}
                if series_meta and series_meta.formatted_stem:
                    clean_stem = series_meta.formatted_stem
                    opts.custom_output_name = clean_stem
                else:
                    clean_stem = sanitize_filename_stem(strip_bracketed_id(raw_web_title), max_len=90) or "video_web"
                web_info = UrlProbeInfo(
                    url=best_st.stream_url,
                    title=clean_stem,
                    filename=f"{clean_stem}.mp4",
                    duration=None,
                    is_direct=(best_st.kind == "direct"),
                    direct_bytes=best_st.size_bytes,
                    formats=fmt_opts,
                    custom_headers=dict(best_st.headers or sniff_res.page_headers),
                    custom_cookies=dict(best_st.cookies or sniff_res.cookies),
                    variant_urls=var_map,
                    sniffer_used=True,
                )
                sel_h = fmt_opts[0].height if fmt_opts else None
                if opts.max_height and fmt_opts:
                    for f in fmt_opts:
                        if f.height <= opts.max_height:
                            sel_h = f.height
                            break
            else:
                clean_stem = (
                    series_meta.formatted_stem
                    if series_meta and series_meta.formatted_stem
                    else sanitize_filename_stem(strip_bracketed_id(raw_web_title), max_len=90) or "Serie"
                )
                sel_h = opts.max_height
                if sniff_res is None:
                    sniff_res = WebSniffResult(
                        page_url=page_ctx.page_url if page_ctx else url_text,
                        title=clean_stem,
                        streams=[],
                        chapters=detected_chapters,
                        series_meta=series_meta,
                    )

            tok = secrets.token_hex(5)
            eff_page_url = sniff_res.page_url if sniff_res else (page_ctx.page_url if page_ctx else url_text)
            web_d = WebCaptureDraft(
                token=tok,
                user_id=user_id,
                user_label=user_label,
                chat_id=message.chat.id,
                page_url=eff_page_url,
                title=clean_stem,
                filename=f"{clean_stem}.mp4",
                url_info=web_info,
                sniff_result=sniff_res,
                selected_height=sel_h,
                mode_compress=not is_leech,
                options=opts,
                message=probe_msg,
                has_current_video=has_sniff_streams,
                series_name=(series_meta.series_name if series_meta else clean_stem),
                series_season=(series_meta.season if series_meta else 1),
                dedup_key=make_canonical_item_key(eff_page_url),
            )
            web_drafts[tok] = web_d
            with contextlib.suppress(Exception):
                await probe_msg.edit_text(
                    _build_web_capture_text(web_d),
                    reply_markup=build_web_capture_keyboard(
                        tok=tok,
                        url_info=web_info,
                        selected_height=web_d.selected_height,
                        mode_compress=web_d.mode_compress,
                        chapters_count=len(detected_chapters),
                        has_current_video=has_sniff_streams,
                    ),
                )
            return

        sel_height: int | None = None
        file_size: int | None = None
        duration: float | None = None
        width: int | None = None
        height: int | None = None
        final_name = strip_bracketed_id(raw_name) or raw_name

        if url_info is not None:
            base_url_fname = strip_bracketed_id(url_info.filename or raw_name) or raw_name
            final_name = base_url_fname
            if series_meta and series_meta.episode is not None and series_meta.formatted_stem:
                ext = Path(base_url_fname).suffix
                if not ext or ext.lower() not in VIDEO_EXTENSIONS:
                    ext = ".mp4"
                final_name = f"{series_meta.formatted_stem}{ext}"
                opts.custom_output_name = series_meta.formatted_stem
                url_info.title = series_meta.formatted_stem
                url_info.filename = final_name
            duration = url_info.duration
            if url_info.formats:
                chosen_fmt = url_info.formats[0]
                if opts.max_height:
                    for fmt in url_info.formats:
                        if fmt.height == opts.max_height or fmt.width == opts.max_height:
                            chosen_fmt = fmt
                            break
                sel_height = chosen_fmt.height
                file_size = chosen_fmt.est_bytes
                width = chosen_fmt.width
                height = chosen_fmt.height
            elif url_info.direct_bytes:
                file_size = url_info.direct_bytes

        # Si el servidor respondió Content-Type .torrent -> Leech P2P
        if url_info is not None and (
            "bittorrent" in (url_info.content_type or "").lower()
            or final_name.lower().endswith(".torrent")
        ):
            await _enqueue_leech_job(
                message=message,
                user_id=user_id,
                user_label=user_label,
                filename=final_name,
                file_size=file_size,
                opts=opts,
                source_url=url_text,
                status_message=probe_msg,
                resolved_host=url_info.resolved_host,
                is_torrent=True,
                dedup_key=dedup_key,
            )
            return

        # Archivo no-video directo (.rar, .zip, .7z, .pdf, .iso, etc.) -> Auto-Leech sin menú de video
        is_non_video_direct = bool(
            url_info is not None and (url_info.is_non_video or (url_info.is_direct and is_non_video_filename(final_name)))
        )
        if is_non_video_direct:
            is_leech = True
        elif auto_mode and not is_leech:
            await _enqueue_auto_job(
                message=message,
                user_id=user_id,
                user_label=user_label,
                filename=final_name,
                file_size=file_size,
                opts=opts,
                source_url=url_text,
                download_max_height=sel_height or opts.max_height,
                dedup_key=dedup_key,
            )
            with contextlib.suppress(Exception):
                await probe_msg.delete()
            return

        tg_limit = await queue_mgr.effective_tg_limit_bytes(user_id)
        est_for_2gb = file_size or (url_info.direct_bytes if url_info else None) or 0
        show_over_2gb = est_for_2gb > tg_limit
        can_split_over_2gb = (
            False
            if is_non_video_direct
            else (
                await asyncio.to_thread(
                    queue_mgr.can_split_for_bytes,
                    est_for_2gb,
                    False,
                    bool(url_info and url_info.formats),
                )
                if show_over_2gb
                else True
            )
        )
        initial_over_2gb: Literal["auto", "link", "split"] = (
            "link" if (show_over_2gb and not can_split_over_2gb) else "auto"
        )

        if is_leech:
            has_choices = (
                url_info is not None
                and not url_info.is_direct
                and (
                    len(url_info.formats) > 1
                    or len(url_info.audio_languages) >= 2
                    or url_info.has_subtitles
                    or (show_over_2gb and can_split_over_2gb)
                )
            )
            if show_over_2gb and (is_non_video_direct or (url_info is not None and url_info.is_direct)):
                tok = secrets.token_hex(5)
                est_parts = max(1, math.ceil(est_for_2gb / RAW_STREAM_PART_BYTES))
                is_arc = is_archive_file(Path(final_name))
                archive_drafts[tok] = ArchiveDraft(
                    token=tok,
                    user_id=user_id,
                    user_label=user_label,
                    chat_id=message.chat.id,
                    filename=final_name,
                    file_size=est_for_2gb,
                    source_url=url_text,
                    resolved_host=url_info.resolved_host if url_info else None,
                    prompt_message=probe_msg,
                )
                with contextlib.suppress(Exception):
                    await probe_msg.edit_text(
                        f"📦 **Archivo > 2 GB Detectado (`{human_bytes(est_for_2gb)}`)**\n"
                        f"`{DIVIDER}`\n"
                        f"├ **Archivo:** `{final_name[:58]}`\n"
                        f"├ **Partes estimadas:** `{est_parts}` × `≤ 1.85 GiB` *(verificación SHA-256)*\n"
                        f"└ **Elige cómo quieres procesarlo o entregarlo:**",
                        reply_markup=build_over2gb_url_choice_keyboard(tok, is_archive=is_arc),
                    )
                return

            if not has_choices or auto_mode or is_non_video_direct:
                await _enqueue_leech_job(
                    message=message,
                    user_id=user_id,
                    user_label=user_label,
                    filename=final_name,
                    file_size=file_size,
                    opts=opts,
                    source_url=url_text,
                    download_max_height=sel_height,
                    status_message=probe_msg,
                    expect_video=bool(url_info and url_info.formats),
                    source_is_direct=bool(url_info and url_info.is_direct),
                    over_2gb_mode=initial_over_2gb,
                    resolved_host=url_info.resolved_host if url_info else None,
                    dedup_key=dedup_key,
                )
                return

        sid = secrets.token_hex(5)
        summary = format_draft_summary(
            filename=final_name,
            file_size=file_size,
            duration=duration,
            width=width,
            height=height,
            opts=opts,
            source_is_url=True,
            url_info=url_info,
            selected_dl_height=sel_height,
            over_2gb_mode=initial_over_2gb,
            show_over_2gb=show_over_2gb,
            can_split_over_2gb=can_split_over_2gb,
        )
        if probe_err:
            summary += f"\n⚠️ **Pre-análisis:** `{probe_err[:140]}`"

        if is_leech:
            kb = build_url_quality_keyboard(
                sid,
                url_info,
                sel_height,
                over_2gb_mode=initial_over_2gb,
                show_over_2gb=show_over_2gb,
                can_split_over_2gb=can_split_over_2gb,
                chapters_count=len(detected_chapters),
            )
        else:
            kb = build_main_config_keyboard(
                sid,
                opts,
                source_is_url=True,
                url_info=url_info,
                selected_dl_height=sel_height,
                over_2gb_mode=initial_over_2gb,
                show_over_2gb=show_over_2gb,
                can_split_over_2gb=can_split_over_2gb,
                chapters_count=len(detected_chapters),
            )
        with contextlib.suppress(Exception):
            await probe_msg.edit_text(summary, reply_markup=kb)

        sessions[sid] = DraftSession(
            session_id=sid,
            user_id=user_id,
            user_label=user_label,
            chat_id=message.chat.id,
            config_message=probe_msg,
            filename=final_name,
            file_size=file_size,
            duration=duration,
            width=width,
            height=height,
            options=opts,
            source_url=url_text,
            url_info=url_info,
            download_max_height=sel_height,
            over_2gb_mode=initial_over_2gb,
            url_menu_return_to="dl_menu" if is_leech else "main",
            dedup_key=dedup_key,
            chapters=detected_chapters,
            series_meta=series_meta,
        )

    # ── Comandos informativos, perfil y accesos rápidos (/mediainfo, /ss) ────

    @app.on_message(filters.private & filters.command("start"))
    async def cmd_start(_client: Client, message: Message) -> None:
        if not await _check_access(message):
            return
        user_id = message.from_user.id
        is_owner = user_id == config.owner_id
        text, auto_mode, leech_mode = await _render_home_text(user_id)
        await message.reply_text(
            text,
            reply_markup=build_start_keyboard(
                is_owner=is_owner,
                auto_mode=auto_mode,
                leech_mode=leech_mode,
            ),
        )

    @app.on_message(filters.private & filters.command("help"))
    async def cmd_help(_client: Client, message: Message) -> None:
        if not await _check_access(message):
            return
        is_owner = bool(message.from_user and message.from_user.id == config.owner_id)
        await message.reply_text(
            _render_help_text(is_owner),
            reply_markup=build_back_home_keyboard(),
        )

    @app.on_message(filters.private & filters.command("id"))
    async def cmd_id(_client: Client, message: Message) -> None:
        if not message.from_user:
            return
        await message.reply_text(f"🆔 **Tu ID de Telegram:** `{message.from_user.id}`")

    @app.on_message(filters.private & filters.command("mediainfo"))
    async def cmd_mediainfo(_client: Client, message: Message) -> None:
        if not await _check_access(message):
            return
        reply = message.reply_to_message
        meta = _extract_video_meta(reply) if reply else None
        if not reply or not meta:
            await message.reply_text(
                "🔎 Responde con `/mediainfo` a cualquier **video o archivo de video** para ver su ficha técnica completa."
            )
            return
        filename, file_size, _, _, _ = meta
        job_id = secrets.token_hex(4)
        status = await message.reply_text(
            f"🔎 **MediaInfo · En cola**\n`{DIVIDER}`\n├ **Archivo:** `{filename[:56]}`\n└ **Trabajo:** `{job_id}`",
            reply_markup=build_job_cancel_keyboard(job_id),
            quote=True,
        )
        job = CompressionJob(
            job_id=job_id,
            user_id=message.from_user.id,
            user_label=_format_user_label(message.from_user),
            chat_id=message.chat.id,
            status_message=status,
            filename=filename,
            options=CompressionOptions(),
            source_message=reply,
            expected_size=file_size or (200 * 1024 * 1024),
            action_kind="mediainfo",
        )
        await queue_mgr.enqueue(job)

    @app.on_message(filters.private & filters.command("ss"))
    async def cmd_screenshots(_client: Client, message: Message) -> None:
        if not await _check_access(message):
            return
        reply = message.reply_to_message
        meta = _extract_video_meta(reply) if reply else None
        if not reply or not meta:
            await message.reply_text(
                "🖼 Responde con `/ss` a cualquier **video o archivo de video** para generar su cuadrícula 3×3 de capturas."
            )
            return
        filename, file_size, _, _, _ = meta
        job_id = secrets.token_hex(4)
        status = await message.reply_text(
            f"🖼 **Cuadrícula 3×3 · En cola**\n`{DIVIDER}`\n├ **Archivo:** `{filename[:56]}`\n└ **Trabajo:** `{job_id}`",
            reply_markup=build_job_cancel_keyboard(job_id),
            quote=True,
        )
        job = CompressionJob(
            job_id=job_id,
            user_id=message.from_user.id,
            user_label=_format_user_label(message.from_user),
            chat_id=message.chat.id,
            status_message=status,
            filename=filename,
            options=CompressionOptions(),
            source_message=reply,
            expected_size=file_size or (200 * 1024 * 1024),
            action_kind="screenshots_grid",
        )
        await queue_mgr.enqueue(job)

    @app.on_message(filters.private & filters.command("auto"))
    async def cmd_auto(_client: Client, message: Message) -> None:
        if not await _check_access(message):
            return
        user_id = message.from_user.id
        opts, currently_on = await _load_user_options(user_id)
        new_state = not currently_on
        await db.set_auto_mode(user_id, new_state)
        if new_state:
            await message.reply_text(
                "⚡ **Modo Lotes ACTIVADO**\n"
                f"`{DIVIDER}`\n"
                "Reenvíame varios videos seguidos y entrarán directo a la cola sin pedir confirmación.\n"
                f"├ **Ajuste:** {_format_saved_preset_line(opts)}\n"
                f"└ **Marca de agua:** `{opts.watermark_text or 'Ninguna'}`\n\n"
                "💡 *Para cambiar tu ajuste favorito, apaga `/auto`, configura un video y pulsa `💾 Guardar Auto`.*"
            )
        else:
            await message.reply_text(
                "🎛 **Modo Lotes DESACTIVADO**\n"
                f"`{DIVIDER}`\n"
                "Cada video volverá a abrir el panel de configuración manual."
            )

    @app.on_message(filters.private & filters.command("leech"))
    async def cmd_leech(_client: Client, message: Message) -> None:
        if not await _check_access(message):
            return
        user_id = message.from_user.id
        user_label = _format_user_label(message.from_user)
        raw_text = (message.text or "").strip()
        parts = raw_text.split(maxsplit=1)
        target_url: str | None = None

        if len(parts) >= 2 and parts[1].strip():
            match = re.search(
                r"(?:https?://\S+|magnet:\?xt=urn:[a-z0-9]+:[a-z0-9]{16,}\S*)",
                parts[1].strip(),
                re.IGNORECASE,
            )
            if not match:
                await message.reply_text(
                    "⬇️ **Uso de `/leech`**\n"
                    f"`{DIVIDER}`\n"
                    "├ `/leech https://...` o `/leech magnet:?...` — Descarga directa sin recomprimir\n"
                    "├ Responde `/leech` a un enlace enviado antes\n"
                    "└ `/leech` (solo) — Activa o desactiva el **Modo Leech** para tus próximos enlaces"
                )
                return
            target_url = match.group(0)
        elif message.reply_to_message:
            reply_txt = (
                message.reply_to_message.text
                or message.reply_to_message.caption
                or ""
            ).strip()
            match = re.search(
                r"(?:https?://\S+|magnet:\?xt=urn:[a-z0-9]+:[a-z0-9]{16,}\S*)",
                reply_txt,
                re.IGNORECASE,
            )
            if match:
                target_url = match.group(0)

        if target_url:
            await _handle_url_request(
                message=message,
                user_id=user_id,
                user_label=user_label,
                url_text=target_url,
                force_leech=True,
            )
            return

        currently_on = await _is_leech_mode(user_id)
        new_state = not currently_on
        await _set_leech_mode(user_id, new_state)
        if new_state:
            await message.reply_text(
                "⬇️ **Modo Leech ACTIVADO**\n"
                f"`{DIVIDER}`\n"
                "Los enlaces que envíes ahora se descargarán **sin recomprimir**.\n"
                "├ Si hay varias resoluciones (ej. YouTube), podrás elegir calidad y peso antes de bajar.\n"
                "├ Si es un archivo o enlace directo, se enviará tal cual.\n"
                "└ Los videos reenviados de Telegram siguen abriendo el Encoder normal.\n\n"
                "💡 *Vuelve a escribir `/leech` para regresar al modo Encoder por defecto.*"
            )
        else:
            await message.reply_text(
                "🎬 **Modo Leech DESACTIVADO (Modo Encoder)**\n"
                f"`{DIVIDER}`\n"
                "Los enlaces volverán a abrir el panel de compresión.\n"
                "💡 *Aún puedes usar `/leech <enlace>` cuando quieras bajar algo puntual sin comprimir.*"
            )

    @app.on_message(filters.private & filters.command("setwatermark"))
    async def cmd_setwatermark(_client: Client, message: Message) -> None:
        if not await _check_access(message):
            return
        parts = message.text.split(maxsplit=1)
        if len(parts) < 2 or not parts[1].strip():
            await message.reply_text(
                "🏷 **Marca de Agua**\n"
                f"`{DIVIDER}`\n"
                "Uso: `/setwatermark @TuCanal`\n"
                "Usa `/delwatermark` para quitarla."
            )
            return
        wm_text = parts[1].strip()[:48]
        await db.set_watermark(message.from_user.id, wm_text)
        await message.reply_text(
            f"✅ **Marca de agua guardada:** `{wm_text}`\n"
            "*(Puedes cambiar la esquina en `✂️ Trim / Marca / Meta` al configurar un video.)*"
        )

    @app.on_message(filters.private & filters.command("delwatermark"))
    async def cmd_delwatermark(_client: Client, message: Message) -> None:
        if not await _check_access(message):
            return
        await db.set_watermark(message.from_user.id, "")
        await message.reply_text("🗑 Marca de agua eliminada.")

    @app.on_message(filters.private & filters.command("setthumb"))
    async def cmd_setthumb(_client: Client, message: Message) -> None:
        if not await _check_access(message):
            return
        reply = message.reply_to_message
        if not reply or not reply.photo:
            await message.reply_text(
                "🖼 Responde con `/setthumb` a una **foto** para fijarla como tu miniatura personalizada."
            )
            return
        await db.set_custom_thumb(message.from_user.id, reply.photo.file_id)
        await message.reply_text("✅ Miniatura personalizada guardada para tus próximos videos.")

    @app.on_message(filters.private & filters.command("delthumb"))
    async def cmd_delthumb(_client: Client, message: Message) -> None:
        if not await _check_access(message):
            return
        await db.set_custom_thumb(message.from_user.id, None)
        await message.reply_text("🗑 Miniatura personalizada eliminada (volverá a generarse automáticamente).")

    @app.on_message(filters.private & filters.command("queue"))
    async def cmd_queue(_client: Client, message: Message) -> None:
        if not await _check_access(message):
            return
        await message.reply_text(_render_queue_text())

    @app.on_message(filters.private & filters.command("stats"))
    async def cmd_stats(_client: Client, message: Message) -> None:
        if not await _check_access(message):
            return
        await message.reply_text(await _render_stats_text())

    # ── Callbacks del Menú Principal (/start) ─────────────────────────────────

    async def _render_channels_text(user_id: int) -> tuple[str, list[WatchedChannelRecord]]:
        channels = await db.list_watched_channels(user_id=user_id)
        interval_min = max(1, round(config.live_monitor_interval_sec / 60))
        lines = [
            "📡 **Canales Seguidos (Grabación Automática)**",
            f"`{DIVIDER}`",
            f"├ **Intervalo de sondeo:** `cada ~{interval_min} min` (`{config.live_monitor_interval_sec}s`)",
            f"├ **Canales configurados:** `{len(channels)}`",
            "└ **Anti-duplicados:** `SQLite activo`",
            "",
        ]
        if not channels:
            lines.append("📭 *No sigues ningún canal todavía.*")
            lines.append("Pulsa `➕ Añadir Canal` o usa `/canales https://youtube.com/@canal`.")
        else:
            lines.append("Toca un canal para elegir **Tal cual vs Comprimir al acabar**, calidad o comprobar ahora:")
        return "\n".join(lines), channels

    def _render_channel_detail_text(ch: WatchedChannelRecord) -> str:
        status_lbl = "🟢 Activo" if ch.enabled else "⏸ Pausado"
        mode_lbl = "🎬 Grabar y Comprimir al acabar" if ch.post_action == "compress" else "📤 Grabar y Subir tal cual"
        res_lbl = f"{ch.max_height}p" if ch.max_height else "Máxima automática"
        return (
            f"📡 **Canal Seguido**\n"
            f"`{DIVIDER}`\n"
            f"├ **Nombre:** `{(ch.channel_name or 'Pendiente de detectar')[:56]}`\n"
            f"├ **URL:** `{ch.channel_url[:64]}`\n"
            f"├ **Estado:** `{status_lbl}`\n"
            f"├ **Al detectar directo:** `{mode_lbl}`\n"
            f"├ **Calidad:** `{res_lbl}`\n"
            f"└ **Último directo ID:** `{ch.last_live_id or 'Ninguno aún'}`"
        )

    async def _render_output_channel_text(user_id: int) -> tuple[str, bool]:
        ch_id, ch_title = await db.get_output_channel(user_id)
        if ch_id:
            status_block = (
                f"├ **Estado:** `Activo (enviando resultados allí)`\n"
                f"├ **Canal destino:** `{ch_title or 'Canal configurado'}`\n"
                f"└ **ID:** `{ch_id}`"
            )
            has_ch = True
        else:
            status_block = (
                "├ **Estado:** `Desactivado (enviando aquí en tu chat privado)`\n"
                "└ **Canal destino:** `Ninguno`"
            )
            has_ch = False
        text = (
            "📤 **Canal de Resultados**\n"
            f"`{DIVIDER}`\n"
            f"{status_block}\n\n"
            "Cuando configuras un canal, los videos descargados/comprimidos, audios y partes se publican allí para mantener limpio este chat *(aquí solo verás el progreso y el aviso final)*.\n\n"
            "💡 **Cómo vincularlo:**\n"
            "• Añade este bot como **administrador** con permiso para publicar mensajes en tu canal.\n"
            "• Usa `/canal -1001234567890`, `/canal @TuCanal` o pulsa **⚙️ Configurar** y reenvía un post del canal."
        )
        return text, has_ch

    async def _configure_output_channel_from_input(
        user_id: int,
        message: Message,
        raw_input: str = "",
    ) -> tuple[bool, str]:
        cleaned = (raw_input or "").strip()
        fwd_chat = getattr(message, "forward_from_chat", None)

        if cleaned.lower() in {"off", "0", "clear", "desactivar", "borrar", "dm", "none"}:
            await db.set_output_channel(user_id, None)
            return True, "🏠 **Canal de resultados desactivado.** Los próximos archivos volverán a enviarse aquí."

        peer: int | str | None = None
        if fwd_chat is not None:
            peer = fwd_chat.id
        elif cleaned:
            m_tme = re.match(r"^https?://t\.me/([A-Za-z0-9_]{4,})(?:/\d+)?/?$", cleaned, re.IGNORECASE)
            if m_tme:
                slug = m_tme.group(1)
                if slug.lower() == "c":
                    return False, "❌ Para enlaces privados `t.me/c/...`, envía el ID numérico `-100...` o reenvía un mensaje del canal."
                peer = f"@{slug}"
            elif cleaned.lstrip("-").isdigit():
                peer = int(cleaned)
            elif cleaned.startswith("@") and len(cleaned) >= 5:
                peer = cleaned
            else:
                return False, "❌ Formato no válido. Envía `-1001234567890`, `@TuCanal`, `https://t.me/TuCanal`, `off` o reenvía un mensaje del canal."
        else:
            return False, "❌ Envía el ID (`-100...`), `@usuario` o reenvía un mensaje del canal."

        try:
            chat = await app.get_chat(peer)
        except Exception as exc:
            return False, f"❌ No pude acceder a ese chat/canal (`{exc}`). Asegúrate de haber añadido al bot."

        chat_type_str = str(getattr(chat, "type", "")).lower()
        chat_title = (getattr(chat, "title", None) or getattr(chat, "username", None) or str(chat.id)).strip()

        if "channel" in chat_type_str:
            try:
                me = await app.get_me()
                member = await app.get_chat_member(chat.id, me.id)
                privs = getattr(member, "privileges", None)
                status_s = str(getattr(member, "status", "")).lower()
                can_post = bool(privs and getattr(privs, "can_post_messages", False))
                if "administrator" not in status_s and "owner" not in status_s and "creator" not in status_s:
                    return False, f"❌ El bot debe ser **administrador** en **{chat_title}** con permiso para publicar mensajes."
                if privs is not None and not can_post:
                    return False, f"❌ El bot es admin en **{chat_title}**, pero no tiene activado el permiso **Publicar mensajes**."
            except Exception as exc:
                return False, f"❌ No pude verificar mis permisos de administrador en **{chat_title}** (`{exc}`)."

        await db.set_output_channel(user_id, chat.id, chat_title)
        return True, f"✅ **Canal de resultados guardado:** `{chat_title}` (`{chat.id}`)"

    @app.on_message(filters.private & filters.command("canal"))
    async def cmd_canal(_client: Client, message: Message) -> None:
        if not await _check_access(message):
            return
        user_id = message.from_user.id
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) >= 2 and parts[1].strip():
            ok, feedback = await _configure_output_channel_from_input(user_id, message, parts[1].strip())
            if not ok:
                await message.reply_text(feedback)
                return
            txt, has_ch = await _render_output_channel_text(user_id)
            await message.reply_text(
                f"{feedback}\n\n{txt}",
                reply_markup=build_output_channel_keyboard(has_ch),
                disable_web_page_preview=True,
            )
            return

        txt, has_ch = await _render_output_channel_text(user_id)
        await message.reply_text(
            txt,
            reply_markup=build_output_channel_keyboard(has_ch),
            disable_web_page_preview=True,
        )

    @app.on_message(filters.private & filters.command("canales"))
    async def cmd_canales(_client: Client, message: Message) -> None:
        if not await _check_access(message):
            return
        user_id = message.from_user.id
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) >= 2 and parts[1].strip():
            raw_url = parts[1].strip()
            try:
                safe_url = await _validate_external_url(raw_url)
            except Exception as exc:
                await message.reply_text(f"❌ {exc}")
                return
            ch = await db.add_watched_channel(
                user_id=user_id,
                chat_id=message.chat.id,
                channel_url=safe_url,
                channel_name=urlparse(safe_url).path.strip("/")[:48] or urlparse(safe_url).netloc,
                post_action="raw",
                max_height=None,
            )
            await message.reply_text(
                _render_channel_detail_text(ch),
                reply_markup=build_channel_detail_keyboard(ch),
                disable_web_page_preview=True,
            )
            return

        txt, chs = await _render_channels_text(user_id)
        await message.reply_text(
            txt,
            reply_markup=build_channels_list_keyboard(chs),
            disable_web_page_preview=True,
        )

    @app.on_callback_query(
        filters.regex(r"^home:(main|queue|stats|help|canales|outchan|toggle_auto|toggle_leech)$")
    )
    async def cb_home(_client: Client, query: CallbackQuery) -> None:
        user_id = query.from_user.id
        if not await db.is_authorized(user_id, config.owner_id):
            await query.answer("Acceso restringido.", show_alert=True)
            return

        action = query.data.split(":", 1)[1]
        is_owner = user_id == config.owner_id

        if action == "toggle_auto":
            _, cur = await _load_user_options(user_id)
            await db.set_auto_mode(user_id, not cur)
            await query.answer(f"Modo Lotes: {'ON' if not cur else 'OFF'}")
            text, auto_mode, leech_mode = await _render_home_text(user_id)
            with contextlib.suppress(Exception):
                await query.message.edit_text(
                    text,
                    reply_markup=build_start_keyboard(
                        is_owner=is_owner,
                        auto_mode=auto_mode,
                        leech_mode=leech_mode,
                    ),
                )
            return

        if action == "toggle_leech":
            cur_leech = await _is_leech_mode(user_id)
            await _set_leech_mode(user_id, not cur_leech)
            await query.answer(f"Modo Leech: {'ON' if not cur_leech else 'OFF'}")
            text, auto_mode, leech_mode = await _render_home_text(user_id)
            with contextlib.suppress(Exception):
                await query.message.edit_text(
                    text,
                    reply_markup=build_start_keyboard(
                        is_owner=is_owner,
                        auto_mode=auto_mode,
                        leech_mode=leech_mode,
                    ),
                )
            return

        if action == "main":
            await query.answer()
            text, auto_mode, leech_mode = await _render_home_text(user_id)
            with contextlib.suppress(Exception):
                await query.message.edit_text(
                    text,
                    reply_markup=build_start_keyboard(
                        is_owner=is_owner,
                        auto_mode=auto_mode,
                        leech_mode=leech_mode,
                    ),
                )
            return

        if action == "queue":
            await query.answer()
            with contextlib.suppress(Exception):
                await query.message.edit_text(
                    _render_queue_text(),
                    reply_markup=build_back_home_keyboard(),
                )
            return

        if action == "stats":
            await query.answer()
            with contextlib.suppress(Exception):
                await query.message.edit_text(
                    await _render_stats_text(),
                    reply_markup=build_back_home_keyboard(),
                )
            return

        if action == "canales":
            await query.answer()
            txt, chs = await _render_channels_text(user_id)
            with contextlib.suppress(Exception):
                await query.message.edit_text(
                    txt,
                    reply_markup=build_channels_list_keyboard(chs),
                    disable_web_page_preview=True,
                )
            return

        if action == "outchan":
            await query.answer()
            txt, has_ch = await _render_output_channel_text(user_id)
            with contextlib.suppress(Exception):
                await query.message.edit_text(
                    txt,
                    reply_markup=build_output_channel_keyboard(has_ch),
                    disable_web_page_preview=True,
                )
            return

        if action == "help":
            await query.answer()
            with contextlib.suppress(Exception):
                await query.message.edit_text(
                    _render_help_text(is_owner),
                    reply_markup=build_back_home_keyboard(),
                )

    @app.on_callback_query(filters.regex(r"^outchan:(set|clear)$"))
    async def cb_outchan(_client: Client, query: CallbackQuery) -> None:
        user_id = query.from_user.id
        if not await db.is_authorized(user_id, config.owner_id):
            await query.answer("Acceso restringido.", show_alert=True)
            return
        action = query.data.split(":", 1)[1]
        if action == "clear":
            await db.set_output_channel(user_id, None)
            await query.answer("Resultados volverán al chat privado")
            txt, has_ch = await _render_output_channel_text(user_id)
            with contextlib.suppress(Exception):
                await query.message.edit_text(
                    txt,
                    reply_markup=build_output_channel_keyboard(has_ch),
                    disable_web_page_preview=True,
                )
            return

        awaiting_input[user_id] = ("outchan", "outchan_set")
        await query.answer("Envía el ID, @usuario o reenvía un post del canal")
        await query.message.reply_text(
            "📤 **Configurar Canal de Resultados**\n"
            "Envía el ID (`-1001234567890`), `@TuCanal` o **reenvía cualquier mensaje desde el canal**.\n"
            "*(Escribe `off` para desactivar o `cancelar` para salir.)*"
        )

    # ── Recepción de Video, Documento de Video o Subtítulo Externo (.srt/.ass) ─

    @app.on_message(filters.private & (filters.video | filters.document))
    async def on_video_message(_client: Client, message: Message) -> None:
        if not message.from_user:
            return
        user_id = message.from_user.id
        user_label = _format_user_label(message.from_user)

        # 0. ¿Estaba esperando configurar canal de resultados mediante reenvío multimedia?
        pending_state = awaiting_input.get(user_id)
        if pending_state and pending_state[1] == "outchan_set" and getattr(message, "forward_from_chat", None):
            awaiting_input.pop(user_id, None)
            ok, feedback = await _configure_output_channel_from_input(user_id, message, "")
            if not ok:
                awaiting_input[user_id] = ("outchan", "outchan_set")
                await message.reply_text(f"{feedback}\n*(Escribe `cancelar` para abortar.)*")
                return
            txt, has_ch = await _render_output_channel_text(user_id)
            await message.reply_text(
                f"{feedback}\n\n{txt}",
                reply_markup=build_output_channel_keyboard(has_ch),
                disable_web_page_preview=True,
            )
            return

        # 0b. ¿Estaba esperando un archivo de subtítulo externo (.srt / .ass / .vtt)?
        if pending_state and pending_state[1] == "attach_sub" and message.document:
            if not _is_subtitle_document(message):
                await message.reply_text(
                    "❌ Formato no compatible. Envía un archivo `.srt`, `.ass`, `.ssa` o `.vtt`."
                )
                return
            sid, _ = awaiting_input.pop(user_id)
            session = sessions.get(sid)
            if not session:
                await message.reply_text("⚠️ Esa sesión expiró. Reenvía el video para configurarlo de nuevo.")
                return
            sub_name = message.document.file_name or "subtitulo.srt"
            session.options.external_sub_file_id = message.document.file_id
            session.options.external_sub_name = sub_name
            if session.options.subtitle_mode == "none":
                session.options.subtitle_mode = "soft"
            await _refresh_session_message(session, view="tracks")
            await message.reply_text(
                f"✅ Subtítulo externo `{sub_name[:48]}` adjuntado (`{session.options.subtitle_mode}`).",
                quote=True,
            )
            return

        # 0b. Archivo .torrent enviado al chat -> Descarga P2P directa
        if _is_torrent_document(message):
            if not await _check_access(message):
                return
            t_name = message.document.file_name or f"archivo_{message.id}.torrent"
            await _enqueue_leech_job(
                message=message,
                user_id=user_id,
                user_label=user_label,
                filename=t_name,
                file_size=message.document.file_size,
                opts=(await _load_user_options(user_id))[0],
                source_message=message,
                is_torrent=True,
            )
            return

        # 0c. Archivo comprimido (.zip, .rar, .7z, .tar.*) -> Guardar / Descomprimir en /ls
        if _is_archive_document(message) and not _is_video_document(message):
            if not await _check_access(message):
                return
            _cleanup_old_sessions()
            doc = message.document
            a_name = doc.file_name or f"archivo_{message.id}.zip"
            a_size = int(doc.file_size or 0)
            tok = secrets.token_hex(5)
            prompt_msg = await message.reply_text(
                f"📦 **Archivo Comprimido Detectado**\n"
                f"`{DIVIDER}`\n"
                f"├ **Nombre:** `{a_name[:60]}`\n"
                f"└ **Peso:** `{human_bytes(a_size)}`\n\n"
                "Elige si quieres guardarlo o descomprimirlo en el workspace (`/ls`):",
                reply_markup=build_archive_action_keyboard(tok),
                quote=True,
            )
            archive_drafts[tok] = ArchiveDraft(
                token=tok,
                user_id=user_id,
                user_label=user_label,
                chat_id=message.chat.id,
                filename=a_name,
                file_size=a_size,
                source_message=message,
                prompt_message=prompt_msg,
            )
            return

        meta = _extract_video_meta(message)
        if not meta:
            return
        if not await _check_access(message):
            return

        _cleanup_old_sessions()
        opts, auto_mode = await _load_user_options(user_id)
        filename, file_size, duration, width, height = meta

        if auto_mode:
            await _enqueue_auto_job(
                message=message,
                user_id=user_id,
                user_label=user_label,
                filename=filename,
                file_size=file_size,
                opts=opts,
                source_message=message,
            )
            return

        sid = secrets.token_hex(5)
        summary = format_draft_summary(
            filename=filename,
            file_size=file_size,
            duration=duration,
            width=width,
            height=height,
            opts=opts,
        )
        cfg_msg = await message.reply_text(
            summary,
            reply_markup=build_main_config_keyboard(sid, opts),
            quote=True,
        )
        sessions[sid] = DraftSession(
            session_id=sid,
            user_id=user_id,
            user_label=user_label,
            chat_id=message.chat.id,
            config_message=cfg_msg,
            filename=filename,
            file_size=file_size,
            duration=duration,
            width=width,
            height=height,
            options=opts,
            source_message=message,
        )

    # ── Recepción de texto: inputs interactivos o enlace directo HTTP(S) ──────

    @app.on_message(
        filters.private
        & filters.text
        & ~filters.command(
            [
                "start",
                "help",
                "id",
                "auto",
                "leech",
                "canal",
                "canales",
                "ls",
                "extract",
                "unzip",
                "mediainfo",
                "ss",
                "setwatermark",
                "delwatermark",
                "queue",
                "stats",
                "setthumb",
                "delthumb",
                "live",
                "admin",
                "usage",
                "logs",
                "login",
                "cancellogin",
                "logout",
                "setdump",
                "adduser",
                "deluser",
                "users",
                "purge",
                "cancelall",
                "update",
            ]
        )
    )
    async def on_text_message(_client: Client, message: Message) -> None:
        if not message.from_user or not message.text:
            return
        user_id = message.from_user.id
        user_label = _format_user_label(message.from_user)
        text = message.text.strip()

        # 0. Asistente seguro /login
        if user_id == config.owner_id and user_session.login_in_progress:
            with contextlib.suppress(Exception):
                await message.delete()
            stage = user_session.current_stage
            try:
                if stage == "phone":
                    reply_txt = await user_session.submit_phone(text)
                    await message.reply_text(reply_txt)
                elif stage == "code":
                    done, reply_txt, session_str = await user_session.submit_code(text)
                    if done and session_str:
                        await db.set_setting("user_session_string", session_str)
                    await message.reply_text(reply_txt)
                elif stage == "password":
                    reply_txt, session_str = await user_session.submit_password(text)
                    await db.set_setting("user_session_string", session_str)
                    await message.reply_text(reply_txt)
            except Exception as exc:
                await message.reply_text(f"⚠️ {exc}")
            return

        # 1. Inputs interactivos del panel inline (/ls, comprimido, canal, canales, rango capítulos o DraftSession)
        if user_id in awaiting_input:
            sid, mode = awaiting_input.pop(user_id)

            if mode == "outchan_set":
                if text.lower() in {"cancelar", "cancel"}:
                    with contextlib.suppress(Exception):
                        await message.delete()
                    return
                ok, feedback = await _configure_output_channel_from_input(user_id, message, text)
                if not ok:
                    awaiting_input[user_id] = (sid, "outchan_set")
                    await message.reply_text(f"{feedback}\n*(Envía otro ID/@canal o `cancelar`.)*")
                    return
                txt, has_ch = await _render_output_channel_text(user_id)
                await message.reply_text(
                    f"{feedback}\n\n{txt}",
                    reply_markup=build_output_channel_keyboard(has_ch),
                    disable_web_page_preview=True,
                )
                return

            if mode == "add_channel":
                if text.lower() in {"cancelar", "cancel"}:
                    with contextlib.suppress(Exception):
                        await message.delete()
                    return
                try:
                    safe_url = await _validate_external_url(text)
                except Exception as exc:
                    awaiting_input[user_id] = (sid, "add_channel")
                    await message.reply_text(f"❌ {exc}\nEnvía un enlace válido o `cancelar`.")
                    return
                ch = await db.add_watched_channel(
                    user_id=user_id,
                    chat_id=message.chat.id,
                    channel_url=safe_url,
                    channel_name=urlparse(safe_url).path.strip("/")[:48] or urlparse(safe_url).netloc,
                    post_action="raw",
                    max_height=None,
                )
                await message.reply_text(
                    _render_channel_detail_text(ch),
                    reply_markup=build_channel_detail_keyboard(ch),
                    disable_web_page_preview=True,
                )
                return

            if mode == "web_range":
                if text.lower() in {"cancelar", "cancel"}:
                    with contextlib.suppress(Exception):
                        await message.delete()
                    return
                wdraft = web_drafts.get(sid)
                if not wdraft:
                    await message.reply_text("⚠️ Esa captura web expiró. Reenvía el enlace.")
                    return
                if not await _apply_web_chapter_selection(sid, wdraft, text, message):
                    awaiting_input[user_id] = (sid, "web_range")
                    await message.reply_text(
                        "❌ Selección inválida. Escribe por ejemplo `cap 1,5,26,67`, `2-6`, `1,3,5` o `todos` *(o `cancelar`)*."
                    )
                    return
                return

            if mode == "arc_pw":
                draft = archive_drafts.pop(sid, None)
                if not draft:
                    await message.reply_text("⚠️ Esa solicitud expiró. Reenvía el archivo comprimido.")
                    return
                if text.lower() in {"cancelar", "cancel"}:
                    with contextlib.suppress(Exception):
                        await message.delete()
                    return
                with contextlib.suppress(Exception):
                    await message.delete()
                await _enqueue_workspace_job(
                    message=message,
                    user_id=user_id,
                    user_label=user_label,
                    filename=draft.filename,
                    file_size=draft.file_size,
                    action_kind="extract_to_workspace",
                    source_message=draft.source_message,
                    source_url=draft.source_url,
                    resolved_host=draft.resolved_host,
                    archive_password=text,
                    status_message=draft.prompt_message,
                )
                return

            if mode.startswith("ls_pw:"):
                ls_state = ls_views.get(sid)
                if not ls_state:
                    await message.reply_text("⚠️ Esa vista de `/ls` expiró. Ejecuta `/ls` de nuevo.")
                    return
                if text.lower() in {"cancelar", "cancel"}:
                    with contextlib.suppress(Exception):
                        await message.delete()
                    return
                try:
                    idx = int(mode.split(":", 1)[1])
                    entry = ls_state.entries[idx]
                    target_path = resolve_workspace_path(config.workspace_dir, entry.rel_path)
                except (ValueError, IndexError):
                    await message.reply_text("⚠️ No se encontró ese archivo en `/ls`.")
                    return
                with contextlib.suppress(Exception):
                    await message.delete()
                await _enqueue_workspace_job(
                    message=message,
                    user_id=user_id,
                    user_label=user_label,
                    filename=entry.name,
                    file_size=entry.size_bytes,
                    action_kind="extract_to_workspace",
                    local_source_path=target_path,
                    archive_password=text,
                )
                return

            session = sessions.get(sid)
            if not session:
                await message.reply_text("⚠️ Esa sesión expiró. Reenvía el video para configurarlo de nuevo.")
                return

            if text.lower() in {"cancelar", "cancel"}:
                with contextlib.suppress(Exception):
                    await message.delete()
                return

            if mode == "custom_mb":
                try:
                    mb_val = float(text.replace(",", ".").replace("mb", "").replace("MB", "").strip())
                    if mb_val < 2 or mb_val > 10240:
                        raise ValueError
                except ValueError:
                    awaiting_input[user_id] = (sid, mode)
                    await message.reply_text("❌ Escribe un número entre `2` y `10240` (ej: `45` o `150`).")
                    return
                session.options.target_mb = round(mb_val, 1)
                with contextlib.suppress(Exception):
                    await message.delete()
                await _refresh_session_message(session, view="main")
                return

            if mode == "rename":
                cleaned = text.strip()
                if cleaned.lower() in {"-", "reset", "original"}:
                    session.options.custom_output_name = ""
                else:
                    stem = Path(cleaned).stem if Path(cleaned).suffix.lower() in VIDEO_EXTENSIONS else cleaned
                    session.options.custom_output_name = stem[:120].strip()
                with contextlib.suppress(Exception):
                    await message.delete()
                await _refresh_session_message(session, view="main")
                return

            if mode == "trim":
                try:
                    if "-" in text:
                        left, right = text.split("-", 1)
                        start_s = parse_timestamp(left) if left.strip() else 0.0
                        r_clean = right.strip().lower()
                        end_s = None if r_clean in {"", "fin", "end"} else parse_timestamp(r_clean)
                    else:
                        start_s = parse_timestamp(text)
                        end_s = None
                    if end_s is not None and end_s <= start_s:
                        raise ValueError("El tiempo final debe ser mayor al inicial.")
                except ValueError as exc:
                    awaiting_input[user_id] = (sid, mode)
                    await message.reply_text(
                        f"❌ Formato inválido ({exc}).\n"
                        "Ejemplos: `00:30 - 05:00`, `01:20 - fin` o `15 - 90`."
                    )
                    return
                session.options.trim_start = start_s
                session.options.trim_end = end_s
                with contextlib.suppress(Exception):
                    await message.delete()
                await _refresh_session_message(session, view="extras")
                return

            if mode == "watermark":
                wm = "" if text.lower() in {"-", "ninguna", "borrar"} else text[:48]
                session.options.watermark_text = wm
                await db.set_watermark(user_id, wm, session.options.watermark_pos)
                with contextlib.suppress(Exception):
                    await message.delete()
                await _refresh_session_message(session, view="extras")
                return

            if mode == "meta_title":
                session.options.meta_title = "" if text.lower() in {"-", "borrar", "ninguno"} else text[:96]
                with contextlib.suppress(Exception):
                    await message.delete()
                await _refresh_session_message(session, view="extras")
                return

            if mode == "meta_artist":
                session.options.meta_artist = "" if text.lower() in {"-", "borrar", "ninguno"} else text[:96]
                with contextlib.suppress(Exception):
                    await message.delete()
                await _refresh_session_message(session, view="extras")
                return

        # 2. Enlace directo HTTP(S) o YouTube / TikTok / redes
        if URL_REGEX.match(text):
            if not await _check_access(message):
                return
            await _handle_url_request(
                message=message,
                user_id=user_id,
                user_label=user_label,
                url_text=text,
                force_leech=False,
            )
            return

        # 3. Selección directa de capítulos sobre una lista/temporada activa (ej: "cap 1,5,26,67")
        reply_to = getattr(message, "reply_to_message", None)
        reply_msg_id = getattr(reply_to, "id", None) if reply_to else None
        candidate_draft: tuple[str, WebCaptureDraft] | None = None
        if reply_msg_id is not None:
            for d_tok, d_obj in web_drafts.items():
                if (
                    d_obj.user_id == user_id
                    and d_obj.chat_id == message.chat.id
                    and len(d_obj.sniff_result.chapters) > 1
                    and getattr(d_obj.message, "id", None) == reply_msg_id
                ):
                    candidate_draft = (d_tok, d_obj)
                    break
        if candidate_draft is None and looks_like_episode_selection_text(text):
            active_user_drafts = [
                (d_tok, d_obj)
                for d_tok, d_obj in web_drafts.items()
                if (
                    d_obj.user_id == user_id
                    and d_obj.chat_id == message.chat.id
                    and len(d_obj.sniff_result.chapters) > 1
                )
            ]
            if active_user_drafts:
                candidate_draft = max(active_user_drafts, key=lambda pair: pair[1].created_at)

        if candidate_draft is not None:
            d_tok, d_obj = candidate_draft
            if not await _check_access(message):
                return
            applied = await _apply_web_chapter_selection(d_tok, d_obj, text, message)
            if not applied and looks_like_episode_selection_text(text):
                await message.reply_text(
                    f"⚠️ Ninguno de esos capítulos coincide con los `{len(d_obj.sniff_result.chapters)}` detectados.\n"
                    "Ejemplo válido: `cap 1,5,26,67`, `2-6` o `todos`."
                )

    async def _refresh_session_message(session: DraftSession, view: str = "main") -> None:
        if view in {"main", "dl_menu"}:
            session.url_menu_return_to = view

        show_over_2gb, can_split_over_2gb = await _compute_over_2gb_flags(session)
        effective_over_2gb: Literal["auto", "link", "split"] = (
            "link" if (show_over_2gb and not can_split_over_2gb) else session.over_2gb_mode
        )
        session.over_2gb_mode = effective_over_2gb

        summary = format_draft_summary(
            filename=session.filename,
            file_size=session.file_size,
            duration=session.duration,
            width=session.width,
            height=session.height,
            opts=session.options,
            media=session.media,
            source_is_url=bool(session.source_url),
            url_info=session.url_info,
            selected_dl_height=session.download_max_height,
            selected_audio_lang=session.selected_audio_lang,
            embed_subs=session.embed_subs,
            over_2gb_mode=effective_over_2gb,
            show_over_2gb=show_over_2gb,
            can_split_over_2gb=can_split_over_2gb,
        )
        if view == "presets":
            kb = build_presets_keyboard(session.session_id, session.options.preset_key)
        elif view == "advanced":
            kb = build_advanced_keyboard(session.session_id, session.options)
        elif view == "target":
            kb = build_target_size_keyboard(session.session_id, session.options)
        elif view == "tracks":
            kb = build_tracks_keyboard(session.session_id, session.options, session.media)
        elif view == "extras":
            kb = build_extras_keyboard(session.session_id, session.options)
        elif view == "tools":
            kb = build_tools_keyboard(session.session_id)
        elif view == "aud_menu":
            kb = build_url_audio_lang_keyboard(
                session.session_id,
                session.url_info,
                session.selected_audio_lang,
                back_view=session.url_menu_return_to or "dl_menu",
            )
        elif view == "dl_menu":
            kb = build_url_quality_keyboard(
                session.session_id,
                session.url_info,
                session.download_max_height,
                selected_audio_lang=session.selected_audio_lang,
                embed_subs=session.embed_subs,
                over_2gb_mode=effective_over_2gb,
                show_over_2gb=show_over_2gb,
                can_split_over_2gb=can_split_over_2gb,
                chapters_count=len(session.chapters),
            )
        else:
            kb = build_main_config_keyboard(
                session.session_id,
                session.options,
                source_is_url=bool(session.source_url),
                url_info=session.url_info,
                selected_dl_height=session.download_max_height,
                selected_audio_lang=session.selected_audio_lang,
                embed_subs=session.embed_subs,
                over_2gb_mode=effective_over_2gb,
                show_over_2gb=show_over_2gb,
                can_split_over_2gb=can_split_over_2gb,
                chapters_count=len(session.chapters),
            )

        with contextlib.suppress(Exception):
            await session.config_message.edit_text(summary, reply_markup=kb)

    # ── Callbacks de configuración de video ───────────────────────────────────

    @app.on_callback_query(filters.regex(r"^cfg:"))
    async def cb_config(_client: Client, query: CallbackQuery) -> None:
        parts = query.data.split(":")
        if len(parts) < 3:
            await query.answer()
            return

        sid = parts[1]
        action = parts[2]
        session = sessions.get(sid)
        if not session:
            await query.answer("Esta sesión expiró. Reenvía el video.", show_alert=True)
            return
        if query.from_user.id != session.user_id and query.from_user.id != config.owner_id:
            await query.answer("No puedes modificar la sesión de otro usuario.", show_alert=True)
            return

        if action == "noop":
            await query.answer()
            return

        if action in {"main", "presets", "advanced", "target", "tracks", "extras", "tools", "dl_menu", "aud_menu"}:
            await query.answer()
            await _refresh_session_message(session, view=action)
            return

        if action == "chapters":
            if not session.chapters or len(session.chapters) <= 1 or not session.source_url:
                await query.answer("No se detectaron múltiples capítulos en esta página.", show_alert=True)
                return
            sessions.pop(sid, None)
            awaiting_input.pop(session.user_id, None)
            tok = secrets.token_hex(5)
            series_nm = (
                session.series_meta.series_name
                if session.series_meta and session.series_meta.series_name
                else sanitize_filename_stem(Path(session.filename).stem, max_len=84)
            )
            series_s = session.series_meta.season if session.series_meta else 1
            sniff_stub = WebSniffResult(
                page_url=session.source_url,
                title=series_nm or session.filename,
                streams=[],
                chapters=session.chapters,
                series_meta=session.series_meta,
            )
            web_d = WebCaptureDraft(
                token=tok,
                user_id=session.user_id,
                user_label=session.user_label,
                chat_id=session.chat_id,
                page_url=session.source_url,
                title=series_nm or session.filename,
                filename=session.filename,
                url_info=session.url_info,
                sniff_result=sniff_stub,
                selected_height=session.download_max_height,
                mode_compress=(session.url_menu_return_to != "dl_menu"),
                options=session.options,
                message=session.config_message,
                has_current_video=True,
                series_name=series_nm,
                series_season=series_s,
                dedup_key=session.dedup_key,
            )
            web_drafts[tok] = web_d
            await query.answer(f"{len(session.chapters)} capítulos disponibles")
            with contextlib.suppress(Exception):
                await session.config_message.edit_text(
                    _build_web_capture_text(web_d),
                    reply_markup=build_web_capture_keyboard(
                        tok=tok,
                        url_info=web_d.url_info,
                        selected_height=web_d.selected_height,
                        mode_compress=web_d.mode_compress,
                        chapters_count=len(web_d.sniff_result.chapters),
                        has_current_video=True,
                    ),
                )
            return

        if action == "set_dl_res" and len(parts) >= 4:
            with contextlib.suppress(ValueError):
                target_h = int(parts[3])
                session.download_max_height = target_h
                label = f"{target_h}p"
                if session.url_info and session.url_info.formats:
                    for fmt in session.url_info.formats:
                        if fmt.height == target_h:
                            session.file_size = fmt.est_bytes
                            session.width = fmt.width
                            session.height = fmt.height
                            w_str = f" (~{human_bytes(fmt.est_bytes)})" if fmt.est_bytes else ""
                            label = f"{fmt.label}{w_str}"
                            break
                await query.answer(f"Calidad descarga: {label}")
            await _refresh_session_message(session, view="dl_menu")
            return

        if action == "set_aud_lang" and len(parts) >= 4:
            raw_lang = ":".join(parts[3:])
            session.selected_audio_lang = None if raw_lang == "auto" else raw_lang
            await query.answer(
                "🔊 Audio URL: Auto / Original"
                if not session.selected_audio_lang
                else f"🔊 Audio URL: {session.selected_audio_lang}"
            )
            await _refresh_session_message(session, view=session.url_menu_return_to or "dl_menu")
            return

        if action == "toggle_url_subs":
            session.embed_subs = not session.embed_subs
            await query.answer(
                "💬 Subtítulos MKV: ON (Reproductor MX)"
                if session.embed_subs
                else "💬 Subtítulos MKV: OFF (WebM)"
            )
            await _refresh_session_message(session, view=session.url_menu_return_to or "dl_menu")
            return

        if action == "over2gb_info":
            await query.answer(
                "El espacio libre en disco no alcanza para guardar el archivo y dividirlo en partes (<1.9 GB). Se entregará por Enlace (>2 GB).",
                show_alert=True,
            )
            return

        if action == "cycle_over2gb":
            show_over_2gb, can_split = await _compute_over_2gb_flags(session)
            if not show_over_2gb or not can_split:
                session.over_2gb_mode = "link"
                await query.answer(
                    "Disco justo: solo está disponible el envío por Enlace (>2 GB).",
                    show_alert=True,
                )
            else:
                order: tuple[Literal["auto", "split", "link"], ...] = ("auto", "split", "link")
                idx = order.index(session.over_2gb_mode) if session.over_2gb_mode in order else 0
                nxt = order[(idx + 1) % len(order)]
                session.over_2gb_mode = nxt
                labels = {
                    "auto": "Al terminar: Preguntar Partes vs Enlace",
                    "split": "Si >2 GB: Partes Telegram (<1.9 GB)",
                    "link": "Si >2 GB: Enlace directo",
                }
                await query.answer(labels[nxt])
            await _refresh_session_message(session, view=session.url_menu_return_to or "main")
            return

        if action == "url_audio" and len(parts) >= 4 and parts[3] in {"opus", "mp3"}:
            if not session.source_url:
                await query.answer("Solo disponible para enlaces URL.", show_alert=True)
                return
            fmt_audio: ActionKind = "extract_opus" if parts[3] == "opus" else "extract_mp3"
            sessions.pop(sid, None)
            awaiting_input.pop(session.user_id, None)
            job_id = secrets.token_hex(4)
            job = CompressionJob(
                job_id=job_id,
                user_id=session.user_id,
                user_label=session.user_label,
                chat_id=session.chat_id,
                status_message=session.config_message,
                filename=session.filename,
                options=session.options.clone(),
                source_url=session.source_url,
                expected_size=60 * 1024 * 1024,
                action_kind=fmt_audio,
                audio_lang=session.selected_audio_lang,
                source_is_direct=bool(session.url_info and session.url_info.is_direct),
            )
            pos = await queue_mgr.enqueue(job)
            await query.answer(f"Audio {parts[3].upper()} encolado (#{pos})")
            lang_line = (
                f"\n├ **Idioma:** `{session.selected_audio_lang}`"
                if session.selected_audio_lang
                else ""
            )
            await session.config_message.edit_text(
                f"🎵 **Solo Audio ({parts[3].upper()}) · En Cola (#{pos})**\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{session.filename[:56]}`{lang_line}\n"
                f"└ **Trabajo:** `{job_id}`",
                reply_markup=build_job_cancel_keyboard(job_id),
            )
            return

        if action == "set_preset" and len(parts) >= 4:
            session.options.apply_preset(parts[3])
            await query.answer("Preset aplicado")
            await _refresh_session_message(session, view="main")
            return

        if action == "codec" and len(parts) >= 4:
            if parts[3] in {"libx265", "libx264", "libsvtav1"}:
                prev_codec = session.options.codec
                session.options.codec = parts[3]  # type: ignore[assignment]
                if parts[3] == "libx264":
                    session.options.bit_depth = 8
                    if prev_codec == "libsvtav1":
                        session.options.crf = 24
                elif parts[3] == "libsvtav1":
                    session.options.bit_depth = 10
                    if prev_codec != "libsvtav1":
                        session.options.crf = 30
                elif parts[3] == "libx265" and prev_codec == "libsvtav1":
                    session.options.crf = 26
            await query.answer(f"Códec: {session.options.codec_display_label()}")
            await _refresh_session_message(session, view="advanced")
            return

        if action == "toggle_10bit":
            if session.options.codec == "libx264":
                session.options.bit_depth = 8
                await query.answer("H.264 usa 8-bit. Elige H.265 o AV1 para 10-bit.", show_alert=True)
                return
            if session.options.bit_depth == 10:
                session.options.bit_depth = 8
                await query.answer("Profundidad: 8-bit")
            else:
                session.options.bit_depth = 10
                await query.answer("Profundidad: 10-bit")
            await _refresh_session_message(session, view="advanced")
            return

        if action == "res" and len(parts) >= 4:
            session.options.max_height = None if parts[3] == "orig" else int(parts[3])
            await query.answer(f"Resolución: {parts[3]}")
            await _refresh_session_message(session, view="advanced")
            return

        if action == "fps" and len(parts) >= 4:
            session.options.target_fps = None if parts[3] == "orig" else int(parts[3])
            await query.answer(f"FPS: {parts[3]}")
            await _refresh_session_message(session, view="advanced")
            return

        if action == "speed" and len(parts) >= 4:
            if parts[3] in {"ultrafast", "veryfast", "fast", "medium"}:
                session.options.speed = parts[3]  # type: ignore[assignment]
            await query.answer(f"Velocidad: {parts[3]}")
            await _refresh_session_message(session, view="advanced")
            return

        if action == "av1p" and len(parts) >= 4:
            with contextlib.suppress(ValueError):
                session.options.av1_preset = max(0, min(13, int(parts[3])))
            await query.answer(f"SVT-AV1 Preset: P{session.options.av1_preset}")
            await _refresh_session_message(session, view="advanced")
            return

        if action == "crf" and len(parts) >= 4:
            delta = int(parts[3])
            max_crf = 50 if session.options.codec == "libsvtav1" else 38
            session.options.crf = max(16, min(max_crf, session.options.crf + delta))
            session.options.target_mb = None
            await query.answer(f"CRF: {session.options.crf}")
            await _refresh_session_message(session, view="advanced")
            return

        if action == "toggle_grain":
            session.options.av1_film_grain = not session.options.av1_film_grain
            await query.answer(
                f"Grano AV1: {'ON' if session.options.av1_film_grain else 'OFF'}"
            )
            await _refresh_session_message(session, view="advanced")
            return

        if action == "toggle_crop":
            session.options.auto_crop = not session.options.auto_crop
            await query.answer(
                f"Auto-Crop barras negras: {'ON' if session.options.auto_crop else 'OFF'}"
            )
            await _refresh_session_message(session, view="advanced")
            return

        if action == "cycle_hdr":
            order = ("auto", "on", "off")
            cur = session.options.hdr_to_sdr
            nxt = order[(order.index(cur) + 1) % len(order)] if cur in order else "auto"
            session.options.hdr_to_sdr = nxt  # type: ignore[assignment]
            labels = {
                "auto": "HDR→SDR: Auto (si detecta HDR)",
                "on": "HDR→SDR: Forzado ON",
                "off": "HDR→SDR: OFF (conservar HDR)",
            }
            await query.answer(labels[nxt])
            await _refresh_session_message(session, view="advanced")
            return

        if action == "set_mb" and len(parts) >= 4:
            session.options.target_mb = float(parts[3])
            await query.answer(f"Objetivo 2-Pass: {parts[3]} MB")
            await _refresh_session_message(session, view="main")
            return

        if action == "clear_mb":
            session.options.target_mb = None
            await query.answer("Modo CRF restaurado")
            await _refresh_session_message(session, view="main")
            return

        if action == "custom_mb":
            awaiting_input[session.user_id] = (sid, "custom_mb")
            await query.answer("Envía ahora el tamaño en MB (ej: 75)", show_alert=True)
            return

        if action == "rename":
            awaiting_input[session.user_id] = (sid, "rename")
            await query.answer(
                "Escribe el nuevo nombre del archivo (sin extensión), o '-' para usar el original.",
                show_alert=True,
            )
            return

        if action == "attach_sub":
            awaiting_input[session.user_id] = (sid, "attach_sub")
            await query.answer(
                "Envía ahora el archivo de subtítulos (.srt, .ass o .vtt) como documento en este chat.",
                show_alert=True,
            )
            return

        if action == "clear_ext_sub":
            session.options.external_sub_file_id = None
            session.options.external_sub_name = None
            await query.answer("Subtítulo externo quitado")
            await _refresh_session_message(session, view="tracks")
            return

        if action == "set_trim":
            awaiting_input[session.user_id] = (sid, "trim")
            await query.answer(
                "Envía el rango de recorte: ej. 00:30 - 05:00 o 01:20 - fin",
                show_alert=True,
            )
            return

        if action == "clear_trim":
            session.options.trim_start = None
            session.options.trim_end = None
            await query.answer("Recorte eliminado")
            await _refresh_session_message(session, view="extras")
            return

        if action == "set_wm":
            awaiting_input[session.user_id] = (sid, "watermark")
            await query.answer(
                "Escribe el texto de tu marca de agua (ej: @TuCanal) o '-' para quitarla.",
                show_alert=True,
            )
            return

        if action == "clear_wm":
            session.options.watermark_text = ""
            await db.set_watermark(session.user_id, "")
            await query.answer("Marca de agua quitada")
            await _refresh_session_message(session, view="extras")
            return

        if action == "wmpos" and len(parts) >= 4:
            if parts[3] in {"tl", "tr", "bl", "br"}:
                session.options.watermark_pos = parts[3]  # type: ignore[assignment]
                await db.set_watermark(session.user_id, session.options.watermark_text, parts[3])
            await query.answer("Posición actualizada")
            await _refresh_session_message(session, view="extras")
            return

        if action == "set_meta_title":
            awaiting_input[session.user_id] = (sid, "meta_title")
            await query.answer("Escribe el Título de metadatos o '-' para borrarlo.", show_alert=True)
            return

        if action == "set_meta_artist":
            awaiting_input[session.user_id] = (sid, "meta_artist")
            await query.answer("Escribe el Autor/Canal de metadatos o '-' para borrarlo.", show_alert=True)
            return

        if action == "toggle_strip_meta":
            session.options.strip_metadata = not session.options.strip_metadata
            await query.answer(
                f"Limpiar metadatos: {'ON' if session.options.strip_metadata else 'OFF'}"
            )
            await _refresh_session_message(session, view="extras")
            return

        if action == "toggle_deband":
            session.options.deband = not session.options.deband
            await query.answer(f"Deband: {'ON' if session.options.deband else 'OFF'}")
            await _refresh_session_message(session, view="extras")
            return

        if action == "toggle_deint":
            session.options.deinterlace = not session.options.deinterlace
            await query.answer(f"Desentrelazar (bwdif): {'ON' if session.options.deinterlace else 'OFF'}")
            await _refresh_session_message(session, view="extras")
            return

        if action == "toggle_loudnorm":
            session.options.loudnorm = not session.options.loudnorm
            await query.answer(f"Nivelar Audio (loudnorm): {'ON' if session.options.loudnorm else 'OFF'}")
            await _refresh_session_message(session, view="extras")
            return

        if action == "audio" and len(parts) >= 4:
            val = ":".join(parts[3:])
            session.options.audio_mode = val
            await query.answer("Audio actualizado")
            await _refresh_session_message(session, view="tracks")
            return

        if action == "acodec" and len(parts) >= 4:
            if parts[3] in {"aac", "libopus", "copy"}:
                session.options.audio_codec = parts[3]  # type: ignore[assignment]
            await query.answer(f"Códec audio: {parts[3]}")
            await _refresh_session_message(session, view="tracks")
            return

        if action == "sub" and len(parts) >= 4:
            if parts[3] in {"none", "soft", "hard"}:
                session.options.subtitle_mode = parts[3]  # type: ignore[assignment]
            await query.answer(f"Subtítulos: {parts[3]}")
            await _refresh_session_message(session, view="tracks")
            return

        if action == "subtrack" and len(parts) >= 4:
            session.options.subtitle_track_idx = int(parts[3])
            if session.options.subtitle_mode == "none":
                session.options.subtitle_mode = "soft"
            await query.answer(f"Pista de subtítulos #{int(parts[3]) + 1}")
            await _refresh_session_message(session, view="tracks")
            return

        if action == "abr" and len(parts) >= 4:
            session.options.audio_bitrate_k = int(parts[3])
            await query.answer(f"Audio: {parts[3]} kbps")
            await _refresh_session_message(session, view="tracks")
            return

        if action == "toggle_doc":
            session.options.send_as_document = not session.options.send_as_document
            await db.set_send_as_document(session.user_id, session.options.send_as_document)
            await query.answer("Formato de envío actualizado")
            await _refresh_session_message(session, view="main")
            return

        if action == "save_auto":
            await db.save_default_options(session.user_id, session.options.to_saved_dict())
            await query.answer(
                "Ajuste guardado como favorito. Activa /auto para comprimir en lote automáticamente.",
                show_alert=True,
            )
            return

        if action == "tool" and len(parts) >= 4 and parts[3] in VALID_TOOL_KINDS:
            tool_kind: ActionKind = parts[3]  # type: ignore[assignment]
            job_id = secrets.token_hex(4)
            cached_note = (
                "⚡ *Video en caché: sin re-descargar*"
                if queue_mgr.has_cached_source(session.session_id)
                else "💾 *Se guardará en caché temporal para no re-descargarlo si luego comprimes*"
            )
            tool_titles = {
                "mediainfo": "🔎 MediaInfo Técnico",
                "split_parts": "✂️ Dividir (<1.9 GB)",
                "screenshots_grid": "🖼 Cuadrícula 3×3",
                "screenshots_hd": "📸 4 Capturas HD",
                "remux_mp4": "🔄 Remux a MP4",
                "remux_mkv": "🔄 Remux a MKV",
                "extract_opus": "🎵 Extraer Audio Opus",
                "extract_mp3": "🎵 Extraer Audio MP3",
            }
            tool_status = await session.config_message.reply_text(
                f"{tool_titles[tool_kind]} · **En cola**\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{session.filename[:56]}`\n"
                f"└ **Trabajo:** `{job_id}`\n\n"
                f"{cached_note}",
                reply_markup=build_job_cancel_keyboard(job_id),
            )

            async def _on_probed(probed: MediaInfo) -> None:
                if sid in sessions:
                    sessions[sid].media = probed
                    sessions[sid].duration = probed.duration
                    sessions[sid].width = probed.width
                    sessions[sid].height = probed.height
                    await _refresh_session_message(sessions[sid], view="tools")

            job = CompressionJob(
                job_id=job_id,
                user_id=session.user_id,
                user_label=session.user_label,
                chat_id=session.chat_id,
                status_message=tool_status,
                filename=session.filename,
                options=session.options.clone(),
                source_message=session.source_message,
                source_url=session.source_url,
                local_source_path=session.local_source_path,
                download_max_height=session.download_max_height,
                expected_size=session.file_size or (500 * 1024 * 1024),
                session_id=session.session_id,
                keep_cached_source=True,
                action_kind=tool_kind,
                audio_lang=session.selected_audio_lang,
                source_is_direct=bool(session.url_info and session.url_info.is_direct),
                over_2gb_mode=session.over_2gb_mode,
                resolved_host=session.url_info.resolved_host if session.url_info else None,
                on_media_probed=_on_probed,
            )
            pos = await queue_mgr.enqueue(job)
            await query.answer(f"{tool_titles[tool_kind]} encolado (#{pos})")
            return

        if action == "download_only":
            sessions.pop(sid, None)
            awaiting_input.pop(session.user_id, None)
            job_id = secrets.token_hex(4)
            has_cache = queue_mgr.has_or_pending_cache(session.session_id)
            job = CompressionJob(
                job_id=job_id,
                user_id=session.user_id,
                user_label=session.user_label,
                chat_id=session.chat_id,
                status_message=session.config_message,
                filename=session.filename,
                options=session.options,
                source_message=session.source_message,
                source_url=session.source_url,
                local_source_path=session.local_source_path,
                download_max_height=session.download_max_height,
                expected_size=session.file_size or (500 * 1024 * 1024),
                session_id=session.session_id if has_cache else None,
                keep_cached_source=False,
                action_kind="download_only",
                expect_video=bool(session.url_info and session.url_info.formats),
                audio_lang=session.selected_audio_lang,
                embed_subs=session.embed_subs,
                sub_langs=_resolve_sub_langs(session.url_info),
                source_is_direct=bool(session.url_info and session.url_info.is_direct),
                over_2gb_mode=session.over_2gb_mode,
                resolved_host=session.url_info.resolved_host if session.url_info else None,
                dedup_key=session.dedup_key,
            )
            pos = await queue_mgr.enqueue(job)
            await query.answer(f"Descarga directa encolada (#{pos})")
            res_note = (
                f" (`{session.download_max_height}p`)"
                if session.download_max_height
                else ""
            )
            subs_note = " · `Subs MKV`" if session.embed_subs else ""
            lang_note = f" · `Audio {session.selected_audio_lang}`" if session.selected_audio_lang else ""
            await session.config_message.edit_text(
                f"⬇️ **Descarga Directa · En Cola (#{pos})**\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{session.filename[:56]}`{res_note}{lang_note}{subs_note}\n"
                f"└ **Trabajo:** `{job_id}`",
                reply_markup=build_job_cancel_keyboard(job_id),
            )
            return

        if action == "sample":
            sample_opts = session.options.clone()
            sample_opts.sample_duration = 15.0
            sample_opts.target_mb = None
            job_id = secrets.token_hex(4)
            cached_note = (
                "⚡ *Video en caché: sin re-descargar*"
                if queue_mgr.has_cached_source(session.session_id)
                else "💾 *Se guardará en caché temporal para no re-descargarlo al comprimir*"
            )
            sample_status = await session.config_message.reply_text(
                f"🎞 **Muestra 15s · En cola**\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{session.filename[:56]}`\n"
                f"└ **Trabajo:** `{job_id}`\n\n"
                f"{cached_note}",
                reply_markup=build_job_cancel_keyboard(job_id),
            )
            job = CompressionJob(
                job_id=job_id,
                user_id=session.user_id,
                user_label=session.user_label,
                chat_id=session.chat_id,
                status_message=sample_status,
                filename=session.filename,
                options=sample_opts,
                source_message=session.source_message,
                source_url=session.source_url,
                local_source_path=session.local_source_path,
                download_max_height=session.download_max_height,
                expected_size=session.file_size or (500 * 1024 * 1024),
                session_id=session.session_id,
                keep_cached_source=True,
                audio_lang=session.selected_audio_lang,
                source_is_direct=bool(session.url_info and session.url_info.is_direct),
                resolved_host=session.url_info.resolved_host if session.url_info else None,
            )
            pos = await queue_mgr.enqueue(job)
            await query.answer(f"Muestra 15s encolada (#{pos})")
            return

        if action == "discard":
            sessions.pop(sid, None)
            awaiting_input.pop(session.user_id, None)
            queue_mgr.release_session_cache(sid)
            await query.answer("Descartado")
            with contextlib.suppress(Exception):
                await session.config_message.edit_text("✖ Operación descartada.")
            return

        if action == "start":
            sessions.pop(sid, None)
            awaiting_input.pop(session.user_id, None)
            job_id = secrets.token_hex(4)
            has_cache = queue_mgr.has_or_pending_cache(session.session_id)

            job = CompressionJob(
                job_id=job_id,
                user_id=session.user_id,
                user_label=session.user_label,
                chat_id=session.chat_id,
                status_message=session.config_message,
                filename=session.filename,
                options=session.options,
                source_message=session.source_message,
                source_url=session.source_url,
                local_source_path=session.local_source_path,
                download_max_height=session.download_max_height,
                expected_size=session.file_size or (500 * 1024 * 1024),
                session_id=session.session_id if has_cache else None,
                keep_cached_source=False,
                audio_lang=session.selected_audio_lang,
                source_is_direct=bool(session.url_info and session.url_info.is_direct),
                over_2gb_mode=session.over_2gb_mode,
                resolved_host=session.url_info.resolved_host if session.url_info else None,
                dedup_key=session.dedup_key,
            )
            pos = await queue_mgr.enqueue(job)
            await query.answer(f"Encolado (#{pos})")
            cache_line = "\n⚡ *Usará el video ya descargado en caché*" if has_cache else ""
            await session.config_message.edit_text(
                f"⏳ **En Cola · Posición #{pos}**\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{session.filename[:56]}`\n"
                f"├ **Códec:** `{session.options.codec_display_label()}` · `{queue_mgr.threads_per_job()}` hilos\n"
                f"└ **Trabajo:** `{job_id}`{cache_line}",
                reply_markup=build_job_cancel_keyboard(job_id),
            )

    # ── Elección interactiva >2 GB (Partes Telegram vs Enlace) ────────────────

    @app.on_callback_query(filters.regex(r"^over2gb:(split|link|cancel):"))
    async def cb_over2gb_choice(_client: Client, query: CallbackQuery) -> None:
        parts = query.data.split(":", 2)
        if len(parts) < 3:
            await query.answer()
            return
        choice, tok = parts[1], parts[2]
        pending = queue_mgr.get_pending_over2gb(tok)
        if not pending:
            await query.answer(
                "Esta elección expiró o ya fue procesada.",
                show_alert=True,
            )
            return
        if query.from_user.id != pending.user_id and query.from_user.id != config.owner_id:
            await query.answer("Solo el dueño de este trabajo puede decidir la entrega.", show_alert=True)
            return

        pending = queue_mgr.pop_pending_over2gb(tok)
        if not pending:
            await query.answer("Ya procesado.")
            return

        if choice == "cancel":
            await asyncio.to_thread(shutil.rmtree, pending.pending_dir, True)
            await query.answer("Cancelado y disco liberado")
            with contextlib.suppress(Exception):
                await pending.status_message.edit_text("✖ Entrega >2 GB cancelada y temporales liberados.")
            return

        action_kind: ActionKind = "deliver_split" if choice == "split" else "deliver_link"
        job_id = secrets.token_hex(4)
        job = CompressionJob(
            job_id=job_id,
            user_id=pending.user_id,
            user_label=pending.user_label or _format_user_label(query.from_user),
            chat_id=pending.chat_id,
            status_message=pending.status_message,
            filename=pending.filename,
            options=pending.options,
            source_url=pending.source_url,
            expected_size=pending.output_size,
            action_kind=action_kind,
            precomputed_file=pending.output_path,
            precomputed_dir=pending.pending_dir,
            precomputed_input_size=pending.input_size,
            precomputed_media=pending.out_media,
            precomputed_reduction_pct=pending.reduction_pct,
            precomputed_elapsed=pending.elapsed_total,
            precomputed_notes=pending.encode_notes,
            precomputed_record_stats=pending.record_stats,
        )
        pos = await queue_mgr.enqueue(job)
        label = "Partes Telegram (<1.9 GB)" if choice == "split" else "Enlace (>2 GB)"
        await query.answer(f"{label} encolado (#{pos})")
        with contextlib.suppress(Exception):
            await pending.status_message.edit_text(
                f"⏳ **{label} · En Cola (#{pos})**\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{pending.output_path.name[:56]}`\n"
                f"└ **Trabajo:** `{job_id}`",
                reply_markup=build_job_cancel_keyboard(job_id),
            )

    # ── Cancelación de trabajos activos / en cola ─────────────────────────────

    @app.on_callback_query(filters.regex(r"^job:cancel:"))
    async def cb_cancel_job(_client: Client, query: CallbackQuery) -> None:
        job_id = query.data.split(":", 2)[2]
        ok, msg = await queue_mgr.cancel_job(job_id, query.from_user.id)
        await query.answer(msg, show_alert=not ok)

    @app.on_callback_query(filters.regex(r"^job:stop:"))
    async def cb_stop_job(_client: Client, query: CallbackQuery) -> None:
        job_id = query.data.split(":", 2)[2]
        ok, msg = await queue_mgr.request_stop_job(job_id, query.from_user.id)
        await query.answer(msg, show_alert=not ok)

    # ── Botón rápido "Re-comprimir a 1.90 GB (para Telegram)" ─────────────────

    @app.on_callback_query(filters.regex(r"^recomp:"))
    async def cb_recompress_telegram(client: Client, query: CallbackQuery) -> None:
        token = query.data.split(":", 1)[1]
        src = queue_mgr.get_recompress_source(token)
        if not src:
            await query.answer(
                "Ese acceso expiró. Reenvía el video y elige 1.9 GB en Tamaño Exacto.",
                show_alert=True,
            )
            return
        if query.from_user.id != src.user_id and query.from_user.id != config.owner_id:
            await query.answer("Solo el usuario que inició el trabajo puede re-comprimirlo.", show_alert=True)
            return

        source_msg: Message | None = None
        if src.source_chat_id and src.source_message_id:
            with contextlib.suppress(Exception):
                source_msg = await client.get_messages(src.source_chat_id, src.source_message_id)

        if not source_msg and not src.source_url:
            await query.answer("No se encontró el mensaje original para re-comprimir.", show_alert=True)
            return

        job_id = secrets.token_hex(4)
        status_msg = await query.message.reply_text(
            f"⏳ **Re-compresión 2-Pass (1.90 GB)**\n"
            f"`{DIVIDER}`\n"
            f"├ **Archivo:** `{src.filename[:56]}`\n"
            f"└ **Trabajo:** `{job_id}`",
            reply_markup=build_job_cancel_keyboard(job_id),
        )
        job = CompressionJob(
            job_id=job_id,
            user_id=src.user_id,
            user_label=src.user_label or _format_user_label(query.from_user),
            chat_id=src.chat_id,
            status_message=status_msg,
            filename=src.filename,
            options=src.base_options,
            source_message=source_msg,
            source_url=src.source_url,
            expected_size=2 * 1024 * 1024 * 1024,
        )
        pos = await queue_mgr.enqueue(job)
        await query.answer(f"Re-compresión encolada (#{pos})")

    # ── Explorador de archivos /ls y descompresión en servidor ───────────────

    async def _render_ls_view(state: LsViewState) -> tuple[str, InlineKeyboardMarkup]:
        norm_rel, entries = await asyncio.to_thread(
            list_workspace_dir, config.workspace_dir, state.rel_path
        )
        state.rel_path = norm_rel
        state.entries = entries
        page_size = 8
        total_pages = max(1, (len(entries) + page_size - 1) // page_size)
        state.page = max(0, min(state.page, total_pages - 1))
        free_bytes = await asyncio.to_thread(queue_mgr._effective_free_bytes)
        total_folder_bytes = sum(e.size_bytes for e in entries)

        path_label = f"/{norm_rel}" if norm_rel else "/ (raíz)"
        if entries:
            body_lines = (
                f"├ **Elementos:** `{len(entries)}` · **Tamaño aquí:** `{human_bytes(total_folder_bytes)}`\n"
                f"└ **Disco libre seguro:** `{human_bytes(free_bytes)}`\n\n"
                "Toca un elemento para abrirlo, descomprimirlo, comprimirlo o enviarlo:"
            )
        else:
            body_lines = (
                f"└ **Disco libre seguro:** `{human_bytes(free_bytes)}`\n\n"
                "📭 *Esta carpeta está vacía.*\n"
                "💡 Envía un archivo `.zip`/`.rar`/`.7z` al chat o usa `/extract <enlace>` para descomprimirlo aquí."
            )

        text = (
            f"📂 **Explorador de Servidor (`/ls`)**\n"
            f"`{DIVIDER}`\n"
            f"├ **Ruta:** `{path_label}`\n"
            f"{body_lines}"
        )
        video_count = sum(1 for e in entries if e.kind == "video")
        kb = build_ls_keyboard(
            tok=state.token,
            entries=entries,
            page=state.page,
            total_pages=total_pages,
            has_parent=bool(norm_rel),
            video_count=video_count,
        )
        return text, kb

    async def _open_ls_message(
        target: Message,
        user_id: int,
        rel_path: str = "",
        edit_existing: bool = False,
    ) -> None:
        _cleanup_old_sessions()
        tok = secrets.token_hex(5)
        state = LsViewState(
            token=tok,
            user_id=user_id,
            chat_id=target.chat.id,
            rel_path=rel_path,
            entries=[],
            page=0,
        )
        ls_views[tok] = state
        text, kb = await _render_ls_view(state)
        if edit_existing:
            with contextlib.suppress(Exception):
                await target.edit_text(text, reply_markup=kb)
                state.message = target
                return
        sent = await target.reply_text(text, reply_markup=kb, quote=True)
        state.message = sent

    @app.on_message(filters.private & filters.command("ls"))
    async def cmd_ls(_client: Client, message: Message) -> None:
        if not await _check_access(message):
            return
        parts = (message.text or "").split(maxsplit=1)
        rel_arg = parts[1].strip() if len(parts) >= 2 else ""
        try:
            resolve_workspace_path(config.workspace_dir, rel_arg)
        except ValueError:
            await message.reply_text("❌ Ruta inválida: no puedes salir del espacio de trabajo.")
            return
        await _open_ls_message(message, message.from_user.id, rel_path=rel_arg)

    @app.on_message(filters.private & filters.command(["extract", "unzip"]))
    async def cmd_extract(_client: Client, message: Message) -> None:
        if not await _check_access(message):
            return
        user_id = message.from_user.id
        user_label = _format_user_label(message.from_user)
        raw_parts = (message.text or "").split()
        args = raw_parts[1:]

        # Caso 1: responde a un documento comprimido o a un mensaje con URL
        reply = message.reply_to_message
        if reply and not args:
            if _is_archive_document(reply):
                doc = reply.document
                await _enqueue_workspace_job(
                    message=message,
                    user_id=user_id,
                    user_label=user_label,
                    filename=doc.file_name or f"archivo_{reply.id}.zip",
                    file_size=doc.file_size,
                    action_kind="extract_to_workspace",
                    source_message=reply,
                )
                return
            rtxt = (reply.text or reply.caption or "").strip()
            m_url = re.search(r"https?://\S+", rtxt, re.IGNORECASE)
            if m_url:
                args = [m_url.group(0)]

        if reply and args and not re.match(r"^https?://", args[0], re.IGNORECASE):
            if _is_archive_document(reply):
                doc = reply.document
                await _enqueue_workspace_job(
                    message=message,
                    user_id=user_id,
                    user_label=user_label,
                    filename=doc.file_name or f"archivo_{reply.id}.zip",
                    file_size=doc.file_size,
                    action_kind="extract_to_workspace",
                    source_message=reply,
                    archive_password=args[0],
                )
                return

        if not args or not re.match(r"^https?://\S+$", args[0], re.IGNORECASE):
            await message.reply_text(
                "📦 **Uso de `/extract`**\n"
                f"`{DIVIDER}`\n"
                "├ `/extract https://... [clave]` — Descarga un `.zip`/`.rar`/`.7z` y lo descomprime en `/ls`\n"
                "└ Responde `/extract [clave]` a un archivo comprimido enviado en el chat"
            )
            return

        target_url = args[0]
        pw = args[1] if len(args) >= 2 else None
        probe_msg = await message.reply_text("🔎 **Analizando archivo comprimido...**", quote=True)
        try:
            url_info = await probe_url_info(target_url, gofile_token=config.gofile_token)
            fname = url_info.filename or Path(urlparse(target_url).path).name or "archivo.zip"
            fsize = url_info.direct_bytes
            rhost = url_info.resolved_host
        except Exception as exc:
            with contextlib.suppress(Exception):
                await probe_msg.edit_text(f"❌ {exc}")
            return

        await _enqueue_workspace_job(
            message=message,
            user_id=user_id,
            user_label=user_label,
            filename=fname,
            file_size=fsize,
            action_kind="extract_to_workspace",
            source_url=target_url,
            resolved_host=rhost,
            archive_password=pw,
            status_message=probe_msg,
        )

    @app.on_callback_query(filters.regex(r"^home:ls$"))
    async def cb_home_ls(_client: Client, query: CallbackQuery) -> None:
        user_id = query.from_user.id
        if not await db.is_authorized(user_id, config.owner_id):
            await query.answer("Acceso restringido.", show_alert=True)
            return
        await query.answer()
        await _open_ls_message(query.message, user_id, rel_path="", edit_existing=False)

    @app.on_callback_query(filters.regex(r"^arc:(extract|extractpw|save|discard):"))
    async def cb_archive_draft(_client: Client, query: CallbackQuery) -> None:
        parts = query.data.split(":", 2)
        if len(parts) < 3:
            await query.answer()
            return
        action, tok = parts[1], parts[2]
        draft = archive_drafts.get(tok)
        if not draft:
            await query.answer("Esta opción expiró. Reenvía el archivo.", show_alert=True)
            return
        if query.from_user.id != draft.user_id and query.from_user.id != config.owner_id:
            await query.answer("Solo quien envió el archivo puede gestionarlo.", show_alert=True)
            return

        if action == "discard":
            archive_drafts.pop(tok, None)
            await query.answer("Descartado")
            with contextlib.suppress(Exception):
                await query.message.edit_text("✖ Archivo comprimido descartado.")
            return

        if action == "extractpw":
            awaiting_input[query.from_user.id] = (tok, "arc_pw")
            await query.answer("Envía la contraseña por mensaje")
            await query.message.reply_text(
                f"🔑 **Contraseña para `{draft.filename[:48]}`**\n"
                "Escribe la contraseña en el siguiente mensaje *(o `cancelar` para abortar)*."
            )
            return

        archive_drafts.pop(tok, None)
        kind: Literal["save_to_workspace", "extract_to_workspace"] = (
            "extract_to_workspace" if action == "extract" else "save_to_workspace"
        )
        await query.answer("Encolando...")
        await _enqueue_workspace_job(
            message=query.message,
            user_id=draft.user_id,
            user_label=draft.user_label,
            filename=draft.filename,
            file_size=draft.file_size,
            action_kind=kind,
            source_message=draft.source_message,
            source_url=draft.source_url,
            resolved_host=draft.resolved_host,
            status_message=query.message,
        )

    @app.on_callback_query(filters.regex(r"^ovurl:(tg|gf|link|save|extract|discard):"))
    async def cb_over2gb_url_choice(_client: Client, query: CallbackQuery) -> None:
        parts = query.data.split(":", 2)
        if len(parts) < 3:
            await query.answer()
            return
        action, tok = parts[1], parts[2]
        draft = archive_drafts.get(tok)
        if not draft:
            await query.answer("Esta opción expiró. Reenvía el enlace.", show_alert=True)
            return
        if query.from_user.id != draft.user_id and query.from_user.id != config.owner_id:
            await query.answer("Solo quien envió el enlace puede elegir.", show_alert=True)
            return

        archive_drafts.pop(tok, None)
        if action == "discard":
            await query.answer("Cancelado")
            with contextlib.suppress(Exception):
                await query.message.edit_text("✖ Enlace > 2 GB cancelado.")
            return

        if action in {"save", "extract"}:
            await query.answer("Encolando...")
            await _enqueue_workspace_job(
                message=query.message,
                user_id=draft.user_id,
                user_label=draft.user_label,
                filename=draft.filename,
                file_size=draft.file_size,
                action_kind="extract_to_workspace" if action == "extract" else "save_to_workspace",
                source_url=draft.source_url,
                resolved_host=draft.resolved_host,
                status_message=query.message,
            )
            return

        opts, _ = await _load_user_options(draft.user_id)
        if action == "link":
            await query.answer("Subirá a GoFile entero...")
            await _enqueue_leech_job(
                message=query.message,
                user_id=draft.user_id,
                user_label=draft.user_label,
                filename=draft.filename,
                file_size=draft.file_size,
                opts=opts,
                source_url=draft.source_url,
                status_message=query.message,
                expect_video=False,
                source_is_direct=True,
                over_2gb_mode="link",
                resolved_host=draft.resolved_host,
            )
            return

        dest_label = "GoFile" if action == "gf" else "Telegram"
        act_kind: ActionKind = "split_raw_stream_gofile" if action == "gf" else "split_raw_stream"
        total_parts = max(1, math.ceil(draft.file_size / RAW_STREAM_PART_BYTES))
        job_id = secrets.token_hex(4)
        job = CompressionJob(
            job_id=job_id,
            user_id=draft.user_id,
            user_label=draft.user_label,
            chat_id=draft.chat_id,
            status_message=query.message,
            filename=draft.filename,
            options=opts,
            source_url=draft.source_url,
            resolved_host=draft.resolved_host,
            expected_size=draft.file_size,
            action_kind=act_kind,
            expect_video=False,
            source_is_direct=True,
        )
        pos = await queue_mgr.enqueue(job)
        await query.answer(f"Encolado (#{pos})")
        with contextlib.suppress(Exception):
            await query.message.edit_text(
                f"🧩 **Partes .001 → {dest_label} · En Cola (#{pos})**\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{draft.filename[:56]}` (`{human_bytes(draft.file_size)}`)\n"
                f"├ **Partes:** `{total_parts}` × `≤ 1.85 GiB` · **SHA-256:** `Activo`\n"
                f"└ **Trabajo:** `{job_id}`",
                reply_markup=build_job_cancel_keyboard(job_id),
            )

    @app.on_callback_query(filters.regex(r"^ls:"))
    async def cb_ls(_client: Client, query: CallbackQuery) -> None:
        user_id = query.from_user.id
        if not await db.is_authorized(user_id, config.owner_id):
            await query.answer("Acceso restringido.", show_alert=True)
            return

        parts = query.data.split(":")
        action = parts[1] if len(parts) > 1 else ""

        if action == "openroot":
            await query.answer()
            await _open_ls_message(query.message, user_id, rel_path="", edit_existing=False)
            return

        if len(parts) < 3:
            await query.answer()
            return

        tok = parts[2]
        state = ls_views.get(tok)
        if not state:
            await query.answer("Esta vista de /ls expiró. Ejecuta /ls nuevamente.", show_alert=True)
            return
        if user_id != state.user_id and user_id != config.owner_id:
            await query.answer("No puedes controlar la vista /ls de otro usuario.", show_alert=True)
            return

        if action == "noop":
            await query.answer()
            return

        if action == "refresh":
            await query.answer("Actualizado")
            text, kb = await _render_ls_view(state)
            with contextlib.suppress(Exception):
                await query.message.edit_text(text, reply_markup=kb)
            return

        if action == "up":
            state.rel_path = state.rel_path.rsplit("/", 1)[0] if "/" in state.rel_path else ""
            state.page = 0
            await query.answer()
            text, kb = await _render_ls_view(state)
            with contextlib.suppress(Exception):
                await query.message.edit_text(text, reply_markup=kb)
            return

        if action == "page" and len(parts) >= 4:
            with contextlib.suppress(ValueError):
                state.page = max(0, int(parts[3]))
            await query.answer()
            text, kb = await _render_ls_view(state)
            with contextlib.suppress(Exception):
                await query.message.edit_text(text, reply_markup=kb)
            return

        if action == "clearask":
            await query.answer()
            confirm_kb = InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton("✅ Sí, vaciar todo /ls", callback_data=f"ls:clearok:{tok}"),
                        InlineKeyboardButton("✖ Cancelar", callback_data=f"ls:refresh:{tok}"),
                    ]
                ]
            )
            with contextlib.suppress(Exception):
                await query.message.edit_text(
                    "⚠️ **¿Vaciar todo el Workspace (`/ls`)?**\n"
                    "Se eliminarán permanentemente todos los archivos y carpetas extraídas dentro de `/ls`.",
                    reply_markup=confirm_kb,
                )
            return

        if action == "clearok":
            ws_root = config.workspace_dir.resolve()
            if ws_root.exists():
                for child in list(ws_root.iterdir()):
                    if child.is_dir():
                        await asyncio.to_thread(shutil.rmtree, child, True)
                    else:
                        with contextlib.suppress(OSError):
                            child.unlink()
            state.rel_path = ""
            state.page = 0
            await query.answer("Workspace vaciado", show_alert=True)
            text, kb = await _render_ls_view(state)
            with contextlib.suppress(Exception):
                await query.message.edit_text(text, reply_markup=kb)
            return

        if action == "batch":
            _, fresh_entries = await asyncio.to_thread(
                list_workspace_dir, config.workspace_dir, state.rel_path
            )
            state.entries = fresh_entries
            videos = [e for e in fresh_entries if e.kind == "video"]
            if not videos:
                await query.answer("No hay videos en esta carpeta.", show_alert=True)
                text, kb = await _render_ls_view(state)
                with contextlib.suppress(Exception):
                    await query.message.edit_text(text, reply_markup=kb)
                return

            opts, _ = await _load_user_options(user_id)
            user_label = _format_user_label(query.from_user)
            queued_count = 0
            first_pos: int | None = None
            last_pos: int | None = None
            for vid in videos:
                try:
                    vid_path = resolve_workspace_path(config.workspace_dir, vid.rel_path)
                except ValueError:
                    continue
                if not vid_path.is_file():
                    continue
                job_id = secrets.token_hex(4)
                status_msg = await query.message.reply_text(
                    f"🎬 **En Cola (Lote `/ls`)**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Video:** `{vid.name[:56]}`\n"
                    f"├ **Peso:** `{human_bytes(vid.size_bytes)}`\n"
                    f"└ **Trabajo:** `{job_id}` · Esperando turno...",
                    reply_markup=build_job_cancel_keyboard(job_id),
                )
                job = CompressionJob(
                    job_id=job_id,
                    user_id=user_id,
                    user_label=user_label,
                    chat_id=query.message.chat.id,
                    status_message=status_msg,
                    filename=vid.name,
                    options=opts,
                    local_source_path=vid_path,
                    expected_size=vid.size_bytes,
                    action_kind="compress",
                    source_is_direct=True,
                )
                pos = await queue_mgr.enqueue(job)
                if first_pos is None:
                    first_pos = pos
                last_pos = pos
                queued_count += 1

            if queued_count == 0:
                await query.answer("Los videos ya no existen en el disco.", show_alert=True)
                return
            await query.answer(f"{queued_count} videos encolados")
            path_label = f"/{state.rel_path}" if state.rel_path else "/ (raíz)"
            pos_note = (
                f"#{first_pos}"
                if first_pos == last_pos
                else f"#{first_pos} → #{last_pos}"
            )
            await query.message.reply_text(
                f"📦 **Lote `/ls` Encolado**\n"
                f"`{DIVIDER}`\n"
                f"├ **Carpeta:** `{path_label}`\n"
                f"├ **Videos:** `{queued_count}` · **Turnos:** `{pos_note}`\n"
                f"└ **Preset:** {_format_saved_preset_line(opts)}"
            )
            return

        if len(parts) < 4:
            await query.answer()
            return
        try:
            idx = int(parts[3])
            entry = state.entries[idx]
            target_path = resolve_workspace_path(config.workspace_dir, entry.rel_path)
        except (ValueError, IndexError):
            await query.answer("Elemento no encontrado; refrescando /ls.", show_alert=True)
            text, kb = await _render_ls_view(state)
            with contextlib.suppress(Exception):
                await query.message.edit_text(text, reply_markup=kb)
            return

        if not target_path.exists():
            await query.answer("Ese archivo ya no existe.", show_alert=True)
            text, kb = await _render_ls_view(state)
            with contextlib.suppress(Exception):
                await query.message.edit_text(text, reply_markup=kb)
            return

        if action == "open":
            if entry.is_dir:
                state.rel_path = entry.rel_path
                state.page = 0
                await query.answer()
                text, kb = await _render_ls_view(state)
                with contextlib.suppress(Exception):
                    await query.message.edit_text(text, reply_markup=kb)
                return

            tg_limit = await queue_mgr.effective_tg_limit_bytes(user_id)
            is_over = entry.size_bytes > tg_limit
            can_split = (
                await asyncio.to_thread(queue_mgr.can_split_for_bytes, entry.size_bytes, True)
                if (is_over and entry.kind == "video")
                else False
            )
            kind_labels = {
                "archive": "Archivo Comprimido",
                "video": "Video",
                "audio": "Audio",
                "other": "Archivo / Documento",
            }
            await query.answer()
            with contextlib.suppress(Exception):
                await query.message.edit_text(
                    f"📄 **Archivo en `/ls`**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Nombre:** `{entry.name[:64]}`\n"
                    f"├ **Ruta:** `/{entry.rel_path[:60]}`\n"
                    f"├ **Tipo:** `{kind_labels.get(entry.kind, 'Archivo')}`\n"
                    f"└ **Peso:** `{human_bytes(entry.size_bytes)}`",
                    reply_markup=build_ls_item_keyboard(
                        tok=tok,
                        idx=idx,
                        entry=entry,
                        is_over_2gb=is_over,
                        can_split=can_split,
                    ),
                )
            return

        if action == "del":
            if target_path.is_dir():
                await asyncio.to_thread(shutil.rmtree, target_path, True)
            else:
                target_path.unlink(missing_ok=True)
            await query.answer(f"Eliminado: {entry.name[:24]}")
            text, kb = await _render_ls_view(state)
            with contextlib.suppress(Exception):
                await query.message.edit_text(text, reply_markup=kb)
            return

        if action == "extract":
            await query.answer("Descomprimiendo en cola...")
            await _enqueue_workspace_job(
                message=query.message,
                user_id=user_id,
                user_label=_format_user_label(query.from_user),
                filename=entry.name,
                file_size=entry.size_bytes,
                action_kind="extract_to_workspace",
                local_source_path=target_path,
            )
            return

        if action == "extractpw":
            awaiting_input[user_id] = (tok, f"ls_pw:{idx}")
            await query.answer("Envía la contraseña por mensaje")
            await query.message.reply_text(
                f"🔑 **Contraseña para `{entry.name[:48]}`**\n"
                "Escribe la contraseña en el siguiente mensaje *(o `cancelar` para abortar)*."
            )
            return

        if action == "compress":
            opts, _ = await _load_user_options(user_id)
            media_info: MediaInfo | None = None
            with contextlib.suppress(Exception):
                media_info = await probe_media(target_path)
            sid = secrets.token_hex(5)
            summary = format_draft_summary(
                filename=entry.name,
                file_size=entry.size_bytes,
                duration=media_info.duration if media_info else None,
                width=media_info.width if media_info else None,
                height=media_info.height if media_info else None,
                opts=opts,
                media=media_info,
            )
            cfg_msg = await query.message.reply_text(
                summary,
                reply_markup=build_main_config_keyboard(sid, opts),
                quote=True,
            )
            sessions[sid] = DraftSession(
                session_id=sid,
                user_id=user_id,
                user_label=_format_user_label(query.from_user),
                chat_id=query.message.chat.id,
                config_message=cfg_msg,
                filename=entry.name,
                file_size=entry.size_bytes,
                duration=media_info.duration if media_info else None,
                width=media_info.width if media_info else None,
                height=media_info.height if media_info else None,
                options=opts,
                local_source_path=target_path,
                media=media_info,
            )
            await query.answer("Panel de compresión abierto")
            return

        if action in {"mediainfo", "split", "send"}:
            opts, _ = await _load_user_options(user_id)
            kind_map: dict[str, ActionKind] = {
                "mediainfo": "mediainfo",
                "split": "split_parts",
                "send": "download_only",
            }
            act_kind = kind_map[action]
            job_id = secrets.token_hex(4)
            title_map = {
                "mediainfo": "🔎 **MediaInfo (`/ls`)**",
                "split": "✂️ **Dividir Partes (<1.9 GB)**",
                "send": "📤 **Enviando desde `/ls`**",
            }
            status_msg = await query.message.reply_text(
                f"{title_map[action]} · En cola\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{entry.name[:56]}`\n"
                f"└ **Trabajo:** `{job_id}`",
                reply_markup=build_job_cancel_keyboard(job_id),
            )
            job = CompressionJob(
                job_id=job_id,
                user_id=user_id,
                user_label=_format_user_label(query.from_user),
                chat_id=query.message.chat.id,
                status_message=status_msg,
                filename=entry.name,
                options=opts,
                local_source_path=target_path,
                expected_size=entry.size_bytes,
                action_kind=act_kind,
                source_is_direct=True,
            )
            pos = await queue_mgr.enqueue(job)
            await query.answer(f"Encolado (#{pos})")
            return

        if action == "rawsplitask":
            dest_code = parts[4] if len(parts) >= 5 else "tg"
            if dest_code not in {"tg", "gf"}:
                dest_code = "tg"
            dest_label = "GoFile" if dest_code == "gf" else "Telegram"
            total_parts = max(1, math.ceil(entry.size_bytes / RAW_STREAM_PART_BYTES))
            free_b = await asyncio.to_thread(queue_mgr._effective_free_bytes)
            await query.answer()
            confirm_kb = InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton(
                            f"✅ Confirmar {dest_label} ({total_parts} partes)",
                            callback_data=f"ls:rawsplitok:{tok}:{idx}:{dest_code}",
                        )
                    ],
                    [
                        InlineKeyboardButton("✖ Cancelar", callback_data=f"ls:open:{tok}:{idx}"),
                    ],
                ]
            )
            with contextlib.suppress(Exception):
                await query.message.edit_text(
                    f"🧩 **Envío en Partes (`.001`) → `{dest_label}`**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Archivo:** `{entry.name[:60]}`\n"
                    f"├ **Peso total:** `{human_bytes(entry.size_bytes)}`\n"
                    f"├ **Partes:** `{total_parts}` bloques de `≤ 1.85 GiB`\n"
                    f"├ **Integridad:** `Verificación de bytes + SHA-256 por parte y global`\n"
                    f"├ **Espacio libre:** `{human_bytes(free_b)}` *(solo necesita ~2.1 GiB)*\n"
                    f"└ **Limpieza:** El archivo original de `/ls` **se borrará automáticamente** al terminar las `{total_parts}` subidas *(si falla o cancelas, se mantiene intacto)*.",
                    reply_markup=confirm_kb,
                )
            return

        if action == "rawsplitok":
            dest_code = parts[4] if len(parts) >= 5 else "tg"
            dest_label = "GoFile" if dest_code == "gf" else "Telegram"
            act_kind: ActionKind = "split_raw_stream_gofile" if dest_code == "gf" else "split_raw_stream"
            opts, _ = await _load_user_options(user_id)
            total_parts = max(1, math.ceil(entry.size_bytes / RAW_STREAM_PART_BYTES))
            job_id = secrets.token_hex(4)
            status_msg = await query.message.reply_text(
                f"🧩 **Partes .001 → {dest_label} (`/ls`) · En cola**\n"
                f"`{DIVIDER}`\n"
                f"├ **Archivo:** `{entry.name[:56]}`\n"
                f"├ **Partes:** `{total_parts}` × `≤ 1.85 GiB` · `SHA-256`\n"
                f"└ **Trabajo:** `{job_id}`",
                reply_markup=build_job_cancel_keyboard(job_id),
            )
            job = CompressionJob(
                job_id=job_id,
                user_id=user_id,
                user_label=_format_user_label(query.from_user),
                chat_id=query.message.chat.id,
                status_message=status_msg,
                filename=entry.name,
                options=opts,
                local_source_path=target_path,
                expected_size=entry.size_bytes,
                action_kind=act_kind,
                source_is_direct=True,
            )
            pos = await queue_mgr.enqueue(job)
            await query.answer(f"Encolado (#{pos})")
            return

    # ── Callbacks de Directos DVR, Sniffer Web / Capítulos, Dedup y /canales ──

    @app.on_callback_query(filters.regex(r"^liveurl:"))
    async def cb_live_url(_client: Client, query: CallbackQuery) -> None:
        parts = query.data.split(":")
        if len(parts) < 3:
            await query.answer()
            return
        tok, action = parts[1], parts[2]
        draft = live_drafts.get(tok)
        if not draft:
            await query.answer("Esta sesión de directo expiró. Reenvía el enlace.", show_alert=True)
            return
        if query.from_user.id != draft.user_id and query.from_user.id != config.owner_id:
            await query.answer("Solo quien envió el enlace puede controlarlo.", show_alert=True)
            return

        if action == "res" and len(parts) >= 4:
            val = parts[3]
            draft.selected_height = None if val == "auto" else int(val)
            await query.answer(f"Calidad: {f'{draft.selected_height}p' if draft.selected_height else 'Mejor'}")
            with contextlib.suppress(Exception):
                await draft.message.edit_text(
                    _build_live_draft_text(draft),
                    reply_markup=build_live_url_keyboard(
                        tok, draft.url_info.formats, draft.selected_height, draft.post_action
                    ),
                )
            return

        if action == "act" and len(parts) >= 4 and parts[3] in {"raw", "compress"}:
            draft.post_action = parts[3]  # type: ignore[assignment]
            await query.answer(
                "🎬 Comprimir al acabar" if draft.post_action == "compress" else "📤 Subir tal cual"
            )
            with contextlib.suppress(Exception):
                await draft.message.edit_text(
                    _build_live_draft_text(draft),
                    reply_markup=build_live_url_keyboard(
                        tok, draft.url_info.formats, draft.selected_height, draft.post_action
                    ),
                )
            return

        if action == "follow":
            ch = await db.add_watched_channel(
                user_id=draft.user_id,
                chat_id=draft.chat_id,
                channel_url=draft.url,
                channel_name=draft.title[:48],
                post_action=draft.post_action,
                max_height=draft.selected_height,
            )
            await query.answer(
                f"Canal guardado en /canales (#{ch.id}). Puedes editar su URL base en /canales.",
                show_alert=True,
            )
            return

        if action == "cancel":
            live_drafts.pop(tok, None)
            await query.answer("Cancelado")
            with contextlib.suppress(Exception):
                await draft.message.edit_text("✖ Grabación de directo cancelada.")
            return

        if action == "start":
            live_drafts.pop(tok, None)
            act_kind: ActionKind = (
                "record_live_compress" if draft.post_action == "compress" else "record_live_raw"
            )
            job_id = secrets.token_hex(4)
            job = CompressionJob(
                job_id=job_id,
                user_id=draft.user_id,
                user_label=draft.user_label,
                chat_id=draft.chat_id,
                status_message=draft.message,
                filename=draft.filename,
                options=draft.options.clone(),
                source_url=draft.url,
                download_max_height=draft.selected_height,
                expected_size=1500 * 1024 * 1024,
                action_kind=act_kind,
                expect_video=True,
                try_dvr=True,
                dedup_key=draft.dedup_key,
            )
            pos = await queue_mgr.enqueue(job)
            await query.answer(f"Grabación DVR encolada (#{pos})")
            with contextlib.suppress(Exception):
                await draft.message.edit_text(
                    f"🔴 **Directo DVR · En Cola (#{pos})**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Directo:** `{draft.title[:56]}`\n"
                    f"├ **Calidad:** `{f'{draft.selected_height}p' if draft.selected_height else 'Mejor'}` · "
                    f"**Al acabar:** `{'Comprimir' if draft.post_action == 'compress' else 'Tal cual'}`\n"
                    f"└ **Trabajo:** `{job_id}`",
                    reply_markup=build_live_recording_keyboard(job_id),
                )

    @app.on_callback_query(filters.regex(r"^webcap:"))
    async def cb_web_capture(_client: Client, query: CallbackQuery) -> None:
        parts = query.data.split(":")
        if len(parts) < 3:
            await query.answer()
            return
        tok, action = parts[1], parts[2]
        draft = web_drafts.get(tok)
        if not draft:
            await query.answer("Esta captura web expiró. Reenvía el enlace.", show_alert=True)
            return
        if query.from_user.id != draft.user_id and query.from_user.id != config.owner_id:
            await query.answer("Solo quien envió el enlace puede controlarlo.", show_alert=True)
            return

        if action == "cancel":
            web_drafts.pop(tok, None)
            awaiting_input.pop(draft.user_id, None)
            await query.answer("Cancelado")
            with contextlib.suppress(Exception):
                await draft.message.edit_text("✖ Captura web cancelada.")
            return

        if action == "res" and len(parts) >= 4:
            val = parts[3]
            draft.selected_height = None if val == "auto" else int(val)
            await query.answer(
                f"Calidad: {f'{draft.selected_height}p' if draft.selected_height else 'Mejor auto'}"
            )
            with contextlib.suppress(Exception):
                await draft.message.edit_text(
                    _build_web_capture_text(draft),
                    reply_markup=build_web_capture_keyboard(
                        tok,
                        draft.url_info,
                        draft.selected_height,
                        draft.mode_compress,
                        len(draft.sniff_result.chapters),
                        has_current_video=draft.has_current_video,
                    ),
                )
            return

        if action == "mode" and len(parts) >= 4:
            draft.mode_compress = parts[3] == "compress"
            await query.answer("🎬 Comprimir" if draft.mode_compress else "⬇️ Solo Descargar")
            with contextlib.suppress(Exception):
                await draft.message.edit_text(
                    _build_web_capture_text(draft),
                    reply_markup=build_web_capture_keyboard(
                        tok,
                        draft.url_info,
                        draft.selected_height,
                        draft.mode_compress,
                        len(draft.sniff_result.chapters),
                        has_current_video=draft.has_current_video,
                    ),
                )
            return

        if action == "range":
            awaiting_input[draft.user_id] = (tok, "web_range")
            await query.answer("Escribe los capítulos (ej. cap 1,5,26,67)")
            await draft.message.reply_text(
                f"🔢 **Elegir Capítulos (`{len(draft.sniff_result.chapters)}` detectados)**\n"
                "Escribe por ejemplo `cap 1,5,26,67`, `1,3,5`, `2-6`, `1-3, 10` o `todos` *(o `cancelar` para volver)*."
            )
            return

        if action == "one":
            st0 = draft.sniff_result.streams[0] if draft.sniff_result.streams else None
            if st0 is None and not draft.has_current_video:
                await query.answer("Esta página es una lista de serie; elige Todos o un Rango.", show_alert=True)
                return
            web_drafts.pop(tok, None)
            dl_url = st0.stream_url if st0 is not None else draft.page_url
            if (
                st0 is not None
                and st0.kind == "direct"
                and draft.selected_height
                and draft.url_info is not None
                and draft.selected_height in draft.url_info.variant_urls
            ):
                dl_url = draft.url_info.variant_urls[draft.selected_height]
            act_kind: ActionKind = "compress" if draft.mode_compress else "download_only"
            job_id = secrets.token_hex(4)
            one_opts = draft.options.clone()
            if not one_opts.custom_output_name and draft.filename:
                one_opts.custom_output_name = sanitize_filename_stem(
                    strip_bracketed_id(Path(draft.filename).stem),
                    max_len=110,
                )
            job = CompressionJob(
                job_id=job_id,
                user_id=draft.user_id,
                user_label=draft.user_label,
                chat_id=draft.chat_id,
                status_message=draft.message,
                filename=draft.filename,
                options=one_opts,
                source_url=dl_url,
                download_max_height=draft.selected_height,
                expected_size=(st0.size_bytes if st0 is not None else None) or (450 * 1024 * 1024),
                action_kind=act_kind,
                expect_video=True,
                custom_headers=dict(draft.url_info.custom_headers) if draft.url_info else {},
                custom_cookies=dict(draft.url_info.custom_cookies) if draft.url_info else {},
                dedup_key=draft.dedup_key,
            )
            pos = await queue_mgr.enqueue(job)
            await query.answer(f"Encolado (#{pos})")
            with contextlib.suppress(Exception):
                await draft.message.edit_text(
                    f"🌐 **Captura Web · En Cola (#{pos})**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Archivo:** `{draft.filename[:56]}`\n"
                    f"├ **Calidad:** `{f'{draft.selected_height}p' if draft.selected_height else 'Mejor auto'}` · "
                    f"`{'Comprimir' if draft.mode_compress else 'Solo Descargar'}`\n"
                    f"└ **Trabajo:** `{job_id}`",
                    reply_markup=build_job_cancel_keyboard(job_id),
                )
            return

        if action == "all":
            web_drafts.pop(tok, None)
            queued, skipped = await _enqueue_web_chapters(
                draft, draft.sniff_result.chapters, draft.message
            )
            await query.answer(f"{queued} capítulos encolados")
            dup_note = f"\n♻️ **Omitidos (ya activos en cola):** `{skipped}`" if skipped else ""
            with contextlib.suppress(Exception):
                await draft.message.edit_text(
                    f"📚 **Todos los Capítulos Encolados**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Encolados:** `{queued}` capítulos\n"
                    f"├ **Calidad:** `{f'{draft.selected_height}p' if draft.selected_height else 'Mejor auto'}`\n"
                    f"└ **Modo:** `{'Comprimir' if draft.mode_compress else 'Solo Descargar'}`"
                    f"{dup_note}"
                )

    @app.on_callback_query(filters.regex(r"^serpick:"))
    async def cb_series_seasons(_client: Client, query: CallbackQuery) -> None:
        parts = query.data.split(":")
        if len(parts) < 3:
            await query.answer()
            return
        tok, action = parts[1], parts[2]
        s_draft = series_drafts.get(tok)
        if not s_draft:
            await query.answer("Esta selección de temporadas expiró. Reenvía el enlace.", show_alert=True)
            return
        if query.from_user.id != s_draft.user_id and query.from_user.id != config.owner_id:
            await query.answer("Solo quien envió el enlace puede controlarlo.", show_alert=True)
            return

        if action == "cancel":
            series_drafts.pop(tok, None)
            await query.answer("Cancelado")
            with contextlib.suppress(Exception):
                await s_draft.message.edit_text("✖ Selección de temporadas cancelada.")
            return

        if action == "res" and len(parts) >= 4:
            val = parts[3]
            s_draft.selected_height = None if val == "auto" else int(val)
            await query.answer(
                f"Calidad: {f'{s_draft.selected_height}p' if s_draft.selected_height else 'Mejor auto'}"
            )
            with contextlib.suppress(Exception):
                await s_draft.message.edit_text(
                    _build_series_seasons_text(s_draft),
                    reply_markup=build_series_seasons_keyboard(
                        tok=tok,
                        seasons=[(s.number, s.title) for s in s_draft.seasons],
                        selected_height=s_draft.selected_height,
                        mode_compress=s_draft.mode_compress,
                    ),
                )
            return

        if action == "mode" and len(parts) >= 4:
            s_draft.mode_compress = parts[3] == "compress"
            await query.answer("🎬 Comprimir" if s_draft.mode_compress else "⬇️ Solo Descargar")
            with contextlib.suppress(Exception):
                await s_draft.message.edit_text(
                    _build_series_seasons_text(s_draft),
                    reply_markup=build_series_seasons_keyboard(
                        tok=tok,
                        seasons=[(s.number, s.title) for s in s_draft.seasons],
                        selected_height=s_draft.selected_height,
                        mode_compress=s_draft.mode_compress,
                    ),
                )
            return

        if action == "season" and len(parts) >= 4 and parts[3].isdigit():
            idx = int(parts[3])
            if idx < 0 or idx >= len(s_draft.seasons):
                await query.answer("Temporada inválida.", show_alert=True)
                return
            chosen = s_draft.seasons[idx]
            await query.answer(f"Cargando {chosen.title[:28]}...")
            if not chosen.chapters:
                with contextlib.suppress(Exception):
                    await s_draft.message.edit_text(
                        f"🔎 **Cargando capítulos de `{chosen.title[:48]}`...**"
                    )
                _, loaded = await fetch_season_chapters(
                    season_url=chosen.url,
                    url_validator=_validate_external_url,
                    season_num=chosen.number,
                )
                chosen.chapters = loaded
            if not chosen.chapters:
                with contextlib.suppress(Exception):
                    await s_draft.message.edit_text(
                        f"⚠️ No encontré capítulos en `{chosen.title[:48]}`.\n"
                        "Prueba elegir otra temporada o cancelar.",
                        reply_markup=build_series_seasons_keyboard(
                            tok=tok,
                            seasons=[(s.number, s.title) for s in s_draft.seasons],
                            selected_height=s_draft.selected_height,
                            mode_compress=s_draft.mode_compress,
                        ),
                    )
                return

            series_drafts.pop(tok, None)
            new_tok = secrets.token_hex(5)
            sniff_stub = WebSniffResult(
                page_url=chosen.url,
                title=f"{s_draft.series_name} - T{chosen.number}",
                streams=[],
                chapters=list(chosen.chapters),
            )
            w_draft = WebCaptureDraft(
                token=new_tok,
                user_id=s_draft.user_id,
                user_label=s_draft.user_label,
                chat_id=s_draft.chat_id,
                page_url=chosen.url,
                title=f"{s_draft.series_name} (Temporada {chosen.number})",
                filename=f"{s_draft.series_name}.mp4",
                url_info=None,
                sniff_result=sniff_stub,
                selected_height=s_draft.selected_height,
                mode_compress=s_draft.mode_compress,
                options=s_draft.options.clone(),
                message=s_draft.message,
                has_current_video=False,
                series_name=s_draft.series_name,
                series_season=chosen.number,
                dedup_key=make_canonical_item_key(chosen.url),
            )
            web_drafts[new_tok] = w_draft
            with contextlib.suppress(Exception):
                await s_draft.message.edit_text(
                    _build_web_capture_text(w_draft),
                    reply_markup=build_web_capture_keyboard(
                        tok=new_tok,
                        url_info=None,
                        selected_height=w_draft.selected_height,
                        mode_compress=w_draft.mode_compress,
                        chapters_count=len(chosen.chapters),
                        has_current_video=False,
                    ),
                )
            return

        if action == "all":
            await query.answer("Recopilando todas las temporadas...")
            series_drafts.pop(tok, None)
            with contextlib.suppress(Exception):
                await s_draft.message.edit_text(
                    f"📚 **Recopilando capítulos de `{len(s_draft.seasons)}` temporadas en orden ascendente...**"
                )
            all_chapters: list[DetectedChapter] = []
            seen_urls: set[str] = set()
            ordered_seasons = sorted(s_draft.seasons, key=lambda s: (s.number, s.url))
            missing_seasons = [s_obj for s_obj in ordered_seasons if not s_obj.chapters]
            if missing_seasons:
                sem = asyncio.Semaphore(4)
                timeout = aiohttp.ClientTimeout(total=10.0, sock_connect=5.0, sock_read=6.0)
                async with aiohttp.ClientSession(timeout=timeout) as shared_session:

                    async def _load_one(s_obj: DetectedSeason) -> None:
                        async with sem:
                            _, loaded = await fetch_season_chapters(
                                season_url=s_obj.url,
                                url_validator=_validate_external_url,
                                season_num=s_obj.number,
                                session=shared_session,
                            )
                            s_obj.chapters = loaded

                    await asyncio.gather(*(_load_one(s_obj) for s_obj in missing_seasons))

            for s_obj in ordered_seasons:
                for ch in sorted(
                    s_obj.chapters,
                    key=lambda c: (c.number if c.number is not None else 999999, c.url),
                ):
                    norm_u = make_canonical_item_key(ch.url)
                    if norm_u in seen_urls:
                        continue
                    seen_urls.add(norm_u)
                    ch.season = s_obj.number
                    all_chapters.append(ch)

            if not all_chapters:
                with contextlib.suppress(Exception):
                    await s_draft.message.edit_text("❌ No se encontraron capítulos en las temporadas detectadas.")
                return

            batch_draft = WebCaptureDraft(
                token=tok,
                user_id=s_draft.user_id,
                user_label=s_draft.user_label,
                chat_id=s_draft.chat_id,
                page_url=s_draft.page_url,
                title=s_draft.series_name,
                filename=f"{s_draft.series_name}.mp4",
                url_info=None,
                sniff_result=WebSniffResult(
                    page_url=s_draft.page_url,
                    title=s_draft.series_name,
                    streams=[],
                    chapters=all_chapters,
                ),
                selected_height=s_draft.selected_height,
                mode_compress=s_draft.mode_compress,
                options=s_draft.options.clone(),
                message=s_draft.message,
                has_current_video=False,
                series_name=s_draft.series_name,
                series_season=ordered_seasons[0].number,
                dedup_key=make_canonical_item_key(s_draft.page_url),
            )
            queued, skipped = await _enqueue_web_chapters(
                batch_draft,
                all_chapters,
                s_draft.message,
            )
            dup_note = f"\n♻️ **Omitidos (ya activos en cola):** `{skipped}`" if skipped else ""
            with contextlib.suppress(Exception):
                await s_draft.message.edit_text(
                    f"📚 **Todas las Temporadas Encoladas (`{len(ordered_seasons)}` temps)**\n"
                    f"`{DIVIDER}`\n"
                    f"├ **Serie:** `{s_draft.series_name[:52]}`\n"
                    f"├ **Encolados:** `{queued}` capítulos *(orden Cap 1 → último)*\n"
                    f"├ **Calidad:** `{f'{s_draft.selected_height}p' if s_draft.selected_height else 'Mejor auto'}`\n"
                    f"└ **Modo:** `{'Comprimir' if s_draft.mode_compress else 'Solo Descargar'}`"
                    f"{dup_note}"
                )

    @app.on_callback_query(filters.regex(r"^dedup:(go|cancel):"))
    async def cb_dedup_prompt(_client: Client, query: CallbackQuery) -> None:
        parts = query.data.split(":", 2)
        if len(parts) < 3:
            await query.answer()
            return
        action, tok = parts[1], parts[2]
        draft = dedup_drafts.get(tok)
        if not draft:
            await query.answer("Esta confirmación expiró.", show_alert=True)
            return
        if query.from_user.id != draft.user_id and query.from_user.id != config.owner_id:
            await query.answer("Solo quien envió el enlace puede decidir.", show_alert=True)
            return

        dedup_drafts.pop(tok, None)
        if action == "cancel":
            await query.answer("Omitido")
            with contextlib.suppress(Exception):
                await query.message.edit_text("♻️ Enlace duplicado omitido.")
            return

        await query.answer("Reprocesando enlace...")
        with contextlib.suppress(Exception):
            await query.message.delete()
        await _handle_url_request(
            message=draft.prompt_message,
            user_id=draft.user_id,
            user_label=draft.user_label,
            url_text=draft.url,
            force_leech=draft.force_leech,
            bypass_dedup=True,
        )

    @app.on_callback_query(filters.regex(r"^ch:"))
    async def cb_channels(_client: Client, query: CallbackQuery) -> None:
        user_id = query.from_user.id
        if not await db.is_authorized(user_id, config.owner_id):
            await query.answer("Acceso restringido.", show_alert=True)
            return

        parts = query.data.split(":")
        action = parts[1] if len(parts) > 1 else ""

        if action == "back":
            await query.answer()
            txt, chs = await _render_channels_text(user_id)
            with contextlib.suppress(Exception):
                await query.message.edit_text(
                    txt,
                    reply_markup=build_channels_list_keyboard(chs),
                    disable_web_page_preview=True,
                )
            return

        if action == "add":
            awaiting_input[user_id] = ("channels", "add_channel")
            await query.answer("Envía la URL del canal")
            await query.message.reply_text(
                "➕ **Añadir Canal a Seguimiento Automático**\n"
                "Envía el enlace del canal (ej. `https://www.youtube.com/@Nombre` o `https://www.twitch.tv/canal`) "
                "*(o escribe `cancelar`)*."
            )
            return

        if action == "clearhist":
            cleared = await db.clear_processed_history()
            await query.answer(f"Historial limpiado ({cleared} registros)", show_alert=True)
            txt, chs = await _render_channels_text(user_id)
            with contextlib.suppress(Exception):
                await query.message.edit_text(
                    txt,
                    reply_markup=build_channels_list_keyboard(chs),
                    disable_web_page_preview=True,
                )
            return

        if action == "checkall":
            await query.answer("Comprobando canales...")
            if live_monitor is not None:
                started = await live_monitor.check_all_channels()
                await query.message.reply_text(
                    f"🔍 Comprobación completada (`{started}` nuevos directos iniciados)."
                )
            else:
                await query.message.reply_text("⚠️ Monitor de canales no iniciado.")
            return

        if len(parts) < 3 or not parts[2].isdigit():
            await query.answer()
            return
        cid = int(parts[2])
        ch = await db.get_watched_channel(cid)
        if not ch:
            await query.answer("Ese canal ya fue eliminado.", show_alert=True)
            txt, chs = await _render_channels_text(user_id)
            with contextlib.suppress(Exception):
                await query.message.edit_text(
                    txt,
                    reply_markup=build_channels_list_keyboard(chs),
                    disable_web_page_preview=True,
                )
            return
        if ch.user_id != user_id and user_id != config.owner_id:
            await query.answer("No puedes editar canales de otro usuario.", show_alert=True)
            return

        if action == "open":
            await query.answer()
        elif action == "mode":
            await db.toggle_watched_channel_action(cid)
            ch = await db.get_watched_channel(cid) or ch
            await query.answer(
                "Al detectar: Comprimir" if ch.post_action == "compress" else "Al detectar: Tal cual"
            )
        elif action == "res":
            cycle: list[int | None] = [None, 1080, 720, 480]
            cur_idx = cycle.index(ch.max_height) if ch.max_height in cycle else 0
            nxt_h = cycle[(cur_idx + 1) % len(cycle)]
            await db.set_watched_channel_height(cid, nxt_h)
            ch = await db.get_watched_channel(cid) or ch
            await query.answer(f"Calidad: {f'{nxt_h}p' if nxt_h else 'Máxima'}")
        elif action == "toggle":
            new_st = await db.toggle_watched_channel(cid)
            ch = await db.get_watched_channel(cid) or ch
            await query.answer("Seguimiento reanudado" if new_st else "Seguimiento pausado")
        elif action == "check":
            await query.answer("Comprobando canal...")
            if live_monitor is not None:
                ok, info_msg = await live_monitor.check_channel_now(cid)
                await query.message.reply_text(info_msg, disable_web_page_preview=True)
            else:
                res = await probe_channel_live_status(ch.channel_url)
                await query.message.reply_text(
                    "🔴 Canal en vivo." if res.get("is_live") else "⚫ El canal no está en vivo ahora."
                )
            ch = await db.get_watched_channel(cid) or ch
        elif action == "del":
            await db.delete_watched_channel(cid)
            await query.answer("Canal eliminado")
            txt, chs = await _render_channels_text(user_id)
            with contextlib.suppress(Exception):
                await query.message.edit_text(
                    txt,
                    reply_markup=build_channels_list_keyboard(chs),
                    disable_web_page_preview=True,
                )
            return

        with contextlib.suppress(Exception):
            await query.message.edit_text(
                _render_channel_detail_text(ch),
                reply_markup=build_channel_detail_keyboard(ch),
                disable_web_page_preview=True,
            )

