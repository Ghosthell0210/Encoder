"""Formateadores visuales, barras de progreso anti-FloodWait y teclados inline."""

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import Literal

from hydrogram.errors import FloodWait, MessageNotModified
from hydrogram.types import InlineKeyboardButton, InlineKeyboardMarkup, Message

from core.archive_tools import WorkspaceEntry
from core.database import WatchedChannelRecord
from core.ffmpeg_engine import PRESETS, CompressionOptions
from core.media_probe import MediaInfo
from core.uploader import UrlFormatOption, UrlProbeInfo

DIVIDER = "━━━━━━━━━━━━━━━━━━━━"


def human_bytes(num_bytes: int | float) -> str:
    value = float(max(0, num_bytes))
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024.0 or unit == "TiB":
            return f"{value:.2f} {unit}" if unit in {"GiB", "TiB"} else f"{value:.1f} {unit}"
        value /= 1024.0
    return f"{value:.2f} TiB"


def human_duration(seconds: float) -> str:
    total = max(0, int(round(seconds)))
    hrs, rem = divmod(total, 3600)
    mins, secs = divmod(rem, 60)
    if hrs > 0:
        return f"{hrs:02d}:{mins:02d}:{secs:02d}"
    return f"{mins:02d}:{secs:02d}"


def progress_bar(percent: float, width: int = 12) -> str:
    clamped = max(0.0, min(100.0, percent))
    filled = int(round((clamped / 100.0) * width))
    return f"{'▰' * filled}{'▱' * (width - filled)}  {clamped:5.1f}%"


class ProgressUpdater:
    """Actualiza mensajes en Telegram respetando límites y manejando FloodWait."""

    def __init__(self, message: Message, interval_sec: float = 3.5) -> None:
        self.message = message
        self.interval_sec = interval_sec
        self._last_edit: float = 0.0
        self._last_text: str = ""
        self._lock = asyncio.Lock()

    async def update(
        self,
        text: str,
        reply_markup: InlineKeyboardMarkup | None = None,
        force: bool = False,
    ) -> None:
        now = time.monotonic()
        if not force and (now - self._last_edit) < self.interval_sec:
            return
        if text == self._last_text and not force:
            return

        async with self._lock:
            now = time.monotonic()
            if not force and (now - self._last_edit) < self.interval_sec:
                return
            try:
                await self.message.edit_text(
                    text,
                    reply_markup=reply_markup,
                    disable_web_page_preview=True,
                )
                self._last_edit = time.monotonic()
                self._last_text = text
            except MessageNotModified:
                self._last_edit = time.monotonic()
            except FloodWait as fw:
                wait_sec = int(getattr(fw, "value", 5)) + 1
                self._last_edit = time.monotonic() + wait_sec
                if force:
                    await asyncio.sleep(min(wait_sec, 15))
                    with contextlib.suppress(Exception):
                        await self.message.edit_text(
                            text,
                            reply_markup=reply_markup,
                            disable_web_page_preview=True,
                        )
            except Exception:
                pass


# ── Teclado del Menú Principal (/start) ──────────────────────────────────────

def build_start_keyboard(
    is_owner: bool,
    auto_mode: bool,
    leech_mode: bool = False,
) -> InlineKeyboardMarkup:
    auto_label = "⚡ Modo Lotes: ON" if auto_mode else "⚡ Modo Lotes: OFF"
    leech_label = "⬇️ Leech: ON" if leech_mode else "⬇️ Leech: OFF"
    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton(auto_label, callback_data="home:toggle_auto"),
            InlineKeyboardButton(leech_label, callback_data="home:toggle_leech"),
        ],
        [
            InlineKeyboardButton("📋 Ver Cola", callback_data="home:queue"),
            InlineKeyboardButton("📊 Estadísticas", callback_data="home:stats"),
        ],
        [
            InlineKeyboardButton("📂 Archivos (/ls)", callback_data="home:ls"),
            InlineKeyboardButton("📡 Directos", callback_data="home:canales"),
        ],
        [
            InlineKeyboardButton("📤 Canal Salida", callback_data="home:outchan"),
            InlineKeyboardButton("📖 Comandos", callback_data="home:help"),
        ],
    ]
    if is_owner:
        rows.append(
            [
                InlineKeyboardButton("📡 En Vivo", callback_data="home:live"),
                InlineKeyboardButton("🛡 Panel Admin", callback_data="home:admin"),
            ]
        )
    return InlineKeyboardMarkup(rows)


def build_back_home_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [[InlineKeyboardButton("⬅ Menú Principal", callback_data="home:main")]]
    )


# ── Textos y Teclados de Configuración de Video ──────────────────────────────

def _audio_mode_label(opts: CompressionOptions) -> str:
    if opts.audio_mode == "all":
        return "Todas las pistas"
    if opts.audio_mode == "none":
        return "Sin audio"
    if opts.audio_mode.startswith("track:"):
        idx = int(opts.audio_mode.split(":", 1)[1]) + 1
        return f"Pista #{idx}"
    return "Principal (#1)"


def _audio_codec_label(opts: CompressionOptions) -> str:
    if opts.audio_mode == "none":
        return "—"
    if opts.audio_codec == "copy":
        return "Copiar"
    if opts.audio_codec == "libopus":
        return f"Opus {opts.audio_bitrate_k}k"
    return f"AAC {opts.audio_bitrate_k}k"


def _sub_mode_label(opts: CompressionOptions) -> str:
    if opts.subtitle_mode == "none":
        return "Sin subtítulos"
    kind = "Softsub" if opts.subtitle_mode == "soft" else "Hardsub"
    if opts.external_sub_name:
        return f"{kind} · {opts.external_sub_name[:22]}"
    if opts.subtitle_track_idx is not None:
        return f"{kind} #{opts.subtitle_track_idx + 1}"
    return f"{kind} (auto)"


def _watermark_pos_label(pos: str) -> str:
    return {
        "tl": "↖ Arriba-Izq",
        "tr": "↗ Arriba-Der",
        "bl": "↙ Abajo-Izq",
        "br": "↘ Abajo-Der",
    }.get(pos, "↘ Abajo-Der")


def _format_url_weight(est_bytes: int | None, is_approx: bool = True) -> str:
    if not est_bytes or est_bytes <= 0:
        return "Peso auto"
    prefix = "~" if is_approx else ""
    return f"{prefix}{human_bytes(est_bytes)}"


def _resolve_selected_url_format(
    url_info: UrlProbeInfo | None,
    selected_dl_height: int | None,
) -> UrlFormatOption | None:
    if not url_info or not url_info.formats:
        return None
    if selected_dl_height is not None:
        for opt in url_info.formats:
            if opt.height == selected_dl_height:
                return opt
    return url_info.formats[0]


def _audio_lang_short_label(
    url_info: UrlProbeInfo | None,
    selected_audio_lang: str | None,
) -> str:
    if not url_info or not url_info.audio_languages:
        return "Auto"
    if not selected_audio_lang:
        orig = next((a for a in url_info.audio_languages if a.is_original), None)
        return orig.label if orig else "Auto"
    for opt in url_info.audio_languages:
        if opt.code.lower() == selected_audio_lang.lower():
            return opt.label
    return selected_audio_lang.upper()


def _over2gb_button(
    session_id: str,
    over_2gb_mode: str,
    can_split_over_2gb: bool,
) -> InlineKeyboardButton:
    if not can_split_over_2gb:
        return InlineKeyboardButton(
            "📦 >2 GB: 🔗 Enlace (disco justo)",
            callback_data=f"cfg:{session_id}:over2gb_info",
        )
    labels = {
        "auto": "📦 >2 GB: ❓ Preguntar",
        "split": "📦 >2 GB: 📱 Partes (<1.9 GB)",
        "link": "📦 >2 GB: 🔗 Enlace",
    }
    return InlineKeyboardButton(
        labels.get(over_2gb_mode, labels["auto"]),
        callback_data=f"cfg:{session_id}:cycle_over2gb",
    )


def format_draft_summary(
    filename: str,
    file_size: int | None,
    duration: float | None,
    width: int | None,
    height: int | None,
    opts: CompressionOptions,
    media: MediaInfo | None = None,
    source_is_url: bool = False,
    url_info: UrlProbeInfo | None = None,
    selected_dl_height: int | None = None,
    selected_audio_lang: str | None = None,
    embed_subs: bool = False,
    over_2gb_mode: str = "auto",
    show_over_2gb: bool = False,
    can_split_over_2gb: bool = True,
) -> str:
    codec_label = opts.codec_display_label()
    res_label = f"{opts.max_height}p" if opts.max_height else "Original"
    fps_label = f" · {opts.target_fps} fps" if opts.target_fps else ""
    if opts.target_mb:
        mode_val = f"2-Pass · {opts.target_mb:.0f} MB"
    elif opts.codec == "libsvtav1":
        mode_val = f"CRF {opts.crf} · Preset {opts.av1_preset}"
    else:
        mode_val = f"CRF {opts.crf} · {opts.speed}"

    chosen_fmt = _resolve_selected_url_format(url_info, selected_dl_height)
    if chosen_fmt is not None and chosen_fmt.est_bytes:
        size_str = _format_url_weight(chosen_fmt.est_bytes, chosen_fmt.is_approx)
    elif file_size:
        size_str = human_bytes(file_size)
    else:
        size_str = "Al descargar"

    dur_str = human_duration(duration) if duration else "Auto"
    if chosen_fmt is not None:
        dim_str = f"{chosen_fmt.width}×{chosen_fmt.height}" if chosen_fmt.width else chosen_fmt.label
    elif width and height:
        dim_str = f"{width}×{height}"
    else:
        dim_str = "Auto"
    src_tag = "Enlace (URL/yt-dlp)" if source_is_url else "Telegram"

    lines = [
        "🎬 **Configurar Compresión**",
        f"`{DIVIDER}`",
        f"📄 `{filename[:64]}`",
        f"├ **Origen:** `{src_tag}` · **Peso:** `{size_str}`",
        f"└ **Duración:** `{dur_str}` · **Resolución:** `{dim_str}`",
    ]
    if source_is_url and url_info:
        if url_info.formats:
            avail_parts = [
                f"{f.label} ({_format_url_weight(f.est_bytes, f.is_approx)})"
                for f in url_info.formats[:5]
            ]
            if chosen_fmt is not None:
                fps_note = f" · {chosen_fmt.fps}fps" if chosen_fmt.fps else ""
                lines.append(
                    f"📥 **Descarga elegida:** `{chosen_fmt.label}{fps_note}` (`{_format_url_weight(chosen_fmt.est_bytes, chosen_fmt.is_approx)}`)"
                )
            lines.append(f"📊 **Calidades URL:** `{' · '.join(avail_parts)}`")
        if len(url_info.audio_languages) >= 2:
            aud_lbl = _audio_lang_short_label(url_info, selected_audio_lang)
            lines.append(f"🔊 **Idioma Audio URL:** `{aud_lbl}` ({len(url_info.audio_languages)} disponibles)")
        if embed_subs and url_info.has_subtitles:
            lines.append("💬 **Subtítulos Leech:** `Incrustados (MKV · Reproductor MX)`")
    if show_over_2gb:
        mode_labels = {
            "auto": "Preguntar al terminar" if can_split_over_2gb else "Enlace directo (disco justo)",
            "split": "Partes Telegram (<1.9 GB)" if can_split_over_2gb else "Enlace directo (disco justo)",
            "link": "Enlace directo (>2 GB)",
        }
        lines.append(f"📦 **Entrega >2 GB:** `{mode_labels.get(over_2gb_mode, 'Enlace')}`")

    if opts.custom_output_name:
        lines.append(f"✏️ **Renombrado:** `{opts.custom_output_name[:56]}`")
    if media:
        hdr_tag = " · HDR" if media.is_hdr else ""
        lines.append(
            f"🔎 **Pistas:** `{len(media.audio_tracks)}` audio · `{len(media.subtitle_tracks)}` subs · `{media.video_codec.upper()}{hdr_tag}` (`{media.fps or '?'} fps`)"
        )

    lines.extend(
        [
            "",
            "⚙️ **Ajustes Activos**",
            f"├ **Video:** `{codec_label}` · `{res_label}{fps_label}`",
            f"├ **Modo:** `{mode_val}`",
            f"├ **Audio:** `{_audio_mode_label(opts)}` (`{_audio_codec_label(opts)}`)",
            f"├ **Subtítulos:** `{_sub_mode_label(opts)}`",
        ]
    )
    pro_tags: list[str] = []
    if opts.hdr_to_sdr != "auto":
        pro_tags.append(f"HDR→SDR: {opts.hdr_to_sdr.upper()}")
    elif media and media.is_hdr:
        pro_tags.append("HDR→SDR (Auto)")
    if opts.auto_crop:
        pro_tags.append("Auto-Crop")
    if opts.codec == "libsvtav1" and opts.av1_film_grain:
        pro_tags.append("Grano AV1")
    if opts.deband:
        pro_tags.append("Deband")
    if opts.deinterlace:
        pro_tags.append("Desentrelazar")
    if opts.loudnorm:
        pro_tags.append("Loudnorm")
    if pro_tags:
        lines.append(f"├ **Filtros Pro:** `{' · '.join(pro_tags)}`")

    if opts.trim_start is not None or opts.trim_end is not None:
        s = human_duration(opts.trim_start or 0.0)
        e = human_duration(opts.trim_end) if opts.trim_end else "fin"
        lines.append(f"├ **Recorte:** `{s} → {e}`")
    if opts.watermark_text.strip():
        lines.append(
            f"├ **Marca:** `{opts.watermark_text}` ({_watermark_pos_label(opts.watermark_pos)})"
        )
    if opts.strip_metadata or opts.meta_title or opts.meta_artist:
        meta_parts: list[str] = []
        if opts.strip_metadata:
            meta_parts.append("Limpiar")
        if opts.meta_title:
            meta_parts.append(f"Título: {opts.meta_title[:20]}")
        if opts.meta_artist:
            meta_parts.append(f"Autor: {opts.meta_artist[:18]}")
        lines.append(f"├ **Metadatos:** `{' · '.join(meta_parts)}`")
    lines.append(
        f"└ **Formato envío:** `{'Documento' if opts.send_as_document else 'Video reproducible'}`"
    )
    return "\n".join(lines)


def build_main_config_keyboard(
    session_id: str,
    opts: CompressionOptions,
    source_is_url: bool = False,
    url_info: UrlProbeInfo | None = None,
    selected_dl_height: int | None = None,
    selected_audio_lang: str | None = None,
    embed_subs: bool = False,
    over_2gb_mode: str = "auto",
    show_over_2gb: bool = False,
    can_split_over_2gb: bool = True,
    chapters_count: int = 0,
) -> InlineKeyboardMarkup:
    doc_label = "📄 Envío: Doc" if opts.send_as_document else "🎞 Envío: Video"
    rows: list[list[InlineKeyboardButton]] = []

    if source_is_url:
        chosen_fmt = _resolve_selected_url_format(url_info, selected_dl_height)
        if chosen_fmt is not None:
            w_str = _format_url_weight(chosen_fmt.est_bytes, chosen_fmt.is_approx)
            rows.append(
                [
                    InlineKeyboardButton(
                        f"📥 Calidad URL: {chosen_fmt.label} ({w_str})",
                        callback_data=f"cfg:{session_id}:dl_menu",
                    ),
                    InlineKeyboardButton(
                        "⬇️ Solo Descargar",
                        callback_data=f"cfg:{session_id}:download_only",
                    ),
                ]
            )
        else:
            dl_txt = (
                f"⬇️ Solo Descargar ({human_bytes(url_info.direct_bytes)})"
                if url_info and url_info.direct_bytes
                else "⬇️ Solo Descargar (Sin comprimir)"
            )
            rows.append(
                [InlineKeyboardButton(dl_txt, callback_data=f"cfg:{session_id}:download_only")]
            )

        url_extra_row: list[InlineKeyboardButton] = []
        if url_info and len(url_info.audio_languages) >= 2:
            aud_lbl = _audio_lang_short_label(url_info, selected_audio_lang)
            url_extra_row.append(
                InlineKeyboardButton(
                    f"🔊 Audio: {aud_lbl[:18]}",
                    callback_data=f"cfg:{session_id}:aud_menu",
                )
            )
        if url_info and url_info.has_subtitles:
            sub_lbl = "💬 Subs: ON (MKV)" if embed_subs else "💬 Subs: OFF"
            url_extra_row.append(
                InlineKeyboardButton(
                    sub_lbl,
                    callback_data=f"cfg:{session_id}:toggle_url_subs",
                )
            )
        if url_extra_row:
            rows.append(url_extra_row)

        if chapters_count > 1:
            rows.append(
                [
                    InlineKeyboardButton(
                        f"📚 Capítulos de la serie ({chapters_count})",
                        callback_data=f"cfg:{session_id}:chapters",
                    )
                ]
            )

    if show_over_2gb:
        rows.append([_over2gb_button(session_id, over_2gb_mode, can_split_over_2gb)])

    rows.extend(
        [
            [
                InlineKeyboardButton("⚡ Presets (AV1/H265)", callback_data=f"cfg:{session_id}:presets"),
                InlineKeyboardButton("🎯 Tamaño (MB)", callback_data=f"cfg:{session_id}:target"),
            ],
            [
                InlineKeyboardButton("🛠 Códec / FPS / 10b", callback_data=f"cfg:{session_id}:advanced"),
                InlineKeyboardButton("🎧 Audio / Subs", callback_data=f"cfg:{session_id}:tracks"),
            ],
            [
                InlineKeyboardButton("✂️ Trim / Marca / Meta", callback_data=f"cfg:{session_id}:extras"),
                InlineKeyboardButton("🧰 Herramientas", callback_data=f"cfg:{session_id}:tools"),
            ],
            [
                InlineKeyboardButton("✏️ Renombrar", callback_data=f"cfg:{session_id}:rename"),
                InlineKeyboardButton(doc_label, callback_data=f"cfg:{session_id}:toggle_doc"),
            ],
            [
                InlineKeyboardButton("🎞 Muestra 15s", callback_data=f"cfg:{session_id}:sample"),
                InlineKeyboardButton("💾 Guardar Auto", callback_data=f"cfg:{session_id}:save_auto"),
            ],
            [
                InlineKeyboardButton("🚀 Comprimir", callback_data=f"cfg:{session_id}:start"),
                InlineKeyboardButton("✖ Descartar", callback_data=f"cfg:{session_id}:discard"),
            ],
        ]
    )
    return InlineKeyboardMarkup(rows)


def build_url_quality_keyboard(
    session_id: str,
    url_info: UrlProbeInfo | None,
    selected_dl_height: int | None,
    selected_audio_lang: str | None = None,
    embed_subs: bool = False,
    over_2gb_mode: str = "auto",
    show_over_2gb: bool = False,
    can_split_over_2gb: bool = True,
    chapters_count: int = 0,
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    chosen = _resolve_selected_url_format(url_info, selected_dl_height)
    if url_info and url_info.formats:
        for opt in url_info.formats:
            is_sel = chosen is not None and opt.height == chosen.height
            mark = "✓ " if is_sel else ""
            fps_tag = f" · {opt.fps}fps" if opt.fps else ""
            w_tag = _format_url_weight(opt.est_bytes, opt.is_approx)
            rows.append(
                [
                    InlineKeyboardButton(
                        f"{mark}{opt.label} · {w_tag}{fps_tag}",
                        callback_data=f"cfg:{session_id}:set_dl_res:{opt.height}",
                    )
                ]
            )

    extra_row: list[InlineKeyboardButton] = []
    if url_info and len(url_info.audio_languages) >= 2:
        aud_lbl = _audio_lang_short_label(url_info, selected_audio_lang)
        extra_row.append(
            InlineKeyboardButton(
                f"🔊 Audio: {aud_lbl[:18]}",
                callback_data=f"cfg:{session_id}:aud_menu",
            )
        )
    if url_info and url_info.has_subtitles:
        sub_lbl = "💬 Subs: ON (MKV)" if embed_subs else "💬 Subs: OFF"
        extra_row.append(
            InlineKeyboardButton(sub_lbl, callback_data=f"cfg:{session_id}:toggle_url_subs")
        )
    if extra_row:
        rows.append(extra_row)

    rows.append(
        [
            InlineKeyboardButton("🎵 Solo Opus", callback_data=f"cfg:{session_id}:url_audio:opus"),
            InlineKeyboardButton("🎵 Solo MP3", callback_data=f"cfg:{session_id}:url_audio:mp3"),
        ]
    )
    if show_over_2gb:
        rows.append([_over2gb_button(session_id, over_2gb_mode, can_split_over_2gb)])

    if chapters_count > 1:
        rows.append(
            [
                InlineKeyboardButton(
                    f"📚 Capítulos de la serie ({chapters_count})",
                    callback_data=f"cfg:{session_id}:chapters",
                )
            ]
        )

    rows.append(
        [
            InlineKeyboardButton("⬇️ Solo Descargar", callback_data=f"cfg:{session_id}:download_only"),
            InlineKeyboardButton("🚀 Comprimir así", callback_data=f"cfg:{session_id}:start"),
        ]
    )
    rows.append([InlineKeyboardButton("⬅ Panel Encoder", callback_data=f"cfg:{session_id}:main")])
    return InlineKeyboardMarkup(rows)


def build_url_audio_lang_keyboard(
    session_id: str,
    url_info: UrlProbeInfo | None,
    selected_audio_lang: str | None,
    back_view: str = "dl_menu",
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton(
                f"{'✓ ' if not selected_audio_lang else ''}🔊 Auto / Original",
                callback_data=f"cfg:{session_id}:set_aud_lang:auto",
            )
        ]
    ]
    if url_info and url_info.audio_languages:
        langs = url_info.audio_languages
        for i in range(0, len(langs), 2):
            row: list[InlineKeyboardButton] = []
            for opt in langs[i : i + 2]:
                is_sel = bool(selected_audio_lang and opt.code.lower() == selected_audio_lang.lower())
                mark = "✓ " if is_sel else ""
                row.append(
                    InlineKeyboardButton(
                        f"{mark}{opt.label[:20]}",
                        callback_data=f"cfg:{session_id}:set_aud_lang:{opt.code}",
                    )
                )
            rows.append(row)
    rows.append([InlineKeyboardButton("⬅ Volver", callback_data=f"cfg:{session_id}:{back_view}")])
    return InlineKeyboardMarkup(rows)


def build_presets_keyboard(session_id: str, current_key: str) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for key, p in PRESETS.items():
        mark = "✓ " if key == current_key else ""
        rows.append(
            [InlineKeyboardButton(f"{mark}{p.title}", callback_data=f"cfg:{session_id}:set_preset:{key}")]
        )
    rows.append([InlineKeyboardButton("⬅ Volver", callback_data=f"cfg:{session_id}:main")])
    return InlineKeyboardMarkup(rows)


def build_advanced_keyboard(session_id: str, opts: CompressionOptions) -> InlineKeyboardMarkup:
    c265 = "✓ H.265" if opts.codec == "libx265" else "H.265"
    c264 = "✓ H.264" if opts.codec == "libx264" else "H.264"
    cav1 = "✓ AV1" if opts.codec == "libsvtav1" else "AV1"

    if opts.codec == "libx264":
        bit_label = "🎨 8-bit (H.264)"
    else:
        bit_label = "🎨 10-bit Activado" if opts.bit_depth == 10 else "🎨 8-bit Estándar"

    def _res_btn(label: str, val: int | None) -> InlineKeyboardButton:
        mark = "✓ " if opts.max_height == val else ""
        code = "orig" if val is None else str(val)
        return InlineKeyboardButton(f"{mark}{label}", callback_data=f"cfg:{session_id}:res:{code}")

    def _fps_btn(label: str, val: int | None) -> InlineKeyboardButton:
        mark = "✓ " if opts.target_fps == val else ""
        code = "orig" if val is None else str(val)
        return InlineKeyboardButton(f"{mark}{label}", callback_data=f"cfg:{session_id}:fps:{code}")

    if opts.codec == "libsvtav1":
        speed_row = [
            InlineKeyboardButton(
                f"{'✓ ' if opts.av1_preset == p else ''}P{p}",
                callback_data=f"cfg:{session_id}:av1p:{p}",
            )
            for p in (10, 8, 6, 4)
        ]
    else:
        speed_row = [
            InlineKeyboardButton(
                f"{'✓ ' if opts.speed == val else ''}{val}",
                callback_data=f"cfg:{session_id}:speed:{val}",
            )
            for val in ("ultrafast", "veryfast", "fast", "medium")
        ]

    bit_row = [InlineKeyboardButton(bit_label, callback_data=f"cfg:{session_id}:toggle_10bit")]
    if opts.codec == "libsvtav1":
        grain_lbl = "🎞 Grano AV1: ON" if opts.av1_film_grain else "🎞 Grano AV1: OFF"
        bit_row.append(InlineKeyboardButton(grain_lbl, callback_data=f"cfg:{session_id}:toggle_grain"))

    crop_lbl = "✂️ Auto-Crop: ON" if opts.auto_crop else "✂️ Auto-Crop: OFF"
    hdr_lbl = {
        "auto": "🌈 HDR→SDR: Auto",
        "on": "🌈 HDR→SDR: ON",
        "off": "🌈 HDR→SDR: OFF",
    }.get(opts.hdr_to_sdr, "🌈 HDR→SDR: Auto")

    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(c265, callback_data=f"cfg:{session_id}:codec:libx265"),
                InlineKeyboardButton(c264, callback_data=f"cfg:{session_id}:codec:libx264"),
                InlineKeyboardButton(cav1, callback_data=f"cfg:{session_id}:codec:libsvtav1"),
            ],
            bit_row,
            [
                _res_btn("Orig", None),
                _res_btn("1080p", 1080),
                _res_btn("720p", 720),
                _res_btn("480p", 480),
                _res_btn("360p", 360),
            ],
            speed_row,
            [
                _fps_btn("FPS Orig", None),
                _fps_btn("24 fps", 24),
                _fps_btn("30 fps", 30),
                _fps_btn("60 fps", 60),
            ],
            [
                InlineKeyboardButton(crop_lbl, callback_data=f"cfg:{session_id}:toggle_crop"),
                InlineKeyboardButton(hdr_lbl, callback_data=f"cfg:{session_id}:cycle_hdr"),
            ],
            [
                InlineKeyboardButton("➖ CRF -2", callback_data=f"cfg:{session_id}:crf:-2"),
                InlineKeyboardButton(f"CRF {opts.crf}", callback_data=f"cfg:{session_id}:noop"),
                InlineKeyboardButton("➕ CRF +2", callback_data=f"cfg:{session_id}:crf:+2"),
            ],
            [InlineKeyboardButton("⬅ Volver", callback_data=f"cfg:{session_id}:main")],
        ]
    )


def build_target_size_keyboard(session_id: str, opts: CompressionOptions) -> InlineKeyboardMarkup:
    sizes = [10, 25, 50, 100, 250, 500, 1000, 1900]
    row1 = [
        InlineKeyboardButton(
            f"{'✓ ' if opts.target_mb == s else ''}{s} MB",
            callback_data=f"cfg:{session_id}:set_mb:{s}",
        )
        for s in sizes[:4]
    ]
    row2 = [
        InlineKeyboardButton(
            f"{'✓ ' if opts.target_mb == s else ''}{'1.9 GB' if s == 1900 else f'{s} MB'}",
            callback_data=f"cfg:{session_id}:set_mb:{s}",
        )
        for s in sizes[4:]
    ]
    return InlineKeyboardMarkup(
        [
            row1,
            row2,
            [
                InlineKeyboardButton("✍️ Escribir MB", callback_data=f"cfg:{session_id}:custom_mb"),
                InlineKeyboardButton("♻ Modo CRF", callback_data=f"cfg:{session_id}:clear_mb"),
            ],
            [InlineKeyboardButton("⬅ Volver", callback_data=f"cfg:{session_id}:main")],
        ]
    )


def build_tracks_keyboard(
    session_id: str,
    opts: CompressionOptions,
    media: MediaInfo | None = None,
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton(
                f"{'✓ ' if opts.audio_mode == 'first' else ''}Audio #1",
                callback_data=f"cfg:{session_id}:audio:first",
            ),
            InlineKeyboardButton(
                f"{'✓ ' if opts.audio_mode == 'all' else ''}Todos",
                callback_data=f"cfg:{session_id}:audio:all",
            ),
            InlineKeyboardButton(
                f"{'✓ ' if opts.audio_mode == 'none' else ''}Sin audio",
                callback_data=f"cfg:{session_id}:audio:none",
            ),
        ],
        [
            InlineKeyboardButton(
                f"{'✓ ' if opts.audio_codec == 'aac' else ''}AAC",
                callback_data=f"cfg:{session_id}:acodec:aac",
            ),
            InlineKeyboardButton(
                f"{'✓ ' if opts.audio_codec == 'libopus' else ''}Opus",
                callback_data=f"cfg:{session_id}:acodec:libopus",
            ),
            InlineKeyboardButton(
                f"{'✓ ' if opts.audio_codec == 'copy' else ''}Copiar",
                callback_data=f"cfg:{session_id}:acodec:copy",
            ),
        ],
    ]

    if media and len(media.audio_tracks) > 1:
        for track in media.audio_tracks[:6]:
            key = f"track:{track.rel_index}"
            mark = "✓ " if opts.audio_mode == key else ""
            rows.append(
                [
                    InlineKeyboardButton(
                        f"{mark}🔊 {track.label}",
                        callback_data=f"cfg:{session_id}:audio:{key}",
                    )
                ]
            )

    rows.append(
        [
            InlineKeyboardButton(
                f"{'✓ ' if opts.subtitle_mode == 'none' else ''}Sin subs",
                callback_data=f"cfg:{session_id}:sub:none",
            ),
            InlineKeyboardButton(
                f"{'✓ ' if opts.subtitle_mode == 'soft' else ''}Softsub",
                callback_data=f"cfg:{session_id}:sub:soft",
            ),
            InlineKeyboardButton(
                f"{'✓ ' if opts.subtitle_mode == 'hard' else ''}Hardsub",
                callback_data=f"cfg:{session_id}:sub:hard",
            ),
        ]
    )

    ext_row = [
        InlineKeyboardButton(
            "📎 Adjuntar .srt / .ass" if not opts.external_sub_name else f"📎 {opts.external_sub_name[:16]}",
            callback_data=f"cfg:{session_id}:attach_sub",
        )
    ]
    if opts.external_sub_name:
        ext_row.append(
            InlineKeyboardButton("🗑 Quitar", callback_data=f"cfg:{session_id}:clear_ext_sub")
        )
    rows.append(ext_row)

    if media and media.subtitle_tracks:
        for sub in media.subtitle_tracks[:6]:
            mark = "✓ " if opts.subtitle_track_idx == sub.rel_index else ""
            rows.append(
                [
                    InlineKeyboardButton(
                        f"{mark}💬 {sub.label}",
                        callback_data=f"cfg:{session_id}:subtrack:{sub.rel_index}",
                    )
                ]
            )

    rows.append(
        [
            InlineKeyboardButton(
                f"{'✓ ' if opts.audio_bitrate_k == br else ''}{br}k",
                callback_data=f"cfg:{session_id}:abr:{br}",
            )
            for br in (48, 64, 96, 128, 192)
        ]
    )
    rows.append([InlineKeyboardButton("⬅ Volver", callback_data=f"cfg:{session_id}:main")])
    return InlineKeyboardMarkup(rows)


def build_extras_keyboard(session_id: str, opts: CompressionOptions) -> InlineKeyboardMarkup:
    def _pos_btn(pos: str, label: str) -> InlineKeyboardButton:
        mark = "✓ " if opts.watermark_pos == pos else ""
        return InlineKeyboardButton(f"{mark}{label}", callback_data=f"cfg:{session_id}:wmpos:{pos}")

    strip_lbl = "🧼 Limpiar Meta: ON" if opts.strip_metadata else "🧼 Limpiar Meta: OFF"
    deband_lbl = "🎨 Deband: ON" if opts.deband else "🎨 Deband: OFF"
    deint_lbl = "📺 Desentrelazar: ON" if opts.deinterlace else "📺 Desentrelazar: OFF"
    loud_lbl = "🔊 Nivelar Audio: ON" if opts.loudnorm else "🔊 Nivelar Audio: OFF"

    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("✂️ Fijar Recorte", callback_data=f"cfg:{session_id}:set_trim"),
                InlineKeyboardButton("♻ Quitar Recorte", callback_data=f"cfg:{session_id}:clear_trim"),
            ],
            [
                InlineKeyboardButton("🏷 Texto Marca", callback_data=f"cfg:{session_id}:set_wm"),
                InlineKeyboardButton("🗑 Quitar Marca", callback_data=f"cfg:{session_id}:clear_wm"),
            ],
            [
                _pos_btn("tl", "↖ Arr-Izq"),
                _pos_btn("tr", "↗ Arr-Der"),
                _pos_btn("bl", "↙ Abj-Izq"),
                _pos_btn("br", "↘ Abj-Der"),
            ],
            [
                InlineKeyboardButton(deband_lbl, callback_data=f"cfg:{session_id}:toggle_deband"),
                InlineKeyboardButton(deint_lbl, callback_data=f"cfg:{session_id}:toggle_deint"),
            ],
            [
                InlineKeyboardButton(loud_lbl, callback_data=f"cfg:{session_id}:toggle_loudnorm"),
                InlineKeyboardButton(strip_lbl, callback_data=f"cfg:{session_id}:toggle_strip_meta"),
            ],
            [
                InlineKeyboardButton("📝 Título Meta", callback_data=f"cfg:{session_id}:set_meta_title"),
                InlineKeyboardButton("👤 Autor Meta", callback_data=f"cfg:{session_id}:set_meta_artist"),
            ],
            [InlineKeyboardButton("⬅ Volver", callback_data=f"cfg:{session_id}:main")],
        ]
    )


def build_tools_keyboard(session_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("🔎 MediaInfo Técnico", callback_data=f"cfg:{session_id}:tool:mediainfo"),
                InlineKeyboardButton("✂️ Dividir (<1.9 GB)", callback_data=f"cfg:{session_id}:tool:split_parts"),
            ],
            [
                InlineKeyboardButton("🖼 Cuadrícula 3×3", callback_data=f"cfg:{session_id}:tool:screenshots_grid"),
                InlineKeyboardButton("📸 4 Capturas HD", callback_data=f"cfg:{session_id}:tool:screenshots_hd"),
            ],
            [
                InlineKeyboardButton("🔄 Remux a MP4", callback_data=f"cfg:{session_id}:tool:remux_mp4"),
                InlineKeyboardButton("🔄 Remux a MKV", callback_data=f"cfg:{session_id}:tool:remux_mkv"),
            ],
            [
                InlineKeyboardButton("🎵 Extraer Opus", callback_data=f"cfg:{session_id}:tool:extract_opus"),
                InlineKeyboardButton("🎵 Extraer MP3", callback_data=f"cfg:{session_id}:tool:extract_mp3"),
            ],
            [InlineKeyboardButton("⬅ Volver", callback_data=f"cfg:{session_id}:main")],
        ]
    )


def build_job_cancel_keyboard(job_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [[InlineKeyboardButton("✖ Cancelar trabajo", callback_data=f"job:cancel:{job_id}")]]
    )


def build_large_file_link_keyboard(
    download_url: str,
    recompress_token: str | None = None,
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = [
        [InlineKeyboardButton("⬇ Descargar Video (>2 GB)", url=download_url)]
    ]
    if recompress_token:
        rows.append(
            [
                InlineKeyboardButton(
                    "📉 Re-comprimir a 1.90 GB (Telegram)",
                    callback_data=f"recomp:{recompress_token}",
                )
            ]
        )
    return InlineKeyboardMarkup(rows)


def build_over2gb_choice_keyboard(token: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    "📱 Enviar en Partes (<1.9 GB)",
                    callback_data=f"over2gb:split:{token}",
                ),
            ],
            [
                InlineKeyboardButton(
                    "🔗 Subir por Enlace (>2 GB)",
                    callback_data=f"over2gb:link:{token}",
                ),
            ],
            [
                InlineKeyboardButton(
                    "✖ Cancelar y liberar disco",
                    callback_data=f"over2gb:cancel:{token}",
                ),
            ],
        ]
    )


def build_admin_keyboard(
    access_mode: str,
    concurrent_jobs: int,
    uploader: str,
    error_alerts: bool = True,
    threads_per_job: int | None = None,
) -> InlineKeyboardMarkup:
    mode_btn = "🔒 Lista Blanca" if access_mode == "private" else "🌍 Público"
    if threads_per_job is not None:
        conc_btn = f"⚙️ {concurrent_jobs} × {threads_per_job} hilos"
    else:
        conc_btn = "⚙️ 1 trabajo" if concurrent_jobs == 1 else "⚙️ 2 en paralelo"
    up_names = {
        "gofile": "GoFile",
        "buzzheavier": "Buzzheavier",
        "direct_http": "Directo",
    }
    alert_btn = "🔔 Auto-Log: ON" if error_alerts else "🔕 Auto-Log: OFF"
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("📡 En Vivo (/live)", callback_data="adm:live"),
                InlineKeyboardButton("📈 Consumo (/usage)", callback_data="adm:usage"),
            ],
            [
                InlineKeyboardButton(mode_btn, callback_data="adm:toggle_access"),
                InlineKeyboardButton(conc_btn, callback_data="adm:toggle_conc"),
            ],
            [
                InlineKeyboardButton(
                    f"🔗 Host: {up_names.get(uploader, uploader)}",
                    callback_data="adm:cycle_uploader",
                ),
                InlineKeyboardButton(alert_btn, callback_data="adm:toggle_alerts"),
            ],
            [
                InlineKeyboardButton("📄 Ver Logs", callback_data="adm:logs"),
                InlineKeyboardButton("⬇ Bajar bot.log", callback_data="adm:logfile"),
            ],
            [
                InlineKeyboardButton("👥 Usuarios", callback_data="adm:users"),
                InlineKeyboardButton("🧹 Purgar Temp", callback_data="adm:purge"),
            ],
            [
                InlineKeyboardButton("🛑 Cancelar Cola", callback_data="adm:cancelall"),
                InlineKeyboardButton("⬆️ Actualizar Bot", callback_data="adm:update"),
            ],
            [
                InlineKeyboardButton("🧪 Auditar Módulos", callback_data="adm:audit"),
                InlineKeyboardButton("🔄 Refrescar Panel", callback_data="adm:refresh"),
            ],
        ]
    )


def build_audit_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("🔄 Re-auditar Ahora", callback_data="audit:refresh"),
                InlineKeyboardButton("🛡 Panel Admin", callback_data="home:admin"),
            ]
        ]
    )


def build_live_keyboard(has_active_jobs: bool) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton("🔄 Actualizar", callback_data="live:refresh"),
            InlineKeyboardButton("📈 Historial /usage", callback_data="adm:usage"),
        ]
    ]
    if has_active_jobs:
        rows.append([InlineKeyboardButton("🛑 Cancelar Cola", callback_data="live:cancelall")])
    rows.append([InlineKeyboardButton("🛡 Panel Admin", callback_data="home:admin")])
    return InlineKeyboardMarkup(rows)


def build_ls_keyboard(
    tok: str,
    entries: list[WorkspaceEntry],
    page: int,
    total_pages: int,
    has_parent: bool,
    video_count: int = 0,
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    icon_map = {
        "dir": "📁",
        "archive": "📦",
        "video": "🎬",
        "audio": "🎵",
        "other": "📄",
    }
    page_size = 8
    start = page * page_size
    slice_items = entries[start : start + page_size]
    for offset, entry in enumerate(slice_items):
        idx = start + offset
        icon = icon_map.get(entry.kind, "📄")
        label_name = entry.name[:26] + ("…" if len(entry.name) > 26 else "")
        rows.append(
            [
                InlineKeyboardButton(
                    f"{icon} {label_name} · {human_bytes(entry.size_bytes)}",
                    callback_data=f"ls:open:{tok}:{idx}",
                )
            ]
        )

    if total_pages > 1:
        nav_row: list[InlineKeyboardButton] = []
        if page > 0:
            nav_row.append(InlineKeyboardButton("◀ Ant", callback_data=f"ls:page:{tok}:{page - 1}"))
        nav_row.append(InlineKeyboardButton(f"{page + 1}/{total_pages}", callback_data=f"ls:noop:{tok}"))
        if page + 1 < total_pages:
            nav_row.append(InlineKeyboardButton("Sig ▶", callback_data=f"ls:page:{tok}:{page + 1}"))
        rows.append(nav_row)

    if video_count > 0:
        rows.append(
            [
                InlineKeyboardButton(
                    f"🎬 Comprimir todos ({video_count})",
                    callback_data=f"ls:batch:{tok}",
                )
            ]
        )

    ctrl_row: list[InlineKeyboardButton] = []
    if has_parent:
        ctrl_row.append(InlineKeyboardButton("⬅ Subir", callback_data=f"ls:up:{tok}"))
    ctrl_row.append(InlineKeyboardButton("🔄 Actualizar", callback_data=f"ls:refresh:{tok}"))
    if entries:
        ctrl_row.append(InlineKeyboardButton("🧹 Vaciar", callback_data=f"ls:clearask:{tok}"))
    rows.append(ctrl_row)
    return InlineKeyboardMarkup(rows)


def build_ls_item_keyboard(
    tok: str,
    idx: int,
    entry: WorkspaceEntry,
    is_over_2gb: bool = False,
    can_split: bool = False,
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    if entry.kind == "archive":
        rows.append(
            [
                InlineKeyboardButton("📦 Descomprimir aquí", callback_data=f"ls:extract:{tok}:{idx}"),
                InlineKeyboardButton("🔑 Con contraseña", callback_data=f"ls:extractpw:{tok}:{idx}"),
            ]
        )
        if is_over_2gb:
            rows.append(
                [
                    InlineKeyboardButton("🧩 Partes Telegram", callback_data=f"ls:rawsplitask:{tok}:{idx}:tg"),
                    InlineKeyboardButton("☁️ Partes GoFile", callback_data=f"ls:rawsplitask:{tok}:{idx}:gf"),
                ]
            )
            rows.append(
                [
                    InlineKeyboardButton("🔗 Subir Enlace Entero", callback_data=f"ls:send:{tok}:{idx}"),
                ]
            )
    elif entry.kind == "video":
        rows.append(
            [
                InlineKeyboardButton("🎬 Comprimir", callback_data=f"ls:compress:{tok}:{idx}"),
                InlineKeyboardButton("ℹ️ MediaInfo", callback_data=f"ls:mediainfo:{tok}:{idx}"),
            ]
        )
        if is_over_2gb and can_split:
            rows.append(
                [
                    InlineKeyboardButton("✂️ Partes Video (<1.9 GB)", callback_data=f"ls:split:{tok}:{idx}"),
                    InlineKeyboardButton("🔗 Subir Enlace Entero", callback_data=f"ls:send:{tok}:{idx}"),
                ]
            )
            rows.append(
                [
                    InlineKeyboardButton("🧩 Partes Telegram", callback_data=f"ls:rawsplitask:{tok}:{idx}:tg"),
                    InlineKeyboardButton("☁️ Partes GoFile", callback_data=f"ls:rawsplitask:{tok}:{idx}:gf"),
                ]
            )
        elif is_over_2gb:
            rows.append(
                [
                    InlineKeyboardButton("🧩 Partes Telegram", callback_data=f"ls:rawsplitask:{tok}:{idx}:tg"),
                    InlineKeyboardButton("☁️ Partes GoFile", callback_data=f"ls:rawsplitask:{tok}:{idx}:gf"),
                ]
            )
            rows.append(
                [
                    InlineKeyboardButton("🔗 Subir Enlace Entero", callback_data=f"ls:send:{tok}:{idx}"),
                ]
            )
        else:
            rows.append(
                [
                    InlineKeyboardButton(
                        "📤 Enviar a Telegram",
                        callback_data=f"ls:send:{tok}:{idx}",
                    )
                ]
            )
    else:
        if is_over_2gb:
            rows.append(
                [
                    InlineKeyboardButton("🧩 Partes Telegram", callback_data=f"ls:rawsplitask:{tok}:{idx}:tg"),
                    InlineKeyboardButton("☁️ Partes GoFile", callback_data=f"ls:rawsplitask:{tok}:{idx}:gf"),
                ]
            )
            rows.append(
                [
                    InlineKeyboardButton("🔗 Subir Enlace Entero", callback_data=f"ls:send:{tok}:{idx}"),
                ]
            )
        else:
            rows.append(
                [
                    InlineKeyboardButton(
                        "📤 Enviar a Telegram",
                        callback_data=f"ls:send:{tok}:{idx}",
                    )
                ]
            )

    rows.append(
        [
            InlineKeyboardButton("🗑 Borrar", callback_data=f"ls:del:{tok}:{idx}"),
            InlineKeyboardButton("⬅ Volver a /ls", callback_data=f"ls:refresh:{tok}"),
        ]
    )
    return InlineKeyboardMarkup(rows)


def build_over2gb_url_choice_keyboard(tok: str, is_archive: bool = False) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton("🧩 Partes Telegram (.001)", callback_data=f"ovurl:tg:{tok}"),
            InlineKeyboardButton("☁️ Partes GoFile (.001)", callback_data=f"ovurl:gf:{tok}"),
        ],
        [
            InlineKeyboardButton("🔗 GoFile Entero (>2 GB)", callback_data=f"ovurl:link:{tok}"),
            InlineKeyboardButton("📁 Guardar en /ls", callback_data=f"ovurl:save:{tok}"),
        ],
    ]
    if is_archive:
        rows.append(
            [
                InlineKeyboardButton("📦 Descomprimir en /ls", callback_data=f"ovurl:extract:{tok}"),
            ]
        )
    rows.append([InlineKeyboardButton("✖ Cancelar", callback_data=f"ovurl:discard:{tok}")])
    return InlineKeyboardMarkup(rows)


def build_archive_action_keyboard(tok: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("📦 Guardar y Descomprimir en /ls", callback_data=f"arc:extract:{tok}"),
            ],
            [
                InlineKeyboardButton("🔑 Descomprimir con Contraseña", callback_data=f"arc:extractpw:{tok}"),
            ],
            [
                InlineKeyboardButton("📁 Solo Guardar en /ls", callback_data=f"arc:save:{tok}"),
                InlineKeyboardButton("✖ Descartar", callback_data=f"arc:discard:{tok}"),
            ],
        ]
    )


def build_live_recording_keyboard(job_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("⏹ Detener y Finalizar", callback_data=f"job:stop:{job_id}"),
                InlineKeyboardButton("🛑 Cancelar", callback_data=f"job:cancel:{job_id}"),
            ]
        ]
    )


def build_live_url_keyboard(
    tok: str,
    formats: list[UrlFormatOption],
    selected_height: int | None,
    post_action: Literal["raw", "compress"],
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    q_btns: list[InlineKeyboardButton] = [
        InlineKeyboardButton(
            f"{'✓ ' if selected_height is None else ''}✨ Mejor",
            callback_data=f"liveurl:{tok}:res:auto",
        )
    ]
    for opt in formats[:5]:
        mark = "✓ " if selected_height == opt.height else ""
        q_btns.append(
            InlineKeyboardButton(
                f"{mark}{opt.label}",
                callback_data=f"liveurl:{tok}:res:{opt.height}",
            )
        )
    for i in range(0, len(q_btns), 3):
        rows.append(q_btns[i : i + 3])

    rows.append(
        [
            InlineKeyboardButton(
                f"{'✓ ' if post_action == 'raw' else ''}📤 Subir Tal Cual",
                callback_data=f"liveurl:{tok}:act:raw",
            ),
            InlineKeyboardButton(
                f"{'✓ ' if post_action == 'compress' else ''}🎬 Comprimir al Acabar",
                callback_data=f"liveurl:{tok}:act:compress",
            ),
        ]
    )
    rows.append(
        [
            InlineKeyboardButton("🔴 Iniciar Grabación DVR", callback_data=f"liveurl:{tok}:start"),
        ]
    )
    rows.append(
        [
            InlineKeyboardButton("📡 Seguir este Canal", callback_data=f"liveurl:{tok}:follow"),
            InlineKeyboardButton("✖ Cancelar", callback_data=f"liveurl:{tok}:cancel"),
        ]
    )
    return InlineKeyboardMarkup(rows)


def build_web_capture_keyboard(
    tok: str,
    url_info: UrlProbeInfo | None,
    selected_height: int | None,
    mode_compress: bool,
    chapters_count: int,
    has_current_video: bool = True,
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    q_btns: list[InlineKeyboardButton] = [
        InlineKeyboardButton(
            f"{'✓ ' if selected_height is None else ''}✨ Mejor auto",
            callback_data=f"webcap:{tok}:res:auto",
        )
    ]
    if url_info and url_info.formats:
        for opt in url_info.formats[:5]:
            mark = "✓ " if selected_height == opt.height else ""
            q_btns.append(
                InlineKeyboardButton(
                    f"{mark}{opt.label}",
                    callback_data=f"webcap:{tok}:res:{opt.height}",
                )
            )
    elif not has_current_video:
        for h_val in (1080, 720, 480):
            mark = "✓ " if selected_height == h_val else ""
            q_btns.append(
                InlineKeyboardButton(
                    f"{mark}{h_val}p",
                    callback_data=f"webcap:{tok}:res:{h_val}",
                )
            )
    for i in range(0, len(q_btns), 3):
        rows.append(q_btns[i : i + 3])

    rows.append(
        [
            InlineKeyboardButton(
                f"{'✓ ' if not mode_compress else ''}⬇️ Solo Descargar",
                callback_data=f"webcap:{tok}:mode:leech",
            ),
            InlineKeyboardButton(
                f"{'✓ ' if mode_compress else ''}🎬 Comprimir",
                callback_data=f"webcap:{tok}:mode:compress",
            ),
        ]
    )

    if chapters_count > 1:
        action_row: list[InlineKeyboardButton] = []
        if has_current_video:
            action_row.append(
                InlineKeyboardButton("🎬 Solo este capítulo", callback_data=f"webcap:{tok}:one")
            )
        action_row.append(
            InlineKeyboardButton("🔢 Elegir capítulos (ej. 1,5,26)", callback_data=f"webcap:{tok}:range")
        )
        rows.append(action_row)
        rows.append(
            [
                InlineKeyboardButton(
                    f"📚 Descargar todos ({chapters_count} caps)",
                    callback_data=f"webcap:{tok}:all",
                )
            ]
        )
    elif has_current_video:
        rows.append(
            [
                InlineKeyboardButton("🚀 Iniciar Captura", callback_data=f"webcap:{tok}:one"),
            ]
        )

    rows.append([InlineKeyboardButton("✖ Cancelar", callback_data=f"webcap:{tok}:cancel")])
    return InlineKeyboardMarkup(rows)


def build_series_seasons_keyboard(
    tok: str,
    seasons: list[tuple[int, str]],
    selected_height: int | None,
    mode_compress: bool,
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    q_btns: list[InlineKeyboardButton] = [
        InlineKeyboardButton(
            f"{'✓ ' if selected_height is None else ''}✨ Mejor auto",
            callback_data=f"serpick:{tok}:res:auto",
        )
    ]
    for h_val in (1080, 720, 480):
        mark = "✓ " if selected_height == h_val else ""
        q_btns.append(
            InlineKeyboardButton(
                f"{mark}{h_val}p",
                callback_data=f"serpick:{tok}:res:{h_val}",
            )
        )
    rows.append(q_btns[:2])
    rows.append(q_btns[2:])

    rows.append(
        [
            InlineKeyboardButton(
                f"{'✓ ' if not mode_compress else ''}⬇️ Solo Descargar",
                callback_data=f"serpick:{tok}:mode:leech",
            ),
            InlineKeyboardButton(
                f"{'✓ ' if mode_compress else ''}🎬 Comprimir",
                callback_data=f"serpick:{tok}:mode:compress",
            ),
        ]
    )

    s_btns: list[InlineKeyboardButton] = []
    for idx, (s_num, s_label) in enumerate(seasons[:20]):
        short = s_label if len(s_label) <= 22 else f"Temporada {s_num}"
        s_btns.append(
            InlineKeyboardButton(
                f"📂 {short}",
                callback_data=f"serpick:{tok}:season:{idx}",
            )
        )
    for i in range(0, len(s_btns), 2):
        rows.append(s_btns[i : i + 2])

    rows.append(
        [
            InlineKeyboardButton(
                f"📚 Descargar todas las temporadas ({len(seasons)})",
                callback_data=f"serpick:{tok}:all",
            )
        ]
    )
    rows.append([InlineKeyboardButton("✖ Cancelar", callback_data=f"serpick:{tok}:cancel")])
    return InlineKeyboardMarkup(rows)


def build_output_channel_keyboard(has_channel: bool) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = [
        [InlineKeyboardButton("⚙️ Configurar / Cambiar Canal", callback_data="outchan:set")]
    ]
    if has_channel:
        rows.append(
            [InlineKeyboardButton("🏠 Volver al Chat del Bot (Desactivar)", callback_data="outchan:clear")]
        )
    rows.append([InlineKeyboardButton("⬅ Menú Principal", callback_data="home:main")])
    return InlineKeyboardMarkup(rows)


def build_dedup_prompt_keyboard(tok: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("🔁 Repetir igual", callback_data=f"dedup:go:{tok}"),
                InlineKeyboardButton("✖ Cancelar", callback_data=f"dedup:cancel:{tok}"),
            ]
        ]
    )


def build_channels_list_keyboard(channels: list[WatchedChannelRecord]) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for ch in channels[:12]:
        icon = "🟢" if ch.enabled else "⏸"
        mode_tag = "Comprimir" if ch.post_action == "compress" else "Tal cual"
        label = (ch.channel_name or ch.channel_url)[:26]
        rows.append(
            [
                InlineKeyboardButton(
                    f"{icon} {label} · {mode_tag}",
                    callback_data=f"ch:open:{ch.id}",
                )
            ]
        )
    rows.append(
        [
            InlineKeyboardButton("➕ Añadir Canal", callback_data="ch:add"),
            InlineKeyboardButton("🔄 Comprobar Ahora", callback_data="ch:checkall"),
        ]
    )
    rows.append(
        [
            InlineKeyboardButton("🧹 Limpiar Anti-Duplicados", callback_data="ch:clearhist"),
            InlineKeyboardButton("⬅ Menú", callback_data="home:main"),
        ]
    )
    return InlineKeyboardMarkup(rows)


def build_channel_detail_keyboard(ch: WatchedChannelRecord) -> InlineKeyboardMarkup:
    mode_lbl = "🎬 Al acabar: Comprimir" if ch.post_action == "compress" else "📤 Al acabar: Tal cual"
    res_lbl = f"📐 Calidad: {ch.max_height}p" if ch.max_height else "📐 Calidad: Máxima"
    toggle_lbl = "⏸ Pausar seguimiento" if ch.enabled else "▶️ Reanudar seguimiento"
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(mode_lbl, callback_data=f"ch:mode:{ch.id}"),
                InlineKeyboardButton(res_lbl, callback_data=f"ch:res:{ch.id}"),
            ],
            [
                InlineKeyboardButton(toggle_lbl, callback_data=f"ch:toggle:{ch.id}"),
                InlineKeyboardButton("🔍 Comprobar Ahora", callback_data=f"ch:check:{ch.id}"),
            ],
            [
                InlineKeyboardButton("🗑 Dejar de Seguir", callback_data=f"ch:del:{ch.id}"),
                InlineKeyboardButton("⬅ Volver a Canales", callback_data="ch:back"),
            ],
        ]
    )


def safe_caption(text: str, limit: int = 1020) -> str:
    return text if len(text) <= limit else text[: limit - 3] + "..."
