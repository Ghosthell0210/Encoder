"""Motor headless Chromium (Playwright) para capturar streams y capítulos web.

Intercepta tráfico de red (`.m3u8`, `.mpd`, `.mp4`, `.webm`), `iframes`, etiquetas
`<video>` y enlaces de capítulos hermanos (`Cap 1, 2, 3...`), preservando `Referer`,
`Origin`, `User-Agent` y `Cookies` reales para que `yt-dlp` / `ffmpeg` descarguen sin 403.

Diseñado para contenedores con RAM limitada (~4 GiB):
  - Semáforo estricto de 1 navegador simultáneo.
  - Timeout acotado y cierre garantizado en `finally` antes de ejecutar FFmpeg.
"""

from __future__ import annotations

import asyncio
import contextlib
from html import unescape
from html.parser import HTMLParser
import importlib.util
import logging
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Literal
from urllib.parse import parse_qsl, unquote, urlencode, urlparse, urljoin, urlunparse

import aiohttp

from core.host_extractors import CHROME_UA

logger = logging.getLogger(__name__)

_BROWSER_SEMAPHORE = asyncio.Semaphore(1)

UrlValidator = Callable[[str], Awaitable[str]]

_AD_HOST_FRAGMENTS = (
    "doubleclick.net",
    "googlesyndication.com",
    "googletagmanager.com",
    "google-analytics.com",
    "facebook.net",
    "adservice.",
    "popads.",
    "exoclick.",
    "juicyads.",
    "trafficjunky.",
    "vast",
    "prebid",
    "analytics",
)

_MEDIA_URL_RE = re.compile(
    r"(?:^|[/?=&.])(?:playlist|master|index|manifest|chunklist|video|stream|media)?[^?\s]*\.(?:m3u8|mpd|mp4|m4v|webm)(?:$|[?#&])",
    re.IGNORECASE,
)
_SEGMENT_ONLY_RE = re.compile(r"\.(?:ts|m4s|aac|vtt|srt|jpg|jpeg|png|webp|gif|css|js)(?:$|[?#])", re.IGNORECASE)

_CHAPTER_URL_NUM_PATTERNS = (
    re.compile(r"(?:capitulo|cap|episodio|episode|ep|chapter|chap)[-_/.?=]*x?(\d{1,4})\b", re.IGNORECASE),
    re.compile(r"[-_/]x(\d{1,4})(?:\.html?)?/?$", re.IGNORECASE),
    re.compile(r"[-_/](\d{1,4})(?:\.html?)?/?$", re.IGNORECASE),
    re.compile(r"[?&](?:ep|cap|episode|chapter|e|c|p)=x?(\d{1,4})\b", re.IGNORECASE),
)
_CHAPTER_TEXT_NUM_PATTERNS = (
    re.compile(r"(?:cap[íi]tulo|cap\.?|episodio|ep\.?|episode|chapter)\s*#?\s*x?\s*(\d{1,4})\b", re.IGNORECASE),
    re.compile(r"^\s*#?x?(\d{1,4})\s*$", re.IGNORECASE),
)
_EXPLICIT_EPISODE_PATH_RE = re.compile(
    r"(?:capitulo|cap|episodio|episode|ep|chapter|chap)[-_/.?=]*x?(\d{1,4})\b|[?&](?:ep|cap|episode|chapter|e|c)=x?(\d{1,4})\b",
    re.IGNORECASE,
)
_SERIES_OVERVIEW_PATH_RE = re.compile(
    r"/(?:anime|serie|series|donghua|season|seasons|temporada|show|title|pelicula|dorama|kdrama)/",
    re.IGNORECASE,
)
_SEASON_PATH_RE = re.compile(
    r"/(?:season|seasons|temporada)(?:/|$)",
    re.IGNORECASE,
)

_INVALID_FS_CHARS_RE = re.compile(r'[\\/:*?"<>|\x00-\x1f]')
_TRAILING_BRACKET_ID_RE = re.compile(r"\s*\[[A-Za-z0-9_-]{4,24}\]\s*$")
_GENERIC_PAGE_TITLE_RE = re.compile(
    r"^(?:just a moment|attention required|cloudflare|403|404|error|video|watch|player|embed|rumble|ok\.ru).*$",
    re.IGNORECASE,
)
_SITE_SUFFIX_RE = re.compile(
    r"\s*(?:\||—|–|-)\s*(?:ver\s+online|online|sub\s+espa[ñn]ol|espa[ñn]ol|latino|hd|donghualife|animeflv|jkanime|tioanime|monoschinos|henaojara|pelisplus|cuevana)[^|]*$",
    re.IGNORECASE,
)
_LOWER_TITLE_WORDS = {"de", "del", "la", "las", "el", "los", "y", "e", "o", "u", "en", "a", "al", "con", "por", "para", "of", "the", "and", "in", "on", "to"}


@dataclass(slots=True)
class SeriesEpisodeMeta:
    series_name: str
    season: int = 1
    episode: int | None = None
    formatted_stem: str = ""


@dataclass(slots=True)
class DetectedSeason:
    number: int
    title: str
    url: str
    chapters: list["DetectedChapter"] = field(default_factory=list)


@dataclass(slots=True)
class WebPageContext:
    page_url: str
    title: str
    chapters: list["DetectedChapter"]
    series_meta: SeriesEpisodeMeta | None = None
    seasons: list[DetectedSeason] = field(default_factory=list)
    season_url: str = ""


@dataclass(slots=True)
class HlsQualityVariant:
    height: int
    width: int | None
    fps: int | None
    bandwidth_bps: int | None
    url: str


@dataclass(slots=True)
class CapturedStream:
    stream_url: str
    kind: Literal["hls", "dash", "direct"]
    headers: dict[str, str] = field(default_factory=dict)
    cookies: dict[str, str] = field(default_factory=dict)
    variants: list[HlsQualityVariant] = field(default_factory=list)
    content_type: str = ""
    size_bytes: int | None = None


@dataclass(slots=True)
class DetectedChapter:
    number: int | None
    title: str
    url: str
    is_current: bool = False
    season: int = 1


@dataclass(slots=True)
class WebSniffResult:
    page_url: str
    title: str
    streams: list[CapturedStream]
    chapters: list[DetectedChapter]
    cookies: dict[str, str] = field(default_factory=dict)
    page_headers: dict[str, str] = field(default_factory=dict)
    series_meta: SeriesEpisodeMeta | None = None


def strip_bracketed_id(name: str) -> str:
    raw = (name or "").strip()
    if not raw:
        return ""
    if "." in raw and len(raw.rsplit(".", 1)[1]) <= 6:
        stem, ext = raw.rsplit(".", 1)
        cleaned_stem = _TRAILING_BRACKET_ID_RE.sub("", stem).strip(" .")
        return f"{cleaned_stem}.{ext}" if cleaned_stem else raw
    return _TRAILING_BRACKET_ID_RE.sub("", raw).strip(" .")


def sanitize_filename_stem(stem: str, max_len: int = 110) -> str:
    cleaned = _INVALID_FS_CHARS_RE.sub(" ", (stem or "").strip())
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" .-")
    return cleaned[:max_len].strip(" .-")


def format_series_episode_stem(
    series_name: str,
    season: int = 1,
    episode: int | None = None,
) -> str:
    clean_series = sanitize_filename_stem(series_name, max_len=92)
    if not clean_series:
        clean_series = "Serie"
    s_num = max(1, min(99, int(season or 1)))
    if episode is not None and episode > 0:
        return sanitize_filename_stem(f"{clean_series} - S{s_num:02d}E{int(episode):02d}", max_len=110)
    return clean_series


def _humanize_slug_phrase(slug: str) -> str:
    words = [w for w in re.split(r"[-_+]+", unquote(slug).strip()) if w]
    out: list[str] = []
    for idx, w in enumerate(words):
        low = w.lower()
        if idx > 0 and low in _LOWER_TITLE_WORDS:
            out.append(low)
        elif low.isdigit():
            out.append(low)
        else:
            out.append(low.capitalize())
    return " ".join(out)


def _clean_html_title_candidate(raw_title: str) -> str:
    t = unescape(re.sub(r"\s+", " ", (raw_title or "")).strip())
    if not t or _GENERIC_PAGE_TITLE_RE.match(t):
        return ""
    for _ in range(3):
        t2 = _SITE_SUFFIX_RE.sub("", t).strip(" -|–—")
        if t2 == t:
            break
        t = t2
    t = re.sub(r"\s*\((?:sub\s+espa[ñn]ol|espa[ñn]ol|latino|hd|\d{4})\)\s*$", "", t, flags=re.IGNORECASE).strip()
    t = re.sub(r"^(?:ver|descargar)\s+", "", t, flags=re.IGNORECASE).strip()
    return t


def _split_series_and_season(raw_series: str) -> tuple[str, int]:
    s = re.sub(r"\s+", " ", (raw_series or "")).strip(" -|_:")
    if not s:
        return "", 1

    season = 1
    m_explicit = re.search(
        r"(?:^|[\s._-])(?:temporada|temp\.?|season|parte|part|cour|s)\s*[-_.:]?\s*(\d{1,2})\s*$",
        s,
        re.IGNORECASE,
    )
    if m_explicit:
        val = int(m_explicit.group(1))
        if 1 <= val <= 30:
            season = val
            s = s[: m_explicit.start()].strip(" -|_:")
            return s, season

    m_ord = re.search(
        r"\b(\d{1,2})(?:st|nd|rd|th|ra|da|va)?\s+(?:temporada|season)\b",
        s,
        re.IGNORECASE,
    )
    if m_ord:
        val = int(m_ord.group(1))
        if 1 <= val <= 30:
            season = val
            s = re.sub(
                r"\b\d{1,2}(?:st|nd|rd|th|ra|da|va)?\s+(?:temporada|season)\b",
                "",
                s,
                flags=re.IGNORECASE,
            ).strip(" -|_:")
            return s, season

    m_sep_trail = re.search(r"\s+[-–—:]\s*(\d{1,2})$", s)
    if m_sep_trail:
        val = int(m_sep_trail.group(1))
        if 1 <= val <= 30:
            prefix = s[: m_sep_trail.start()].strip(" -|_:")
            if len(prefix) >= 3:
                return prefix, val

    m_trail = re.search(r"\s+(\d{1,2})$", s)
    if m_trail:
        val = int(m_trail.group(1))
        if 2 <= val <= 20:
            prefix = s[: m_trail.start()].strip(" -|_:")
            if len(prefix) >= 3:
                return prefix, val

    return s, season


def _parse_series_text(raw_text: str) -> tuple[str, int | None, int | None]:
    txt = re.sub(r"\s+", " ", (raw_text or "")).strip()
    if not txt:
        return "", None, None

    # 1. S02E01 / S2 E01
    m_se = re.search(r"\bS(\d{1,2})\s*[-_.]?\s*E(\d{1,4})\b", txt, re.IGNORECASE)
    if m_se:
        season = int(m_se.group(1))
        episode = int(m_se.group(2))
        before = txt[: m_se.start()].strip(" -|_:")
        clean_s, _ = _split_series_and_season(before)
        return clean_s or before, season, episode

    # 2. 2x01 (evitar 1920x1080)
    m_sx = re.search(r"(?:^|[\s_-])(\d{1,2})x(\d{1,4})\b", txt, re.IGNORECASE)
    if m_sx:
        season = int(m_sx.group(1))
        episode = int(m_sx.group(2))
        if 1 <= season <= 30 and episode <= 2000:
            before = txt[: m_sx.start()].strip(" -|_:")
            clean_s, _ = _split_series_and_season(before)
            return clean_s or before, season, episode

    # 3. Episodio x1 / Capitulo 12 / Ep 03 / Episode 4
    m_ep = re.search(
        r"\b(?:episodio|cap[íi]tulo|cap\.?|episode|ep\.?|chapter)\s*#?\s*x?\s*(\d{1,4})\b",
        txt,
        re.IGNORECASE,
    )
    if m_ep:
        episode = int(m_ep.group(1))
        before = txt[: m_ep.start()].strip(" -|_:,")
        clean_s, season = _split_series_and_season(before)
        return clean_s or before, season, episode

    return "", None, None


def extract_series_episode_meta(
    page_url: str,
    html_title: str = "",
    fallback_series: str = "",
    fallback_season: int | None = None,
) -> SeriesEpisodeMeta | None:
    """Extrae Nombre de Serie, Temporada y Episodio desde la página web y el slug de URL."""
    parsed = urlparse((page_url or "").strip())
    segments = [seg for seg in parsed.path.split("/") if seg]
    slug_raw = ""
    if segments:
        # Preferir el segmento que contenga marcador de episodio o el último segmento descriptivo
        for seg in reversed(segments):
            if re.search(r"[-_]", seg) and not re.fullmatch(r"\d+", seg):
                slug_raw = re.sub(r"\.[a-z0-9]{2,5}$", "", seg, flags=re.IGNORECASE)
                break
        if not slug_raw:
            slug_raw = re.sub(r"\.[a-z0-9]{2,5}$", "", segments[-1], flags=re.IGNORECASE)

    human_slug = _humanize_slug_phrase(slug_raw) if slug_raw else ""
    clean_html = _clean_html_title_candidate(html_title)

    html_series, html_season, html_ep = _parse_series_text(clean_html)
    slug_series, slug_season, slug_ep = _parse_series_text(human_slug)

    episode = html_ep if html_ep is not None else slug_ep
    if episode is None and clean_html:
        m_num_only = re.search(r"^\s*(?:cap[íi]tulo|cap\.?|episodio|ep\.?)?\s*#?\s*x?(\d{1,4})\s*$", clean_html, re.IGNORECASE)
        if m_num_only:
            episode = int(m_num_only.group(1))

    # Elegir mejor nombre de serie (preferir HTML limpio cuando coincide con la longitud/forma, o slug)
    chosen_series = ""
    chosen_season = 1
    if html_series and len(html_series) >= 2:
        chosen_series = html_series
        chosen_season = html_season or 1
    elif slug_series and len(slug_series) >= 2:
        chosen_series = slug_series
        chosen_season = slug_season or 1
    elif clean_html and not re.fullmatch(r"[\d#\s]+", clean_html):
        s_only, s_season = _split_series_and_season(clean_html)
        if s_only and not re.search(r"^(?:episodio|cap[íi]tulo|ep)\b", s_only, re.IGNORECASE):
            chosen_series = s_only
            chosen_season = s_season
    if not chosen_series and fallback_series:
        s_fb, fb_season = _split_series_and_season(fallback_series)
        chosen_series = s_fb or fallback_series
        chosen_season = fallback_season or fb_season
    elif not chosen_series and human_slug and not _SERIES_OVERVIEW_PATH_RE.search(parsed.path):
        s_slug, s_slug_season = _split_series_and_season(human_slug)
        chosen_series = s_slug or human_slug
        chosen_season = s_slug_season
    elif not chosen_series and human_slug:
        s_slug, s_slug_season = _split_series_and_season(human_slug)
        chosen_series = s_slug or human_slug
        chosen_season = s_slug_season

    if fallback_season and chosen_season == 1 and fallback_season > 1:
        chosen_season = fallback_season

    # Re-aplicar season desde slug si HTML no indicó temporada pero slug sí (ej. "Alquimia Suprema 2")
    if chosen_season == 1 and slug_season and slug_season > 1:
        chosen_season = slug_season

    if not chosen_series:
        return None

    # Evitar falsos positivos de series cuando no hay episodio NI contexto de serie explícito
    is_series_page = bool(_SERIES_OVERVIEW_PATH_RE.search(parsed.path))
    if episode is None and not is_series_page and not fallback_series:
        return None

    stem = format_series_episode_stem(chosen_series, season=chosen_season, episode=episode)
    return SeriesEpisodeMeta(
        series_name=sanitize_filename_stem(chosen_series, max_len=92),
        season=chosen_season,
        episode=episode,
        formatted_stem=stem,
    )


def is_playwright_available() -> bool:
    from core.ffmpeg_bootstrap import has_playwright
    return has_playwright()


def _normalize_page_url(raw_url: str) -> str:
    parsed = urlparse((raw_url or "").strip())
    scheme = (parsed.scheme or "https").lower()
    netloc = parsed.netloc.lower()
    path = (parsed.path or "/").rstrip("/") or "/"
    params = sorted(parse_qsl(parsed.query, keep_blank_values=False))
    return urlunparse((scheme, netloc, path, "", urlencode(params), ""))


def _is_likely_ad_url(url: str) -> bool:
    low = url.lower()
    return any(frag in low for frag in _AD_HOST_FRAGMENTS)


def _classify_stream_url(url: str, content_type: str = "") -> Literal["hls", "dash", "direct"] | None:
    low = url.lower()
    ct = (content_type or "").lower()
    if _SEGMENT_ONLY_RE.search(low) and ".m3u8" not in low and ".mpd" not in low:
        return None
    if ".m3u8" in low or "mpegurl" in ct:
        return "hls"
    if ".mpd" in low or "dash+xml" in ct:
        return "dash"
    if (
        _MEDIA_URL_RE.search(low)
        or ct.startswith("video/")
    ):
        return "direct"
    return None


def parse_hls_master_text(master_text: str, base_url: str) -> list[HlsQualityVariant]:
    """Extrae variantes de resolución desde un manifiesto HLS (#EXT-X-STREAM-INF)."""
    if "#EXT-X-STREAM-INF" not in master_text:
        return []

    variants_by_height: dict[int, HlsQualityVariant] = {}
    lines = [ln.strip() for ln in master_text.splitlines() if ln.strip()]
    idx = 0
    while idx < len(lines):
        line = lines[idx]
        if line.startswith("#EXT-X-STREAM-INF:"):
            attrs = line.split(":", 1)[1]
            width: int | None = None
            height: int | None = None
            fps: int | None = None
            bw: int | None = None

            m_res = re.search(r"RESOLUTION=(\d+)x(\d+)", attrs, re.IGNORECASE)
            if m_res:
                width = int(m_res.group(1))
                height = int(m_res.group(2))
            m_bw = re.search(r"(?:AVERAGE-BANDWIDTH|BANDWIDTH)=(\d+)", attrs, re.IGNORECASE)
            if m_bw:
                bw = int(m_bw.group(1))
            m_fps = re.search(r"FRAME-RATE=([\d.]+)", attrs, re.IGNORECASE)
            if m_fps:
                with contextlib.suppress(ValueError):
                    fps = int(round(float(m_fps.group(1))))

            uri = ""
            look = idx + 1
            while look < len(lines):
                if not lines[look].startswith("#"):
                    uri = lines[look]
                    break
                look += 1

            if uri and height and height > 0:
                abs_uri = urljoin(base_url, uri)
                prev = variants_by_height.get(height)
                if prev is None or (bw or 0) > (prev.bandwidth_bps or 0):
                    variants_by_height[height] = HlsQualityVariant(
                        height=height,
                        width=width,
                        fps=fps,
                        bandwidth_bps=bw,
                        url=abs_uri,
                    )
            idx = look + 1
            continue
        idx += 1

    return sorted(variants_by_height.values(), key=lambda v: v.height, reverse=True)


async def fetch_hls_variants(
    m3u8_url: str,
    headers: dict[str, str],
    cookies: dict[str, str],
    url_validator: UrlValidator,
) -> list[HlsQualityVariant]:
    with contextlib.suppress(Exception):
        safe_u = await url_validator(m3u8_url)
        timeout = aiohttp.ClientTimeout(total=10.0, sock_connect=6.0, sock_read=8.0)
        req_headers = {"User-Agent": CHROME_UA, **headers}
        async with aiohttp.ClientSession(
            timeout=timeout, headers=req_headers, cookies=cookies or None
        ) as session:
            async with session.get(safe_u, allow_redirects=True) as resp:
                if resp.status >= 400:
                    return []
                final_u = str(resp.url)
                await url_validator(final_u)
                body = await resp.text(errors="replace")
                return parse_hls_master_text(body[:512_000], final_u)
    return []


async def _head_direct_size(
    media_url: str,
    headers: dict[str, str],
    cookies: dict[str, str],
    url_validator: UrlValidator,
) -> int | None:
    with contextlib.suppress(Exception):
        safe_u = await url_validator(media_url)
        timeout = aiohttp.ClientTimeout(total=6.0, sock_connect=4.0, sock_read=4.0)
        req_headers = {"User-Agent": CHROME_UA, **headers}
        async with aiohttp.ClientSession(
            timeout=timeout, headers=req_headers, cookies=cookies or None
        ) as session:
            async with session.head(safe_u, allow_redirects=True) as resp:
                if resp.status < 400:
                    cl = resp.headers.get("Content-Length")
                    if cl and cl.isdigit() and int(cl) > 0:
                        return int(cl)
    return None


def _is_series_index_url(url: str) -> bool:
    path = urlparse(url or "").path
    if _EXPLICIT_EPISODE_PATH_RE.search(url or ""):
        return False
    return bool(_SERIES_OVERVIEW_PATH_RE.search(path))


def _extract_episode_number(url: str, text: str, *, allow_bare_trailing: bool = True) -> int | None:
    for pat in _CHAPTER_TEXT_NUM_PATTERNS:
        m = pat.search(text or "")
        if m:
            num = int(m.group(1))
            if 0 < num <= 3000:
                return num
    patterns = _CHAPTER_URL_NUM_PATTERNS if allow_bare_trailing else (
        _CHAPTER_URL_NUM_PATTERNS[0],
        _CHAPTER_URL_NUM_PATTERNS[1],
        _CHAPTER_URL_NUM_PATTERNS[3],
    )
    for pat in patterns:
        m = pat.search(url or "")
        if m:
            num = int(m.group(1))
            if 0 < num <= 3000:
                return num
    return None


def _url_slug_prefix(url: str) -> str:
    path = urlparse(url).path.rstrip("/")
    stripped = re.sub(
        r"(?:[-_/.](?:capitulo|cap|episodio|episode|ep|chapter|chap))?[-_/.]?x?\d+(?:\.html?)?$",
        "",
        path,
        flags=re.IGNORECASE,
    )
    if stripped == path:
        stripped = re.sub(r"(\d+)(?:\.html?)?$", "", path)
    return stripped.lower()


def _series_match_tokens(url: str, title: str) -> list[str]:
    path_seg = ""
    segs = [s for s in urlparse(url or "").path.split("/") if s]
    if segs:
        path_seg = re.sub(r"\.[a-z0-9]{2,5}$", "", segs[-1], flags=re.IGNORECASE)
    meta = extract_series_episode_meta(url, title)
    src = meta.series_name if meta and meta.series_name else path_seg
    stop = {"ver", "online", "anime", "serie", "series", "episode", "episodio", "cap", "capitulo", "sub", "espanol", "latino", "de", "la", "el", "en", "y"}
    tokens = [
        tok.lower()
        for tok in re.split(r"[^A-Za-z0-9áéíóúñü]+", src)
        if len(tok) >= 3 and tok.lower() not in stop and not tok.isdigit()
    ]
    return tokens


def _extract_season_number(url: str, text: str = "") -> int:
    clean_text = _clean_html_title_candidate(text)
    if clean_text:
        m_txt = re.search(
            r"(?:temporada|temp\.?|season|parte|cour)\s*[-_.:#]?\s*(\d{1,2})\b",
            clean_text,
            re.IGNORECASE,
        )
        if m_txt:
            return max(1, min(30, int(m_txt.group(1))))
        _, txt_season = _split_series_and_season(clean_text)
        if txt_season > 1:
            return txt_season
        m_end1 = re.search(r"(?:-|temporada|season)\s*1\s*$", clean_text, re.IGNORECASE)
        if m_end1:
            return 1

    segs = [s for s in urlparse(url or "").path.split("/") if s]
    slug = re.sub(r"\.[a-z0-9]{2,5}$", "", segs[-1], flags=re.IGNORECASE) if segs else ""
    if slug:
        m_slug = re.search(r"(?:^|[-_])(?:temporada|temp|season|s)?[-_]?(\d{1,2})$", slug, re.IGNORECASE)
        if m_slug:
            val = int(m_slug.group(1))
            if 1 <= val <= 30:
                return val
    return 1


def detect_seasons_from_candidates(
    current_url: str,
    current_title: str,
    candidates: list[tuple[str, str]],
) -> list[DetectedSeason]:
    """Detecta enlaces a temporadas (/season/...) ordenados ascendentemente (T1, T2...)."""
    cur_norm = _normalize_page_url(current_url)
    cur_parsed = urlparse(cur_norm)
    cur_host = cur_parsed.netloc.lower()
    series_tokens = _series_match_tokens(cur_norm, current_title)

    by_norm: dict[str, tuple[int, str, str, bool]] = {}
    for raw_href, raw_text in candidates:
        href = (raw_href or "").strip()
        if not href or href.startswith(("javascript:", "mailto:", "#")):
            continue
        abs_url = urljoin(current_url, href)
        parsed = urlparse(abs_url)
        if parsed.scheme.lower() not in {"http", "https"}:
            continue
        if parsed.netloc.lower() != cur_host:
            continue
        if _EXPLICIT_EPISODE_PATH_RE.search(abs_url) or not _SEASON_PATH_RE.search(parsed.path):
            continue

        norm = _normalize_page_url(abs_url)
        segs = [s for s in parsed.path.split("/") if s]
        if len(segs) < 2:
            continue
        clean_text = re.sub(r"\s+", " ", (raw_text or "")).strip()
        norm_lower = norm.lower()
        matches_series = bool(
            (series_tokens and all(tok in norm_lower for tok in series_tokens[:2]))
            or (series_tokens and len(series_tokens[0]) >= 5 and series_tokens[0] in norm_lower)
        )
        s_num = _extract_season_number(abs_url, clean_text)
        label = clean_text or _humanize_slug_phrase(segs[-1]) or f"Temporada {s_num}"
        prev = by_norm.get(norm)
        if prev is None or (len(label) > len(prev[1]) and "temporada" not in prev[1].lower()):
            by_norm[norm] = (s_num, label[:72], abs_url, matches_series)

    items = list(by_norm.values())
    if any(item[3] for item in items):
        items = [item for item in items if item[3]]

    seasons = [
        DetectedSeason(number=s_num, title=label, url=abs_url)
        for s_num, label, abs_url, _ in items
    ]
    seasons.sort(key=lambda s: (s.number, s.url))
    return seasons


def detect_parent_season_url(
    current_url: str,
    current_title: str,
    candidates: list[tuple[str, str]],
) -> str:
    """Desde una página /episode/..., localiza el enlace más preciso hacia su /season/... padre."""
    cur_norm = _normalize_page_url(current_url)
    cur_parsed = urlparse(cur_norm)
    cur_host = cur_parsed.netloc.lower()
    ep_base_slug = _url_slug_prefix(cur_norm).rstrip("/").rsplit("/", 1)[-1].lower()
    series_tokens = _series_match_tokens(cur_norm, current_title)

    best_url = ""
    best_score = 0
    for raw_href, raw_text in candidates:
        href = (raw_href or "").strip()
        if not href or href.startswith(("javascript:", "mailto:", "#")):
            continue
        abs_url = urljoin(current_url, href)
        parsed = urlparse(abs_url)
        if parsed.scheme.lower() not in {"http", "https"} or parsed.netloc.lower() != cur_host:
            continue
        if _EXPLICIT_EPISODE_PATH_RE.search(abs_url) or not _SEASON_PATH_RE.search(parsed.path):
            continue
        segs = [s for s in parsed.path.split("/") if s]
        if len(segs) < 2:
            continue
        cand_slug = re.sub(r"\.[a-z0-9]{2,5}$", "", segs[-1], flags=re.IGNORECASE).lower()
        score = 0
        if ep_base_slug and cand_slug == ep_base_slug:
            score += 100
        elif ep_base_slug and (cand_slug in ep_base_slug or ep_base_slug in cand_slug):
            score += 40
        norm_lower = _normalize_page_url(abs_url).lower()
        for tok in series_tokens[:3]:
            if tok in norm_lower:
                score += 15
        if raw_text and "temporada" in raw_text.lower():
            score += 2
        if score > best_score:
            best_score = score
            best_url = abs_url
    return best_url if best_score >= 15 else ""


def detect_chapters_from_candidates(
    current_url: str,
    current_title: str,
    candidates: list[tuple[str, str]],
    default_season: int | None = None,
) -> list[DetectedChapter]:
    """Detecta lista ordenada ascendentemente de capítulos hermanos (`Cap 1, 2, 3...`) desde enlaces DOM."""
    cur_norm = _normalize_page_url(current_url)
    cur_parsed = urlparse(cur_norm)
    cur_host = cur_parsed.netloc.lower()
    cur_is_index = _is_series_index_url(cur_norm)
    cur_prefix = "" if cur_is_index else _url_slug_prefix(cur_norm)
    cur_num = None if cur_is_index else _extract_episode_number(cur_norm, current_title, allow_bare_trailing=True)
    cur_meta = extract_series_episode_meta(cur_norm, current_title)
    base_season = (
        default_season
        if default_season and default_season > 0
        else (cur_meta.season if cur_meta else _extract_season_number(cur_norm, current_title))
    )
    series_tokens = _series_match_tokens(cur_norm, current_title)

    by_norm: dict[str, DetectedChapter] = {}
    if cur_num is not None:
        by_norm[cur_norm] = DetectedChapter(
            number=cur_num,
            title=(current_title or f"Capítulo {cur_num}").strip()[:80],
            url=current_url,
            is_current=True,
            season=base_season,
        )

    prefix_counts: dict[str, int] = {}
    accepted: list[tuple[str, str, int, str, bool]] = []
    for raw_href, raw_text in candidates:
        href = (raw_href or "").strip()
        if not href or href.startswith(("javascript:", "mailto:", "#")):
            continue
        abs_url = urljoin(current_url, href)
        parsed = urlparse(abs_url)
        if parsed.scheme.lower() not in {"http", "https"}:
            continue
        if parsed.netloc.lower() != cur_host:
            continue

        norm = _normalize_page_url(abs_url)
        if _is_series_index_url(norm):
            continue
        clean_text = re.sub(r"\s+", " ", (raw_text or "")).strip()
        ep_num = _extract_episode_number(norm, clean_text, allow_bare_trailing=True)
        if ep_num is None:
            continue

        cand_prefix = _url_slug_prefix(norm)
        has_ep_keyword = bool(
            re.search(r"(?:cap[íi]tulo|cap|episodio|episode|ep|chapter)", f"{norm} {clean_text}", re.IGNORECASE)
        )
        same_series_slug = bool(cur_prefix and len(cur_prefix) >= 4 and cand_prefix == cur_prefix)
        if not (has_ep_keyword or same_series_slug):
            continue

        norm_lower = norm.lower()
        matches_series = bool(
            same_series_slug
            or (series_tokens and all(tok in norm_lower for tok in series_tokens[:2]))
            or (series_tokens and len(series_tokens) >= 1 and series_tokens[0] in norm_lower and len(series_tokens[0]) >= 5)
        )
        accepted.append((norm, abs_url, ep_num, clean_text, matches_series))
        prefix_counts[cand_prefix] = prefix_counts.get(cand_prefix, 0) + 1

    # Si estamos en una página de índice o episodio, evitar mezclar "Últimos episodios" de otras series
    filtered = accepted
    if any(m for _, _, _, _, m in accepted):
        filtered = [item for item in accepted if item[4]]
    elif prefix_counts:
        top_prefix = max(prefix_counts.items(), key=lambda kv: kv[1])[0]
        if prefix_counts[top_prefix] >= 2:
            filtered = [item for item in accepted if _url_slug_prefix(item[0]) == top_prefix]

    for norm, abs_url, ep_num, clean_text, _ in filtered:
        label = clean_text or f"Capítulo {ep_num}"
        is_cur = norm == cur_norm
        ch_meta = extract_series_episode_meta(abs_url, label, fallback_season=base_season)
        ch_season = ch_meta.season if ch_meta and ch_meta.season > 0 else base_season
        prev = by_norm.get(norm)
        if prev is None or (len(label) > len(prev.title) and "cap" not in prev.title.lower()):
            by_norm[norm] = DetectedChapter(
                number=ep_num,
                title=label[:80],
                url=abs_url,
                is_current=is_cur or (prev.is_current if prev else False),
                season=ch_season,
            )

    chapters = sorted(
        by_norm.values(),
        key=lambda c: (c.season, c.number if c.number is not None else 999999, c.url),
    )
    if len(chapters) <= 1:
        return chapters
    return chapters


class _LightweightPageParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.title_parts: list[str] = []
        self.h1_parts: list[str] = []
        self.og_title: str = ""
        self.links: list[tuple[str, str]] = []
        self._in_title = False
        self._in_h1 = False
        self._cur_href: str | None = None
        self._cur_link_text: list[str] = []
        self._cur_opt_val: str | None = None
        self._cur_opt_text: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        attr_map = {k.lower(): (v or "") for k, v in attrs}
        if t == "title":
            self._in_title = True
        elif t == "h1":
            self._in_h1 = True
        elif t == "meta":
            prop = (attr_map.get("property") or attr_map.get("name") or "").strip().lower()
            if prop in {"og:title", "twitter:title"} and not self.og_title:
                self.og_title = attr_map.get("content", "").strip()
        elif t == "a" and attr_map.get("href"):
            self._cur_href = attr_map.get("href", "")
            self._cur_link_text = [attr_map.get("title", "")] if attr_map.get("title") else []
        elif t == "option" and attr_map.get("value"):
            val = attr_map.get("value", "").strip()
            if val.startswith(("http", "/")):
                self._cur_opt_val = val
                self._cur_opt_text = []

    def handle_endtag(self, tag: str) -> None:
        t = tag.lower()
        if t == "title":
            self._in_title = False
        elif t == "h1":
            self._in_h1 = False
        elif t == "a" and self._cur_href is not None:
            txt = re.sub(r"\s+", " ", " ".join(self._cur_link_text)).strip()
            self.links.append((self._cur_href, txt))
            self._cur_href = None
            self._cur_link_text = []
        elif t == "option" and self._cur_opt_val is not None:
            txt = re.sub(r"\s+", " ", " ".join(self._cur_opt_text)).strip()
            self.links.append((self._cur_opt_val, txt))
            self._cur_opt_val = None
            self._cur_opt_text = []

    def handle_data(self, data: str) -> None:
        if self._in_title:
            self.title_parts.append(data)
        if self._in_h1:
            self.h1_parts.append(data)
        if self._cur_href is not None:
            self._cur_link_text.append(data)
        if self._cur_opt_val is not None:
            self._cur_opt_text.append(data)


async def _fetch_parsed_html_page(
    url: str,
    url_validator: UrlValidator,
    timeout_sec: float = 8.0,
    session: aiohttp.ClientSession | None = None,
) -> tuple[str, str, str, list[tuple[str, str]]] | None:
    with contextlib.suppress(Exception):
        safe_url = await url_validator(url)
        timeout = aiohttp.ClientTimeout(total=timeout_sec, sock_connect=5.0, sock_read=6.0)
        headers = {
            "User-Agent": CHROME_UA,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "es-ES,es;q=0.9,en;q=0.8",
        }

        async def _get_with(cli: aiohttp.ClientSession) -> tuple[str, str] | None:
            async with cli.get(safe_url, headers=headers, allow_redirects=True, timeout=timeout) as resp:
                if resp.status >= 400:
                    return None
                ctype = (resp.headers.get("Content-Type") or "").lower()
                if ctype and "html" not in ctype and "xml" not in ctype and "text/" not in ctype:
                    return None
                final_u = str(resp.url)
                await url_validator(final_u)
                raw_bytes = await resp.content.read(1_048_576)
                return final_u, raw_bytes.decode("utf-8", errors="replace")

        if session is not None:
            fetched_page = await _get_with(session)
        else:
            async with aiohttp.ClientSession(timeout=timeout, headers=headers) as own_session:
                fetched_page = await _get_with(own_session)

        if fetched_page is None:
            return None
        final_url, html_text = fetched_page

        parser = _LightweightPageParser()
        with contextlib.suppress(Exception):
            parser.feed(html_text)
        raw_title = (
            "".join(parser.h1_parts).strip()
            or parser.og_title
            or "".join(parser.title_parts).strip()
        )
        clean_title = _clean_html_title_candidate(raw_title)
        return final_url, raw_title, clean_title, parser.links[:600]
    return None


async def fetch_season_chapters(
    season_url: str,
    url_validator: UrlValidator,
    season_num: int = 1,
    current_episode_url: str = "",
    timeout_sec: float = 8.0,
    session: aiohttp.ClientSession | None = None,
) -> tuple[str, list[DetectedChapter]]:
    """Obtiene los capítulos de una página /season/... ordenados ascendentemente."""
    fetched = await _fetch_parsed_html_page(
        season_url,
        url_validator,
        timeout_sec=timeout_sec,
        session=session,
    )
    if fetched is None:
        return "", []
    final_url, raw_title, clean_title, links = fetched
    eff_season = season_num if season_num > 0 else _extract_season_number(final_url, clean_title or raw_title)
    chapters = detect_chapters_from_candidates(
        final_url,
        clean_title or raw_title,
        links,
        default_season=eff_season,
    )
    if current_episode_url:
        cur_ep_norm = _normalize_page_url(current_episode_url)
        for ch in chapters:
            if _normalize_page_url(ch.url) == cur_ep_norm:
                ch.is_current = True
    return clean_title or raw_title, chapters


async def fetch_web_page_context(
    url: str,
    url_validator: UrlValidator,
    timeout_sec: float = 8.0,
) -> WebPageContext | None:
    """Obtiene título, temporadas, capítulos y consulta /season/ si un episodio no lista todos."""
    fetched = await _fetch_parsed_html_page(url, url_validator, timeout_sec=timeout_sec)
    if fetched is None:
        return None
    final_url, raw_title, clean_title, links = fetched

    series_meta = extract_series_episode_meta(final_url, clean_title or raw_title)
    default_season = (
        series_meta.season
        if series_meta and series_meta.season > 0
        else _extract_season_number(final_url, clean_title or raw_title)
    )
    seasons = detect_seasons_from_candidates(final_url, clean_title or raw_title, links)
    chapters = detect_chapters_from_candidates(
        final_url,
        clean_title or raw_title,
        links,
        default_season=default_season,
    )
    season_url = ""
    if not _is_series_index_url(final_url):
        season_url = detect_parent_season_url(final_url, clean_title or raw_title, links)
        if season_url and len(chapters) <= 1:
            _, parent_chapters = await fetch_season_chapters(
                season_url=season_url,
                url_validator=url_validator,
                season_num=default_season,
                current_episode_url=final_url,
                timeout_sec=timeout_sec,
            )
            if len(parent_chapters) > len(chapters):
                chapters = parent_chapters

    return WebPageContext(
        page_url=final_url,
        title=clean_title or (series_meta.series_name if series_meta else ""),
        chapters=chapters,
        series_meta=series_meta,
        seasons=seasons,
        season_url=season_url,
    )


_RANGE_TOKEN_PREFIX_RE = re.compile(
    r"^(?:cap(?:[íi]tulos?|itulos?|s)?|ep(?:isodios?|isodes?|s)?|chap(?:ters?)?|n[úu]m(?:ero)?|num|no\.?|x|[#:.-])+",
    re.IGNORECASE,
)
_RANGE_FILLER_WORDS = {
    "cap",
    "caps",
    "capitulo",
    "capítulo",
    "capitulos",
    "capítulos",
    "ep",
    "eps",
    "episodio",
    "episodios",
    "episode",
    "episodes",
    "chap",
    "chapter",
    "chapters",
    "num",
    "numero",
    "número",
    "bajar",
    "descargar",
    "solo",
    "los",
    "las",
    "el",
    "la",
    "del",
    "de",
    "y",
    "e",
}


def looks_like_episode_selection_text(expr: str) -> bool:
    """Detecta si un texto directo del usuario intenta elegir capítulos (ej. 'cap 1,5,26,67', 'cap1,5' o '2-6')."""
    clean = (expr or "").strip().lower()
    if not clean or len(clean) > 220 or "http://" in clean or "https://" in clean:
        return False
    clean = clean.translate(str.maketrans("áéíóú", "aeiou"))
    if re.match(r"^(?:cap|ep|chap|caps|eps|episodios|capitulos)\b", clean):
        return True
    if re.match(r"^(?:cap|ep|chap)\d+", clean):
        return True
    if re.fullmatch(r"(?:x?\d+(?:\s*[-–—]\s*x?\d+)?)(?:\s*[,;\s]+\s*x?\d+(?:\s*[-–—]\s*x?\d+)?)+", clean):
        return True
    if re.fullmatch(r"x?\d+\s*[-–—]\s*x?\d+", clean):
        return True
    if re.fullmatch(r"x?\d+", clean):
        return True
    return False


def parse_episode_range(expr: str, chapters: list[DetectedChapter]) -> list[DetectedChapter]:
    """Parsea selección de capítulos: 'all', 'todos', '3', '2-6', '1,3,5-8' o 'cap 1,5,26,67'."""
    if not chapters:
        return []
    clean = (expr or "").strip().lower()
    if not clean:
        return []
    clean = clean.translate(str.maketrans("áéíóú", "aeiou"))
    if clean in {"all", "todos", "todo", "*"} or re.fullmatch(
        r"(?:todos|todas)(?:\s+los)?(?:\s+caps?|\s+capitulos?|\s+episodios?)?",
        clean,
    ):
        return list(chapters)

    # Normalizar guiones con espacios ('2 - 6' -> '2-6') y conectores ('y', 'e', '&')
    normalized = re.sub(r"\s*[-–—]\s*", "-", clean)
    normalized = re.sub(r"\s+(?:y|e|&)\s+", ",", normalized)

    by_num: dict[int, DetectedChapter] = {}
    all_unnumbered = all(ch.number is None for ch in chapters)
    for idx, ch in enumerate(chapters, start=1):
        key = ch.number if ch.number is not None else idx
        by_num.setdefault(key, ch)

    selected: list[DetectedChapter] = []
    seen_urls: set[str] = set()
    for raw_part in re.split(r"[\s,;]+", normalized):
        part = raw_part.strip(" .:;()[]{}")
        if not part or part in _RANGE_FILLER_WORDS:
            continue
        part = _RANGE_TOKEN_PREFIX_RE.sub("", part).strip(" .:")
        if not part:
            continue
        if "-" in part:
            bounds = part.split("-", 1)
            left_b = _RANGE_TOKEN_PREFIX_RE.sub("", bounds[0]).strip(" .:")
            right_b = _RANGE_TOKEN_PREFIX_RE.sub("", bounds[1]).strip(" .:")
            if left_b.isdigit() and right_b.isdigit():
                a, b = int(left_b), int(right_b)
                if a > b:
                    a, b = b, a
                matched_range = False
                for ch in chapters:
                    num = ch.number
                    if num is not None and a <= num <= b:
                        matched_range = True
                        if ch.url not in seen_urls:
                            selected.append(ch)
                            seen_urls.add(ch.url)
                if not matched_range and all_unnumbered:
                    for idx in range(max(1, a), min(len(chapters), b) + 1):
                        ch = chapters[idx - 1]
                        if ch.url not in seen_urls:
                            selected.append(ch)
                            seen_urls.add(ch.url)
                continue
        if part.isdigit():
            n = int(part)
            ch = by_num.get(n)
            if ch is None and all_unnumbered and 1 <= n <= len(chapters):
                ch = chapters[n - 1]
            if ch is not None and ch.url not in seen_urls:
                selected.append(ch)
                seen_urls.add(ch.url)

    return selected


async def sniff_web_media(
    url: str,
    url_validator: UrlValidator,
    timeout_sec: float = 35.0,
) -> WebSniffResult:
    """Abre la página en Chromium headless, intercepta streams e identifica capítulos."""
    safe_url = await url_validator(url)
    if not is_playwright_available():
        with contextlib.suppress(Exception):
            from core.ffmpeg_bootstrap import ensure_playwright_chromium
            ensure_playwright_chromium()

    if not is_playwright_available():
        raise RuntimeError(
            "El navegador headless (Playwright) no está instalado en este servidor. "
            "Ejecuta `pip install playwright && python3 -m playwright install chromium`."
        )

    from playwright.async_api import async_playwright

    pw_base = "/home/container" if os.path.exists("/home/container") else str(importlib.import_module("pathlib").Path(__file__).resolve().parent.parent)
    tmp_dir = os.environ.get("TMPDIR") or f"{pw_base}/tmp"
    cache_dir = f"{tmp_dir}/browser_cache"
    with contextlib.suppress(OSError):
        os.makedirs(cache_dir, exist_ok=True)

    async with _BROWSER_SEMAPHORE:
        captured_map: dict[str, CapturedStream] = {}
        page_title = ""
        final_url = safe_url
        cookies_dict: dict[str, str] = {}
        dom_candidates: list[tuple[str, str]] = []

        async with async_playwright() as p:
            browser = await p.chromium.launch(
                headless=True,
                args=[
                    "--no-sandbox",
                    "--disable-dev-shm-usage",
                    "--disable-gpu",
                    "--mute-audio",
                    "--disable-blink-features=AutomationControlled",
                    f"--disk-cache-dir={cache_dir}",
                ],
            )
            try:
                context = await browser.new_context(
                    user_agent=CHROME_UA,
                    viewport={"width": 1280, "height": 720},
                    locale="es-ES",
                )
                page = await context.new_page()
                page.set_default_timeout(int(timeout_sec * 1000))

                def _record_stream(
                    s_url: str,
                    kind: Literal["hls", "dash", "direct"],
                    req_headers: dict[str, str],
                    ctype: str = "",
                ) -> None:
                    if not s_url.startswith(("http://", "https://")) or _is_likely_ad_url(s_url):
                        return
                    hdrs: dict[str, str] = {"User-Agent": req_headers.get("user-agent", CHROME_UA)}
                    if req_headers.get("referer"):
                        hdrs["Referer"] = req_headers["referer"]
                    elif final_url:
                        hdrs["Referer"] = final_url
                    if req_headers.get("origin"):
                        hdrs["Origin"] = req_headers["origin"]

                    prev = captured_map.get(s_url)
                    if prev is None:
                        captured_map[s_url] = CapturedStream(
                            stream_url=s_url,
                            kind=kind,
                            headers=hdrs,
                            content_type=ctype,
                        )
                    elif ctype and not prev.content_type:
                        prev.content_type = ctype

                def _on_request(req) -> None:
                    kind = _classify_stream_url(req.url)
                    if kind is not None:
                        _record_stream(req.url, kind, req.headers)

                def _on_response(resp) -> None:
                    ctype = resp.headers.get("content-type", "")
                    kind = _classify_stream_url(resp.url, ctype)
                    if kind is not None and resp.status < 400:
                        _record_stream(resp.url, kind, resp.request.headers, ctype=ctype)

                page.on("request", _on_request)
                page.on("response", _on_response)

                with contextlib.suppress(Exception):
                    await page.goto(safe_url, wait_until="domcontentloaded", timeout=int(timeout_sec * 1000))

                final_url = page.url or safe_url
                with contextlib.suppress(Exception):
                    await url_validator(final_url)

                # Esperar a que el reproductor JS dispare peticiones iniciales
                for _ in range(8):
                    if captured_map:
                        break
                    await asyncio.sleep(0.6)

                # Si no hubo stream aún, intentar clic suave en reproductor/iframe común
                if not captured_map:
                    for selector in (
                        "video",
                        ".jw-icon-display",
                        ".vjs-big-play-button",
                        ".plyr__control--overlaid",
                        "[class*='play']",
                        "button[aria-label*='Play' i]",
                    ):
                        with contextlib.suppress(Exception):
                            loc = page.locator(selector).first
                            if await loc.count() > 0:
                                await loc.click(timeout=1500)
                                break
                    for _ in range(10):
                        if captured_map:
                            break
                        await asyncio.sleep(0.6)

                # Recoger etiquetas <video>/<source> y enlaces de capítulos desde todos los frames
                with contextlib.suppress(Exception):
                    page_title = (await page.title() or "").strip()

                with contextlib.suppress(Exception):
                    dom_media: list[str] = await page.evaluate(
                        """() => {
                            const out = [];
                            for (const v of document.querySelectorAll('video, video source')) {
                                const src = v.currentSrc || v.src || v.getAttribute('src');
                                if (src) out.push(src);
                            }
                            return out;
                        }"""
                    )
                    for m_src in dom_media:
                        abs_m = urljoin(final_url, m_src)
                        kind = _classify_stream_url(abs_m) or ("direct" if abs_m.startswith("http") else None)
                        if kind is not None:
                            _record_stream(abs_m, kind, {"referer": final_url, "user-agent": CHROME_UA})

                with contextlib.suppress(Exception):
                    raw_links = await page.evaluate(
                        """() => {
                            const out = [];
                            for (const a of document.querySelectorAll('a[href]')) {
                                out.push([a.href || a.getAttribute('href') || '', (a.innerText || a.title || '').trim()]);
                            }
                            for (const opt of document.querySelectorAll('select option')) {
                                const val = opt.value || '';
                                if (val.startsWith('http') || val.startsWith('/')) {
                                    out.push([val, (opt.textContent || '').trim()]);
                                }
                            }
                            return out.slice(0, 400);
                        }"""
                    )
                    for href, txt in raw_links:
                        dom_candidates.append((str(href), str(txt)))

                with contextlib.suppress(Exception):
                    raw_cookies = await context.cookies()
                    for c in raw_cookies:
                        if c.get("name") and c.get("value") is not None:
                            cookies_dict[str(c["name"])] = str(c["value"])
            finally:
                with contextlib.suppress(Exception):
                    await browser.close()

        # Enriquecer streams fuera del navegador (sin Chromium consumiendo RAM)
        priority_order = {"hls": 0, "dash": 1, "direct": 2}
        streams = sorted(
            captured_map.values(),
            key=lambda s: (priority_order.get(s.kind, 9), 0 if "master" in s.stream_url.lower() else 1),
        )
        for st in streams[:4]:
            st.cookies = dict(cookies_dict)
            if st.kind == "hls":
                st.variants = await fetch_hls_variants(
                    st.stream_url, st.headers, cookies_dict, url_validator
                )
            elif st.kind == "direct":
                st.size_bytes = await _head_direct_size(
                    st.stream_url, st.headers, cookies_dict, url_validator
                )

        # Preferir manifiestos maestros con variantes sobre listas hijas sueltas
        streams.sort(
            key=lambda s: (
                0 if (s.kind == "hls" and s.variants) else 1,
                priority_order.get(s.kind, 9),
                -len(s.variants),
            )
        )

        chapters = detect_chapters_from_candidates(final_url, page_title, dom_candidates)
        series_meta = extract_series_episode_meta(final_url, page_title)
        clean_t = _clean_html_title_candidate(page_title) or page_title or (series_meta.series_name if series_meta else "video_web")
        return WebSniffResult(
            page_url=final_url,
            title=clean_t,
            streams=streams,
            chapters=chapters,
            cookies=cookies_dict,
            page_headers={"Referer": final_url, "User-Agent": CHROME_UA},
            series_meta=series_meta,
        )
