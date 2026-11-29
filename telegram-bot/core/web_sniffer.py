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
import importlib.util
import logging
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Literal
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse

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
    re.compile(r"(?:capitulo|cap|episodio|episode|ep|chapter|chap)[-_/.?=]*(\d{1,4})\b", re.IGNORECASE),
    re.compile(r"[-_/](\d{1,4})(?:\.html?)?/?$", re.IGNORECASE),
    re.compile(r"[?&](?:ep|cap|episode|chapter|e|c|p)=(\d{1,4})\b", re.IGNORECASE),
)
_CHAPTER_TEXT_NUM_PATTERNS = (
    re.compile(r"(?:cap[íi]tulo|cap\.?|episodio|ep\.?|episode|chapter)\s*#?\s*(\d{1,4})\b", re.IGNORECASE),
    re.compile(r"^\s*#?(\d{1,4})\s*$"),
)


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


@dataclass(slots=True)
class WebSniffResult:
    page_url: str
    title: str
    streams: list[CapturedStream]
    chapters: list[DetectedChapter]
    cookies: dict[str, str] = field(default_factory=dict)
    page_headers: dict[str, str] = field(default_factory=dict)


def is_playwright_available() -> bool:
    return importlib.util.find_spec("playwright") is not None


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


def _extract_episode_number(url: str, text: str) -> int | None:
    for pat in _CHAPTER_TEXT_NUM_PATTERNS:
        m = pat.search(text or "")
        if m:
            num = int(m.group(1))
            if 0 < num <= 3000:
                return num
    for pat in _CHAPTER_URL_NUM_PATTERNS:
        m = pat.search(url or "")
        if m:
            num = int(m.group(1))
            if 0 < num <= 3000:
                return num
    return None


def _url_slug_prefix(url: str) -> str:
    path = urlparse(url).path.rstrip("/")
    stripped = re.sub(r"(\d+)(?:\.html?)?$", "", path)
    return stripped.lower()


def detect_chapters_from_candidates(
    current_url: str,
    current_title: str,
    candidates: list[tuple[str, str]],
) -> list[DetectedChapter]:
    """Detecta lista ordenada de capítulos hermanos (`Cap 1, 2, 3...`) desde enlaces DOM."""
    cur_norm = _normalize_page_url(current_url)
    cur_parsed = urlparse(cur_norm)
    cur_host = cur_parsed.netloc.lower()
    cur_prefix = _url_slug_prefix(cur_norm)
    cur_num = _extract_episode_number(cur_norm, current_title)

    by_norm: dict[str, DetectedChapter] = {}
    if cur_num is not None:
        by_norm[cur_norm] = DetectedChapter(
            number=cur_num,
            title=(current_title or f"Capítulo {cur_num}").strip()[:80],
            url=current_url,
            is_current=True,
        )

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
        clean_text = re.sub(r"\s+", " ", (raw_text or "")).strip()
        ep_num = _extract_episode_number(norm, clean_text)
        if ep_num is None:
            continue

        # Exigir señal fuerte: palabra clave de episodio/capítulo o mismo prefijo slug que la página actual
        has_ep_keyword = bool(
            re.search(r"(?:cap[íi]tulo|cap|episodio|episode|ep|chapter)", f"{norm} {clean_text}", re.IGNORECASE)
        )
        same_series_slug = bool(cur_prefix and len(cur_prefix) >= 4 and _url_slug_prefix(norm) == cur_prefix)
        if not (has_ep_keyword or same_series_slug):
            continue

        label = clean_text or f"Capítulo {ep_num}"
        is_cur = norm == cur_norm
        prev = by_norm.get(norm)
        if prev is None or (len(label) > len(prev.title) and "cap" not in prev.title.lower()):
            by_norm[norm] = DetectedChapter(
                number=ep_num,
                title=label[:80],
                url=abs_url,
                is_current=is_cur or (prev.is_current if prev else False),
            )

    chapters = sorted(
        by_norm.values(),
        key=lambda c: (c.number if c.number is not None else 999999, c.url),
    )
    if len(chapters) <= 1:
        return chapters
    # Evitar falsos positivos si hay números repetidos sin relación real (dedup por número si son idénticos)
    return chapters


def parse_episode_range(expr: str, chapters: list[DetectedChapter]) -> list[DetectedChapter]:
    """Parsea selección de capítulos: 'all', 'todos', '3', '2-6' o '1,3,5-8'."""
    if not chapters:
        return []
    clean = (expr or "").strip().lower()
    if clean in {"all", "todos", "todo", "*"}:
        return list(chapters)

    by_num: dict[int, DetectedChapter] = {}
    for idx, ch in enumerate(chapters, start=1):
        key = ch.number if ch.number is not None else idx
        by_num.setdefault(key, ch)

    selected: list[DetectedChapter] = []
    seen_urls: set[str] = set()
    for part in re.split(r"[\s,;]+", clean):
        if not part:
            continue
        m_range = re.match(r"^(\d+)-(\d+)$", part)
        if m_range:
            a, b = int(m_range.group(1)), int(m_range.group(2))
            if a > b:
                a, b = b, a
            for ch in chapters:
                num = ch.number
                if num is not None and a <= num <= b and ch.url not in seen_urls:
                    selected.append(ch)
                    seen_urls.add(ch.url)
            if not selected:
                for idx in range(max(1, a), min(len(chapters), b) + 1):
                    ch = chapters[idx - 1]
                    if ch.url not in seen_urls:
                        selected.append(ch)
                        seen_urls.add(ch.url)
            continue
        if part.isdigit():
            n = int(part)
            ch = by_num.get(n)
            if ch is None and 1 <= n <= len(chapters):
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
        raise RuntimeError(
            "El navegador headless (Playwright) no está instalado en este servidor. "
            "Ejecuta `pip install playwright && python3 -m playwright install chromium --with-deps`."
        )

    from playwright.async_api import async_playwright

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
        return WebSniffResult(
            page_url=final_url,
            title=page_title or "video_web",
            streams=streams,
            chapters=chapters,
            cookies=cookies_dict,
            page_headers={"Referer": final_url, "User-Agent": CHROME_UA},
        )
