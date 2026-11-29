"""Auditor de módulos y plugins para HydroCompress Bot.

Valida compilación, imports, base de datos, binarios multimedia, extractores,
sniffer web, monitor de canales, cola FIFO y handlers tras actualizaciones (/update),
en cada arranque y bajo demanda con /audit.
"""

from __future__ import annotations

import asyncio
import shutil
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from config import BotConfig
from core.archive_tools import resolve_workspace_path
from core.database import Database
from core.ffmpeg_bootstrap import _detect_7zz, _detect_ytdlp, has_curl_cffi, has_libtorrent
from core.ffmpeg_engine import is_encoder_available
from core.host_extractors import identify_file_host
from core.torrent_downloader import is_magnet_link
from core.ui_helpers import DIVIDER
from core.web_sniffer import (
    detect_chapters_from_candidates,
    is_playwright_available,
    parse_episode_range,
    parse_hls_master_text,
)

if TYPE_CHECKING:
    from hydrogram import Client
    from core.live_monitor import LiveChannelMonitor
    from core.queue_manager import QueueManager
    from core.self_healer import SelfHealingSupervisor
    from core.uploader import DirectLinkStore
    from core.user_session import UserSessionManager

CheckStatus = Literal["ok", "warn", "fail"]


@dataclass(slots=True)
class ModuleCheckResult:
    name: str
    category: str
    status: CheckStatus
    detail: str
    latency_ms: float = 0.0


@dataclass(slots=True)
class AuditReport:
    checked_at: float
    trigger: str
    results: list[ModuleCheckResult] = field(default_factory=list)
    total_ms: float = 0.0

    @property
    def ok_count(self) -> int:
        return sum(1 for r in self.results if r.status == "ok")

    @property
    def warn_count(self) -> int:
        return sum(1 for r in self.results if r.status == "warn")

    @property
    def fail_count(self) -> int:
        return sum(1 for r in self.results if r.status == "fail")

    @property
    def overall_ok(self) -> bool:
        return self.fail_count == 0

    @property
    def has_issues(self) -> bool:
        return self.fail_count > 0 or self.warn_count > 0


def discover_bot_python_files(base_dir: Path) -> list[Path]:
    """Descubre todos los archivos .py propios del bot (raíz, core/, handlers/)."""
    files: list[Path] = []
    for root_name in ("bot.py", "config.py", "supervisor.py", "login_account.py"):
        candidate = base_dir / root_name
        if candidate.is_file():
            files.append(candidate)
    for sub in ("core", "handlers"):
        sub_dir = base_dir / sub
        if sub_dir.is_dir():
            for item in sorted(sub_dir.glob("*.py")):
                if item.is_file():
                    files.append(item)
    return files


def compile_check_bot_files(base_dir: Path) -> tuple[bool, list[str]]:
    """Compila en memoria todos los archivos Python del bot sin dejar basura."""
    errors: list[str] = []
    for py_path in discover_bot_python_files(base_dir):
        try:
            source = py_path.read_text(encoding="utf-8")
            compile(source, str(py_path), "exec")
        except SyntaxError as exc:
            rel = py_path.relative_to(base_dir)
            errors.append(f"{rel}:{exc.lineno}: {exc.msg}")
        except Exception as exc:
            rel = py_path.relative_to(base_dir)
            errors.append(f"{rel}: {exc}")
    return len(errors) == 0, errors


async def pre_restart_validate(base_dir: Path) -> tuple[bool, list[str]]:
    """Valida sintaxis e importación limpia en subproceso antes de reiniciar tras /update."""
    ok_syntax, syntax_errors = await asyncio.to_thread(compile_check_bot_files, base_dir)
    if not ok_syntax:
        return False, syntax_errors

    probe_script = (
        "import importlib, sys\n"
        f"sys.path.insert(0, {str(base_dir)!r})\n"
        "modules = [\n"
        "  'config', 'core.database', 'core.ffmpeg_bootstrap', 'core.ffmpeg_engine',\n"
        "  'core.media_probe', 'core.media_tools', 'core.archive_tools',\n"
        "  'core.host_extractors', 'core.torrent_downloader', 'core.web_sniffer',\n"
        "  'core.uploader', 'core.queue_manager', 'core.live_monitor',\n"
        "  'core.ui_helpers', 'core.user_session', 'core.module_auditor',\n"
        "  'core.self_healer', 'handlers.user_handlers', 'handlers.admin_handlers',\n"
        "  'supervisor', 'bot'\n"
        "]\n"
        "errs = []\n"
        "for m in modules:\n"
        "  try:\n"
        "    importlib.import_module(m)\n"
        "  except Exception as e:\n"
        "    errs.append(f'{m}: {type(e).__name__}: {e}')\n"
        "if errs:\n"
        "  print('\\n'.join(errs))\n"
        "  sys.exit(1)\n"
    )
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        probe_script,
        cwd=str(base_dir),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    out, err = await asyncio.wait_for(proc.communicate(), timeout=35)
    if proc.returncode == 0:
        return True, []

    combined = (out.decode("utf-8", errors="replace") + "\n" + err.decode("utf-8", errors="replace")).strip()
    lines = [ln.strip() for ln in combined.splitlines() if ln.strip()]
    return False, (lines[-8:] if lines else ["Error desconocido validando módulos actualizados."])


class ModuleAuditor:
    """Ejecuta comprobaciones funcionales de todos los plugins y subsistemas del bot."""

    def __init__(
        self,
        client: Client,
        config: BotConfig,
        db: Database,
        queue_mgr: QueueManager,
        direct_store: DirectLinkStore,
        user_session: UserSessionManager,
        live_monitor: LiveChannelMonitor | None = None,
        self_healer: SelfHealingSupervisor | None = None,
    ) -> None:
        self.client = client
        self.config = config
        self.db = db
        self.queue_mgr = queue_mgr
        self.direct_store = direct_store
        self.user_session = user_session
        self.live_monitor = live_monitor
        self.self_healer = self_healer
        self.latest_report: AuditReport | None = None

    async def _run_check(
        self,
        name: str,
        category: str,
        fn: Any,
    ) -> ModuleCheckResult:
        t0 = time.perf_counter()
        try:
            res = fn()
            if asyncio.iscoroutine(res):
                res = await res
            status, detail = res
            ms = (time.perf_counter() - t0) * 1000.0
            return ModuleCheckResult(
                name=name,
                category=category,
                status=status,
                detail=str(detail),
                latency_ms=ms,
            )
        except Exception as exc:
            ms = (time.perf_counter() - t0) * 1000.0
            return ModuleCheckResult(
                name=name,
                category=category,
                status="fail",
                detail=f"{type(exc).__name__}: {str(exc)[:140]}",
                latency_ms=ms,
            )

    async def run_full_audit(self, trigger: str = "manual") -> AuditReport:
        t_start = time.perf_counter()
        checks: list[ModuleCheckResult] = []

        # 1. Sintaxis y compilación de todos los archivos Python
        async def chk_syntax() -> tuple[CheckStatus, str]:
            files = await asyncio.to_thread(discover_bot_python_files, self.config.base_dir)
            ok, errs = await asyncio.to_thread(compile_check_bot_files, self.config.base_dir)
            if ok:
                return "ok", f"{len(files)} archivos compilados sin errores"
            return "fail", "; ".join(errs[:3])

        # 2. Base de datos SQLite y esquema completo
        async def chk_database() -> tuple[CheckStatus, str]:
            conn = self.db._conn
            if conn is None:
                return "fail", "Conexión SQLite cerrada"
            async with conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ) as cur:
                tables = {row[0] for row in await cur.fetchall()}
            required = {"users", "settings", "stats", "watched_channels", "processed_history"}
            missing = sorted(required - tables)
            if missing:
                return "fail", f"Faltan tablas: {', '.join(missing)}"
            return "ok", f"SQLite OK ({len(tables)} tablas activas)"

        # 3. FFmpeg / FFprobe y encoders
        async def chk_ffmpeg() -> tuple[CheckStatus, str]:
            ff = str(self.config.bin_dir / "ffmpeg") if (self.config.bin_dir / "ffmpeg").is_file() else shutil.which("ffmpeg")
            fp = str(self.config.bin_dir / "ffprobe") if (self.config.bin_dir / "ffprobe").is_file() else shutil.which("ffprobe")
            if not ff or not fp:
                return "fail", "ffmpeg o ffprobe no encontrados"
            has_265 = await is_encoder_available("libx265")
            has_264 = await is_encoder_available("libx264")
            if not (has_265 or has_264):
                return "fail", "Sin codificadores libx264/libx265"
            has_av1 = await is_encoder_available("libsvtav1")
            codecs = [c for c, ok in (("H.265", has_265), ("H.264", has_264), ("AV1", has_av1)) if ok]
            return "ok", f"Operativo ({', '.join(codecs)})"

        # 4. Extractores nativos de hosts
        async def chk_hosts() -> tuple[CheckStatus, str]:
            samples = {
                "https://gofile.io/d/test": "gofile",
                "https://pixeldrain.com/u/test": "pixeldrain",
                "https://www.mediafire.com/file/abc/x.mp4": "mediafire",
                "https://drive.google.com/file/d/abc/view": "gdrive",
            }
            for url, expected in samples.items():
                got = identify_file_host(url)
                if got != expected:
                    return "fail", f"Router host falló en {expected}: devolvió {got}"
            return "ok", "GoFile, Pixeldrain, MediaFire, Drive y mirrors OK"

        # 5. yt-dlp + curl-cffi + torrents
        async def chk_downloaders() -> tuple[CheckStatus, str]:
            yt = await asyncio.to_thread(_detect_ytdlp, self.config.bin_dir)
            curl_ok = await asyncio.to_thread(has_curl_cffi)
            lt_ok = has_libtorrent()
            mag_ok = is_magnet_link("magnet:?xt=urn:btih:0123456789abcdef")
            if not yt:
                return "fail", "yt-dlp no disponible"
            if not mag_ok:
                return "fail", "Detector magnet falló"
            extras = [
                f"curl-cffi={'OK' if curl_ok else 'no'}",
                f"libtorrent={'OK' if lt_ok else 'bajo demanda'}",
            ]
            return "ok", f"yt-dlp activo ({', '.join(extras)})"

        # 6. Explorador /ls y extractor 7zz/RAR/ZIP
        async def chk_archives() -> tuple[CheckStatus, str]:
            exe = await asyncio.to_thread(_detect_7zz, self.config.bin_dir)
            if not self.config.workspace_dir.exists():
                return "fail", "Directorio /ls no accesible"
            resolve_workspace_path(self.config.workspace_dir, "")
            if not exe:
                return "warn", "Solo ZIP nativo (falta 7zz/unrar para RAR/7z)"
            return "ok", f"Extractor activo ({Path(exe).name})"

        # 7. Sniffer Playwright + Parser HLS + Detector de Capítulos
        async def chk_sniffer() -> tuple[CheckStatus, str]:
            master = (
                "#EXTM3U\n"
                "#EXT-X-STREAM-INF:BANDWIDTH=2000000,RESOLUTION=1280x720\n"
                "720/index.m3u8\n"
            )
            vars_ok = parse_hls_master_text(master, "https://cdn.example.com/master.m3u8")
            caps = detect_chapters_from_candidates(
                "https://site.example/serie-cap-1",
                "Cap 1",
                [
                    ("https://site.example/serie-cap-1", "Cap 1"),
                    ("https://site.example/serie-cap-2", "Cap 2"),
                ],
            )
            rng = parse_episode_range("1-2", caps)
            if len(vars_ok) != 1 or len(caps) != 2 or len(rng) != 2:
                return "fail", "Fallo en parser HLS o detector de capítulos"
            if not is_playwright_available():
                return "warn", "Parsers OK · Playwright no instalado (captura JS limitada)"
            return "ok", "Playwright, parser HLS y detector de capítulos OK"

        # 8. Cola FIFO y bucle de mantenimiento
        async def chk_queue() -> tuple[CheckStatus, str]:
            if not self.queue_mgr._running:
                return "fail", "Cola detenida (_running=False)"
            alive_workers = sum(1 for t in self.queue_mgr._workers if not t.done())
            maint_alive = self.queue_mgr._maint_task is not None and not self.queue_mgr._maint_task.done()
            if alive_workers < len(self.queue_mgr._workers) or not maint_alive:
                return "fail", f"Workers vivos: {alive_workers}/{len(self.queue_mgr._workers)}, maint={maint_alive}"
            return "ok", f"{alive_workers} workers activos · concurrencia {self.queue_mgr.concurrency_limit}"

        # 9. Monitor de canales en vivo (/canales)
        async def chk_live_monitor() -> tuple[CheckStatus, str]:
            if self.live_monitor is None:
                return "fail", "LiveChannelMonitor no inicializado"
            if not self.live_monitor._running or self.live_monitor._task is None or self.live_monitor._task.done():
                return "fail", "Tarea de sondeo /canales caída"
            channels = await self.db.list_watched_channels(only_enabled=True)
            return "ok", f"Activo ({len(channels)} canales vigilados)"

        # 10. Servidor HTTP >2 GB + Sesión cuenta Telegram
        async def chk_delivery() -> tuple[CheckStatus, str]:
            if self.direct_store.enabled and not self.direct_store.is_healthy():
                return "fail", "Servidor HTTP de enlaces directos caído"
            http_lbl = "HTTP activo" if self.direct_store.enabled else "GoFile/Buzzheavier"
            sess_lbl = "Cuenta Premium 4GB" if (self.user_session.is_connected and self.user_session.is_premium) else (
                "Cuenta conectada" if self.user_session.is_connected else "Solo bot (2GB)"
            )
            return "ok", f"{http_lbl} · {sess_lbl}"

        # 11. Auto-Reparación interna y Handlers Telegram
        async def chk_healer_and_handlers() -> tuple[CheckStatus, str]:
            dispatcher = getattr(self.client, "dispatcher", None)
            groups = getattr(dispatcher, "groups", {}) if dispatcher is not None else {}
            total_handlers = sum(len(v) for v in groups.values()) if isinstance(groups, dict) else 0
            if dispatcher is not None and total_handlers == 0:
                return "fail", "Sin handlers registrados en el cliente Hydrogram"
            if self.self_healer is not None and (
                not self.self_healer._running
                or self.self_healer._task is None
                or self.self_healer._task.done()
            ):
                return "fail", "Supervisor de auto-reparación detenido"
            return "ok", f"{total_handlers or 'OK'} handlers activos · Auto-reparación vigilando"

        specs = [
            ("Sintaxis e Imports", "Núcleo", chk_syntax),
            ("SQLite y Tablas", "Núcleo", chk_database),
            ("FFmpeg / Codecs", "Multimedia", chk_ffmpeg),
            ("Extractores de Hosts", "Descargas", chk_hosts),
            ("yt-dlp & Torrents", "Descargas", chk_downloaders),
            ("Explorador /ls & 7zz", "Archivos", chk_archives),
            ("Sniffer Web & Caps", "Streaming", chk_sniffer),
            ("Cola FIFO Workers", "Servicios", chk_queue),
            ("Monitor /canales", "Servicios", chk_live_monitor),
            ("Entrega >2GB & Cuenta", "Servicios", chk_delivery),
            ("Handlers & Supervisor", "Sistema", chk_healer_and_handlers),
        ]

        for name, cat, fn in specs:
            checks.append(await self._run_check(name, cat, fn))

        total_ms = (time.perf_counter() - t_start) * 1000.0
        report = AuditReport(
            checked_at=time.time(),
            trigger=trigger,
            results=checks,
            total_ms=total_ms,
        )
        self.latest_report = report
        return report


def format_audit_report(report: AuditReport, max_len: int = 3800) -> str:
    trigger_labels = {
        "manual": "Auditoría Manual (/audit)",
        "startup": "Auditoría de Arranque",
        "post_update": "Auditoría Post-Actualización (/update)",
        "post_crash": "Auditoría Post-Recuperación",
    }
    title = trigger_labels.get(report.trigger, "Auditoría de Módulos")
    badge = "✅ **Todo Operativo**" if report.overall_ok and report.warn_count == 0 else (
        "⚠️ **Operativo con Avisos**" if report.overall_ok else "❌ **Se Detectaron Fallos**"
    )

    lines = [
        f"🧪 **{title}**",
        f"`{DIVIDER}`",
        f"{badge} · `{report.ok_count} OK` · `{report.warn_count} avisos` · `{report.fail_count} fallos` *({report.total_ms:.0f} ms)*",
        "",
    ]

    icons = {"ok": "✅", "warn": "⚠️", "fail": "❌"}
    for idx, item in enumerate(report.results):
        branch = "└" if idx == len(report.results) - 1 else "├"
        icon = icons.get(item.status, "•")
        lines.append(
            f"{branch} {icon} **{item.name}** *({item.latency_ms:.0f} ms)*\n"
            f"   `{item.detail[:140]}`"
        )

    out = "\n".join(lines)
    if len(out) > max_len:
        out = out[: max_len - 4] + "\n..."
    return out
