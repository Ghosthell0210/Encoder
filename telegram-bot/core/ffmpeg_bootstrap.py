"""Instalador automático rootless de FFmpeg y FFprobe para Pelican / Pterodactyl.

El Egg 'Python Generic' (yolks:python_3.11) corre sin permisos root y con
frecuencia no trae ffmpeg preinstalado. Este módulo verifica si existe en PATH
o en ./bin/; si falta, descarga un compilado estático Linux (con libx264,
libx265 y libass) y extrae únicamente ffmpeg y ffprobe en ./bin/.
"""

from __future__ import annotations

import importlib
import importlib.util
import json
import logging
import os
import platform
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import threading
import urllib.request
from pathlib import Path

logger = logging.getLogger("hydrocompress.ffmpeg_bootstrap")

YTDLP_BIN_URL = "https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp"
_YTDLP_LOCK = threading.Lock()
_CURL_CFFI_LOCK = threading.Lock()
_7ZZ_LOCK = threading.Lock()
_LIBTORRENT_LOCK = threading.Lock()
_PLAYWRIGHT_LOCK = threading.Lock()

SEVENZIP_GITHUB_LATEST_API = "https://api.github.com/repos/ip7z/7zip/releases/latest"
SEVENZIP_DOWNLOAD_PAGE = "https://www.7-zip.org/download.html"

SEVENZIP_URLS: dict[str, list[str]] = {
    "x86_64": [
        "https://github.com/ip7z/7zip/releases/download/26.06/7z2606-linux-x64.tar.xz",
        "https://www.7-zip.org/a/7z2301-linux-x64.tar.xz",
    ],
    "aarch64": [
        "https://github.com/ip7z/7zip/releases/download/26.06/7z2606-linux-arm64.tar.xz",
        "https://www.7-zip.org/a/7z2301-linux-arm64.tar.xz",
    ],
}

# Compilados estáticos GPL con libx264, libx265, libass, aac y ffprobe
STATIC_URLS: dict[str, list[str]] = {
    "x86_64": [
        "https://github.com/BtbN/FFmpeg-Builds/releases/download/latest/ffmpeg-master-latest-linux64-gpl.tar.xz",
        "https://johnvansickle.com/ffmpeg/releases/ffmpeg-release-amd64-static.tar.xz",
    ],
    "aarch64": [
        "https://github.com/BtbN/FFmpeg-Builds/releases/download/latest/ffmpeg-master-latest-linuxarm64-gpl.tar.xz",
        "https://johnvansickle.com/ffmpeg/releases/ffmpeg-release-arm64-static.tar.xz",
    ],
}


def _prepend_bin_to_path(bin_dir: Path) -> None:
    bin_str = str(bin_dir.resolve())
    current_path = os.environ.get("PATH", "")
    parts = current_path.split(os.pathsep) if current_path else []
    if bin_str not in parts:
        os.environ["PATH"] = f"{bin_str}{os.pathsep}{current_path}" if current_path else bin_str


def _arch_key() -> str:
    machine = platform.machine().lower()
    if machine in {"x86_64", "amd64"}:
        return "x86_64"
    if machine in {"aarch64", "arm64"}:
        return "aarch64"
    raise RuntimeError(f"Arquitectura Linux no soportada para descarga automática: {machine}")


def _download_with_log(url: str, dest: Path) -> None:
    logger.info("Descargando FFmpeg estático desde: %s", url)
    req = urllib.request.Request(url, headers={"User-Agent": "HydroCompress-Bot/1.0"})
    with urllib.request.urlopen(req, timeout=180) as resp, dest.open("wb") as out:
        total = int(resp.headers.get("Content-Length") or 0)
        downloaded = 0
        last_pct = -10
        while True:
            chunk = resp.read(512 * 1024)
            if not chunk:
                break
            out.write(chunk)
            downloaded += len(chunk)
            if total > 0:
                pct = int((downloaded / total) * 100)
                if pct >= last_pct + 20:
                    logger.info("Descarga FFmpeg: %d%% (%.1f MiB)", pct, downloaded / (1024 * 1024))
                    last_pct = pct


def _extract_binaries(archive_path: Path, bin_dir: Path) -> bool:
    bin_dir.mkdir(parents=True, exist_ok=True)
    found = set()
    with tarfile.open(archive_path, mode="r:*") as tar:
        for member in tar.getmembers():
            if not member.isfile():
                continue
            base = Path(member.name).name
            if base in {"ffmpeg", "ffprobe"}:
                extracted = tar.extractfile(member)
                if extracted is None:
                    continue
                target = bin_dir / base
                with extracted, target.open("wb") as out:
                    shutil.copyfileobj(extracted, out)
                target.chmod(target.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
                found.add(base)
                if found == {"ffmpeg", "ffprobe"}:
                    break
    return found == {"ffmpeg", "ffprobe"}


def ensure_ffmpeg(bin_dir: Path) -> tuple[str, str]:
    """Garantiza que ffmpeg y ffprobe estén disponibles en PATH sin requerir root."""
    _prepend_bin_to_path(bin_dir)

    ff = shutil.which("ffmpeg")
    fp = shutil.which("ffprobe")
    if ff and fp:
        logger.info("FFmpeg listo en: %s", ff)
        return ff, fp

    if platform.system().lower() != "linux":
        raise RuntimeError(
            "FFmpeg/FFprobe no están en PATH. Instálalos manualmente en tu sistema operativo."
        )

    arch = _arch_key()
    bin_dir.mkdir(parents=True, exist_ok=True)
    archive_path = bin_dir / "ffmpeg_static.tar.xz"

    last_error: Exception | None = None
    for url in STATIC_URLS[arch]:
        try:
            _download_with_log(url, archive_path)
            logger.info("Extrayendo ffmpeg y ffprobe en %s ...", bin_dir)
            if _extract_binaries(archive_path, bin_dir):
                break
            raise RuntimeError("El archivo descargado no contenía ffmpeg y ffprobe.")
        except Exception as exc:
            last_error = exc
            logger.warning("Fallo fuente %s: %s", url, exc)
        finally:
            if archive_path.exists():
                archive_path.unlink(missing_ok=True)
    else:
        raise RuntimeError(
            f"No se pudo instalar FFmpeg automáticamente ({last_error}). "
            "Verifica la salida a internet del contenedor o usa una imagen con FFmpeg."
        )

    _prepend_bin_to_path(bin_dir)
    ff = shutil.which("ffmpeg")
    fp = shutil.which("ffprobe")
    if not ff or not fp:
        raise RuntimeError("Error verificando ffmpeg/ffprobe tras la extracción.")

    logger.info("FFmpeg estático instalado automáticamente sin root en: %s", bin_dir)
    return ff, fp


def _local_ytdlp_cmd(local_bin: Path) -> list[str]:
    resolved = str(local_bin.resolve())
    try:
        with local_bin.open("rb") as fp:
            magic = fp.read(4)
        if magic[:2] in {b"#!", b"PK"}:
            return [sys.executable, resolved]
    except OSError:
        pass
    return [resolved]


def _detect_ytdlp(bin_dir: Path) -> list[str] | None:
    if importlib.util.find_spec("yt_dlp") is not None:
        return [sys.executable, "-m", "yt_dlp"]
    local_bin = bin_dir / "yt-dlp"
    if local_bin.is_file():
        return _local_ytdlp_cmd(local_bin)
    exe = shutil.which("yt-dlp")
    if exe:
        return [exe]
    return None


def ensure_ytdlp(bin_dir: Path | None = None) -> list[str] | None:
    """Garantiza que yt-dlp esté disponible (pip o binario zipapp rootless en ./bin)."""
    target_bin = bin_dir or Path("bin")
    _prepend_bin_to_path(target_bin)

    cmd = _detect_ytdlp(target_bin)
    if cmd is not None:
        return cmd

    with _YTDLP_LOCK:
        cmd = _detect_ytdlp(target_bin)
        if cmd is not None:
            return cmd

        logger.info("yt-dlp no encontrado; instalando automáticamente...")
        pip_attempts = [
            [sys.executable, "-m", "pip", "install", "--quiet", "--upgrade", "yt-dlp"],
            [sys.executable, "-m", "pip", "install", "--quiet", "--upgrade", "--prefix", ".local", "yt-dlp"],
            [
                sys.executable,
                "-m",
                "pip",
                "install",
                "--quiet",
                "--upgrade",
                "--break-system-packages",
                "yt-dlp",
            ],
            [sys.executable, "-m", "pip", "install", "--quiet", "--upgrade", "--user", "yt-dlp"],
        ]
        for pip_cmd in pip_attempts:
            try:
                res = subprocess.run(
                    pip_cmd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    timeout=180,
                    check=False,
                )
                if res.returncode == 0:
                    importlib.invalidate_caches()
                    cmd = _detect_ytdlp(target_bin)
                    if cmd is not None:
                        logger.info("yt-dlp instalado automáticamente vía pip.")
                        return cmd
            except Exception as exc:
                logger.debug("Intento pip para yt-dlp falló: %s", exc)

        # Fallback sin pip: zipapp oficial standalone en ./bin/yt-dlp
        try:
            target_bin.mkdir(parents=True, exist_ok=True)
            tmp_path = target_bin / "yt-dlp.tmp"
            final_path = target_bin / "yt-dlp"
            req = urllib.request.Request(
                YTDLP_BIN_URL,
                headers={"User-Agent": "HydroCompress-Bot/1.0"},
            )
            with urllib.request.urlopen(req, timeout=120) as resp, tmp_path.open("wb") as out:
                shutil.copyfileobj(resp, out)
            tmp_path.chmod(tmp_path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
            tmp_path.replace(final_path)
            _prepend_bin_to_path(target_bin)
            logger.info("yt-dlp standalone instalado automáticamente sin root en: %s", final_path)
            return _local_ytdlp_cmd(final_path)
        except Exception as exc:
            logger.warning("No se pudo auto-instalar yt-dlp: %s", exc)
            return None


def has_curl_cffi() -> bool:
    """Indica si curl_cffi está disponible para impersonación TLS anti-Cloudflare."""
    return importlib.util.find_spec("curl_cffi") is not None


def ensure_curl_cffi() -> bool:
    """Instala automáticamente curl-cffi sin root si falta en el entorno."""
    if has_curl_cffi():
        return True

    with _CURL_CFFI_LOCK:
        if has_curl_cffi():
            return True

        logger.info("curl-cffi no encontrado; instalando automáticamente para bypass TLS...")
        pip_attempts = [
            [sys.executable, "-m", "pip", "install", "--quiet", "--upgrade", "curl-cffi"],
            [sys.executable, "-m", "pip", "install", "--quiet", "--upgrade", "--prefix", ".local", "curl-cffi"],
            [
                sys.executable,
                "-m",
                "pip",
                "install",
                "--quiet",
                "--upgrade",
                "--break-system-packages",
                "curl-cffi",
            ],
            [sys.executable, "-m", "pip", "install", "--quiet", "--upgrade", "--user", "curl-cffi"],
        ]
        for pip_cmd in pip_attempts:
            try:
                res = subprocess.run(
                    pip_cmd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    timeout=180,
                    check=False,
                )
                if res.returncode == 0:
                    importlib.invalidate_caches()
                    if has_curl_cffi():
                        logger.info("curl-cffi instalado automáticamente vía pip.")
                        return True
            except Exception as exc:
                logger.debug("Intento pip para curl-cffi falló: %s", exc)

        logger.warning(
            "No se pudo auto-instalar curl-cffi; el bypass TLS anti-Cloudflare quedará limitado."
        )
        return False


def _detect_7zz(bin_dir: Path) -> str | None:
    _prepend_bin_to_path(bin_dir)
    for name in ("7zz", "7zzs", "7z"):
        local = bin_dir / name
        if local.is_file():
            return str(local.resolve())
        exe = shutil.which(name)
        if exe:
            return exe
    return None


def _discover_7zz_urls(arch: str) -> list[str]:
    """Descubre URLs vigentes de 7-Zip Linux (GitHub latest + 7-zip.org + respaldos verificados)."""
    suffix = "linux-x64.tar.xz" if arch == "x86_64" else "linux-arm64.tar.xz"
    candidates: list[str] = []

    # 1. API oficial de GitHub ip7z/7zip (mantiene todas las versiones y la última estable)
    try:
        req = urllib.request.Request(
            SEVENZIP_GITHUB_LATEST_API,
            headers={
                "User-Agent": "HydroCompress-Bot/1.0",
                "Accept": "application/vnd.github+json",
            },
        )
        with urllib.request.urlopen(req, timeout=12) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="replace"))
        for asset in data.get("assets", []):
            name = str(asset.get("name") or "")
            dl_url = str(asset.get("browser_download_url") or "")
            if name.endswith(suffix) and dl_url.startswith("https://"):
                candidates.append(dl_url)
    except Exception as exc:
        logger.debug("No se pudo consultar GitHub releases de 7-Zip: %s", exc)

    # 2. Página oficial 7-zip.org/download.html
    try:
        req = urllib.request.Request(
            SEVENZIP_DOWNLOAD_PAGE,
            headers={"User-Agent": "HydroCompress-Bot/1.0"},
        )
        with urllib.request.urlopen(req, timeout=12) as resp:
            html = resp.read(200_000).decode("utf-8", errors="ignore")
        for rel in re.findall(rf'a/7z[^"\']*{re.escape(suffix)}', html):
            candidates.append(f"https://www.7-zip.org/{rel.lstrip('/')}")
    except Exception as exc:
        logger.debug("No se pudo consultar 7-zip.org/download.html: %s", exc)

    # 3. Respaldos estáticos verificados
    candidates.extend(SEVENZIP_URLS.get(arch, ()))

    # Deduplicar manteniendo prioridad
    unique: list[str] = []
    seen: set[str] = set()
    for url in candidates:
        if url not in seen:
            seen.add(url)
            unique.append(url)
    return unique


def ensure_7zz(bin_dir: Path | None = None) -> str | None:
    """Garantiza 7zz estático en ./bin sin requerir root (soporta RAR4/RAR5, 7z, ZIP, TAR)."""
    target_bin = bin_dir or Path("bin")
    exe = _detect_7zz(target_bin)
    if exe:
        return exe

    if platform.system().lower() != "linux":
        return None

    with _7ZZ_LOCK:
        exe = _detect_7zz(target_bin)
        if exe:
            return exe

        try:
            arch = _arch_key()
        except RuntimeError:
            return None

        target_bin.mkdir(parents=True, exist_ok=True)
        archive_path = target_bin / "7zz_static.tar.xz"
        final_bin = target_bin / "7zz"

        for url in _discover_7zz_urls(arch):
            try:
                logger.info("Descargando 7-Zip estático (RAR/7z) desde: %s", url)
                req = urllib.request.Request(url, headers={"User-Agent": "HydroCompress-Bot/1.0"})
                with urllib.request.urlopen(req, timeout=120) as resp, archive_path.open("wb") as out:
                    shutil.copyfileobj(resp, out)

                extracted_ok = False
                with tarfile.open(archive_path, mode="r:*") as tar:
                    members = [m for m in tar.getmembers() if m.isfile()]
                    # Preferir compilado completamente estático 7zzs sobre 7zz
                    members.sort(key=lambda m: 0 if Path(m.name).name == "7zzs" else 1)
                    for member in members:
                        base = Path(member.name).name
                        if base in {"7zzs", "7zz"}:
                            src_fp = tar.extractfile(member)
                            if src_fp is None:
                                continue
                            tmp_bin = target_bin / "7zz.tmp"
                            with src_fp, tmp_bin.open("wb") as out:
                                shutil.copyfileobj(src_fp, out)
                            tmp_bin.chmod(tmp_bin.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
                            tmp_bin.replace(final_bin)
                            extracted_ok = True
                            break
                if extracted_ok:
                    _prepend_bin_to_path(target_bin)
                    logger.info("7zz estático instalado automáticamente sin root en: %s", final_bin)
                    return str(final_bin.resolve())
            except Exception as exc:
                logger.warning("Fallo instalando 7zz desde %s: %s", url, exc)
            finally:
                archive_path.unlink(missing_ok=True)

        return None


def has_libtorrent() -> bool:
    """Indica si libtorrent está disponible para descargas magnet / .torrent."""
    return importlib.util.find_spec("libtorrent") is not None


def ensure_libtorrent() -> bool:
    """Instala automáticamente libtorrent vía pip sin root si falta en el entorno."""
    if has_libtorrent():
        return True

    with _LIBTORRENT_LOCK:
        if has_libtorrent():
            return True

        logger.info("libtorrent no encontrado; instalando automáticamente para magnet/torrent...")
        pip_attempts = [
            [sys.executable, "-m", "pip", "install", "--quiet", "--upgrade", "libtorrent"],
            [sys.executable, "-m", "pip", "install", "--quiet", "--upgrade", "--prefix", ".local", "libtorrent"],
            [
                sys.executable,
                "-m",
                "pip",
                "install",
                "--quiet",
                "--upgrade",
                "--break-system-packages",
                "libtorrent",
            ],
            [sys.executable, "-m", "pip", "install", "--quiet", "--upgrade", "--user", "libtorrent"],
        ]
        for pip_cmd in pip_attempts:
            try:
                res = subprocess.run(
                    pip_cmd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    timeout=180,
                    check=False,
                )
                if res.returncode == 0:
                    importlib.invalidate_caches()
                    if has_libtorrent():
                        logger.info("libtorrent instalado automáticamente vía pip.")
                        return True
            except Exception as exc:
                logger.debug("Intento pip para libtorrent falló: %s", exc)

        logger.warning("No se pudo auto-instalar libtorrent; magnet/torrent requerirá instalar libtorrent.")
        return False


def has_playwright() -> bool:
    """Indica si la librería playwright está importable en el entorno Python."""
    return importlib.util.find_spec("playwright") is not None


def has_playwright_chromium() -> bool:
    """Indica si el binario de Chromium está instalado en la ruta de Playwright."""
    if not has_playwright():
        return False
    pw_path = Path(os.environ.get("PLAYWRIGHT_BROWSERS_PATH") or ("/home/container/.playwright" if Path("/home/container").exists() else str(Path(__file__).resolve().parent.parent / ".playwright")))
    if not pw_path.exists():
        return False
    for candidate in pw_path.rglob("chrome"):
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return True
    return any(pw_path.glob("chromium*"))


def ensure_playwright() -> bool:
    """Instala automáticamente la librería playwright vía pip sin root si falta en el entorno."""
    if has_playwright():
        return True

    with _PLAYWRIGHT_LOCK:
        if has_playwright():
            return True

        logger.info("Playwright no encontrado; instalando automáticamente vía pip...")
        pip_attempts = [
            [sys.executable, "-m", "pip", "install", "--quiet", "--upgrade", "playwright"],
            [sys.executable, "-m", "pip", "install", "--quiet", "--upgrade", "--prefix", ".local", "playwright"],
            [
                sys.executable,
                "-m",
                "pip",
                "install",
                "--quiet",
                "--upgrade",
                "--break-system-packages",
                "playwright",
            ],
            [sys.executable, "-m", "pip", "install", "--quiet", "--upgrade", "--user", "playwright"],
        ]
        for pip_cmd in pip_attempts:
            try:
                res = subprocess.run(
                    pip_cmd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    timeout=240,
                    check=False,
                )
                if res.returncode == 0:
                    importlib.invalidate_caches()
                    if has_playwright():
                        logger.info("Playwright instalado automáticamente vía pip.")
                        return True
            except Exception as exc:
                logger.debug("Intento pip para playwright falló: %s", exc)

        logger.warning("No se pudo auto-instalar playwright.")
        return False


def ensure_playwright_chromium() -> bool:
    """Verifica e instala Chromium en PLAYWRIGHT_BROWSERS_PATH evitando errores de espacio en /tmp."""
    if not ensure_playwright():
        return False
    if has_playwright_chromium():
        return True

    with _PLAYWRIGHT_LOCK:
        if has_playwright_chromium():
            return True

        pw_base = Path("/home/container") if Path("/home/container").exists() else Path(__file__).resolve().parent.parent
        pw_dir = Path(os.environ.get("PLAYWRIGHT_BROWSERS_PATH") or str(pw_base / ".playwright"))
        tmp_dir = Path(os.environ.get("TMPDIR") or str(pw_base / "tmp"))
        pw_dir.mkdir(parents=True, exist_ok=True)
        tmp_dir.mkdir(parents=True, exist_ok=True)

        logger.info("Instalando Chromium para Playwright en %s (TMPDIR=%s)...", pw_dir, tmp_dir)
        env = os.environ.copy()
        env["PLAYWRIGHT_BROWSERS_PATH"] = str(pw_dir)
        env["TMPDIR"] = str(tmp_dir)
        try:
            res = subprocess.run(
                [sys.executable, "-m", "playwright", "install", "chromium"],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=360,
                check=False,
                env=env,
            )
            if res.returncode == 0 or has_playwright_chromium():
                logger.info("Chromium headless instalado con éxito en %s.", pw_dir)
                return True
            err_msg = res.stderr.decode("utf-8", errors="replace").strip()
            logger.warning("Instalación de Chromium falló: %s", err_msg[:250])
        except Exception as exc:
            logger.warning("Error ejecutando playwright install chromium: %s", exc)

        return has_playwright_chromium()

