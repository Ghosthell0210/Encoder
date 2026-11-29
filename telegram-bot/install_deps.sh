#!/usr/bin/env bash
set -euo pipefail

# Instalador completo de dependencias del sistema y Python para HydroCompress Bot
# Cubre soporte nativo para .zip, .rar (RAR4/RAR5), .7z, .tar.*, FFmpeg y yt-dlp.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ -f "${SCRIPT_DIR}/telegram-bot/requirements.txt" ]; then
  BOT_DIR="${SCRIPT_DIR}/telegram-bot"
  REQ_FILE="${SCRIPT_DIR}/requirements.txt"
else
  BOT_DIR="${SCRIPT_DIR}"
  REQ_FILE="${SCRIPT_DIR}/requirements.txt"
fi

log() {
  printf '[HydroCompress] %s\n' "$*"
}

warn() {
  printf '[HydroCompress][AVISO] %s\n' "$*" >&2
}

SUDO=""
if [ "$(id -u)" -ne 0 ]; then
  if command -v sudo >/dev/null 2>&1 && sudo -n true >/dev/null 2>&1; then
    SUDO="sudo"
  fi
fi

install_system_packages() {
  if [ "$(id -u)" -ne 0 ] && [ -z "${SUDO}" ]; then
    warn "El contenedor no tiene permisos root/sudo para apt/apk."
    log "Usando instalador rootless automático en ./bin (7zz oficial RAR4/RAR5/7z/ZIP + FFmpeg)..."
    PYTHONPATH="${BOT_DIR}" python3 - <<'PY'
from pathlib import Path
import os
from core.ffmpeg_bootstrap import ensure_7zz, ensure_ffmpeg, ensure_ytdlp

bin_dir = Path(os.environ.get("BIN_DIR", "./bin")).resolve()
exe_7zz = ensure_7zz(bin_dir)
ff, fp = ensure_ffmpeg(bin_dir)
yt = ensure_ytdlp(bin_dir)
print(f"7zz={exe_7zz or 'NO'} | ffmpeg={ff} | ffprobe={fp} | ytdlp={yt or 'NO'}")
PY
    return 0
  fi

  if command -v apt-get >/dev/null 2>&1; then
    export DEBIAN_FRONTEND=noninteractive
    log "Actualizando índices APT e instalando p7zip-full, unrar y herramientas base..."
    ${SUDO} apt-get update -y

    # Intentar habilitar componente non-free / multiverse para 'unrar' completo (RAR5) si está disponible
    if [ -f /etc/apt/sources.list.d/debian.sources ]; then
      if grep -qE '^Components:.*\bmain\b' /etc/apt/sources.list.d/debian.sources && ! grep -q 'non-free' /etc/apt/sources.list.d/debian.sources; then
        ${SUDO} sed -i 's/^Components: main$/Components: main contrib non-free non-free-firmware/' /etc/apt/sources.list.d/debian.sources || true
        ${SUDO} apt-get update -y || true
      fi
    elif [ -f /etc/apt/sources.list ] && ! grep -q 'non-free' /etc/apt/sources.list; then
      ${SUDO} apt-get install -y --no-install-recommends software-properties-common >/dev/null 2>&1 || true
      ${SUDO} sed -i -E 's/ main$/ main contrib non-free/' /etc/apt/sources.list || true
      ${SUDO} apt-get update -y || true
    fi

    ${SUDO} apt-get install -y --no-install-recommends \
      p7zip-full \
      ffmpeg \
      curl \
      git \
      xz-utils \
      ca-certificates

    if ${SUDO} apt-cache show unrar >/dev/null 2>&1; then
      ${SUDO} apt-get install -y --no-install-recommends unrar
    elif ${SUDO} apt-cache show unrar-free >/dev/null 2>&1; then
      warn "Paquete 'unrar' no disponible en APT; instalando 'unrar-free' + descargando '7zz' estático (soporte RAR5 completo)..."
      ${SUDO} apt-get install -y --no-install-recommends unrar-free || true
    fi

    # Asegurar también 7zz estático en ./bin para soporte RAR5 garantizado incluso si p7zip-full es antiguo
    PYTHONPATH="${BOT_DIR}" python3 - <<'PY' || true
from pathlib import Path
from core.ffmpeg_bootstrap import ensure_7zz
ensure_7zz(Path("./bin"))
PY

    ${SUDO} rm -rf /var/lib/apt/lists/* || true

  elif command -v apk >/dev/null 2>&1; then
    log "Instalando p7zip, unrar y ffmpeg vía apk (Alpine)..."
    ${SUDO} apk add --no-cache p7zip ffmpeg curl git xz ca-certificates
    ${SUDO} apk add --no-cache unrar || warn "'unrar' no disponible en apk; usando 7zz estático."
    PYTHONPATH="${BOT_DIR}" python3 - <<'PY' || true
from pathlib import Path
from core.ffmpeg_bootstrap import ensure_7zz
ensure_7zz(Path("./bin"))
PY

  elif command -v dnf >/dev/null 2>&1 || command -v yum >/dev/null 2>&1; then
    PM="dnf"
    command -v dnf >/dev/null 2>&1 || PM="yum"
    log "Instalando p7zip, unrar y ffmpeg vía ${PM}..."
    ${SUDO} "${PM}" install -y p7zip p7zip-plugins curl git xz ca-certificates || true
    ${SUDO} "${PM}" install -y unrar ffmpeg || true
    PYTHONPATH="${BOT_DIR}" python3 - <<'PY' || true
from pathlib import Path
from core.ffmpeg_bootstrap import ensure_7zz
ensure_7zz(Path("./bin"))
PY
  else
    warn "Gestor de paquetes no reconocido; usando instalador rootless en ./bin."
    PYTHONPATH="${BOT_DIR}" python3 - <<'PY'
from pathlib import Path
from core.ffmpeg_bootstrap import ensure_7zz, ensure_ffmpeg
ensure_7zz(Path("./bin"))
ensure_ffmpeg(Path("./bin"))
PY
  fi
}

install_python_deps() {
  if [ ! -f "${REQ_FILE}" ]; then
    warn "No se encontró ${REQ_FILE}; omitiendo pip install."
    return 0
  fi

  log "Instalando dependencias Python desde ${REQ_FILE}..."
  if python3 -m pip install --upgrade --quiet -r "${REQ_FILE}" 2>/dev/null; then
    return 0
  fi
  if python3 -m pip install --upgrade --quiet --prefix "${SCRIPT_DIR}/.local" -r "${REQ_FILE}" 2>/dev/null; then
    return 0
  fi
  if python3 -m pip install --upgrade --quiet --break-system-packages -r "${REQ_FILE}" 2>/dev/null; then
    return 0
  fi
  python3 -m pip install --upgrade --quiet --user -r "${REQ_FILE}"
}

install_playwright_browser() {
  if ! python3 -c "import playwright" >/dev/null 2>&1; then
    return 0
  fi
  log "Configurando directorio persistente para navegador Chromium (Playwright)..."
  export PLAYWRIGHT_BROWSERS_PATH="${SCRIPT_DIR}/bin/ms-playwright"
  mkdir -p "${PLAYWRIGHT_BROWSERS_PATH}"
  
  if [ "$(id -u)" -eq 0 ] || [ -n "${SUDO}" ]; then
    ${SUDO} PLAYWRIGHT_BROWSERS_PATH="${PLAYWRIGHT_BROWSERS_PATH}" python3 -m playwright install chromium --with-deps || \
      PLAYWRIGHT_BROWSERS_PATH="${PLAYWRIGHT_BROWSERS_PATH}" python3 -m playwright install chromium || \
      warn "Aviso: no se pudieron descargar los binarios de Chromium automáticamente."
  else
    PLAYWRIGHT_BROWSERS_PATH="${PLAYWRIGHT_BROWSERS_PATH}" python3 -m playwright install chromium || \
      warn "Aviso: no se pudieron instalar los binarios de Chromium sin root."
  fi
}

install_system_packages
install_python_deps
install_playwright_browser

log "Verificando binarios disponibles:"
for bin_name in 7zz 7z unrar ffmpeg ffprobe git; do
  if command -v "${bin_name}" >/dev/null 2>&1; then
    log "  ✓ ${bin_name}: $(command -v "${bin_name}")"
  elif [ -x "${SCRIPT_DIR}/bin/${bin_name}" ]; then
    log "  ✓ ${bin_name}: ${SCRIPT_DIR}/bin/${bin_name}"
  elif [ -x "${BOT_DIR}/bin/${bin_name}" ]; then
    log "  ✓ ${bin_name}: ${BOT_DIR}/bin/${bin_name}"
  fi
done

log "Instalación completada."
