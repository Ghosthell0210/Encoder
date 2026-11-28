#!/usr/bin/env bash
set -euo pipefail

# Lanzador raíz: ejecuta el instalador completo de dependencias (p7zip-full, unrar, ffmpeg y Python)
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec bash "${SCRIPT_DIR}/telegram-bot/install_deps.sh" "$@"
