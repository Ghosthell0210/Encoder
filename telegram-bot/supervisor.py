"""Supervisor externo de proceso para Auto-Reparación (sin dependencias externas).

Ejecuta bot.py como subproceso vigilado:
  - Si bot.py sale con código 0 (apagado limpio / Ctrl+C), el supervisor termina.
  - Si bot.py sale con código 42 (reinicio limpio tras /update), relanza al instante.
  - Si bot.py cae por cualquier otro error/señal, guarda el detalle en data/last_crash.json,
    espera con backoff exponencial y reinicia automáticamente sin intervención humana.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

RESTART_EXIT_CODE = 42
STABLE_UPTIME_RESET_SEC = 120.0
BASE_BACKOFF_SEC = 3.0
MAX_BACKOFF_SEC = 60.0

_BASE_DIR = Path(__file__).resolve().parent
_DATA_DIR = Path(os.getenv("DATA_DIR", str(_BASE_DIR / "data"))).resolve()
_CRASH_MARKER = _DATA_DIR / "last_crash.json"
_BOT_LOG = _DATA_DIR / "bot.log"

_active_child: subprocess.Popen[bytes] | None = None
_stop_requested = False


def _handle_stop_signal(signum: int, _frame: object) -> None:
    global _stop_requested
    _stop_requested = True
    if _active_child is not None and _active_child.poll() is None:
        try:
            _active_child.send_signal(signum)
        except Exception:
            _active_child.terminate()


def _read_last_error_tail() -> str:
    if not _BOT_LOG.is_file():
        return ""
    try:
        lines = _BOT_LOG.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return ""
    for line in reversed(lines[-40:]):
        if "| ERROR" in line or "| CRITICAL" in line or "Traceback" in line or "Error" in line:
            return line.strip()[-320:]
    return lines[-1].strip()[-320:] if lines else ""


def _write_crash_marker(exit_code: int, downtime_sec: float, process_restarts: int, reason: str) -> None:
    try:
        _DATA_DIR.mkdir(parents=True, exist_ok=True)
        payload = {
            "exit_code": exit_code,
            "downtime_sec": round(downtime_sec, 2),
            "process_restarts": process_restarts,
            "reason": reason,
            "recorded_at": time.time(),
        }
        _CRASH_MARKER.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    except OSError as exc:
        print(f"[Supervisor] No se pudo escribir last_crash.json: {exc}", flush=True)


def run_supervisor() -> int:
    global _active_child
    signal.signal(signal.SIGTERM, _handle_stop_signal)
    signal.signal(signal.SIGINT, _handle_stop_signal)

    bot_script = _BASE_DIR / "bot.py"
    if not bot_script.is_file():
        print(f"[Supervisor] No se encontró {bot_script}", file=sys.stderr, flush=True)
        return 1

    env = os.environ.copy()
    env["HYDROCOMPRESS_SUPERVISED"] = "1"

    consecutive_crashes = 0
    total_crash_restarts = 0

    while not _stop_requested:
        started_at = time.time()
        print("[Supervisor] Iniciando bot.py bajo vigilancia de Auto-Reparación...", flush=True)
        _active_child = subprocess.Popen(
            [sys.executable, str(bot_script), *sys.argv[1:]],
            cwd=str(_BASE_DIR),
            env=env,
        )
        exit_code = _active_child.wait()
        _active_child = None
        uptime = time.time() - started_at

        if _stop_requested or exit_code == 0:
            print(f"[Supervisor] Apagado limpio detectado (código {exit_code}).", flush=True)
            return 0

        if exit_code == RESTART_EXIT_CODE:
            print("[Supervisor] Reinicio solicitado por /update; relanzando al instante...", flush=True)
            consecutive_crashes = 0
            continue

        # Caída anormal detectada
        if uptime >= STABLE_UPTIME_RESET_SEC:
            consecutive_crashes = 1
        else:
            consecutive_crashes += 1

        total_crash_restarts += 1
        delay = min(MAX_BACKOFF_SEC, BASE_BACKOFF_SEC * (2 ** max(0, consecutive_crashes - 1)))
        reason = _read_last_error_tail() or f"El proceso terminó con código {exit_code}"
        _write_crash_marker(
            exit_code=exit_code,
            downtime_sec=delay,
            process_restarts=total_crash_restarts,
            reason=reason,
        )
        print(
            f"[Supervisor] Caída detectada (código={exit_code}, uptime={uptime:.1f}s). "
            f"Auto-reparando en {delay:.0f}s (reinicio #{total_crash_restarts})...",
            flush=True,
        )

        deadline = time.time() + delay
        while not _stop_requested and time.time() < deadline:
            time.sleep(0.25)

    return 0


if __name__ == "__main__":
    raise SystemExit(run_supervisor())
