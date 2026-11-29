"""Supervisor interno de Auto-Reparación para HydroCompress Bot.

Vigila tareas críticas en segundo plano (workers de la cola FIFO, mantenimiento,
monitor de canales en vivo, servidor de enlaces directos y sesión de cuenta) y las
reinicia automáticamente si caen, notificando al dueño en Telegram.
También gestiona avisos de recuperación tras caídas del proceso completo.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from config import BotConfig
from core.database import Database
from core.ui_helpers import DIVIDER, human_duration

if TYPE_CHECKING:
    from hydrogram import Client
    from core.live_monitor import LiveChannelMonitor
    from core.module_auditor import ModuleAuditor
    from core.queue_manager import QueueManager
    from core.uploader import DirectLinkStore
    from core.user_session import UserSessionManager

logger = logging.getLogger("hydrocompress.self_healer")

RESTART_EXIT_CODE = 42


def crash_marker_path(data_dir: Path) -> Path:
    return data_dir / "last_crash.json"


def read_and_clear_crash_marker(data_dir: Path) -> dict[str, Any] | None:
    path = crash_marker_path(data_dir)
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            data = None
    except Exception:
        data = None
    with contextlib.suppress(OSError):
        path.unlink(missing_ok=True)
    return data


@dataclass(slots=True)
class SelfHealingStats:
    started_at: float = field(default_factory=time.time)
    internal_restarts: int = 0
    process_restarts: int = 0
    subsystem_restarts: dict[str, int] = field(default_factory=dict)
    last_event_summary: str = ""
    last_event_at: float = 0.0


class SelfHealingSupervisor:
    """Supervisa subsistemas internos y notifica al dueño ante cada recuperación."""

    def __init__(
        self,
        client: Client,
        config: BotConfig,
        db: Database,
        queue_mgr: QueueManager,
        direct_store: DirectLinkStore,
        user_session: UserSessionManager,
        live_monitor: LiveChannelMonitor | None = None,
        check_interval_sec: float = 10.0,
    ) -> None:
        self.client = client
        self.config = config
        self.db = db
        self.queue_mgr = queue_mgr
        self.direct_store = direct_store
        self.user_session = user_session
        self.live_monitor = live_monitor
        self.check_interval_sec = max(5.0, float(check_interval_sec))

        self._running = False
        self._task: asyncio.Task[None] | None = None
        self.stats = SelfHealingStats()
        self._last_heal_attempt: dict[str, float] = {}
        self._consecutive_failures: dict[str, int] = {}
        self._last_loop_alert_at: float = 0.0

    def install_loop_exception_handler(self, loop: asyncio.AbstractEventLoop) -> None:
        previous_handler = loop.get_exception_handler()

        def _handler(target_loop: asyncio.AbstractEventLoop, context: dict[str, Any]) -> None:
            exc = context.get("exception")
            msg = str(context.get("message") or "Excepción asíncrona no controlada")
            if exc is not None:
                logger.error("Excepción global en event loop (%s): %s", msg, exc, exc_info=exc)
            else:
                logger.error("Error global en event loop: %s", msg)

            now = time.time()
            if self._running and (now - self._last_loop_alert_at >= 60.0):
                self._last_loop_alert_at = now
                detail = f"{type(exc).__name__}: {exc}" if exc else msg
                with contextlib.suppress(Exception):
                    target_loop.create_task(
                        self._notify_owner(
                            "🤖 **Auto-Reparación · Alerta Asíncrona**\n"
                            f"`{DIVIDER}`\n"
                            f"Se interceptó un error interno sin detener el bot:\n`{detail[:320]}`"
                        )
                    )

            if previous_handler is not None:
                with contextlib.suppress(Exception):
                    previous_handler(target_loop, context)

        loop.set_exception_handler(_handler)

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self.stats.started_at = time.time()
        self._task = asyncio.create_task(self._watch_loop())
        logger.debug("Supervisor de Auto-Reparación iniciado (intervalo=%.0fs).", self.check_interval_sec)

    async def stop(self) -> None:
        self._running = False
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _notify_owner(self, text: str) -> None:
        if not self.config.owner_id:
            return
        try:
            await self.client.send_message(self.config.owner_id, text)
        except Exception as exc:
            logger.debug("No se pudo enviar aviso de auto-reparación al dueño: %s", exc)

    def _can_attempt_heal(self, key: str) -> bool:
        now = time.time()
        fails = self._consecutive_failures.get(key, 0)
        cooldown = min(60.0, 4.0 * (2 ** min(4, fails))) if fails > 0 else 0.0
        last_ts = self._last_heal_attempt.get(key, 0.0)
        if now - last_ts < cooldown:
            return False
        self._last_heal_attempt[key] = now
        return True

    def _record_heal_success(self, key: str, summary: str) -> None:
        self._consecutive_failures[key] = 0
        self.stats.internal_restarts += 1
        self.stats.subsystem_restarts[key] = self.stats.subsystem_restarts.get(key, 0) + 1
        self.stats.last_event_summary = summary
        self.stats.last_event_at = time.time()

    def _record_heal_failure(self, key: str) -> int:
        cnt = self._consecutive_failures.get(key, 0) + 1
        self._consecutive_failures[key] = cnt
        return cnt

    async def _watch_loop(self) -> None:
        try:
            await asyncio.sleep(8.0)
            while self._running:
                try:
                    await self.run_health_pass()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.warning("Error en ciclo de Auto-Reparación", exc_info=True)
                await asyncio.sleep(self.check_interval_sec)
        except asyncio.CancelledError:
            return

    async def run_health_pass(self) -> list[str]:
        """Inspecciona todos los subsistemas internos y reinicia los que hayan caído."""
        recovered: list[str] = []

        # 1. Cola FIFO y tarea de mantenimiento
        if self.queue_mgr._running and self._can_attempt_heal("queue"):
            try:
                q_events = await self.queue_mgr.check_and_heal_workers()
                if q_events:
                    summary = " | ".join(q_events)
                    self._record_heal_success("queue", summary)
                    recovered.append(summary)
                    await self._notify_owner(
                        "🤖 **Auto-Reparación · Cola de Trabajos**\n"
                        f"`{DIVIDER}`\n"
                        f"Se detectó y reinició automáticamente un proceso interno caído:\n"
                        f"• `{summary[:500]}`"
                    )
            except Exception as exc:
                fails = self._record_heal_failure("queue")
                logger.error("Fallo auto-reparando cola (#%s): %s", fails, exc, exc_info=True)

        # 2. Monitor de canales en vivo (/canales)
        if self.live_monitor is not None and self.live_monitor._running and self._can_attempt_heal("live_monitor"):
            try:
                live_event = await self.live_monitor.heal_task()
                if live_event:
                    self._record_heal_success("live_monitor", live_event)
                    recovered.append(live_event)
                    await self._notify_owner(
                        "🤖 **Auto-Reparación · Monitor /canales**\n"
                        f"`{DIVIDER}`\n"
                        f"El monitor de directos se recuperó automáticamente:\n"
                        f"• `{live_event[:500]}`"
                    )
            except Exception as exc:
                fails = self._record_heal_failure("live_monitor")
                logger.error("Fallo auto-reparando monitor en vivo (#%s): %s", fails, exc, exc_info=True)

        # 3. Servidor HTTP de enlaces directos (>2 GB)
        if self.direct_store.enabled and not self.direct_store.is_healthy() and self._can_attempt_heal("direct_http"):
            try:
                http_event = await self.direct_store.heal()
                if http_event:
                    self._record_heal_success("direct_http", http_event)
                    recovered.append(http_event)
                    await self._notify_owner(
                        "🤖 **Auto-Reparación · Servidor Enlaces Directos**\n"
                        f"`{DIVIDER}`\n"
                        f"El servidor HTTP temporal volvió a levantarse automáticamente:\n"
                        f"• `{http_event[:500]}`"
                    )
            except Exception as exc:
                fails = self._record_heal_failure("direct_http")
                logger.error("Fallo auto-reparando DirectLinkStore (#%s): %s", fails, exc, exc_info=True)

        # 4. Sesión de cuenta Telegram vinculada (/login / USER_SESSION_STRING)
        saved_session = self.config.user_session_string or await self.db.get_setting("user_session_string", "")
        if (
            saved_session
            and not self.user_session.is_connected
            and not self.user_session.login_in_progress
            and self._can_attempt_heal("user_session")
        ):
            try:
                await self.user_session.start_with_session(saved_session)
                msg = f"Cuenta Telegram reconectada ({self.user_session.status_label()})"
                self._record_heal_success("user_session", msg)
                recovered.append(msg)
                await self._notify_owner(
                    "🤖 **Auto-Reparación · Cuenta Telegram**\n"
                    f"`{DIVIDER}`\n"
                    f"Se reconectó automáticamente la sesión vinculada:\n"
                    f"• `{msg}`"
                )
            except Exception as exc:
                fails = self._record_heal_failure("user_session")
                logger.warning("No se pudo reconectar sesión de usuario (#%s): %s", fails, exc)

        return recovered

    async def handle_startup_notices(self, auditor: ModuleAuditor) -> None:
        """Envía avisos tras caída previa del proceso o tras /update, y audita al inicio."""
        await asyncio.sleep(2.0)

        # A) Recuperación tras caída del proceso completo registrada por supervisor.py
        crash_info = read_and_clear_crash_marker(self.config.data_dir)
        if crash_info:
            restarts = int(crash_info.get("process_restarts", 1) or 1)
            self.stats.process_restarts = restarts
            exit_code = crash_info.get("exit_code", "?")
            downtime = float(crash_info.get("downtime_sec", 0.0) or 0.0)
            reason = str(crash_info.get("reason") or "Cierre inesperado del proceso").strip()
            self.stats.last_event_summary = f"Proceso recuperado (exit={exit_code})"
            self.stats.last_event_at = time.time()
            await self._notify_owner(
                "🤖 **Auto-Reparación · Proceso Recuperado**\n"
                f"`{DIVIDER}`\n"
                "El bot se detuvo inesperadamente y fue reiniciado automáticamente.\n\n"
                f"├ **Código de salida:** `{exit_code}`\n"
                f"├ **Tiempo de caída:** `{human_duration(downtime)}`\n"
                f"├ **Reinicios en esta sesión:** `{restarts}`\n"
                f"└ **Detalle:** `{reason[:350]}`"
            )

        # B) Auditoría post-/update o auditoría de arranque
        pending_update = await self.db.get_setting("pending_post_update_audit", "")
        if pending_update == "1":
            await self.db.set_setting("pending_post_update_audit", "")
            report = await auditor.run_full_audit(trigger="post_update")
            from core.module_auditor import format_audit_report

            await self._notify_owner(format_audit_report(report))
            return

        trigger = "post_crash" if crash_info else "startup"
        report = await auditor.run_full_audit(trigger=trigger)
        if not report.overall_ok:
            from core.module_auditor import format_audit_report

            await self._notify_owner(format_audit_report(report))
        elif crash_info:
            await self._notify_owner(
                f"🧪 **Auditoría post-recuperación:** `{report.ok_count}/{len(report.results)}` módulos OK"
                + (f" · `{report.warn_count}` avisos." if report.warn_count else ".")
            )
