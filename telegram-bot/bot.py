"""Punto de entrada principal del Bot de Compresión de Videos para Telegram.

Arquitectura 100% Telegram nativa (sin panel web), construida con Hydrogram +
TgCrypto + FFmpeg para panel.plugged.host (Egg Python Generic Pelican/Pterodactyl).
Incluye auto-instalación rootless de FFmpeg/FFprobe, registro automático de
comandos nativos de Telegram y soporte opcional de cuenta (/login) para 4 GB Premium.
"""

from __future__ import annotations

import asyncio
import logging
import os
from pathlib import Path
import shutil
import signal
import sys
import tempfile

# Configuración de temporales y caché para entornos Pterodactyl / panel.plugged.host
# Previene 'No space left on device' en /tmp (tmpfs) redirigiendo temporales y navegadores al disco del contenedor
_CONTAINER_BASE = Path("/home/container") if Path("/home/container").exists() else Path(__file__).resolve().parent
_CONTAINER_TMP = Path(os.environ.get("TMPDIR") or ("/home/container/tmp" if Path("/home/container").exists() else str(_CONTAINER_BASE / "tmp")))
_CONTAINER_PW = Path(os.environ.get("PLAYWRIGHT_BROWSERS_PATH") or ("/home/container/.playwright" if Path("/home/container").exists() else str(_CONTAINER_BASE / ".playwright")))

_CONTAINER_TMP.mkdir(parents=True, exist_ok=True)
_CONTAINER_PW.mkdir(parents=True, exist_ok=True)

os.environ["TMPDIR"] = str(_CONTAINER_TMP)
os.environ["TEMP"] = str(_CONTAINER_TMP)
os.environ["TMP"] = str(_CONTAINER_TMP)
os.environ["PLAYWRIGHT_BROWSERS_PATH"] = str(_CONTAINER_PW)
tempfile.tempdir = str(_CONTAINER_TMP)

# Compatibilidad Python 3.11–3.14 sin DeprecationWarning antes de importar hydrogram
_MAIN_LOOP = asyncio.new_event_loop()
asyncio.set_event_loop(_MAIN_LOOP)

from hydrogram import Client, idle
from hydrogram.types import BotCommand, BotCommandScopeChat, BotCommandScopeDefault

from config import BotConfig
from core.console_commands import console_command_loop
from core.database import Database
from core.ffmpeg_bootstrap import ensure_7zz, ensure_curl_cffi, ensure_ffmpeg, ensure_ytdlp, has_libtorrent
from core.ffmpeg_engine import is_encoder_available
from core.job_log_capture import install_job_log_handler
from core.live_monitor import LiveChannelMonitor
from core.logger_setup import setup_logging
from core.module_auditor import ModuleAuditor
from core.queue_manager import QueueManager
from core.self_healer import RESTART_EXIT_CODE, SelfHealingSupervisor
from core.uploader import DirectLinkStore
from core.user_session import UserSessionManager
from handlers.admin_handlers import register_admin_handlers
from handlers.user_handlers import register_user_handlers

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("hydrocompress")

USER_BOT_COMMANDS: list[BotCommand] = [
    BotCommand("start", "Inicio rápido y menú principal"),
    BotCommand("help", "Guía de uso y lista de comandos"),
    BotCommand("leech", "Modo Leech o /leech <url> (bajar sin comprimir)"),
    BotCommand("ls", "Explorar archivos del servidor y descomprimir"),
    BotCommand("extract", "Descomprimir archivo o enlace .zip/.rar/.7z en /ls"),
    BotCommand("auto", "Activar o desactivar Modo Lotes automático"),
    BotCommand("canal", "Configurar canal donde enviar los resultados"),
    BotCommand("canales", "Seguir canales en vivo y gestionar anti-duplicados"),
    BotCommand("mediainfo", "Ficha técnica MediaInfo (responde a un video)"),
    BotCommand("ss", "Cuadrícula 3×3 de capturas (responde a un video)"),
    BotCommand("queue", "Ver cola de compresión y trabajos activos"),
    BotCommand("stats", "Ver videos comprimidos y espacio ahorrado"),
    BotCommand("setthumb", "Fijar miniatura (responde a una foto)"),
    BotCommand("delthumb", "Borrar miniatura personalizada"),
    BotCommand("setwatermark", "Guardar marca de agua para tus videos"),
    BotCommand("delwatermark", "Borrar marca de agua guardada"),
    BotCommand("id", "Mostrar tu ID de Telegram"),
]

OWNER_BOT_COMMANDS: list[BotCommand] = [
    *USER_BOT_COMMANDS,
    BotCommand("live", "Ver usuarios activos, CPU y RAM en tiempo real"),
    BotCommand("admin", "Panel del servidor, recursos y alertas"),
    BotCommand("usage", "Consumo real de RAM, CPU y disco por video"),
    BotCommand("logs", "Ver últimos errores o descargar bot.log"),
    BotCommand("update", "Actualizar el bot desde GitHub y reiniciar"),
    BotCommand("audit", "Auditar salud de todos los módulos y plugins"),
    BotCommand("users", "Ver usuarios autorizados (lista blanca)"),
    BotCommand("adduser", "Autorizar usuario por ID"),
    BotCommand("deluser", "Quitar usuario de la lista blanca"),
    BotCommand("purge", "Limpiar archivos y enlaces temporales"),
    BotCommand("cancelall", "Cancelar todos los trabajos activos/en cola"),
    BotCommand("login", "Vincular cuenta Telegram (Premium 4 GB)"),
    BotCommand("logout", "Desconectar cuenta Telegram vinculada"),
    BotCommand("setdump", "Configurar canal puente para 2–4 GB"),
]


async def _sync_bot_commands(app: Client, owner_id: int) -> None:
    """Registra el menú nativo '/' en Telegram separado por rol (usuarios vs dueño)."""
    try:
        await app.set_bot_commands(USER_BOT_COMMANDS, scope=BotCommandScopeDefault())
        logger.debug("Menú de comandos de usuario registrado (%d comandos).", len(USER_BOT_COMMANDS))
    except Exception as exc:
        logger.warning("No se pudieron registrar los comandos por defecto: %s", exc)

    try:
        await app.set_bot_commands(
            OWNER_BOT_COMMANDS,
            scope=BotCommandScopeChat(chat_id=owner_id),
        )
        logger.debug("Menú de comandos de dueño registrado para %s (%d comandos).", owner_id, len(OWNER_BOT_COMMANDS))
    except Exception as exc:
        logger.warning("No se pudo registrar el menú extendido del dueño (%s): %s", owner_id, exc)


def _check_tgcrypto() -> None:
    try:
        import tgcrypto  # noqa: F401

        logger.debug("TgCrypto C-extension activa: transferencias MTProto a máxima velocidad.")
    except ImportError:
        if sys.version_info >= (3, 12):
            logger.debug(
                "TgCrypto no trae rueda precompilada para Python %d.%d; usando cifrado MTProto puro Python.",
                sys.version_info.major,
                sys.version_info.minor,
            )
        else:
            logger.warning(
                "TgCrypto no está instalado. Las subidas/descargas de 2 GB serán más lentas. "
                "Instálalo con: pip install tgcrypto"
            )


def _clean_startup_temps(config: BotConfig) -> None:
    shutil.rmtree(config.work_dir, ignore_errors=True)
    config.work_dir.mkdir(parents=True, exist_ok=True)
    config.links_dir.mkdir(parents=True, exist_ok=True)
    config.workspace_dir.mkdir(parents=True, exist_ok=True)


async def main() -> None:
    config = BotConfig.from_env()
    log_file = setup_logging(config.data_dir / "bot.log")
    install_job_log_handler()
    logger.debug("Registro rotativo y Auto-Log por trabajo activos en: %s", log_file)

    # Instala ffmpeg/ffprobe y yt-dlp automáticamente sin root si faltan
    ensure_ffmpeg(config.bin_dir)
    ytdlp_cmd = await asyncio.to_thread(ensure_ytdlp, config.bin_dir)
    if not ytdlp_cmd:
        logger.warning("yt-dlp no disponible al arranque; se reintentará al recibir enlaces.")
    curl_ok = await asyncio.to_thread(ensure_curl_cffi)
    if not curl_ok:
        logger.debug("curl-cffi no disponible al arranque.")
    sevenzip_exe = await asyncio.to_thread(ensure_7zz, config.bin_dir)
    if not sevenzip_exe:
        logger.debug("7zz no disponible al arranque.")
    av1_ok = await is_encoder_available("libsvtav1")
    logger.debug(
        "Binarios listos: yt-dlp=%s | curl-cffi=%s | 7zz=%s | libtorrent=%s | AV1=%s",
        bool(ytdlp_cmd),
        curl_ok,
        bool(sevenzip_exe),
        has_libtorrent(),
        av1_ok,
    )
    _check_tgcrypto()
    _clean_startup_temps(config)

    db = Database(config.db_path)
    await db.init(
        owner_id=config.owner_id,
        default_access_mode=config.default_access_mode,
        default_concurrent_jobs=config.max_concurrent_jobs,
        default_max_threads=config.max_cpu_threads,
        default_uploader=config.large_file_uploader,
    )

    direct_store = DirectLinkStore(config)
    user_session = UserSessionManager(config)

    # Restaurar cuenta de Telegram vinculada (.env o SQLite vía consola 'login' / '/login')
    saved_session = config.user_session_string or await db.get_setting("user_session_string", "")
    if saved_session:
        try:
            await user_session.start_with_session(saved_session)
        except Exception as exc:
            logger.warning("No se pudo iniciar la sesión de cuenta Telegram guardada: %s", exc)

    app = Client(
        name=str(config.data_dir / "hydrocompress"),
        api_id=config.api_id,
        api_hash=config.api_hash,
        bot_token=config.bot_token,
        workers=16,
        max_concurrent_transmissions=16,
    )

    queue_mgr = QueueManager(
        client=app,
        config=config,
        db=db,
        direct_store=direct_store,
        user_session=user_session,
    )
    live_monitor = LiveChannelMonitor(
        client=app,
        config=config,
        db=db,
        queue_mgr=queue_mgr,
    )
    self_healer = SelfHealingSupervisor(
        client=app,
        config=config,
        db=db,
        queue_mgr=queue_mgr,
        direct_store=direct_store,
        user_session=user_session,
        live_monitor=live_monitor,
    )
    module_auditor = ModuleAuditor(
        client=app,
        config=config,
        db=db,
        queue_mgr=queue_mgr,
        direct_store=direct_store,
        user_session=user_session,
        live_monitor=live_monitor,
        self_healer=self_healer,
    )
    self_healer.install_loop_exception_handler(_MAIN_LOOP)

    restart_state = {"requested": False}

    async def _request_clean_restart() -> None:
        restart_state["requested"] = True
        if sys.platform != "win32":
            os.kill(os.getpid(), signal.SIGTERM)
        else:
            raise SystemExit(RESTART_EXIT_CODE)

    register_admin_handlers(
        app,
        config,
        db,
        queue_mgr,
        user_session,
        module_auditor=module_auditor,
        self_healer=self_healer,
        on_restart_requested=_request_clean_restart,
    )
    register_user_handlers(app, config, db, queue_mgr, user_session, live_monitor=live_monitor)

    await direct_store.start()
    await app.start()
    await _sync_bot_commands(app, config.owner_id)
    await queue_mgr.start()
    await live_monitor.start()
    await self_healer.start()
    startup_audit_task = asyncio.create_task(self_healer.handle_startup_notices(module_auditor))

    me = await app.get_me()
    cpu_tag = " auto" if config.cpu_auto_detected else ""
    ram_tag = " auto" if config.ram_auto_detected else ""
    disk_tag = " auto" if config.disk_auto_detected else ""
    logger.info(
        "Bot iniciado como @%s (ID: %s) | Presupuesto: %s%% CPU (%s hilos%s) · %.1f GiB RAM%s · %.1f GiB Disco%s | Cuenta: %s",
        me.username,
        me.id,
        config.max_cpu_threads * 100,
        config.max_cpu_threads,
        cpu_tag,
        config.max_ram_gb,
        ram_tag,
        config.max_disk_gb,
        disk_tag,
        user_session.status_label(),
    )

    console_task = asyncio.create_task(
        console_command_loop(db, queue_mgr, user_session, log_file=log_file)
    )

    try:
        await idle()
    finally:
        logger.info("Deteniendo bot y limpiando recursos...")
        startup_audit_task.cancel()
        console_task.cancel()
        await self_healer.stop()
        await live_monitor.stop()
        await queue_mgr.stop()
        await user_session.stop()
        await app.stop()
        await direct_store.stop()
        await db.close()
        logger.info("Apagado limpio completado.")

    if restart_state["requested"]:
        if os.getenv("HYDROCOMPRESS_SUPERVISED", "").strip() == "1":
            raise SystemExit(RESTART_EXIT_CODE)
        os.execv(sys.executable, [sys.executable, *sys.argv])


if __name__ == "__main__":
    try:
        _MAIN_LOOP.run_until_complete(main())
    except KeyboardInterrupt:
        pass
    except SystemExit as exc:
        code = exc.code if isinstance(exc.code, int) else (0 if exc.code is None else 1)
        if code != 0:
            raise SystemExit(code)

