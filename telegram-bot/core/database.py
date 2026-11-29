"""Persistencia ligera en SQLite asíncrono (aiosqlite) con migración automática segura.

Almacena lista blanca, miniaturas personalizadas, Modo Lotes (/auto), preset
favorito, marca de agua por usuario, ajustes del panel /admin y estadísticas.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import aiosqlite


_TRACKING_QUERY_PARAMS = {
    "utm_source",
    "utm_medium",
    "utm_campaign",
    "utm_term",
    "utm_content",
    "fbclid",
    "gclid",
    "igshid",
    "si",
    "feature",
    "pp",
    "ref",
    "ref_src",
    "s",
    "t",
}


def make_canonical_item_key(
    url: str,
    media_id: str | None = None,
    extractor: str | None = None,
) -> str:
    """Genera una clave canónica persistente para evitar descargas o grabaciones duplicadas."""
    clean_id = (media_id or "").strip()
    clean_ext = (extractor or "").strip().lower().split(":", 1)[0]
    if clean_id and clean_ext and clean_ext not in {"generic", "http"}:
        return f"media:{clean_ext}:{clean_id}"

    raw = (url or "").strip()
    if not raw:
        return ""
    parsed = urlparse(raw)
    scheme = (parsed.scheme or "https").lower()
    netloc = parsed.netloc.lower()
    if netloc.startswith("www."):
        netloc = netloc[4:]
    path = (parsed.path or "/").rstrip("/") or "/"
    kept_params = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=False)
        if k.lower() not in _TRACKING_QUERY_PARAMS
    ]
    kept_params.sort()
    query = urlencode(kept_params)
    normalized = urlunparse((scheme, netloc, path, "", query, ""))
    return f"url:{normalized}"


@dataclass(slots=True)
class UserRecord:
    user_id: int
    username: str
    added_by: int
    added_at: int
    custom_thumb_file_id: str | None
    send_as_document: bool
    auto_mode: bool = False
    default_options_json: str | None = None
    watermark_text: str = ""
    watermark_pos: str = "br"
    output_channel_id: int | None = None
    output_channel_title: str = ""


@dataclass(slots=True)
class StatsRecord:
    total_jobs: int
    total_link_deliveries: int
    total_input_bytes: int
    total_output_bytes: int
    total_saved_bytes: int


@dataclass(slots=True)
class JobMetricRecord:
    job_id: str
    filename: str
    codec: str
    resolution: str
    input_bytes: int
    output_bytes: int
    duration_sec: float
    elapsed_sec: float
    peak_ram_bytes: int
    avg_ram_bytes: int
    peak_cpu_pct: float
    avg_cpu_pct: float
    peak_disk_bytes: int
    created_at: int


@dataclass(slots=True)
class ResourceReport:
    total_measured: int
    max_ram_bytes: int
    avg_ram_bytes: int
    max_cpu_pct: float
    avg_cpu_pct: float
    max_disk_bytes: int
    avg_disk_bytes: int
    recent: list[JobMetricRecord]


@dataclass(slots=True)
class WatchedChannelRecord:
    id: int
    user_id: int
    chat_id: int
    channel_url: str
    channel_name: str
    post_action: str  # "raw" | "compress"
    max_height: int | None
    enabled: bool
    last_live_id: str
    last_checked_at: int
    created_at: int


@dataclass(slots=True)
class ProcessedHistoryRecord:
    item_key: str
    title: str
    source_url: str
    file_size: int
    action_kind: str
    created_at: int


class Database:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self._conn: aiosqlite.Connection | None = None

    async def init(
        self,
        owner_id: int,
        default_access_mode: str,
        default_concurrent_jobs: int,
        default_max_threads: int,
        default_uploader: str,
    ) -> None:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(str(self.db_path))
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute("PRAGMA journal_mode=WAL;")
        await self._conn.execute("PRAGMA synchronous=NORMAL;")
        await self._conn.execute("PRAGMA temp_store=MEMORY;")
        await self._conn.execute("PRAGMA busy_timeout=5000;")
        await self._conn.execute("PRAGMA cache_size=-4000;")

        await self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                username TEXT NOT NULL DEFAULT '',
                added_by INTEGER NOT NULL DEFAULT 0,
                added_at INTEGER NOT NULL,
                custom_thumb_file_id TEXT,
                send_as_document INTEGER NOT NULL DEFAULT 0,
                auto_mode INTEGER NOT NULL DEFAULT 0,
                default_options_json TEXT,
                watermark_text TEXT NOT NULL DEFAULT '',
                watermark_pos TEXT NOT NULL DEFAULT 'br',
                output_channel_id INTEGER,
                output_channel_title TEXT NOT NULL DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS stats (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                total_jobs INTEGER NOT NULL DEFAULT 0,
                total_link_deliveries INTEGER NOT NULL DEFAULT 0,
                total_input_bytes INTEGER NOT NULL DEFAULT 0,
                total_output_bytes INTEGER NOT NULL DEFAULT 0,
                total_saved_bytes INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS job_metrics (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                job_id TEXT NOT NULL,
                filename TEXT NOT NULL,
                codec TEXT NOT NULL,
                resolution TEXT NOT NULL,
                input_bytes INTEGER NOT NULL,
                output_bytes INTEGER NOT NULL,
                duration_sec REAL NOT NULL,
                elapsed_sec REAL NOT NULL,
                peak_ram_bytes INTEGER NOT NULL,
                avg_ram_bytes INTEGER NOT NULL,
                peak_cpu_pct REAL NOT NULL,
                avg_cpu_pct REAL NOT NULL,
                peak_disk_bytes INTEGER NOT NULL,
                created_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS watched_channels (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                chat_id INTEGER NOT NULL,
                channel_url TEXT NOT NULL,
                channel_name TEXT NOT NULL DEFAULT '',
                post_action TEXT NOT NULL DEFAULT 'raw',
                max_height INTEGER,
                enabled INTEGER NOT NULL DEFAULT 1,
                last_live_id TEXT NOT NULL DEFAULT '',
                last_checked_at INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL,
                UNIQUE(user_id, channel_url)
            );

            CREATE TABLE IF NOT EXISTS processed_history (
                item_key TEXT PRIMARY KEY,
                title TEXT NOT NULL DEFAULT '',
                source_url TEXT NOT NULL DEFAULT '',
                file_size INTEGER NOT NULL DEFAULT 0,
                action_kind TEXT NOT NULL DEFAULT '',
                created_at INTEGER NOT NULL
            );
            """
        )

        # Migración segura de columnas nuevas sobre bases existentes (no pierde datos)
        await self._migrate_users_table()

        # Limpiar picos imposibles de CPU (bug antiguo de doble muestreo en microsegundos)
        await self._conn.execute(
            """
            UPDATE job_metrics
            SET peak_cpu_pct = ROUND(MIN(MAX(avg_cpu_pct, 100.0), 1600.0), 1)
            WHERE peak_cpu_pct > 1600.0;
            """
        )
        await self._conn.execute(
            """
            UPDATE job_metrics
            SET avg_cpu_pct = 1600.0
            WHERE avg_cpu_pct > 1600.0;
            """
        )

        await self._conn.execute("INSERT OR IGNORE INTO stats (id) VALUES (1);")
        await self._conn.execute(
            """
            INSERT OR IGNORE INTO users (user_id, username, added_by, added_at)
            VALUES (?, 'owner', ?, ?);
            """,
            (owner_id, owner_id, int(time.time())),
        )

        defaults = {
            "access_mode": default_access_mode,
            "max_concurrent_jobs": str(default_concurrent_jobs),
            "max_threads": str(default_max_threads),
            "large_file_uploader": default_uploader,
            "error_alerts": "1",
        }
        for key, value in defaults.items():
            await self._conn.execute(
                "INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?);",
                (key, value),
            )
        await self._conn.commit()

    async def _migrate_users_table(self) -> None:
        async with self.conn.execute("PRAGMA table_info(users);") as cursor:
            existing = {str(r["name"]) for r in await cursor.fetchall()}

        migrations = {
            "auto_mode": "ALTER TABLE users ADD COLUMN auto_mode INTEGER NOT NULL DEFAULT 0;",
            "default_options_json": "ALTER TABLE users ADD COLUMN default_options_json TEXT;",
            "watermark_text": "ALTER TABLE users ADD COLUMN watermark_text TEXT NOT NULL DEFAULT '';",
            "watermark_pos": "ALTER TABLE users ADD COLUMN watermark_pos TEXT NOT NULL DEFAULT 'br';",
            "output_channel_id": "ALTER TABLE users ADD COLUMN output_channel_id INTEGER;",
            "output_channel_title": "ALTER TABLE users ADD COLUMN output_channel_title TEXT NOT NULL DEFAULT '';",
        }
        for col, sql in migrations.items():
            if col not in existing:
                await self.conn.execute(sql)

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    @property
    def conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("La base de datos SQLite no está inicializada.")
        return self._conn

    # ── Ajustes globales ──────────────────────────────────────────────────────

    async def get_setting(self, key: str, default: str = "") -> str:
        async with self.conn.execute(
            "SELECT value FROM settings WHERE key = ?;", (key,)
        ) as cursor:
            row = await cursor.fetchone()
            return str(row["value"]) if row else default

    async def set_setting(self, key: str, value: Any) -> None:
        await self.conn.execute(
            """
            INSERT INTO settings (key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value;
            """,
            (key, str(value)),
        )
        await self.conn.commit()

    async def get_all_settings(self) -> dict[str, str]:
        async with self.conn.execute("SELECT key, value FROM settings;") as cursor:
            rows = await cursor.fetchall()
            return {str(r["key"]): str(r["value"]) for r in rows}

    # ── Lista blanca y preferencias de usuario ────────────────────────────────

    async def is_authorized(self, user_id: int, owner_id: int) -> bool:
        if user_id == owner_id:
            return True
        access_mode = await self.get_setting("access_mode", "private")
        if access_mode == "public":
            return True
        async with self.conn.execute(
            "SELECT 1 FROM users WHERE user_id = ?;", (user_id,)
        ) as cursor:
            return (await cursor.fetchone()) is not None

    async def add_user(
        self, user_id: int, added_by: int, username: str = ""
    ) -> None:
        await self.conn.execute(
            """
            INSERT INTO users (user_id, username, added_by, added_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                username = CASE WHEN excluded.username != '' THEN excluded.username ELSE users.username END;
            """,
            (user_id, username.lstrip("@"), added_by, int(time.time())),
        )
        await self.conn.commit()

    async def remove_user(self, user_id: int) -> bool:
        cursor = await self.conn.execute(
            "DELETE FROM users WHERE user_id = ?;", (user_id,)
        )
        await self.conn.commit()
        return cursor.rowcount > 0

    async def list_users(self) -> list[UserRecord]:
        async with self.conn.execute(
            """
            SELECT user_id, username, added_by, added_at,
                   custom_thumb_file_id, send_as_document,
                   auto_mode, default_options_json, watermark_text, watermark_pos,
                   output_channel_id, output_channel_title
            FROM users
            ORDER BY added_at ASC;
            """
        ) as cursor:
            rows = await cursor.fetchall()
            return [
                UserRecord(
                    user_id=int(r["user_id"]),
                    username=str(r["username"] or ""),
                    added_by=int(r["added_by"]),
                    added_at=int(r["added_at"]),
                    custom_thumb_file_id=r["custom_thumb_file_id"],
                    send_as_document=bool(r["send_as_document"]),
                    auto_mode=bool(r["auto_mode"]),
                    default_options_json=r["default_options_json"],
                    watermark_text=str(r["watermark_text"] or ""),
                    watermark_pos=str(r["watermark_pos"] or "br"),
                    output_channel_id=int(r["output_channel_id"]) if r["output_channel_id"] is not None else None,
                    output_channel_title=str(r["output_channel_title"] or ""),
                )
                for r in rows
            ]

    async def get_user(self, user_id: int) -> UserRecord | None:
        async with self.conn.execute(
            """
            SELECT user_id, username, added_by, added_at,
                   custom_thumb_file_id, send_as_document,
                   auto_mode, default_options_json, watermark_text, watermark_pos,
                   output_channel_id, output_channel_title
            FROM users WHERE user_id = ?;
            """,
            (user_id,),
        ) as cursor:
            r = await cursor.fetchone()
            if not r:
                return None
            return UserRecord(
                user_id=int(r["user_id"]),
                username=str(r["username"] or ""),
                added_by=int(r["added_by"]),
                added_at=int(r["added_at"]),
                custom_thumb_file_id=r["custom_thumb_file_id"],
                send_as_document=bool(r["send_as_document"]),
                auto_mode=bool(r["auto_mode"]),
                default_options_json=r["default_options_json"],
                watermark_text=str(r["watermark_text"] or ""),
                watermark_pos=str(r["watermark_pos"] or "br"),
                output_channel_id=int(r["output_channel_id"]) if r["output_channel_id"] is not None else None,
                output_channel_title=str(r["output_channel_title"] or ""),
            )

    async def ensure_user_profile(self, user_id: int, username: str = "") -> None:
        await self.conn.execute(
            """
            INSERT OR IGNORE INTO users (user_id, username, added_by, added_at)
            VALUES (?, ?, 0, ?);
            """,
            (user_id, username.lstrip("@"), int(time.time())),
        )
        if username:
            await self.conn.execute(
                "UPDATE users SET username = ? WHERE user_id = ?;",
                (username.lstrip("@"), user_id),
            )
        await self.conn.commit()

    async def set_custom_thumb(self, user_id: int, file_id: str | None) -> None:
        await self.ensure_user_profile(user_id)
        await self.conn.execute(
            "UPDATE users SET custom_thumb_file_id = ? WHERE user_id = ?;",
            (file_id, user_id),
        )
        await self.conn.commit()

    async def get_custom_thumb(self, user_id: int) -> str | None:
        async with self.conn.execute(
            "SELECT custom_thumb_file_id FROM users WHERE user_id = ?;", (user_id,)
        ) as cursor:
            row = await cursor.fetchone()
            return str(row["custom_thumb_file_id"]) if row and row["custom_thumb_file_id"] else None

    async def set_send_as_document(self, user_id: int, send_as_doc: bool) -> None:
        await self.ensure_user_profile(user_id)
        await self.conn.execute(
            "UPDATE users SET send_as_document = ? WHERE user_id = ?;",
            (1 if send_as_doc else 0, user_id),
        )
        await self.conn.commit()

    async def get_send_as_document(self, user_id: int) -> bool:
        async with self.conn.execute(
            "SELECT send_as_document FROM users WHERE user_id = ?;", (user_id,)
        ) as cursor:
            row = await cursor.fetchone()
            return bool(row["send_as_document"]) if row else False

    async def set_auto_mode(self, user_id: int, enabled: bool) -> None:
        await self.ensure_user_profile(user_id)
        await self.conn.execute(
            "UPDATE users SET auto_mode = ? WHERE user_id = ?;",
            (1 if enabled else 0, user_id),
        )
        await self.conn.commit()

    async def save_default_options(self, user_id: int, options_dict: dict[str, Any]) -> None:
        await self.ensure_user_profile(user_id)
        payload = json.dumps(options_dict, ensure_ascii=False)
        await self.conn.execute(
            "UPDATE users SET default_options_json = ? WHERE user_id = ?;",
            (payload, user_id),
        )
        await self.conn.commit()

    async def get_default_options(self, user_id: int) -> dict[str, Any] | None:
        async with self.conn.execute(
            "SELECT default_options_json FROM users WHERE user_id = ?;", (user_id,)
        ) as cursor:
            row = await cursor.fetchone()
            if not row or not row["default_options_json"]:
                return None
            try:
                data = json.loads(str(row["default_options_json"]))
                return data if isinstance(data, dict) else None
            except json.JSONDecodeError:
                return None

    async def set_watermark(
        self, user_id: int, text: str, pos: str | None = None
    ) -> None:
        await self.ensure_user_profile(user_id)
        if pos is not None and pos in {"tl", "tr", "bl", "br"}:
            await self.conn.execute(
                "UPDATE users SET watermark_text = ?, watermark_pos = ? WHERE user_id = ?;",
                (text.strip()[:48], pos, user_id),
            )
        else:
            await self.conn.execute(
                "UPDATE users SET watermark_text = ? WHERE user_id = ?;",
                (text.strip()[:48], user_id),
            )
        await self.conn.commit()

    async def set_output_channel(
        self,
        user_id: int,
        channel_id: int | None,
        channel_title: str = "",
    ) -> None:
        await self.ensure_user_profile(user_id)
        if channel_id is None or channel_id == 0:
            await self.conn.execute(
                "UPDATE users SET output_channel_id = NULL, output_channel_title = '' WHERE user_id = ?;",
                (user_id,),
            )
        else:
            await self.conn.execute(
                "UPDATE users SET output_channel_id = ?, output_channel_title = ? WHERE user_id = ?;",
                (int(channel_id), channel_title.strip()[:80], user_id),
            )
        await self.conn.commit()

    async def get_output_channel(self, user_id: int) -> tuple[int | None, str]:
        async with self.conn.execute(
            "SELECT output_channel_id, output_channel_title FROM users WHERE user_id = ?;",
            (user_id,),
        ) as cursor:
            row = await cursor.fetchone()
            if not row or row["output_channel_id"] is None:
                return None, ""
            return int(row["output_channel_id"]), str(row["output_channel_title"] or "")

    # ── Estadísticas acumuladas ───────────────────────────────────────────────

    async def record_job_completion(
        self,
        input_bytes: int,
        output_bytes: int,
        delivered_via_link: bool = False,
    ) -> None:
        saved = max(0, input_bytes - output_bytes)
        await self.conn.execute(
            """
            UPDATE stats
            SET total_jobs = total_jobs + 1,
                total_link_deliveries = total_link_deliveries + ?,
                total_input_bytes = total_input_bytes + ?,
                total_output_bytes = total_output_bytes + ?,
                total_saved_bytes = total_saved_bytes + ?
            WHERE id = 1;
            """,
            (1 if delivered_via_link else 0, input_bytes, output_bytes, saved),
        )
        await self.conn.commit()

    async def get_stats(self) -> StatsRecord:
        async with self.conn.execute(
            """
            SELECT total_jobs, total_link_deliveries,
                   total_input_bytes, total_output_bytes, total_saved_bytes
            FROM stats WHERE id = 1;
            """
        ) as cursor:
            r = await cursor.fetchone()
            if not r:
                return StatsRecord(0, 0, 0, 0, 0)
            return StatsRecord(
                total_jobs=int(r["total_jobs"]),
                total_link_deliveries=int(r["total_link_deliveries"]),
                total_input_bytes=int(r["total_input_bytes"]),
                total_output_bytes=int(r["total_output_bytes"]),
                total_saved_bytes=int(r["total_saved_bytes"]),
            )

    # ── Métricas de consumo real por video (RAM / CPU / Disco) ────────────────

    async def record_job_metrics(
        self,
        job_id: str,
        filename: str,
        codec: str,
        resolution: str,
        input_bytes: int,
        output_bytes: int,
        duration_sec: float,
        elapsed_sec: float,
        peak_ram_bytes: int,
        avg_ram_bytes: int,
        peak_cpu_pct: float,
        avg_cpu_pct: float,
        peak_disk_bytes: int,
    ) -> None:
        await self.conn.execute(
            """
            INSERT INTO job_metrics (
                job_id, filename, codec, resolution,
                input_bytes, output_bytes, duration_sec, elapsed_sec,
                peak_ram_bytes, avg_ram_bytes, peak_cpu_pct, avg_cpu_pct,
                peak_disk_bytes, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                job_id,
                filename[:120],
                codec[:32],
                resolution[:24],
                int(input_bytes),
                int(output_bytes),
                float(duration_sec),
                float(elapsed_sec),
                int(peak_ram_bytes),
                int(avg_ram_bytes),
                float(peak_cpu_pct),
                float(avg_cpu_pct),
                int(peak_disk_bytes),
                int(time.time()),
            ),
        )
        # Conservar las últimas 200 mediciones para mantener la BD ligera
        await self.conn.execute(
            """
            DELETE FROM job_metrics
            WHERE id NOT IN (SELECT id FROM job_metrics ORDER BY id DESC LIMIT 200);
            """
        )
        await self.conn.commit()

    async def get_resource_report(self, limit: int = 6) -> ResourceReport:
        async with self.conn.execute(
            """
            SELECT
                COUNT(*) AS cnt,
                COALESCE(MAX(peak_ram_bytes), 0) AS max_ram,
                COALESCE(AVG(peak_ram_bytes), 0) AS avg_ram,
                COALESCE(MAX(peak_cpu_pct), 0) AS max_cpu,
                COALESCE(AVG(avg_cpu_pct), 0) AS avg_cpu,
                COALESCE(MAX(peak_disk_bytes), 0) AS max_disk,
                COALESCE(AVG(peak_disk_bytes), 0) AS avg_disk
            FROM job_metrics;
            """
        ) as cursor:
            agg = await cursor.fetchone()

        total_measured = int(agg["cnt"]) if agg else 0
        recent: list[JobMetricRecord] = []
        if total_measured > 0:
            async with self.conn.execute(
                """
                SELECT job_id, filename, codec, resolution,
                       input_bytes, output_bytes, duration_sec, elapsed_sec,
                       peak_ram_bytes, avg_ram_bytes, peak_cpu_pct, avg_cpu_pct,
                       peak_disk_bytes, created_at
                FROM job_metrics
                ORDER BY id DESC
                LIMIT ?;
                """,
                (max(1, min(20, limit)),),
            ) as cursor:
                rows = await cursor.fetchall()
                recent = [
                    JobMetricRecord(
                        job_id=str(r["job_id"]),
                        filename=str(r["filename"]),
                        codec=str(r["codec"]),
                        resolution=str(r["resolution"]),
                        input_bytes=int(r["input_bytes"]),
                        output_bytes=int(r["output_bytes"]),
                        duration_sec=float(r["duration_sec"]),
                        elapsed_sec=float(r["elapsed_sec"]),
                        peak_ram_bytes=int(r["peak_ram_bytes"]),
                        avg_ram_bytes=int(r["avg_ram_bytes"]),
                        peak_cpu_pct=float(r["peak_cpu_pct"]),
                        avg_cpu_pct=float(r["avg_cpu_pct"]),
                        peak_disk_bytes=int(r["peak_disk_bytes"]),
                        created_at=int(r["created_at"]),
                    )
                    for r in rows
                ]

        return ResourceReport(
            total_measured=total_measured,
            max_ram_bytes=int(agg["max_ram"]) if agg else 0,
            avg_ram_bytes=int(agg["avg_ram"]) if agg else 0,
            max_cpu_pct=float(agg["max_cpu"]) if agg else 0.0,
            avg_cpu_pct=float(agg["avg_cpu"]) if agg else 0.0,
            max_disk_bytes=int(agg["max_disk"]) if agg else 0,
            avg_disk_bytes=int(agg["avg_disk"]) if agg else 0,
            recent=recent,
        )

    async def clear_job_metrics(self) -> int:
        cursor = await self.conn.execute("DELETE FROM job_metrics;")
        await self.conn.commit()
        return cursor.rowcount

    # ── Canales en vivo seguidos (/canales) ───────────────────────────────────

    @staticmethod
    def _row_to_channel(r: aiosqlite.Row) -> WatchedChannelRecord:
        return WatchedChannelRecord(
            id=int(r["id"]),
            user_id=int(r["user_id"]),
            chat_id=int(r["chat_id"]),
            channel_url=str(r["channel_url"]),
            channel_name=str(r["channel_name"] or ""),
            post_action=str(r["post_action"] or "raw"),
            max_height=int(r["max_height"]) if r["max_height"] is not None else None,
            enabled=bool(r["enabled"]),
            last_live_id=str(r["last_live_id"] or ""),
            last_checked_at=int(r["last_checked_at"] or 0),
            created_at=int(r["created_at"]),
        )

    async def add_watched_channel(
        self,
        user_id: int,
        chat_id: int,
        channel_url: str,
        channel_name: str = "",
        post_action: str = "raw",
        max_height: int | None = None,
    ) -> WatchedChannelRecord:
        clean_url = channel_url.strip()
        clean_action = "compress" if post_action == "compress" else "raw"
        now = int(time.time())
        await self.conn.execute(
            """
            INSERT INTO watched_channels (
                user_id, chat_id, channel_url, channel_name,
                post_action, max_height, enabled, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, 1, ?)
            ON CONFLICT(user_id, channel_url) DO UPDATE SET
                chat_id = excluded.chat_id,
                channel_name = CASE WHEN excluded.channel_name != '' THEN excluded.channel_name ELSE watched_channels.channel_name END,
                post_action = excluded.post_action,
                max_height = excluded.max_height,
                enabled = 1;
            """,
            (user_id, chat_id, clean_url, channel_name.strip()[:80], clean_action, max_height, now),
        )
        await self.conn.commit()
        async with self.conn.execute(
            "SELECT * FROM watched_channels WHERE user_id = ? AND channel_url = ?;",
            (user_id, clean_url),
        ) as cursor:
            row = await cursor.fetchone()
            assert row is not None
            return self._row_to_channel(row)

    async def list_watched_channels(
        self,
        user_id: int | None = None,
        only_enabled: bool = False,
    ) -> list[WatchedChannelRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if user_id is not None:
            clauses.append("user_id = ?")
            params.append(user_id)
        if only_enabled:
            clauses.append("enabled = 1")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        async with self.conn.execute(
            f"SELECT * FROM watched_channels {where} ORDER BY id ASC;",
            params,
        ) as cursor:
            rows = await cursor.fetchall()
            return [self._row_to_channel(r) for r in rows]

    async def get_watched_channel(self, channel_id: int) -> WatchedChannelRecord | None:
        async with self.conn.execute(
            "SELECT * FROM watched_channels WHERE id = ?;", (channel_id,)
        ) as cursor:
            row = await cursor.fetchone()
            return self._row_to_channel(row) if row else None

    async def toggle_watched_channel(self, channel_id: int) -> bool | None:
        rec = await self.get_watched_channel(channel_id)
        if rec is None:
            return None
        new_val = not rec.enabled
        await self.conn.execute(
            "UPDATE watched_channels SET enabled = ? WHERE id = ?;",
            (1 if new_val else 0, channel_id),
        )
        await self.conn.commit()
        return new_val

    async def toggle_watched_channel_action(self, channel_id: int) -> str | None:
        rec = await self.get_watched_channel(channel_id)
        if rec is None:
            return None
        new_action = "compress" if rec.post_action != "compress" else "raw"
        await self.conn.execute(
            "UPDATE watched_channels SET post_action = ? WHERE id = ?;",
            (new_action, channel_id),
        )
        await self.conn.commit()
        return new_action

    async def set_watched_channel_height(self, channel_id: int, max_height: int | None) -> None:
        await self.conn.execute(
            "UPDATE watched_channels SET max_height = ? WHERE id = ?;",
            (max_height, channel_id),
        )
        await self.conn.commit()

    async def update_channel_check_state(
        self,
        channel_id: int,
        last_live_id: str | None = None,
        channel_name: str | None = None,
    ) -> None:
        now = int(time.time())
        sets = ["last_checked_at = ?"]
        params: list[Any] = [now]
        if last_live_id is not None:
            sets.append("last_live_id = ?")
            params.append(last_live_id.strip()[:120])
        if channel_name:
            sets.append("channel_name = ?")
            params.append(channel_name.strip()[:80])
        params.append(channel_id)
        await self.conn.execute(
            f"UPDATE watched_channels SET {', '.join(sets)} WHERE id = ?;",
            params,
        )
        await self.conn.commit()

    async def delete_watched_channel(self, channel_id: int) -> bool:
        cursor = await self.conn.execute(
            "DELETE FROM watched_channels WHERE id = ?;", (channel_id,)
        )
        await self.conn.commit()
        return cursor.rowcount > 0

    # ── Historial anti-duplicados ─────────────────────────────────────────────

    async def is_item_processed(self, item_key: str) -> ProcessedHistoryRecord | None:
        clean = (item_key or "").strip()
        if not clean:
            return None
        async with self.conn.execute(
            "SELECT item_key, title, source_url, file_size, action_kind, created_at FROM processed_history WHERE item_key = ?;",
            (clean,),
        ) as cursor:
            r = await cursor.fetchone()
            if not r:
                return None
            return ProcessedHistoryRecord(
                item_key=str(r["item_key"]),
                title=str(r["title"] or ""),
                source_url=str(r["source_url"] or ""),
                file_size=int(r["file_size"] or 0),
                action_kind=str(r["action_kind"] or ""),
                created_at=int(r["created_at"] or 0),
            )

    async def record_processed_item(
        self,
        item_key: str,
        title: str = "",
        source_url: str = "",
        file_size: int = 0,
        action_kind: str = "",
    ) -> None:
        clean = (item_key or "").strip()
        if not clean:
            return
        now = int(time.time())
        await self.conn.execute(
            """
            INSERT INTO processed_history (item_key, title, source_url, file_size, action_kind, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(item_key) DO UPDATE SET
                title = CASE WHEN excluded.title != '' THEN excluded.title ELSE processed_history.title END,
                source_url = CASE WHEN excluded.source_url != '' THEN excluded.source_url ELSE processed_history.source_url END,
                file_size = CASE WHEN excluded.file_size > 0 THEN excluded.file_size ELSE processed_history.file_size END,
                action_kind = CASE WHEN excluded.action_kind != '' THEN excluded.action_kind ELSE processed_history.action_kind END,
                created_at = excluded.created_at;
            """,
            (clean[:320], title.strip()[:140], source_url.strip()[:512], int(file_size), action_kind[:40], now),
        )
        await self.conn.execute(
            """
            DELETE FROM processed_history
            WHERE item_key NOT IN (
                SELECT item_key FROM processed_history ORDER BY created_at DESC LIMIT 2000
            );
            """
        )
        await self.conn.commit()

    async def clear_processed_history(self) -> int:
        cursor = await self.conn.execute("DELETE FROM processed_history;")
        await self.conn.commit()
        return cursor.rowcount

