"""Async SQLite storage for leveling XP, role mappings, and bridge message links."""
from __future__ import annotations

import asyncio
import json
import os
from typing import Optional

import aiosqlite

SCHEMA = """
CREATE TABLE IF NOT EXISTS levels (
    guild_id INTEGER NOT NULL,
    user_id  INTEGER NOT NULL,
    xp       INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (guild_id, user_id)
);
CREATE INDEX IF NOT EXISTS idx_levels_xp ON levels (guild_id, xp DESC);

CREATE TABLE IF NOT EXISTS role_panels (
    message_id INTEGER PRIMARY KEY,
    guild_id   INTEGER NOT NULL,
    channel_id INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS role_panel_roles (
    message_id INTEGER NOT NULL,
    role_id    INTEGER NOT NULL,
    label      TEXT    NOT NULL,
    PRIMARY KEY (message_id, role_id)
);

CREATE TABLE IF NOT EXISTS reaction_roles (
    message_id INTEGER NOT NULL,
    emoji      TEXT    NOT NULL,
    guild_id   INTEGER NOT NULL,
    channel_id INTEGER NOT NULL,
    role_id    INTEGER NOT NULL,
    PRIMARY KEY (message_id, emoji)
);

CREATE TABLE IF NOT EXISTS bridge_links (
    discord_channel_id  INTEGER PRIMARY KEY,
    fluxer_channel_id   INTEGER NOT NULL UNIQUE,
    name                TEXT    NOT NULL,
    discord_webhook_url TEXT    NOT NULL,
    fluxer_webhook_url  TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS bridge_messages (
    direction          TEXT    NOT NULL, -- 'd2f' or 'f2d'
    source_message_id  TEXT    NOT NULL,
    discord_channel_id INTEGER NOT NULL,
    target_message_ids TEXT    NOT NULL, -- JSON list of webhook message IDs
    PRIMARY KEY (direction, source_message_id)
);
"""


class Database:
    def __init__(self, path: str) -> None:
        self.path = path
        self._conn: Optional[aiosqlite.Connection] = None
        self._lock = asyncio.Lock()

    @property
    def conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("Database is not connected")
        return self._conn

    async def connect(self) -> None:
        parent = os.path.dirname(self.path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._conn = await aiosqlite.connect(self.path)
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute("PRAGMA journal_mode=WAL")
        await self._conn.execute("PRAGMA foreign_keys=ON")
        await self._conn.executescript(SCHEMA)
        await self._conn.commit()

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    # ------------------------------------------------------------ leveling
    async def add_xp(self, guild_id: int, user_id: int, amount: int) -> tuple[int, int]:
        """Adds XP and returns (old_xp, new_xp)."""
        async with self._lock:
            async with self.conn.execute(
                "SELECT xp FROM levels WHERE guild_id = ? AND user_id = ?",
                (guild_id, user_id),
            ) as cur:
                row = await cur.fetchone()
            old_xp = row["xp"] if row else 0
            new_xp = old_xp + amount
            await self.conn.execute(
                "INSERT INTO levels (guild_id, user_id, xp) VALUES (?, ?, ?) "
                "ON CONFLICT(guild_id, user_id) DO UPDATE SET xp = excluded.xp",
                (guild_id, user_id, new_xp),
            )
            await self.conn.commit()
            return old_xp, new_xp

    async def get_xp(self, guild_id: int, user_id: int) -> int:
        async with self.conn.execute(
            "SELECT xp FROM levels WHERE guild_id = ? AND user_id = ?",
            (guild_id, user_id),
        ) as cur:
            row = await cur.fetchone()
        return row["xp"] if row else 0

    async def get_rank(self, guild_id: int, user_id: int) -> tuple[int, int]:
        """Returns (rank, total_ranked_users). Rank 1 = most XP."""
        xp = await self.get_xp(guild_id, user_id)
        async with self.conn.execute(
            "SELECT COUNT(*) AS c FROM levels WHERE guild_id = ? AND xp > ?",
            (guild_id, xp),
        ) as cur:
            ahead = (await cur.fetchone())["c"]
        async with self.conn.execute(
            "SELECT COUNT(*) AS c FROM levels WHERE guild_id = ?", (guild_id,)
        ) as cur:
            total = (await cur.fetchone())["c"]
        return ahead + 1, max(total, 1)

    # ------------------------------------------------------- button panels
    async def save_panel(
        self,
        message_id: int,
        guild_id: int,
        channel_id: int,
        roles: list[tuple[int, str]],
    ) -> None:
        async with self._lock:
            await self.conn.execute(
                "INSERT OR REPLACE INTO role_panels (message_id, guild_id, channel_id) "
                "VALUES (?, ?, ?)",
                (message_id, guild_id, channel_id),
            )
            await self.conn.execute(
                "DELETE FROM role_panel_roles WHERE message_id = ?", (message_id,)
            )
            await self.conn.executemany(
                "INSERT INTO role_panel_roles (message_id, role_id, label) VALUES (?, ?, ?)",
                [(message_id, rid, label) for rid, label in roles],
            )
            await self.conn.commit()

    async def get_panels(self) -> dict[int, list[tuple[int, str]]]:
        panels: dict[int, list[tuple[int, str]]] = {}
        async with self.conn.execute(
            "SELECT message_id, role_id, label FROM role_panel_roles ORDER BY rowid"
        ) as cur:
            async for row in cur:
                panels.setdefault(row["message_id"], []).append(
                    (row["role_id"], row["label"])
                )
        return panels

    # ------------------------------------------------------ reaction roles
    async def add_reaction_role(
        self, guild_id: int, channel_id: int, message_id: int, emoji: str, role_id: int
    ) -> None:
        async with self._lock:
            await self.conn.execute(
                "INSERT OR REPLACE INTO reaction_roles "
                "(message_id, emoji, guild_id, channel_id, role_id) VALUES (?, ?, ?, ?, ?)",
                (message_id, emoji, guild_id, channel_id, role_id),
            )
            await self.conn.commit()

    async def remove_reaction_role(self, message_id: int, emoji: str) -> bool:
        async with self._lock:
            cur = await self.conn.execute(
                "DELETE FROM reaction_roles WHERE message_id = ? AND emoji = ?",
                (message_id, emoji),
            )
            await self.conn.commit()
            return cur.rowcount > 0

    async def get_reaction_role(self, message_id: int, emoji: str) -> Optional[int]:
        async with self.conn.execute(
            "SELECT role_id FROM reaction_roles WHERE message_id = ? AND emoji = ?",
            (message_id, emoji),
        ) as cur:
            row = await cur.fetchone()
        return row["role_id"] if row else None

    # -------------------------------------------------------------- bridge
    async def get_bridge_links(self) -> list[aiosqlite.Row]:
        async with self.conn.execute("SELECT * FROM bridge_links") as cur:
            return list(await cur.fetchall())

    async def save_bridge_link(
        self,
        discord_channel_id: int,
        fluxer_channel_id: int,
        name: str,
        discord_webhook_url: str,
        fluxer_webhook_url: str,
    ) -> None:
        async with self._lock:
            await self.conn.execute(
                "INSERT OR REPLACE INTO bridge_links "
                "(discord_channel_id, fluxer_channel_id, name, discord_webhook_url, fluxer_webhook_url) "
                "VALUES (?, ?, ?, ?, ?)",
                (discord_channel_id, fluxer_channel_id, name, discord_webhook_url, fluxer_webhook_url),
            )
            await self.conn.commit()

    async def delete_bridge_link(self, discord_channel_id: int) -> None:
        async with self._lock:
            await self.conn.execute(
                "DELETE FROM bridge_links WHERE discord_channel_id = ?", (discord_channel_id,)
            )
            await self.conn.execute(
                "DELETE FROM bridge_messages WHERE discord_channel_id = ?", (discord_channel_id,)
            )
            await self.conn.commit()

    async def save_bridge_message(
        self,
        direction: str,
        source_message_id: str,
        discord_channel_id: int,
        target_message_ids: list[str],
    ) -> None:
        if not target_message_ids:
            return
        async with self._lock:
            await self.conn.execute(
                "INSERT OR REPLACE INTO bridge_messages "
                "(direction, source_message_id, discord_channel_id, target_message_ids) "
                "VALUES (?, ?, ?, ?)",
                (direction, str(source_message_id), discord_channel_id, json.dumps(target_message_ids)),
            )
            # Keep only the 5,000 most recent bridged messages to prevent unbounded growth
            await self.conn.execute(
                "DELETE FROM bridge_messages WHERE rowid NOT IN "
                "(SELECT rowid FROM bridge_messages ORDER BY rowid DESC LIMIT 5000)"
            )
            await self.conn.commit()

    async def get_bridge_message(
        self, direction: str, source_message_id: str
    ) -> Optional[tuple[int, list[str]]]:
        async with self.conn.execute(
            "SELECT discord_channel_id, target_message_ids FROM bridge_messages "
            "WHERE direction = ? AND source_message_id = ?",
            (direction, str(source_message_id)),
        ) as cur:
            row = await cur.fetchone()
        if not row:
            return None
        return row["discord_channel_id"], json.loads(row["target_message_ids"])

    async def delete_bridge_message(self, direction: str, source_message_id: str) -> None:
        async with self._lock:
            await self.conn.execute(
                "DELETE FROM bridge_messages WHERE direction = ? AND source_message_id = ?",
                (direction, str(source_message_id)),
            )
            await self.conn.commit()
