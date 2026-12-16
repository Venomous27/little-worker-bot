"""Automatic two-way bridge between a Discord server and a Fluxer community.

Features:
  * Auto-matches & creates public text channels by name
  * Two-way messages, attachments, embeds, and reply quotes
  * Bridges this bot's own embeds (welcome, level-up, custom embeds) to Fluxer
  * Two-way message edits and deletions
  * Two-way typing indicators
  * Loop prevention (ignores webhooks and other bots)
"""
from __future__ import annotations

import asyncio
import json
import logging
import random
import re
import sys
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional

import aiohttp
import discord
from discord import app_commands
from discord.ext import commands

import config

log = logging.getLogger(__name__)

WEBHOOK_NAME = "Chat Bridge"
DEFAULT_FLUXER_GATEWAY = "wss://gateway.fluxer.app"
FATAL_CLOSE_CODES = {4004, 4010, 4011, 4012, 4013, 4014}
FLUXER_TEXT_TYPES = {0, 5}
VIEW_CHANNEL = 1 << 10
MAX_CONTENT = 2000
TYPING_COOLDOWN = 8.0
DISPATCH_EVENTS = {
    "MESSAGE_CREATE",
    "MESSAGE_UPDATE",
    "MESSAGE_DELETE",
    "MESSAGE_DELETE_BULK",
    "TYPING_START",
    "CHANNEL_CREATE",
    "CHANNEL_UPDATE",
    "CHANNEL_DELETE",
}

_BLOCKED_NAME = re.compile(r"(?i)(discord|clyde)")
_LEET = str.maketrans({"o": "0", "O": "0", "l": "1", "L": "1"})


# --------------------------------------------------------------------- helpers
def _webhook_id(url: str) -> str:
    match = re.search(r"/webhooks/(\d+)/", url)
    return match.group(1) if match else ""


def _norm(name: str) -> str:
    return name.strip().lower()


def _clean_username(name: str) -> str:
    """Discord webhooks reject names containing 'discord'/'clyde' and need 1-80 chars."""
    name = _BLOCKED_NAME.sub(lambda m: m.group(0).translate(_LEET), name).strip()
    return (name or "Unknown")[:80]


def _format_reply_quote(author_name: str, text: str) -> str:
    snippet = " ".join((text or "[attachment]").split())
    if len(snippet) > 90:
        snippet = snippet[:87] + "..."
    return f"> **{author_name}**: {snippet}\n"


def _chunk(text: str, limit: int = MAX_CONTENT) -> list[str]:
    chunks: list[str] = []
    while len(text) > limit:
        cut = text.rfind("\n", 0, limit)
        if cut < limit // 2:
            cut = limit
        chunks.append(text[:cut])
        text = text[cut:].lstrip("\n")
    if text:
        chunks.append(text)
    return chunks


def build_payloads(
    content: str,
    attachment_urls: list[str],
    username: str,
    avatar_url: Optional[str],
    reply_quote: str = "",
    embeds: Optional[list[dict[str, Any]]] = None,
) -> list[dict[str, Any]]:
    body = content.strip()
    if attachment_urls:
        body = (body + "\n" if body else "") + "\n".join(attachment_urls)
    if reply_quote:
        body = reply_quote + body

    clean_embeds = (embeds or [])[:10]
    if not body and not clean_embeds:
        return []

    pieces = _chunk(body) if body else [""]
    payloads = []
    for idx, piece in enumerate(pieces):
        payload: dict[str, Any] = {
            "username": _clean_username(username),
            "allowed_mentions": {"parse": []},
        }
        if piece:
            payload["content"] = piece
        if idx == len(pieces) - 1 and clean_embeds:
            payload["embeds"] = clean_embeds
        if avatar_url:
            payload["avatar_url"] = avatar_url
        payloads.append(payload)
    return payloads


class FatalGatewayError(Exception):
    pass


class FluxerAPIError(Exception):
    def __init__(self, status: int, body: str) -> None:
        super().__init__(f"Fluxer API HTTP {status}: {body}")
        self.status = status
        self.body = body


@dataclass
class Link:
    name: str
    discord_channel_id: int
    fluxer_channel_id: int
    discord_webhook_url: str
    fluxer_webhook_url: str


# --------------------------------------------------------------- Fluxer gateway
class FluxerGateway:
    """Minimal Fluxer Gateway client (JSON encoding, Discord-style opcodes)."""

    def __init__(
        self,
        session: aiohttp.ClientSession,
        token: str,
        api_base: str,
        gateway_url: str,
        intents: int,
        on_dispatch: Callable[[str, dict[str, Any]], Awaitable[None]],
    ) -> None:
        self.session = session
        self.token = token
        self.api_base = api_base
        self.fixed_gateway_url = gateway_url
        self.intents = intents
        self.on_dispatch = on_dispatch

        self.user_id: Optional[str] = None
        self._ws: Optional[aiohttp.ClientWebSocketResponse] = None
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._seq: Optional[int] = None
        self._session_id: Optional[str] = None
        self._resume_url: Optional[str] = None
        self._acked = True
        self._closed = False

    async def run(self) -> None:
        backoff = 1.0
        while not self._closed:
            try:
                await self._connect_once()
                backoff = 1.0
            except FatalGatewayError as exc:
                log.error("Fluxer gateway stopped permanently: %s", exc)
                return
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Fluxer gateway error")
            if self._closed:
                return
            log.info("Reconnecting to Fluxer gateway in %.0fs", backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60.0)

    async def stop(self) -> None:
        self._closed = True
        if self._heartbeat_task:
            self._heartbeat_task.cancel()
        if self._ws is not None and not self._ws.closed:
            await self._ws.close()

    async def _discover_url(self) -> str:
        if self.fixed_gateway_url:
            return self.fixed_gateway_url
        try:
            async with self.session.get(
                f"{self.api_base}/v1/gateway/bot",
                headers={"Authorization": f"Bot {self.token}"},
            ) as resp:
                if resp.status == 200:
                    data = await resp.json(content_type=None)
                    if data.get("url"):
                        return data["url"]
                elif resp.status == 401:
                    raise FatalGatewayError("Fluxer rejected FLUXER_BOT_TOKEN (401)")
                else:
                    log.warning("Gateway discovery returned HTTP %s", resp.status)
        except aiohttp.ClientError:
            log.warning("Gateway discovery failed; using default URL")
        return DEFAULT_FLUXER_GATEWAY

    async def _connect_once(self) -> None:
        base = self._resume_url if (self._session_id and self._resume_url) else await self._discover_url()
        url = f"{base.rstrip('/')}/?v=1&encoding=json"
        log.info("Connecting to Fluxer gateway %s", base)
        ws = await self.session.ws_connect(url, max_msg_size=0, heartbeat=None)
        self._ws = ws
        self._acked = True
        try:
            async for msg in ws:
                if msg.type == aiohttp.WSMsgType.TEXT:
                    raw = msg.data
                elif msg.type == aiohttp.WSMsgType.BINARY:
                    try:
                        raw = msg.data.decode("utf-8")
                    except UnicodeDecodeError:
                        log.warning("Received undecodable binary frame (compression?) - ignoring")
                        continue
                else:
                    break
                try:
                    payload = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                await self._handle(payload)
        finally:
            if self._heartbeat_task:
                self._heartbeat_task.cancel()
                self._heartbeat_task = None
            code = ws.close_code
            if not ws.closed:
                await ws.close()
            self._ws = None

        if code in FATAL_CLOSE_CODES:
            raise FatalGatewayError(f"closed with fatal code {code}")
        log.info("Fluxer gateway closed (code=%s)", code)

    async def _send(self, op: int, data: Any) -> None:
        if self._ws is not None and not self._ws.closed:
            await self._ws.send_json({"op": op, "d": data})

    async def _identify(self) -> None:
        await self._send(
            2,
            {
                "token": self.token,
                "intents": self.intents,
                "properties": {
                    "os": sys.platform,
                    "browser": "discord-fluxer-bridge",
                    "device": "discord-fluxer-bridge",
                },
            },
        )

    async def _resume(self) -> None:
        await self._send(
            6, {"token": self.token, "session_id": self._session_id, "seq": self._seq}
        )

    async def _heartbeat_loop(self, interval: float) -> None:
        await asyncio.sleep(interval * random.random())
        while True:
            if not self._acked:
                log.warning("Fluxer heartbeat not acknowledged; reconnecting")
                if self._ws is not None:
                    await self._ws.close(code=4000)
                return
            self._acked = False
            await self._send(1, self._seq)
            await asyncio.sleep(interval)

    async def _handle(self, payload: dict[str, Any]) -> None:
        op = payload.get("op")
        data = payload.get("d")
        if payload.get("s") is not None:
            self._seq = payload["s"]

        if op == 10:  # Hello
            interval = float(data["heartbeat_interval"]) / 1000.0
            if self._heartbeat_task:
                self._heartbeat_task.cancel()
            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop(interval))
            if self._session_id and self._seq is not None:
                await self._resume()
            else:
                await self._identify()
        elif op == 11:  # Heartbeat ACK
            self._acked = True
        elif op == 1:
            await self._send(1, self._seq)
        elif op == 7:  # Reconnect
            if self._ws is not None:
                await self._ws.close()
        elif op == 9:  # Invalid session
            if not data:
                self._session_id = None
                self._seq = None
                self._resume_url = None
            if self._ws is not None:
                await self._ws.close()
        elif op == 0:  # Dispatch
            event = payload.get("t")
            if event == "READY":
                self._session_id = data.get("session_id")
                self._resume_url = data.get("resume_gateway_url")
                self.user_id = str((data.get("user") or {}).get("id") or "") or None
                log.info("Fluxer gateway READY (bot id %s)", self.user_id)
            elif event == "RESUMED":
                log.info("Fluxer gateway resumed")
            elif event in DISPATCH_EVENTS and isinstance(data, dict):
                asyncio.create_task(self._safe_dispatch(event, data))

    async def _safe_dispatch(self, event: str, data: dict[str, Any]) -> None:
        try:
            await self.on_dispatch(event, data)
        except Exception:
            log.exception("Error handling Fluxer event %s", event)


# ------------------------------------------------------------------------- cog
class Bridge(commands.Cog):
    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot
        self.enabled = all((config.GUILD_ID, config.FLUXER_GUILD_ID, config.FLUXER_BOT_TOKEN))
        self.session: Optional[aiohttp.ClientSession] = None
        self.gateway: Optional[FluxerGateway] = None
        self._tasks: list[asyncio.Task] = []

        self.links: dict[int, Link] = {}          # keyed by Discord channel id
        self._by_fluxer: dict[int, Link] = {}     # keyed by Fluxer channel id
        self._webhook_ids: set[str] = set()       # our own webhooks (loop prevention)

        # Typing rate-limiters: channel_id -> last monotonic timestamp
        self._d2f_typing: dict[int, float] = {}
        self._f2d_typing: dict[int, float] = {}

        # Queue items: (direction, source_msg_id, discord_channel_id, webhook_url, payloads)
        self._to_fluxer: asyncio.Queue = asyncio.Queue(maxsize=1000)
        self._to_discord: asyncio.Queue = asyncio.Queue(maxsize=1000)
        self._resync = asyncio.Event()
        self._sync_lock = asyncio.Lock()

    # ---------------------------------------------------------------- lifecycle
    async def cog_load(self) -> None:
        if not self.enabled:
            log.warning(
                "Bridge disabled: set GUILD_ID, FLUXER_GUILD_ID and FLUXER_BOT_TOKEN in .env"
            )
            return
        for row in await self.bot.db.get_bridge_links():
            self._add_link(
                Link(
                    name=row["name"],
                    discord_channel_id=row["discord_channel_id"],
                    fluxer_channel_id=row["fluxer_channel_id"],
                    discord_webhook_url=row["discord_webhook_url"],
                    fluxer_webhook_url=row["fluxer_webhook_url"],
                )
            )
        log.info("Bridge: loaded %d saved channel link(s)", len(self.links))

        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20))
        self.gateway = FluxerGateway(
            session=self.session,
            token=config.FLUXER_BOT_TOKEN,
            api_base=config.FLUXER_API_BASE,
            gateway_url=config.FLUXER_GATEWAY_URL,
            intents=config.FLUXER_INTENTS,
            on_dispatch=self._on_fluxer_dispatch,
        )
        self._tasks = [
            asyncio.create_task(self.gateway.run(), name="fluxer-gateway"),
            asyncio.create_task(self._worker(self._to_fluxer, "Fluxer"), name="bridge-to-fluxer"),
            asyncio.create_task(self._worker(self._to_discord, "Discord"), name="bridge-to-discord"),
            asyncio.create_task(self._sync_loop(), name="bridge-sync"),
        ]

    async def cog_unload(self) -> None:
        if self.gateway:
            await self.gateway.stop()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        if self.session:
            await self.session.close()

    # --------------------------------------------------------- link bookkeeping
    def _add_link(self, link: Link) -> None:
        self.links[link.discord_channel_id] = link
        self._by_fluxer[link.fluxer_channel_id] = link
        self._webhook_ids.add(_webhook_id(link.discord_webhook_url))
        self._webhook_ids.add(_webhook_id(link.fluxer_webhook_url))
        self._webhook_ids.discard("")

    async def _drop_link(self, link: Link) -> None:
        self.links.pop(link.discord_channel_id, None)
        self._by_fluxer.pop(link.fluxer_channel_id, None)
        self._webhook_ids.discard(_webhook_id(link.discord_webhook_url))
        self._webhook_ids.discard(_webhook_id(link.fluxer_webhook_url))
        await self.bot.db.delete_bridge_link(link.discord_channel_id)
        log.info("Bridge: unlinked #%s", link.name)

    def _invalidate_url(self, url: str) -> None:
        for link in list(self.links.values()):
            if url in (link.discord_webhook_url, link.fluxer_webhook_url):
                asyncio.create_task(self._drop_link(link))
                self._resync.set()
                return

    # ------------------------------------------------------------ Fluxer REST
    async def _fx(
        self,
        method: str,
        path: str,
        *,
        json_body: Optional[dict[str, Any]] = None,
        expect_json: bool = True,
    ) -> Any:
        assert self.session is not None
        url = f"{config.FLUXER_API_BASE}{path}"
        headers = {"Authorization": f"Bot {config.FLUXER_BOT_TOKEN}"}
        for _ in range(4):
            async with self.session.request(method, url, headers=headers, json=json_body) as resp:
                if resp.status == 429:
                    try:
                        data = await resp.json(content_type=None)
                        wait = float(data.get("retry_after", 1))
                    except Exception:
                        wait = 1.0
                    await asyncio.sleep(min(wait, 30))
                    continue
                if resp.status >= 400:
                    raise FluxerAPIError(resp.status, (await resp.text())[:300])
                if resp.status == 204 or not expect_json:
                    return None
                return await resp.json(content_type=None)
        raise FluxerAPIError(429, "rate limited repeatedly")

    # -------------------------------------------------------------------- sync
    def _discord_ok(self, channel: discord.TextChannel) -> bool:
        if _norm(channel.name) in config.BRIDGE_EXCLUDE_CHANNELS:
            return False
        return channel.permissions_for(channel.guild.default_role).view_channel

    @staticmethod
    def _fluxer_ok(channel: dict[str, Any]) -> bool:
        if _norm(channel.get("name") or "") in config.BRIDGE_EXCLUDE_CHANNELS:
            return False
        for ow in channel.get("permission_overwrites") or []:
            if str(ow.get("id")) == str(config.FLUXER_GUILD_ID):
                try:
                    deny = int(ow.get("deny") or 0)
                except (TypeError, ValueError):
                    deny = 0
                if deny & VIEW_CHANNEL:
                    return False
        return True

    async def _ensure_discord_webhook(self, channel: discord.TextChannel) -> str:
        assert self.bot.user is not None
        for hook in await channel.webhooks():
            if (
                hook.name == WEBHOOK_NAME
                and hook.token
                and hook.user is not None
                and hook.user.id == self.bot.user.id
            ):
                return hook.url
        hook = await channel.create_webhook(name=WEBHOOK_NAME, reason="Fluxer bridge")
        return hook.url

    async def _ensure_fluxer_webhook(self, channel_id: int) -> str:
        try:
            existing = await self._fx("GET", f"/v1/channels/{channel_id}/webhooks")
        except FluxerAPIError:
            existing = []
        for hook in existing or []:
            if hook.get("name") == WEBHOOK_NAME:
                try:
                    await self._fx("DELETE", f"/v1/webhooks/{hook['id']}", expect_json=False)
                except FluxerAPIError:
                    pass
        created = await self._fx(
            "POST", f"/v1/channels/{channel_id}/webhooks", json_body={"name": WEBHOOK_NAME}
        )
        return f"{config.FLUXER_API_BASE}/v1/webhooks/{created['id']}/{created['token']}"

    async def _create_link(self, dch: discord.TextChannel, fch: dict[str, Any]) -> bool:
        fluxer_id = int(fch["id"])
        try:
            d_url = await self._ensure_discord_webhook(dch)
            f_url = await self._ensure_fluxer_webhook(fluxer_id)
        except discord.Forbidden:
            log.warning("Bridge: I need Manage Webhooks in Discord #%s", dch.name)
            return False
        except (discord.HTTPException, FluxerAPIError, KeyError) as exc:
            log.warning("Bridge: couldn't link #%s: %s", dch.name, exc)
            return False
        link = Link(dch.name, dch.id, fluxer_id, d_url, f_url)
        await self.bot.db.save_bridge_link(dch.id, fluxer_id, dch.name, d_url, f_url)
        self._add_link(link)
        log.info("Bridge: linked Discord #%s <-> Fluxer channel %s", dch.name, fluxer_id)
        await asyncio.sleep(0.5)
        return True

    async def _sync(self) -> int:
        async with self._sync_lock:
            guild = self.bot.get_guild(config.GUILD_ID)
            if guild is None:
                log.warning("Bridge: bot is not in the server GUILD_ID=%s", config.GUILD_ID)
                return 0
            try:
                raw = await self._fx("GET", f"/v1/guilds/{config.FLUXER_GUILD_ID}/channels")
            except FluxerAPIError as exc:
                log.error("Bridge: couldn't list Fluxer channels: %s", exc)
                return 0

            all_d_names = {_norm(c.name) for c in guild.text_channels}
            all_f_names = {
                _norm(c.get("name") or "") for c in raw if c.get("type") in FLUXER_TEXT_TYPES
            }
            d_chans = {c.id: c for c in guild.text_channels if self._discord_ok(c)}
            f_chans = {
                int(c["id"]): c
                for c in raw
                if c.get("type") in FLUXER_TEXT_TYPES and self._fluxer_ok(c)
            }

            for link in list(self.links.values()):
                if link.discord_channel_id not in d_chans or link.fluxer_channel_id not in f_chans:
                    await self._drop_link(link)

            free_f: dict[str, dict[str, Any]] = {}
            for fid, fch in f_chans.items():
                if fid not in self._by_fluxer:
                    free_f.setdefault(_norm(fch.get("name") or ""), fch)

            created = 0
            for dch in d_chans.values():
                if dch.id in self.links:
                    continue
                key = _norm(dch.name)
                fch = free_f.pop(key, None)
                if fch is None and config.BRIDGE_CREATE_MISSING and key not in all_f_names:
                    try:
                        fch = await self._fx(
                            "POST",
                            f"/v1/guilds/{config.FLUXER_GUILD_ID}/channels",
                            json_body={"name": dch.name, "type": 0},
                        )
                        log.info("Bridge: created Fluxer channel for #%s",
