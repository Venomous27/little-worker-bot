"""Automatic two-way bridge between a Discord server and a Fluxer community.

Every PUBLIC text channel is bridged automatically, matched by channel name:

  * Discord #general  <->  Fluxer #general
  * Missing channels are created on the other side (BRIDGE_CREATE_MISSING=true)
  * Webhooks are created automatically in every channel - nothing to configure by hand
  * New channels are picked up instantly (channel events) and by a periodic re-scan

Discord -> Fluxer : discord.py on_message -> POST to that channel's Fluxer webhook
Fluxer -> Discord : Fluxer Gateway MESSAGE_CREATE -> POST to that channel's Discord webhook

Loop prevention: messages from webhooks, bots, or the bridge's own webhooks are ignored.
Privacy: channels that @everyone cannot view are never bridged.
"""
from __future__ import annotations

import asyncio
import json
import logging
import random
import re
import sys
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
FLUXER_TEXT_TYPES = {0, 5}          # text + announcement channels
VIEW_CHANNEL = 1 << 10
MAX_CONTENT = 2000
DISPATCH_EVENTS = {"MESSAGE_CREATE", "CHANNEL_CREATE", "CHANNEL_UPDATE", "CHANNEL_DELETE"}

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
    content: str, attachment_urls: list[str], username: str, avatar_url: Optional[str]
) -> list[dict[str, Any]]:
    body = content.strip()
    if attachment_urls:
        body = (body + "\n" if body else "") + "\n".join(attachment_urls)
    if not body:
        return []
    payloads = []
    for piece in _chunk(body):
        payload: dict[str, Any] = {
            "content": piece,
            "username": _clean_username(username),
            "allowed_mentions": {"parse": []},  # never ping across the bridge
        }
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
        """A webhook returned 401/404 (deleted?). Drop its link and re-sync to repair."""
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
        # Never bridge channels the public can't see.
        return channel.permissions_for(channel.guild.default_role).view_channel

    @staticmethod
    def _fluxer_ok(channel: dict[str, Any]) -> bool:
        if _norm(channel.get("name") or "") in config.BRIDGE_EXCLUDE_CHANNELS:
            return False
        for ow in channel.get("permission_overwrites") or []:
            if str(ow.get("id")) == str(config.FLUXER_GUILD_ID):  # @everyone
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
        # Fluxer only returns a webhook's token at creation time, so an existing one
        # we don't have saved is useless: remove stale copies and create a fresh one.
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
        await asyncio.sleep(0.5)  # be gentle with rate limits when linking many channels
        return True

    async def _sync(self) -> int:
        """Pairs channels by name, creating missing ones. Returns number of new links."""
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

            # Drop links whose channels vanished or became private/excluded.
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
                        log.info("Bridge: created Fluxer channel for #%s", dch.name)
                        await asyncio.sleep(0.5)
                    except FluxerAPIError as exc:
                        log.warning("Bridge: couldn't create Fluxer channel #%s: %s", dch.name, exc)
                        continue
                if fch is None:
                    continue
                if await self._create_link(dch, fch):
                    created += 1

            if config.BRIDGE_CREATE_MISSING:
                for key, fch in list(free_f.items()):
                    if key in all_d_names:
                        continue  # a (private/excluded) Discord channel already uses this name
                    try:
                        dch = await guild.create_text_channel(
                            name=key, reason="Bridge: mirror Fluxer channel"
                        )
                    except (discord.Forbidden, discord.HTTPException) as exc:
                        log.warning("Bridge: couldn't create Discord channel #%s: %s", key, exc)
                        continue
                    if await self._create_link(dch, fch):
                        created += 1
            return created

    async def _sync_loop(self) -> None:
        await self.bot.wait_until_ready()
        while True:
            try:
                created = await self._sync()
                if created:
                    log.info("Bridge: %d new channel link(s)", created)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Bridge sync failed")
            try:
                await asyncio.wait_for(
                    self._resync.wait(), timeout=config.BRIDGE_SYNC_INTERVAL_SECONDS
                )
            except asyncio.TimeoutError:
                pass
            await asyncio.sleep(3)  # debounce bursts of channel events
            self._resync.clear()

    # -------------------------------------------------- channel change triggers
    @commands.Cog.listener()
    async def on_guild_channel_create(self, channel: discord.abc.GuildChannel) -> None:
        if self.enabled and channel.guild.id == config.GUILD_ID:
            self._resync.set()

    @commands.Cog.listener()
    async def on_guild_channel_delete(self, channel: discord.abc.GuildChannel) -> None:
        if self.enabled and channel.guild.id == config.GUILD_ID:
            self._resync.set()

    @commands.Cog.listener()
    async def on_guild_channel_update(
        self, before: discord.abc.GuildChannel, after: discord.abc.GuildChannel
    ) -> None:
        if not self.enabled or after.guild.id != config.GUILD_ID:
            return
        if before.name != after.name or before.overwrites != after.overwrites:
            self._resync.set()

    # --------------------------------------------------- outbound queue workers
    async def _worker(self, queue: asyncio.Queue, label: str) -> None:
        while True:
            url, payload = await queue.get()
            try:
                status = await self._post_webhook(url, payload, label)
                if status in (401, 404):
                    self._invalidate_url(url)
                await asyncio.sleep(0.3)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Unexpected error posting to %s", label)
            finally:
                queue.task_done()

    async def _post_webhook(self, url: str, payload: dict[str, Any], label: str) -> int:
        """POSTs to a webhook. Returns the final HTTP status (0 = network failure)."""
        assert self.session is not None
        for attempt in range(3):
            try:
                async with self.session.post(url, json=payload) as resp:
                    if resp.status == 429:
                        try:
                            data = await resp.json(content_type=None)
                            wait = float(data.get("retry_after", 1))
                        except Exception:
                            wait = 1.0
                        await asyncio.sleep(min(wait, 30))
                        continue
                    if resp.status >= 400:
                        body = (await resp.text())[:300]
                        log.warning("%s webhook returned HTTP %s: %s", label, resp.status, body)
                    return resp.status
            except aiohttp.ClientError as exc:
                log.warning("%s webhook request failed (%s), retrying", label, exc)
                await asyncio.sleep(1 + attempt)
        log.error("Giving up on a %s webhook message after retries", label)
        return 0

    @staticmethod
    def _enqueue(
        queue: asyncio.Queue, url: str, payloads: list[dict[str, Any]], label: str
    ) -> None:
        for payload in payloads:
            try:
                queue.put_nowait((url, payload))
            except asyncio.QueueFull:
                log.warning("%s bridge queue is full; dropping a message", label)

    # ------------------------------------------------------------ Discord -> Fluxer
    @commands.Cog.listener()
    async def on_message(self, message: discord.Message) -> None:
        if not self.enabled or message.guild is None or message.guild.id != config.GUILD_ID:
            return
        link = self.links.get(message.channel.id)
        if link is None:
            return
        if message.webhook_id or message.author.bot:
            return
        if str(message.author.id) in self._webhook_ids:
            return
        if message.type not in (discord.MessageType.default, discord.MessageType.reply):
            return

        payloads = build_payloads(
            content=message.clean_content,
            attachment_urls=[a.url for a in message.attachments],
            username=message.author.display_name,
            avatar_url=message.author.display_avatar.url,
        )
        self._enqueue(self._to_fluxer, link.fluxer_webhook_url, payloads, "Fluxer")

    # ------------------------------------------------------------ Fluxer -> Discord
    async def _on_fluxer_dispatch(self, event: str, data: dict[str, Any]) -> None:
        if event == "MESSAGE_CREATE":
            await self._on_fluxer_message(data)
        elif event in ("CHANNEL_CREATE", "CHANNEL_UPDATE", "CHANNEL_DELETE"):
            if str(data.get("guild_id")) == str(config.FLUXER_GUILD_ID):
                self._resync.set()

    async def _on_fluxer_message(self, data: dict[str, Any]) -> None:
        guild_id = data.get("guild_id")
        if guild_id is not None and str(guild_id) != str(config.FLUXER_GUILD_ID):
            return
        try:
            channel_id = int(data.get("channel_id"))
        except (TypeError, ValueError):
            return
        link = self._by_fluxer.get(channel_id)
        if link is None:
            return

        author = data.get("author") or {}
        author_id = str(author.get("id") or "")
        if data.get("webhook_id") or author.get("bot"):
            return
        if self.gateway and author_id and author_id == self.gateway.user_id:
            return
        if author_id in self._webhook_ids:
            return
        if data.get("type", 0) not in (0, 19):  # default message or reply
            return

        name = author.get("global_name") or author.get("username") or "Unknown"
        avatar_hash = author.get("avatar")
        avatar_url = None
        if avatar_hash and author_id:
            avatar_url = config.FLUXER_AVATAR_URL_TEMPLATE.format(
                user_id=author_id, avatar=avatar_hash
            )

        payloads = build_payloads(
            content=data.get("content") or "",
            attachment_urls=[a["url"] for a in (data.get("attachments") or []) if a.get("url")],
            username=name,
            avatar_url=avatar_url,
        )
        self._enqueue(self._to_discord, link.discord_webhook_url, payloads, "Discord")

    # ---------------------------------------------------------------- commands
    @app_commands.command(name="bridge_sync", description="Re-scan channels and link any new ones now.")
    @app_commands.guild_only()
    @app_commands.default_permissions(administrator=True)
    @app_commands.checks.has_permissions(administrator=True)
    async def bridge_sync(self, interaction: discord.Interaction) -> None:
        if not self.enabled:
            await interaction.response.send_message("The bridge isn't configured.", ephemeral=True)
            return
        await interaction.response.defer(ephemeral=True)
        created = await self._sync()
        await interaction.followup.send(
            f"Sync done: {created} new link(s), {len(self.links)} channel(s) bridged in total.",
            ephemeral=True,
        )

    @app_commands.command(name="bridge_status", description="List the bridged channels.")
    @app_commands.guild_only()
    @app_commands.default_permissions(administrator=True)
    @app_commands.checks.has_permissions(administrator=True)
    async def bridge_status(self, interaction: discord.Interaction) -> None:
        if not self.enabled:
            await interaction.response.send_message("The bridge isn't configured.", ephemeral=True)
            return
        if not self.links:
            await interaction.response.send_message("No channels are bridged yet.", ephemeral=True)
            return
        lines = [f"<#{l.discord_channel_id}>  ↔  Fluxer `#{l.name}`" for l in self.links.values()]
        text = f"**{len(lines)} bridged channel(s)**\n" + "\n".join(lines)
        if len(text) > 1900:
            text = text[:1900].rsplit("\n", 1)[0] + "\n…"
        await interaction.response.send_message(text, ephemeral=True)


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(Bridge(bot))
