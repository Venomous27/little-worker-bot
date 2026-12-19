"""Automatic two-way bridge between a Discord server and a Fluxer community.

Every public text channel is paired by name (missing ones are created), webhooks are set up
automatically, and these things are mirrored in both directions:

  * messages (author name + avatar), attachments and reply quotes
  * everything this bot posts on either platform (welcome, level-up, /rank, !rank, ...),
    with embeds rendered as Markdown on the other side
  * edits and deletes (single and bulk)
  * typing indicators
  * mentions, shown as readable @names / #channels instead of raw IDs

Loop prevention: webhook messages, other bots and the bridge's own webhooks are ignored.
Edits/deletes only act on messages the bridge itself recorded, and every job for a direction
goes through one ordered queue, so an edit or delete can never overtake the original send.
Channels that @everyone cannot view are never bridged.

The Fluxer connection itself lives in fluxer.py and is shared with the Fluxer-side bot features.
"""
from __future__ import annotations

import asyncio
import logging
import re
import time
from dataclasses import dataclass
from typing import Any, Optional

import discord
from discord import app_commands
from discord.ext import commands

import config
from cards import embeds_to_markdown
from fluxer import FluxerAPIError, user_avatar

log = logging.getLogger(__name__)

D2F, F2D = "d2f", "f2d"                 # Discord -> Fluxer, Fluxer -> Discord
TARGET = {D2F: "Fluxer", F2D: "Discord"}  # where messages of that direction are posted

WEBHOOK_NAME = "Chat Bridge"
BRIDGE_USERNAME = "Little_Worker"       # fallback name on Fluxer (Fluxer names can't have spaces)
FLUXER_TEXT_TYPES = {0, 5}              # text + announcement channels
VIEW_CHANNEL = 1 << 10
MAX_CONTENT = 2000
TYPING_COOLDOWN = 8.0
BRIDGED_TYPES = (
    discord.MessageType.default,
    discord.MessageType.reply,
    discord.MessageType.chat_input_command,
)
FLUXER_EVENTS = (
    "MESSAGE_CREATE",
    "MESSAGE_UPDATE",
    "MESSAGE_DELETE",
    "MESSAGE_DELETE_BULK",
    "TYPING_START",
    "CHANNEL_CREATE",
    "CHANNEL_UPDATE",
    "CHANNEL_DELETE",
)

_BLOCKED_NAME = re.compile(r"(?i)(discord|clyde)")
_LEET = str.maketrans({"o": "0", "O": "0", "l": "1", "L": "1"})
_CUSTOM_EMOJI = re.compile(r"<a?:(\w+):\d+>")
_USER_MENTION = re.compile(r"<@!?(\d+)>")
_ROLE_MENTION = re.compile(r"<@&(\d+)>")
_CHANNEL_MENTION = re.compile(r"<#(\d+)>")


# --------------------------------------------------------------------- helpers
def _webhook_id(url: str) -> str:
    match = re.search(r"/webhooks/(\d+)/", url)
    return match.group(1) if match else ""


def _norm(name: str) -> str:
    return name.strip().lower()


def _to_int(value: Any) -> Optional[int]:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _clean_username(name: str) -> str:
    """Discord webhooks reject names containing 'discord'/'clyde' and need 1-80 chars."""
    name = _BLOCKED_NAME.sub(lambda m: m.group(0).translate(_LEET), name).strip()
    return (name or "Unknown")[:80]


def _plain(text: str, mentions: Optional[list[dict[str, Any]]] = None) -> str:
    """Custom emoji become ':name:'; <@id> becomes '@name' when the name is known.

    Mentions whose name isn't known here are left alone and resolved later by Bridge._humanize.
    """
    names = {
        str(u["id"]): u.get("global_name") or u.get("username") or "user"
        for u in mentions or []
        if u.get("id")
    }
    text = _USER_MENTION.sub(
        lambda m: "@" + names[m.group(1)] if m.group(1) in names else m.group(0), text
    )
    return _CUSTOM_EMOJI.sub(r":\1:", text)


def _quote(author: str, text: str) -> str:
    snippet = " ".join((text or "[attachment]").split())
    if len(snippet) > 90:
        snippet = snippet[:87] + "..."
    return f"> **{author}**: {snippet}\n"


def _compose(
    content: str,
    *,
    embeds: Optional[list[dict[str, Any]]] = None,
    urls: list[str] | None = None,
    quote: str = "",
) -> str:
    """Builds the text that gets posted: content, embeds, attachment links, then a reply quote."""
    parts = [content.strip(), embeds_to_markdown(embeds) if embeds else "", *(urls or [])]
    body = "\n".join(p for p in parts if p)
    return quote + body if body else ""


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


@dataclass
class Link:
    name: str
    discord_channel_id: int
    fluxer_channel_id: int
    discord_webhook_url: str
    fluxer_webhook_url: str

    def webhook_for(self, direction: str) -> str:
        """The webhook messages of this direction are posted through."""
        return self.fluxer_webhook_url if direction == D2F else self.discord_webhook_url


@dataclass
class Job:
    kind: str                      # "send" | "edit" | "delete"
    direction: str                 # D2F | F2D
    link: Link
    source_ids: list[str]          # ids of the ORIGINAL message(s)
    body: str = ""
    username: str = ""
    avatar_url: Optional[str] = None


# ------------------------------------------------------------------------- cog
class Bridge(commands.Cog):
    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot
        self.fx = bot.fluxer
        self.enabled = self.fx is not None and bool(config.GUILD_ID and config.FLUXER_GUILD_ID)
        self._tasks: list[asyncio.Task] = []

        self.links: dict[int, Link] = {}          # keyed by Discord channel id
        self._by_fluxer: dict[int, Link] = {}     # keyed by Fluxer channel id
        self._webhook_ids: set[str] = set()       # our own webhooks (loop prevention)

        self._queues = {D2F: asyncio.Queue(maxsize=1000), F2D: asyncio.Queue(maxsize=1000)}
        self._inflight: set[tuple[str, str]] = set()   # sends queued but not finished yet
        self._typing_at: dict[tuple[str, int], float] = {}
        self._resync = asyncio.Event()
        self._sync_lock = asyncio.Lock()

    # ---------------------------------------------------------------- lifecycle
    async def cog_load(self) -> None:
        if not self.enabled:
            log.warning("Bridge disabled: set GUILD_ID, FLUXER_GUILD_ID and FLUXER_BOT_TOKEN in .env")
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

        self.fx.on(FLUXER_EVENTS, self._on_fluxer_dispatch)
        self._tasks = [
            asyncio.create_task(self._worker(D2F), name="bridge-d2f"),
            asyncio.create_task(self._worker(F2D), name="bridge-f2d"),
            asyncio.create_task(self._sync_loop(), name="bridge-sync"),
        ]

    async def cog_unload(self) -> None:
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()

    # --------------------------------------------------------- link bookkeeping
    def _add_link(self, link: Link) -> None:
        self.links[link.discord_channel_id] = link
        self._by_fluxer[link.fluxer_channel_id] = link
        self._webhook_ids |= {_webhook_id(link.discord_webhook_url), _webhook_id(link.fluxer_webhook_url)}
        self._webhook_ids.discard("")

    async def _drop_link(self, link: Link) -> None:
        self.links.pop(link.discord_channel_id, None)
        self._by_fluxer.pop(link.fluxer_channel_id, None)
        self._webhook_ids -= {_webhook_id(link.discord_webhook_url), _webhook_id(link.fluxer_webhook_url)}
        await self.bot.db.delete_bridge_link(link.discord_channel_id)
        log.info("Bridge: unlinked #%s", link.name)

    def _invalidate_url(self, url: str) -> None:
        """A webhook returned 401/404 (deleted?). Drop its link and re-sync to repair it."""
        for link in list(self.links.values()):
            if url in (link.discord_webhook_url, link.fluxer_webhook_url):
                asyncio.create_task(self._drop_link(link))
                self._resync.set()
                return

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
            if str(ow.get("id")) == str(config.FLUXER_GUILD_ID):  # the @everyone overwrite
                if (_to_int(ow.get("deny")) or 0) & VIEW_CHANNEL:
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
        # Fluxer only returns a webhook's token when it's created, so stale copies are useless.
        try:
            existing = await self.fx.api("GET", f"/v1/channels/{channel_id}/webhooks", quiet=True)
        except FluxerAPIError:
            existing = []
        for hook in existing or []:
            if hook.get("name") == WEBHOOK_NAME:
                try:
                    await self.fx.api("DELETE", f"/v1/webhooks/{hook['id']}", quiet=True)
                except FluxerAPIError:
                    pass
        created = await self.fx.api(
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
        await self.bot.db.save_bridge_link(dch.id, fluxer_id, dch.name, d_url, f_url)
        self._add_link(Link(dch.name, dch.id, fluxer_id, d_url, f_url))
        log.info("Bridge: linked Discord #%s <-> Fluxer channel %s", dch.name, fluxer_id)
        await asyncio.sleep(0.5)  # be gentle with rate limits when linking many channels
        return True

    async def _sync(self) -> int:
        """Pairs channels by name, creating missing ones. Returns the number of new links."""
        async with self._sync_lock:
            guild = self.bot.get_guild(config.GUILD_ID)
            if guild is None:
                log.warning("Bridge: bot is not in the server GUILD_ID=%s", config.GUILD_ID)
                return 0
            try:
                raw = await self.fx.api("GET", f"/v1/guilds/{config.FLUXER_GUILD_ID}/channels")
            except FluxerAPIError as exc:
                log.error("Bridge: couldn't list Fluxer channels: %s", exc)
                return 0

            fluxer_text = [c for c in raw if c.get("type") in FLUXER_TEXT_TYPES]
            all_d_names = {_norm(c.name) for c in guild.text_channels}
            all_f_names = {_norm(c.get("name") or "") for c in fluxer_text}
            d_chans = {c.id: c for c in guild.text_channels if self._discord_ok(c)}
            f_chans = {int(c["id"]): c for c in fluxer_text if self._fluxer_ok(c)}

            # Drop links whose channels vanished or became private/excluded.
            for link in list(self.links.values()):
                if link.discord_channel_id not in d_chans or link.fluxer_channel_id not in f_chans:
                    await self._drop_link(link)

            free_f = {
                _norm(c.get("name") or ""): c for fid, c in f_chans.items() if fid not in self._by_fluxer
            }
            created = 0
            for dch in d_chans.values():
                if dch.id in self.links:
                    continue
                key = _norm(dch.name)
                fch = free_f.pop(key, None)
                if fch is None and config.BRIDGE_CREATE_MISSING and key not in all_f_names:
                    try:
                        fch = await self.fx.api(
                            "POST",
                            f"/v1/guilds/{config.FLUXER_GUILD_ID}/channels",
                            json_body={"name": dch.name, "type": 0},
                        )
                        log.info("Bridge: created Fluxer channel for #%s", dch.name)
                        await asyncio.sleep(0.5)
                    except FluxerAPIError as exc:
                        log.warning("Bridge: couldn't create Fluxer channel #%s: %s", dch.name, exc)
                        continue
                if fch is not None and await self._create_link(dch, fch):
                    created += 1

            if config.BRIDGE_CREATE_MISSING:
                for key, fch in list(free_f.items()):
                    if key in all_d_names:
                        continue  # a private/excluded Discord channel already uses this name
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
                await asyncio.wait_for(self._resync.wait(), timeout=config.BRIDGE_SYNC_INTERVAL_SECONDS)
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
        if self.enabled and after.guild.id == config.GUILD_ID:
            if before.name != after.name or before.overwrites != after.overwrites:
                self._resync.set()

    # ------------------------------------------------------- job queue + workers
    def _submit(self, job: Job) -> None:
        try:
            self._queues[job.direction].put_nowait(job)
        except asyncio.QueueFull:
            log.warning("%s bridge queue is full; dropping a %s", TARGET[job.direction], job.kind)
            return
        if job.kind == "send":
            self._inflight.add((job.direction, job.source_ids[0]))

    async def _is_tracked(self, direction: str, source_id: str) -> bool:
        """True if the bridge has (or is about to have) a copy of this original message."""
        return (direction, source_id) in self._inflight or (
            await self.bot.db.get_bridge_message(direction, source_id) is not None
        )

    async def _worker(self, direction: str) -> None:
        queue = self._queues[direction]
        while True:
            job = await queue.get()
            try:
                if job.kind == "send":
                    await self._send(job)
                elif job.kind == "edit":
                    await self._edit(job)
                else:
                    await self._delete(job)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Bridge %s job to %s failed", job.kind, TARGET[direction])
            finally:
                if job.kind == "send":
                    self._inflight.discard((direction, job.source_ids[0]))
                queue.task_done()

    async def _humanize(self, direction: str, text: str) -> str:
        """Replaces raw <@id> / <@&id> / <#id> with readable @name / #channel text.

        Needed for embeds (Discord only resolves mentions in message text, not in embeds) and for
        users the other side's message payload didn't list. Done in the worker so it can look
        names up without disturbing message order.
        """
        if "<" not in text:
            return text
        names = {uid: await self._user_name(direction, int(uid)) for uid in set(_USER_MENTION.findall(text))}
        text = _USER_MENTION.sub(lambda m: "@" + names[m.group(1)], text)
        text = _ROLE_MENTION.sub(lambda m: "@" + self._role_name(direction, int(m.group(1))), text)
        return _CHANNEL_MENTION.sub(lambda m: "#" + self._channel_name(direction, int(m.group(1))), text)

    async def _user_name(self, direction: str, user_id: int) -> str:
        if direction == F2D:                        # a Fluxer user
            return await self.fx.resolve_name(str(user_id))
        guild = self.bot.get_guild(config.GUILD_ID)  # a Discord user
        member = guild.get_member(user_id) if guild else None
        if member is not None:
            return member.display_name
        user = self.bot.get_user(user_id)
        if user is None:
            try:
                user = await self.bot.fetch_user(user_id)
            except discord.HTTPException:
                return "user"
        return user.display_name

    def _role_name(self, direction: str, role_id: int) -> str:
        guild = self.bot.get_guild(config.GUILD_ID)
        role = guild.get_role(role_id) if direction == D2F and guild else None
        return role.name if role else "role"

    def _channel_name(self, direction: str, channel_id: int) -> str:
        if direction == F2D:
            link = self._by_fluxer.get(channel_id)
            return link.name if link else "channel"
        guild = self.bot.get_guild(config.GUILD_ID)
        channel = guild.get_channel(channel_id) if guild else None
        return channel.name if channel else "channel"

    async def _post(self, job: Job, content: str) -> tuple[int, Optional[str]]:
        """Posts one message through the destination webhook. Returns (status, new message id)."""
        url = job.link.webhook_for(job.direction)
        payload: dict[str, Any] = {
            "content": content,
            "username": _clean_username(job.username),
            "allowed_mentions": {"parse": []},
        }
        if job.avatar_url:
            payload["avatar_url"] = job.avatar_url
        status, data = await self.fx.request("POST", f"{url}?wait=true", json_body=payload)
        if status == 400 and job.username != BRIDGE_USERNAME:
            # The custom name/avatar was refused: post as the bridge but keep the attribution.
            fallback = {
                "content": f"**{job.username}**: {content}"[:MAX_CONTENT],
                "username": BRIDGE_USERNAME,
                "allowed_mentions": {"parse": []},
            }
            status, data = await self.fx.request("POST", f"{url}?wait=true", json_body=fallback)
        message_id = str(data["id"]) if isinstance(data, dict) and data.get("id") else None
        return status, message_id

    async def _send(self, job: Job) -> None:
        ids: list[str] = []
        for chunk in _chunk(await self._humanize(job.direction, job.body)):
            status, message_id = await self._post(job, chunk)
            if status in (401, 404):
                self._invalidate_url(job.link.webhook_for(job.direction))
                break
            if message_id:
                ids.append(message_id)
            await asyncio.sleep(0.25)
        if ids:
            await self.bot.db.save_bridge_message(
                job.direction, job.source_ids[0], job.link.discord_channel_id, ids
            )

    async def _edit(self, job: Job) -> None:
        mapped = await self.bot.db.get_bridge_message(job.direction, job.source_ids[0])
        chunks = _chunk(await self._humanize(job.direction, job.body))
        if not mapped or not chunks:
            return
        url = job.link.webhook_for(job.direction)
        target_ids = mapped[1]
        if len(chunks) == len(target_ids):
            for message_id, chunk in zip(target_ids, chunks):
                await self.fx.request(
                    "PATCH",
                    f"{url}/messages/{message_id}",
                    json_body={"content": chunk, "allowed_mentions": {"parse": []}},
                )
            return
        # The text now needs a different number of messages: replace the old copies.
        for message_id in target_ids:
            await self.fx.request("DELETE", f"{url}/messages/{message_id}")
        await self.bot.db.delete_bridge_message(job.direction, job.source_ids[0])
        await self._send(job)

    async def _delete(self, job: Job) -> None:
        url = job.link.webhook_for(job.direction)
        for source_id in job.source_ids:
            mapped = await self.bot.db.get_bridge_message(job.direction, source_id)
            if not mapped:
                continue
            for message_id in mapped[1]:
                await self.fx.request("DELETE", f"{url}/messages/{message_id}")
            await self.bot.db.delete_bridge_message(job.direction, source_id)

    def _typing_ready(self, direction: str, channel_id: int) -> bool:
        now = time.monotonic()
        key = (direction, channel_id)
        if now - self._typing_at.get(key, 0.0) < TYPING_COOLDOWN:
            return False
        self._typing_at[key] = now
        return True

    # ------------------------------------------------------------ Discord -> Fluxer
    def _is_own(self, author: discord.abc.User) -> bool:
        return self.bot.user is not None and author.id == self.bot.user.id

    def _foreign_webhook(self, webhook_id: Any) -> bool:
        """True for webhook messages from anyone but this bot.

        Slash-command replies carry this bot's application id as their webhook_id, so they must
        count as the bot's own messages and get bridged.
        """
        if not webhook_id:
            return False
        return int(webhook_id) != (self.bot.application_id or (self.bot.user.id if self.bot.user else 0))

    def _discord_body(self, message: discord.Message) -> str:
        quote = ""
        ref = message.reference
        if ref is not None and isinstance(ref.resolved, discord.Message):
            quote = _quote(ref.resolved.author.display_name, _plain(ref.resolved.clean_content))
        # Rich embeds are mirrored for this bot's own messages only; link previews are skipped
        # because Fluxer builds its own.
        embeds = [e.to_dict() for e in message.embeds if e.type == "rich"] if self._is_own(message.author) else []
        return _compose(
            _plain(message.clean_content),
            embeds=embeds,
            urls=[a.url for a in message.attachments],
            quote=quote,
        )

    @commands.Cog.listener()
    async def on_message(self, message: discord.Message) -> None:
        link = self.links.get(message.channel.id) if self.enabled else None
        if link is None or self._foreign_webhook(message.webhook_id) or message.type not in BRIDGED_TYPES:
            return
        own = self._is_own(message.author)
        if (message.author.bot and not own) or str(message.author.id) in self._webhook_ids:
            return
        body = self._discord_body(message)
        if body:
            username = BRIDGE_USERNAME if own else message.author.display_name
            self._submit(
                Job("send", D2F, link, [str(message.id)], body, username, message.author.display_avatar.url)
            )

    @commands.Cog.listener()
    async def on_raw_message_edit(self, payload: discord.RawMessageUpdateEvent) -> None:
        link = self.links.get(payload.channel_id) if self.enabled else None
        data = payload.data
        # Link-preview updates carry no edited_timestamp, so they're skipped here.
        if link is None or self._foreign_webhook(data.get("webhook_id")) or not data.get("edited_timestamp"):
            return
        source_id = str(payload.message_id)
        channel = self.bot.get_channel(payload.channel_id)
        if channel is None or not await self._is_tracked(D2F, source_id):
            return
        try:
            message = await channel.fetch_message(payload.message_id)
        except discord.HTTPException:
            return
        body = self._discord_body(message)
        if body:
            self._submit(Job("edit", D2F, link, [source_id], body))

    @commands.Cog.listener()
    async def on_raw_message_delete(self, payload: discord.RawMessageDeleteEvent) -> None:
        link = self.links.get(payload.channel_id) if self.enabled else None
        if link is not None:
            self._submit(Job("delete", D2F, link, [str(payload.message_id)]))

    @commands.Cog.listener()
    async def on_raw_bulk_message_delete(self, payload: discord.RawBulkMessageDeleteEvent) -> None:
        link = self.links.get(payload.channel_id) if self.enabled else None
        if link is not None:
            self._submit(Job("delete", D2F, link, [str(i) for i in payload.message_ids]))

    @commands.Cog.listener()
    async def on_typing(self, channel: discord.abc.Messageable, user: discord.abc.User, when: Any) -> None:
        link = self.links.get(getattr(channel, "id", 0)) if self.enabled else None
        if link is None or user.bot or not self._typing_ready(D2F, link.discord_channel_id):
            return
        try:
            await self.fx.api("POST", f"/v1/channels/{link.fluxer_channel_id}/typing", quiet=True)
        except FluxerAPIError:
            pass

    # ------------------------------------------------------------ Fluxer -> Discord
    def _fluxer_own(self, author: dict[str, Any]) -> bool:
        return bool(author.get("id")) and str(author["id"]) == self.fx.user_id

    def _fluxer_body(self, data: dict[str, Any]) -> str:
        quote = ""
        ref = data.get("referenced_message")
        if isinstance(ref, dict):
            ref_author = ref.get("author") or {}
            quote = _quote(
                ref_author.get("global_name") or ref_author.get("username") or "Unknown",
                _plain(ref.get("content") or "", ref.get("mentions")),
            )
        # As on Discord, embeds are only mirrored for this bot's own messages.
        embeds = data.get("embeds") if self._fluxer_own(data.get("author") or {}) else None
        return _compose(
            _plain(data.get("content") or "", data.get("mentions")),
            embeds=embeds,
            urls=[a["url"] for a in data.get("attachments") or [] if a.get("url")],
            quote=quote,
        )

    def _skip_fluxer_author(self, data: dict[str, Any]) -> bool:
        """True for messages written by another bot, a webhook, or the bridge's own webhooks."""
        author = data.get("author") or {}
        if data.get("webhook_id"):
            return True
        if self._fluxer_own(author):
            return False  # this bot's own messages are bridged
        return bool(author.get("bot") or str(author.get("id")) in self._webhook_ids)

    async def _on_fluxer_dispatch(self, event: str, data: dict[str, Any]) -> None:
        if event in ("CHANNEL_CREATE", "CHANNEL_UPDATE", "CHANNEL_DELETE"):
            if str(data.get("guild_id")) == str(config.FLUXER_GUILD_ID):
                self._resync.set()
            return
        link = self._by_fluxer.get(_to_int(data.get("channel_id")) or 0)
        if link is None:
            return

        if event == "MESSAGE_CREATE":
            source_id = str(data.get("id") or "")
            if source_id and data.get("type", 0) in (0, 19) and not self._skip_fluxer_author(data):
                body = self._fluxer_body(data)
                if body:
                    author = data.get("author") or {}
                    if self._fluxer_own(author) and self.bot.user is not None:
                        name, avatar = self.bot.user.display_name, self.bot.user.display_avatar.url
                    else:
                        name, avatar = self.fx.remember(author), user_avatar(author)
                    self._submit(Job("send", F2D, link, [source_id], body, name, avatar))

        elif event == "MESSAGE_UPDATE":
            source_id = str(data.get("id") or "")
            # Skip link-preview updates (no edited_timestamp) and our own webhook messages.
            if not source_id or data.get("webhook_id") or not data.get("edited_timestamp"):
                return
            if "content" not in data or not await self._is_tracked(F2D, source_id):
                return
            if "author" not in data:
                # Updates may carry only the changed fields; fetch the full message so the reply
                # quote and attachment links aren't lost from the edited copy.
                try:
                    data = await self.fx.api(
                        "GET", f"/v1/channels/{link.fluxer_channel_id}/messages/{source_id}", quiet=True
                    )
                except FluxerAPIError:
                    pass
            body = self._fluxer_body(data)
            if body:
                self._submit(Job("edit", F2D, link, [source_id], body))

        elif event == "MESSAGE_DELETE":
            if data.get("id"):
                self._submit(Job("delete", F2D, link, [str(data["id"])]))

        elif event == "MESSAGE_DELETE_BULK":
            if data.get("ids"):
                self._submit(Job("delete", F2D, link, [str(i) for i in data["ids"]]))

        elif event == "TYPING_START":
            user_id = str(data.get("user_id") or "")
            is_bot = ((data.get("member") or {}).get("user") or {}).get("bot")
            ours = user_id in self._webhook_ids or user_id == self.fx.user_id
            if is_bot or ours or not self._typing_ready(F2D, link.discord_channel_id):
                return
            try:
                await self.bot.http.send_typing(link.discord_channel_id)
            except discord.HTTPException:
                pass

    # ---------------------------------------------------------------- commands
    # Who may use these is controlled in Discord: Server Settings -> Integrations.
    @app_commands.command(name="bridge_sync", description="Re-scan channels and link any new ones now.")
    @app_commands.guild_only()
    @app_commands.default_permissions(administrator=True)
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
    async def bridge_status(self, interaction: discord.Interaction) -> None:
        if not self.enabled:
            await interaction.response.send_message("The bridge isn't configured.", ephemeral=True)
            return
        if not self.links:
            await interaction.response.send_message("No channels are bridged yet.", ephemeral=True)
            return
        lines = [f"<#{link.discord_channel_id}>  ↔  Fluxer `#{link.name}`" for link in self.links.values()]
        text = f"**{len(lines)} bridged channel(s)**\n" + "\n".join(lines)
        if len(text) > 1900:
            text = text[:1900].rsplit("\n", 1)[0] + "\n…"
        await interaction.response.send_message(text, ephemeral=True)


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(Bridge(bot))
