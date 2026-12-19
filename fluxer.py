"""The Fluxer connection, shared by every cog: one gateway socket plus authenticated REST helpers.

Cogs register listeners with `client.on("EVENT", callback)`; callbacks receive (event, data).
`request()` is a generic HTTP call with rate-limit handling that the bridge also uses for
Discord webhooks, so there is a single retry implementation.
"""
from __future__ import annotations

import asyncio
import json
import logging
import random
import sys
from typing import Any, Awaitable, Callable, Iterable, Optional

import aiohttp

import config
from cards import embeds_to_markdown

log = logging.getLogger(__name__)

DEFAULT_GATEWAY = "wss://gateway.fluxer.com"
# Auth failed / bad version / bad intents / sharding: reconnecting can't fix these.
FATAL_CLOSE_CODES = {4004, 4010, 4011, 4012, 4013, 4014}

Listener = Callable[[str, dict[str, Any]], Awaitable[None]]


class FatalGatewayError(Exception):
    pass


class FluxerAPIError(Exception):
    def __init__(self, status: int, body: str) -> None:
        super().__init__(f"Fluxer API HTTP {status}: {body}")
        self.status = status
        self.body = body


def user_name(user: dict[str, Any]) -> str:
    return user.get("global_name") or user.get("username") or "Unknown"


def user_avatar(user: dict[str, Any]) -> Optional[str]:
    avatar, user_id = user.get("avatar"), user.get("id")
    if not avatar or not user_id:
        return None
    return config.FLUXER_AVATAR_URL_TEMPLATE.format(user_id=user_id, avatar=avatar)


async def _retry_after(resp: aiohttp.ClientResponse) -> float:
    try:
        return float((await resp.json(content_type=None)).get("retry_after", 1))
    except Exception:
        return 1.0


class FluxerClient:
    def __init__(self, token: str, api_base: str, intents: int = 0) -> None:
        self.token = token
        self.api_base = api_base
        self.intents = intents
        self.user_id: Optional[str] = None            # the bot's own id, set on READY
        self.session: Optional[aiohttp.ClientSession] = None

        self._listeners: dict[str, list[Listener]] = {}
        self._background: set[asyncio.Task] = set()
        self._names: dict[str, str] = {}              # user id -> display name cache
        self._task: Optional[asyncio.Task] = None
        self._ws: Optional[aiohttp.ClientWebSocketResponse] = None
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._seq: Optional[int] = None
        self._session_id: Optional[str] = None
        self._resume_url: Optional[str] = None
        self._acked = True
        self._closed = False

    # ------------------------------------------------------------------ lifecycle
    def on(self, events: str | Iterable[str], listener: Listener) -> None:
        for event in [events] if isinstance(events, str) else events:
            self._listeners.setdefault(event, []).append(listener)

    async def start(self) -> None:
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20))
        self._task = asyncio.create_task(self._run(), name="fluxer-gateway")

    async def close(self) -> None:
        self._closed = True
        if self._heartbeat_task:
            self._heartbeat_task.cancel()
        if self._ws is not None and not self._ws.closed:
            await self._ws.close()
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        if self.session:
            await self.session.close()

    # ----------------------------------------------------------------------- HTTP
    async def request(
        self,
        method: str,
        url: str,
        *,
        json_body: Optional[dict[str, Any]] = None,
        headers: Optional[dict[str, str]] = None,
        quiet: bool = False,
    ) -> tuple[int, Any]:
        """One HTTP call with 429 handling and network retries. Returns (status, parsed body).

        Status 0 means every attempt failed. URLs are never logged (webhook URLs hold secrets).
        """
        assert self.session is not None, "FluxerClient.start() has not been called"
        for attempt in range(4):
            try:
                async with self.session.request(method, url, json=json_body, headers=headers) as resp:
                    if resp.status == 429:
                        await asyncio.sleep(min(await _retry_after(resp), 30))
                        continue
                    text = await resp.text()
                    try:
                        data = json.loads(text) if text else None
                    except ValueError:
                        data = text
                    # A 404 on edit/delete just means the message is already gone.
                    expected_404 = resp.status == 404 and method != "POST"
                    if resp.status >= 400 and not quiet and not expected_404:
                        log.warning("%s -> HTTP %s: %s", method, resp.status, str(data)[:300])
                    return resp.status, data
            except aiohttp.ClientError as exc:
                log.warning("%s request failed (%s), retrying", method, exc)
                await asyncio.sleep(1 + attempt)
        log.error("Giving up on a %s request after retries", method)
        return 0, None

    async def api(
        self, method: str, path: str, *, json_body: Optional[dict[str, Any]] = None, quiet: bool = False
    ) -> Any:
        """Authenticated Fluxer REST call. Raises FluxerAPIError on failure."""
        status, data = await self.request(
            method,
            f"{self.api_base}{path}",
            json_body=json_body,
            headers={"Authorization": f"Bot {self.token}"},
            quiet=quiet,
        )
        if status == 0 or status >= 400:
            raise FluxerAPIError(status, str(data)[:300])
        return data

    # -------------------------------------------------------------------- helpers
    async def send(
        self, channel_id: int | str, content: str = "", embed: Optional[dict[str, Any]] = None
    ) -> Optional[dict[str, Any]]:
        """Posts a message as the bot. If Fluxer refuses the embed, it is sent as Markdown text."""
        body: dict[str, Any] = {}
        if content:
            body["content"] = content
        if embed:
            body["embeds"] = [embed]
        try:
            return await self.api("POST", f"/v1/channels/{channel_id}/messages", json_body=body)
        except FluxerAPIError as exc:
            if not embed or exc.status != 400:
                log.warning("Couldn't send a Fluxer message: %s", exc)
                return None
        text = "\n".join(p for p in (content, embeds_to_markdown([embed])) if p)
        try:
            return await self.api("POST", f"/v1/channels/{channel_id}/messages", json_body={"content": text})
        except FluxerAPIError as exc:
            log.warning("Couldn't send a Fluxer message: %s", exc)
            return None

    async def add_role(self, guild_id: int | str, user_id: int | str, role_id: int | str) -> bool:
        try:
            await self.api("PUT", f"/v1/guilds/{guild_id}/members/{user_id}/roles/{role_id}")
            return True
        except FluxerAPIError:
            return False

    async def guild_info(self, guild_id: int | str) -> dict[str, Any]:
        data = await self.api("GET", f"/v1/guilds/{guild_id}?with_counts=true")

        def first(*keys: str) -> Optional[int]:
            return next((data[k] for k in keys if data.get(k) is not None), None)

        return {
            "name": data.get("name") or "Fluxer",
            "icon_url": None,
            "members": first("approximate_member_count", "member_count"),
            "online": first("approximate_presence_count", "online_count"),
        }

    def remember(self, user: dict[str, Any]) -> str:
        """Caches a user's display name (so <@id> mentions can be shown as @name) and returns it."""
        name = user_name(user)
        if user.get("id"):
            if len(self._names) > 5000:
                self._names.clear()
            self._names[str(user["id"])] = name
        return name

    async def resolve_name(self, user_id: str) -> str:
        if user_id in self._names:
            return self._names[user_id]
        try:
            return self.remember(await self.api("GET", f"/v1/users/{user_id}", quiet=True))
        except FluxerAPIError:
            return "user"

    # -------------------------------------------------------------------- gateway
    async def _run(self) -> None:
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

    async def _discover_url(self) -> str:
        try:
            async with self.session.get(
                f"{self.api_base}/v1/gateway/bot", headers={"Authorization": f"Bot {self.token}"}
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
        return DEFAULT_GATEWAY

    async def _connect_once(self) -> None:
        resuming = bool(self._session_id and self._resume_url)
        base = self._resume_url if resuming else await self._discover_url()
        log.info("Connecting to Fluxer gateway %s", base)
        ws = await self.session.ws_connect(
            f"{base.rstrip('/')}/?v=1&encoding=json", max_msg_size=0, heartbeat=None
        )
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
        op, data = payload.get("op"), payload.get("d")
        if payload.get("s") is not None:
            self._seq = payload["s"]

        if op == 10:  # Hello
            interval = float(data["heartbeat_interval"]) / 1000.0
            if self._heartbeat_task:
                self._heartbeat_task.cancel()
            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop(interval))
            if self._session_id and self._seq is not None:
                await self._send(6, {"token": self.token, "session_id": self._session_id, "seq": self._seq})
            else:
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
        elif op == 11:  # Heartbeat ACK
            self._acked = True
        elif op == 1:
            await self._send(1, self._seq)
        elif op == 7:  # Reconnect
            if self._ws is not None:
                await self._ws.close()
        elif op == 9:  # Invalid session
            if not data:
                self._session_id = self._seq = self._resume_url = None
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
            elif isinstance(data, dict):
                for listener in self._listeners.get(event, ()):
                    task = asyncio.create_task(self._safe(listener, event, data))
                    self._background.add(task)
                    task.add_done_callback(self._background.discard)

    @staticmethod
    async def _safe(listener: Listener, event: str, data: dict[str, Any]) -> None:
        try:
            await listener(event, data)
        except Exception:
            log.exception("Error handling Fluxer event %s", event)
