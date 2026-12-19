"""The bot's own features on Fluxer: welcome + auto-role, XP/leveling, and ! commands.

Fluxer has no slash commands yet, so commands are prefix commands (default "!"):
  !rank [@user]   !discord status   !fluxer status   !help
"""
from __future__ import annotations

import logging
from typing import Any

from discord.ext import commands

import config
import info
from cards import help_card, levelup_card, rank_card, status_card, welcome_card
from fluxer import user_avatar, user_name
from levels import XPGate, calc_level

log = logging.getLogger(__name__)


class FluxerBot(commands.Cog):
    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot
        self.fx = bot.fluxer
        self.enabled = self.fx is not None and bool(config.FLUXER_GUILD_ID)
        self.gate = XPGate()

    async def cog_load(self) -> None:
        if not self.enabled:
            log.info("Fluxer bot features are off (need FLUXER_BOT_TOKEN and FLUXER_GUILD_ID)")
            return
        self.fx.on(("GUILD_MEMBER_ADD", "MESSAGE_CREATE"), self._on_event)

    async def _on_event(self, event: str, data: dict[str, Any]) -> None:
        if str(data.get("guild_id")) != str(config.FLUXER_GUILD_ID):
            return
        if event == "GUILD_MEMBER_ADD":
            await self._welcome(data)
        else:
            await self._message(data)

    def _announce_channel(self) -> int:
        """Where welcome + level-up embeds go: FLUXER_WELCOME_CHANNEL_ID, else the Fluxer twin
        of the Discord welcome channel (found through the bridge)."""
        if config.FLUXER_WELCOME_CHANNEL_ID:
            return config.FLUXER_WELCOME_CHANNEL_ID
        bridge = self.bot.get_cog("Bridge")
        link = bridge.links.get(config.WELCOME_CHANNEL_ID) if bridge is not None else None
        return link.fluxer_channel_id if link else 0

    # -------------------------------------------------------------------- welcome
    async def _welcome(self, data: dict[str, Any]) -> None:
        user = data.get("user") or {}
        if user.get("bot") or not user.get("id"):
            return
        if config.FLUXER_AUTO_ROLE_ID:
            if not await self.fx.add_role(config.FLUXER_GUILD_ID, user["id"], config.FLUXER_AUTO_ROLE_ID):
                log.warning("Couldn't give the Fluxer auto-role (check Manage Roles and role order)")

        channel_id = self._announce_channel()
        if not channel_id:
            return
        finfo = await info.fluxer_info(self.bot)
        counts = {
            "Discord": info.discord_member_count(self.bot),
            "Fluxer": finfo["members"] if finfo else None,
        }
        card = welcome_card(
            platform="Fluxer",
            mention=f"<@{user['id']}>",
            avatar_url=user_avatar(user),
            member_number=counts["Fluxer"],
            counts=counts,
            server=finfo["name"] if finfo else "Fluxer",
        )
        await self.fx.send(channel_id, embed=card)

    # ------------------------------------------------------------------- messages
    async def _message(self, data: dict[str, Any]) -> None:
        author = data.get("author") or {}
        if author.get("bot") or data.get("webhook_id") or not author.get("id"):
            return
        content = (data.get("content") or "").strip()
        prefix = config.FLUXER_PREFIX
        if prefix and content.startswith(prefix) and await self._command(data, content[len(prefix):].split()):
            return
        await self._award_xp(author)

    async def _command(self, data: dict[str, Any], parts: list[str]) -> bool:
        """Runs a command. Returns False if it isn't one of ours."""
        if not parts:
            return False
        name, args = parts[0].lower(), [a.lower() for a in parts[1:]]
        channel_id = data["channel_id"]
        if name == "rank":
            await self._rank(data)
        elif name in ("discord", "fluxer") and args[:1] == ["status"]:
            await self._status(channel_id, name)
        elif name == "help":
            await self.fx.send(channel_id, embed=help_card(config.FLUXER_PREFIX))
        else:
            return False
        return True

    async def _rank(self, data: dict[str, Any]) -> None:
        mentioned = [u for u in data.get("mentions") or [] if not u.get("bot")]
        target = mentioned[0] if mentioned else data["author"]
        guild_id, user_id = config.FLUXER_GUILD_ID, int(target["id"])
        xp = await self.bot.db.get_xp(guild_id, user_id)
        rank, total = await self.bot.db.get_rank(guild_id, user_id)
        card = rank_card(
            platform="Fluxer", name=user_name(target), avatar_url=user_avatar(target),
            xp=xp, rank=rank, total=total,
        )
        await self.fx.send(data["channel_id"], embed=card)

    async def _status(self, channel_id: Any, platform: str) -> None:
        fetch = info.discord_info if platform == "discord" else info.fluxer_info
        data = await fetch(self.bot)
        if data is None:
            await self.fx.send(channel_id, f"Couldn't reach {platform.title()} right now.")
            return
        await self.fx.send(channel_id, embed=status_card(platform.title(), data, info.bridged_channels(self.bot)))

    # ------------------------------------------------------------------- leveling
    async def _award_xp(self, author: dict[str, Any]) -> None:
        guild_id, user_id = config.FLUXER_GUILD_ID, int(author["id"])
        gain = self.gate.roll(guild_id, user_id)
        if not gain:
            return
        old_xp, new_xp = await self.bot.db.add_xp(guild_id, user_id, gain)
        old_level, level = calc_level(old_xp), calc_level(new_xp)
        if level <= old_level:
            return

        unlocked = []
        for reward_level, role_id in sorted(config.FLUXER_LEVEL_ROLE_REWARDS.items()):
            if old_level < reward_level <= level and await self.fx.add_role(guild_id, user_id, role_id):
                unlocked.append(f"<@&{role_id}>")

        channel_id = self._announce_channel()
        if not channel_id:
            return
        finfo = await info.fluxer_info(self.bot)
        card = levelup_card(
            platform="Fluxer",
            mention=f"<@{user_id}>",
            level=level,
            xp=new_xp,
            avatar_url=user_avatar(author),
            server=finfo["name"] if finfo else "Fluxer",
            unlocked=", ".join(unlocked),
        )
        await self.fx.send(channel_id, embed=card)


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(FluxerBot(bot))
