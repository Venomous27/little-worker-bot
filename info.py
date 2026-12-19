"""Server info (member / online counts) for both platforms. Every helper returns None on failure."""
from __future__ import annotations

import asyncio
import logging
from typing import Any, Optional

import discord

import config
from fluxer import FluxerAPIError

log = logging.getLogger(__name__)

TIMEOUT = 2.5  # seconds; slash commands must answer within 3


async def discord_info(bot: Any) -> Optional[dict[str, Any]]:
    try:
        guild = await asyncio.wait_for(bot.fetch_guild(config.GUILD_ID, with_counts=True), TIMEOUT)
    except (discord.HTTPException, asyncio.TimeoutError):
        log.warning("Couldn't fetch Discord server info")
        return None
    return {
        "name": guild.name,
        "icon_url": guild.icon.url if guild.icon else None,
        "members": guild.approximate_member_count or guild.member_count,
        "online": guild.approximate_presence_count,
    }


async def fluxer_info(bot: Any) -> Optional[dict[str, Any]]:
    if bot.fluxer is None or not config.FLUXER_GUILD_ID:
        return None
    try:
        return await asyncio.wait_for(bot.fluxer.guild_info(config.FLUXER_GUILD_ID), TIMEOUT)
    except (FluxerAPIError, asyncio.TimeoutError):
        log.warning("Couldn't fetch Fluxer server info")
        return None


def discord_member_count(bot: Any) -> Optional[int]:
    guild = bot.get_guild(config.GUILD_ID)
    return (guild.member_count or len(guild.members)) if guild else None


def bridged_channels(bot: Any) -> Optional[int]:
    bridge = bot.get_cog("Bridge")
    return len(bridge.links) if bridge is not None and bridge.enabled else None
