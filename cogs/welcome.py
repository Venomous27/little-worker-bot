"""Auto-role on join + welcome embed."""
from __future__ import annotations

import logging

import discord
from discord.ext import commands

import config
import info
from cards import welcome_card

log = logging.getLogger(__name__)


class Welcome(commands.Cog):
    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot

    @commands.Cog.listener()
    async def on_member_join(self, member: discord.Member) -> None:
        if member.bot:
            return
        guild = member.guild

        # --- auto role ---
        if config.AUTO_ROLE_ID:
            role = guild.get_role(config.AUTO_ROLE_ID)
            if role is None:
                log.warning("AUTO_ROLE_ID %s not found in %s", config.AUTO_ROLE_ID, guild)
            else:
                try:
                    await member.add_roles(role, reason="Auto-role on join")
                except discord.Forbidden:
                    log.warning("Missing permission/hierarchy to assign %s", role)
                except discord.HTTPException:
                    log.exception("Failed to assign auto role")

        # --- welcome embed ---
        if not config.WELCOME_CHANNEL_ID:
            return
        channel = guild.get_channel(config.WELCOME_CHANNEL_ID)
        if not isinstance(channel, discord.abc.Messageable):
            log.warning("WELCOME_CHANNEL_ID %s is not a valid channel", config.WELCOME_CHANNEL_ID)
            return

        finfo = await info.fluxer_info(self.bot)
        counts = {
            "Discord": guild.member_count or len(guild.members),
            "Fluxer": finfo["members"] if finfo else None,
        }
        card = welcome_card(
            platform="Discord",
            mention=member.mention,
            avatar_url=member.display_avatar.url,
            member_number=counts["Discord"],
            counts=counts,
            server=guild.name,
            server_icon=guild.icon.url if guild.icon else None,
        )
        embed = discord.Embed.from_dict(card)

        try:
            await channel.send(embed=embed)
        except discord.HTTPException:
            log.exception("Failed to send welcome message")


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(Welcome(bot))
