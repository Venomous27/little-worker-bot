"""Auto-role on join + welcome embed."""
from __future__ import annotations

import logging

import discord
from discord.ext import commands

import config

log = logging.getLogger(__name__)

DARK = discord.Colour(0x2B2D31)


class _SafeDict(dict):
    def __missing__(self, key: str) -> str:
        return "{" + key + "}"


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

        text = config.WELCOME_MESSAGE.format_map(
            _SafeDict(
                user=member.mention,
                name=member.display_name,
                server=guild.name,
                count=guild.member_count or len(guild.members),
            )
        )
        embed = discord.Embed(
            title=f"Welcome, {member.display_name}!",
            description=text,
            colour=DARK,
            timestamp=discord.utils.utcnow(),
        )
        embed.set_thumbnail(url=member.display_avatar.url)
        embed.add_field(
            name="Member count",
            value=f"{guild.member_count or len(guild.members):,}",
            inline=True,
        )
        embed.set_footer(text=guild.name, icon_url=guild.icon.url if guild.icon else None)

        try:
            await channel.send(content=member.mention, embed=embed)
        except discord.HTTPException:
            log.exception("Failed to send welcome message")


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(Welcome(bot))
