"""Message XP, /rank, and level-up role rewards (Discord side; the Fluxer side is cogs/fluxer_bot.py)."""
from __future__ import annotations

import logging
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

import config
from cards import levelup_card, rank_card
from levels import XPGate, calc_level

log = logging.getLogger(__name__)


class Leveling(commands.Cog):
    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot
        self.gate = XPGate()

    @commands.Cog.listener()
    async def on_message(self, message: discord.Message) -> None:
        if message.guild is None or message.author.bot or message.webhook_id:
            return
        if not isinstance(message.author, discord.Member):
            return
        gain = self.gate.roll(message.guild.id, message.author.id)
        if not gain:
            return

        old_xp, new_xp = await self.bot.db.add_xp(message.guild.id, message.author.id, gain)
        level = calc_level(new_xp)
        if level <= calc_level(old_xp):
            return
        unlocked = await self._grant_rewards(message.author, level)
        await self._send_level_up_embed(message.author, level, new_xp, unlocked)

    async def _send_level_up_embed(
        self, member: discord.Member, level: int, total_xp: int, unlocked_role: Optional[discord.Role]
    ) -> None:
        if not config.WELCOME_CHANNEL_ID:
            return
        guild = member.guild
        channel = guild.get_channel(config.WELCOME_CHANNEL_ID)
        if not isinstance(channel, discord.abc.Messageable):
            log.warning("WELCOME_CHANNEL_ID %s is not a valid channel", config.WELCOME_CHANNEL_ID)
            return
        card = levelup_card(
            platform="Discord",
            mention=member.mention,
            level=level,
            xp=total_xp,
            avatar_url=member.display_avatar.url,
            server=guild.name,
            server_icon=guild.icon.url if guild.icon else None,
            unlocked=unlocked_role.mention if unlocked_role else "",
        )
        try:
            await channel.send(embed=discord.Embed.from_dict(card))
        except discord.HTTPException:
            log.exception("Failed to send level-up embed")

    async def _grant_rewards(self, member: discord.Member, level: int) -> Optional[discord.Role]:
        guild = member.guild
        newly_unlocked: Optional[discord.Role] = None
        for reward_level, role_id in sorted(config.LEVEL_ROLE_REWARDS.items()):
            if reward_level > level:
                continue
            role = guild.get_role(role_id)
            if role is None or role in member.roles:
                continue
            if role.managed or role >= guild.me.top_role:
                log.warning("Can't grant level reward role %s (hierarchy/managed)", role)
                continue
            try:
                await member.add_roles(role, reason=f"Reached level {reward_level}")
                if reward_level == level:
                    newly_unlocked = role
            except discord.HTTPException:
                log.exception("Failed to grant level reward")
        return newly_unlocked

    @app_commands.command(name="rank", description="Show your XP, level and rank.")
    @app_commands.guild_only()
    @app_commands.describe(member="Member to look up (default: you)")
    async def rank(
        self, interaction: discord.Interaction, member: Optional[discord.Member] = None
    ) -> None:
        assert interaction.guild is not None
        target = member or interaction.user
        if not isinstance(target, discord.Member):
            return
        if target.bot:
            await interaction.response.send_message("Bots don't earn XP.", ephemeral=True)
            return
        xp = await self.bot.db.get_xp(interaction.guild.id, target.id)
        rank, total = await self.bot.db.get_rank(interaction.guild.id, target.id)
        card = rank_card(
            platform="Discord",
            name=target.display_name,
            avatar_url=target.display_avatar.url,
            xp=xp,
            rank=rank,
            total=total,
        )
        await interaction.response.send_message(embed=discord.Embed.from_dict(card))


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(Leveling(bot))
