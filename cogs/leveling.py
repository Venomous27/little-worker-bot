"""Message XP, /rank, and level-up role rewards."""
from __future__ import annotations

import logging
import random
import time
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

import config

log = logging.getLogger(__name__)


def calc_level(xp: int) -> int:
    return int(0.1 * (xp ** 0.5))


def xp_for_level(level: int) -> int:
    """Minimum XP for a level (inverse of calc_level: xp = (level / 0.1) ** 2)."""
    return 100 * level * level


class Leveling(commands.Cog):
    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot
        self._last_xp: dict[tuple[int, int], float] = {}

    def _on_cooldown(self, guild_id: int, user_id: int) -> bool:
        now = time.monotonic()
        if len(self._last_xp) > 10_000:  # prune stale entries
            cutoff = now - config.XP_COOLDOWN_SECONDS
            self._last_xp = {k: v for k, v in self._last_xp.items() if v > cutoff}
        key = (guild_id, user_id)
        last = self._last_xp.get(key)
        if last is not None and now - last < config.XP_COOLDOWN_SECONDS:
            return True
        self._last_xp[key] = now
        return False

    @commands.Cog.listener()
    async def on_message(self, message: discord.Message) -> None:
        if message.guild is None or message.author.bot or message.webhook_id:
            return
        if not isinstance(message.author, discord.Member):
            return
        if self._on_cooldown(message.guild.id, message.author.id):
            return

        gain = random.randint(config.XP_MIN, config.XP_MAX)
        old_xp, new_xp = await self.bot.db.add_xp(message.guild.id, message.author.id, gain)
        old_level, new_level = calc_level(old_xp), calc_level(new_xp)
        if new_level <= old_level:
            return

        try:
            await message.channel.send(
                f"🎉 {message.author.mention} reached **level {new_level}**!"
            )
        except discord.HTTPException:
            pass
        await self._grant_rewards(message.author, new_level)

    async def _grant_rewards(self, member: discord.Member, level: int) -> None:
        guild = member.guild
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
            except discord.HTTPException:
                log.exception("Failed to grant level reward")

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
        level = calc_level(xp)
        floor_xp, next_xp = xp_for_level(level), xp_for_level(level + 1)
        fraction = (xp - floor_xp) / max(next_xp - floor_xp, 1)
        filled = max(0, min(10, int(fraction * 10)))
        bar = "█" * filled + "░" * (10 - filled)

        embed = discord.Embed(
            title=f"{target.display_name}'s rank",
            colour=discord.Colour(0x2B2D31),
        )
        embed.set_thumbnail(url=target.display_avatar.url)
        embed.add_field(name="Level", value=str(level), inline=True)
        embed.add_field(name="XP", value=f"{xp:,}", inline=True)
        embed.add_field(name="Rank", value=f"#{rank} of {total}", inline=True)
        embed.add_field(
            name=f"Progress to level {level + 1}",
            value=f"`{bar}` {xp - floor_xp:,} / {next_xp - floor_xp:,} XP",
            inline=False,
        )
        await interaction.response.send_message(embed=embed)


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(Leveling(bot))
