"""/discord status and /fluxer status: member and online counts for each server."""
from __future__ import annotations

import discord
from discord import app_commands
from discord.ext import commands

import info
from cards import status_card


class Status(commands.Cog):
    discord_group = app_commands.Group(
        name="discord", description="Discord server info.", guild_only=True
    )
    fluxer_group = app_commands.Group(
        name="fluxer", description="Fluxer server info.", guild_only=True
    )

    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot

    async def _show(self, interaction: discord.Interaction, platform: str, data: dict | None) -> None:
        if data is None:
            await interaction.response.send_message(
                f"Couldn't reach {platform} right now.", ephemeral=True
            )
            return
        card = status_card(platform, data, info.bridged_channels(self.bot))
        await interaction.response.send_message(embed=discord.Embed.from_dict(card))

    @discord_group.command(name="status", description="Members and online count of the Discord server.")
    async def discord_status(self, interaction: discord.Interaction) -> None:
        await self._show(interaction, "Discord", await info.discord_info(self.bot))

    @fluxer_group.command(name="status", description="Members and online count of the Fluxer server.")
    async def fluxer_status(self, interaction: discord.Interaction) -> None:
        await self._show(interaction, "Fluxer", await info.fluxer_info(self.bot))


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(Status(bot))
