"""/embed: send a custom embed with an optional link button."""
from __future__ import annotations

from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands


def _is_http_url(value: str) -> bool:
    return value.startswith(("http://", "https://")) and len(value) > 10


class Embeds(commands.Cog):
    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot

    @app_commands.command(name="embed", description="Send a custom embed to a channel.")
    @app_commands.guild_only()
    @app_commands.default_permissions(administrator=True)
    @app_commands.checks.has_permissions(administrator=True)
    @app_commands.describe(
        channel="Channel to send to",
        title="Embed title (max 256 chars)",
        description="Embed body (max 4096 chars). Use \\n for new lines.",
        color_hex="Hex colour such as #5865F2",
        image_url="Large image URL",
        button_label="Link button text (needs button_url)",
        button_url="Link button URL (needs button_label)",
    )
    async def embed(
        self,
        interaction: discord.Interaction,
        channel: discord.TextChannel,
        title: app_commands.Range[str, 1, 256],
        description: app_commands.Range[str, 1, 4000],
        color_hex: Optional[str] = None,
        image_url: Optional[str] = None,
        button_label: Optional[app_commands.Range[str, 1, 80]] = None,
        button_url: Optional[str] = None,
    ) -> None:
        colour = discord.Colour(0x2B2D31)
        if color_hex:
            try:
                colour = discord.Colour(int(color_hex.strip().lstrip("#"), 16))
            except ValueError:
                await interaction.response.send_message(
                    "`color_hex` must look like `#5865F2`.", ephemeral=True
                )
                return

        if image_url and not _is_http_url(image_url):
            await interaction.response.send_message(
                "`image_url` must start with http:// or https://", ephemeral=True
            )
            return

        if bool(button_label) != bool(button_url):
            await interaction.response.send_message(
                "Provide both `button_label` and `button_url`, or neither.", ephemeral=True
            )
            return
        if button_url and not _is_http_url(button_url):
            await interaction.response.send_message(
                "`button_url` must start with http:// or https://", ephemeral=True
            )
            return

        embed = discord.Embed(
            title=title,
            description=description.replace("\\n", "\n"),
            colour=colour,
        )
        if image_url:
            embed.set_image(url=image_url)

        view: Optional[discord.ui.View] = None
        if button_label and button_url:
            view = discord.ui.View()
            view.add_item(
                discord.ui.Button(
                    style=discord.ButtonStyle.link, label=button_label, url=button_url
                )
            )

        try:
            message = await channel.send(embed=embed, view=view) if view else await channel.send(embed=embed)
        except discord.Forbidden:
            await interaction.response.send_message(
                f"I can't send messages in {channel.mention}.", ephemeral=True
            )
            return
        except discord.HTTPException as exc:
            await interaction.response.send_message(
                f"Discord rejected that embed: {exc.text}", ephemeral=True
            )
            return

        await interaction.response.send_message(
            f"Embed sent: {message.jump_url}", ephemeral=True
        )


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(Embeds(bot))
