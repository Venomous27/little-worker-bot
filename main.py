"""Bot entry point."""
from __future__ import annotations

import asyncio
import logging
import signal

import discord
from discord import app_commands
from discord.ext import commands

import config
from database import Database
from fluxer import FluxerClient

log = logging.getLogger("bot")

EXTENSIONS = (
    "cogs.welcome",
    "cogs.roles",
    "cogs.leveling",
    "cogs.embeds",
    "cogs.bridge",
    "cogs.fluxer_bot",
    "cogs.status",
)


class MyBot(commands.Bot):
    def __init__(self) -> None:
        intents = discord.Intents.default()
        intents.members = True           # privileged: member join events
        intents.message_content = True   # privileged: leveling + bridge
        super().__init__(
            command_prefix=commands.when_mentioned,
            intents=intents,
            allowed_mentions=discord.AllowedMentions(
                everyone=False, roles=False, users=True, replied_user=False
            ),
        )
        self.db = Database(config.DATABASE_PATH)
        # One Fluxer connection shared by the bridge and the Fluxer-side bot features.
        self.fluxer: FluxerClient | None = (
            FluxerClient(config.FLUXER_BOT_TOKEN, config.FLUXER_API_BASE, config.FLUXER_INTENTS)
            if config.FLUXER_BOT_TOKEN
            else None
        )
        self.tree.on_error = self.on_app_command_error

    async def setup_hook(self) -> None:
        await self.db.connect()
        for ext in EXTENSIONS:
            await self.load_extension(ext)
            log.info("Loaded %s", ext)

        if config.GUILD_ID:
            guild = discord.Object(id=config.GUILD_ID)
            self.tree.copy_global_to(guild=guild)
            synced = await self.tree.sync(guild=guild)
            log.info("Synced %d commands to guild %s", len(synced), config.GUILD_ID)
        else:
            synced = await self.tree.sync()
            log.info("Synced %d global commands", len(synced))

        if self.fluxer is not None:
            await self.fluxer.start()  # after the cogs registered their listeners

    async def on_ready(self) -> None:
        log.info("Logged in as %s (%s)", self.user, self.user.id if self.user else "?")

    async def on_app_command_error(
        self, interaction: discord.Interaction, error: app_commands.AppCommandError
    ) -> None:
        if isinstance(error, app_commands.MissingPermissions):
            text = "You don't have permission to use this command."
        elif isinstance(error, app_commands.CheckFailure):
            text = "You can't use this command here."
        else:
            log.exception("Unhandled app command error", exc_info=error)
            text = "Something went wrong while running that command."
        try:
            if interaction.response.is_done():
                await interaction.followup.send(text, ephemeral=True)
            else:
                await interaction.response.send_message(text, ephemeral=True)
        except discord.HTTPException:
            pass

    async def close(self) -> None:
        log.info("Shutting down...")
        await super().close()  # unloads cogs
        if self.fluxer is not None:
            await self.fluxer.close()
        await self.db.close()


async def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
    )
    if not config.DISCORD_TOKEN:
        raise SystemExit("DISCORD_TOKEN is missing. Copy .env.example to .env and fill it in.")

    bot = MyBot()
    loop = asyncio.get_running_loop()
    shutdown_tasks: list[asyncio.Task] = []

    def _request_shutdown() -> None:
        shutdown_tasks.append(asyncio.create_task(bot.close()))

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _request_shutdown)
        except NotImplementedError:  # Windows
            pass

    async with bot:
        await bot.start(config.DISCORD_TOKEN)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
