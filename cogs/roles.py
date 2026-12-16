"""Persistent button role-selector and reaction-role fallback."""
from __future__ import annotations

import logging
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

log = logging.getLogger(__name__)


def role_problem(guild: discord.Guild, role: discord.Role) -> Optional[str]:
    """Returns a human-readable reason the bot can't hand out this role, or None."""
    me = guild.me
    if role.is_default():
        return "@everyone can't be used as a self-role."
    if role.managed:
        return f"{role.mention} is managed by an integration and can't be assigned."
    if not me.guild_permissions.manage_roles:
        return "I need the **Manage Roles** permission."
    if role >= me.top_role:
        return f"{role.mention} is higher than (or equal to) my top role."
    return None


class RoleButton(discord.ui.Button):
    def __init__(self, role_id: int, label: str) -> None:
        super().__init__(
            label=label[:80],
            style=discord.ButtonStyle.secondary,
            custom_id=f"selfrole:{role_id}",
        )
        self.role_id = role_id

    async def callback(self, interaction: discord.Interaction) -> None:
        guild = interaction.guild
        member = interaction.user
        if guild is None or not isinstance(member, discord.Member):
            return
        role = guild.get_role(self.role_id)
        if role is None:
            await interaction.response.send_message(
                "That role no longer exists.", ephemeral=True
            )
            return
        problem = role_problem(guild, role)
        if problem:
            await interaction.response.send_message(problem, ephemeral=True)
            return
        try:
            if role in member.roles:
                await member.remove_roles(role, reason="Self-role button")
                msg = f"Removed {role.mention}."
            else:
                await member.add_roles(role, reason="Self-role button")
                msg = f"You now have {role.mention}."
        except discord.HTTPException:
            log.exception("Self-role toggle failed")
            msg = "I couldn't update your roles. Please tell an admin."
        await interaction.response.send_message(msg, ephemeral=True)


class RolePanelView(discord.ui.View):
    """timeout=None and fixed custom_ids make this survive bot restarts."""

    def __init__(self, roles: list[tuple[int, str]]) -> None:
        super().__init__(timeout=None)
        for role_id, label in roles:
            self.add_item(RoleButton(role_id, label))


class Roles(commands.Cog):
    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot

    async def cog_load(self) -> None:
        panels = await self.bot.db.get_panels()
        for message_id, roles in panels.items():
            self.bot.add_view(RolePanelView(roles), message_id=message_id)
        log.info("Re-registered %d role panel(s)", len(panels))

    # ------------------------------------------------------- button panel
    @app_commands.command(name="setup_roles", description="Post a self-assignable role panel.")
    @app_commands.guild_only()
    @app_commands.default_permissions(administrator=True)
    @app_commands.checks.has_permissions(administrator=True)
    @app_commands.describe(
        role1="First role",
        role2="Second role",
        role3="Third role",
        role4="Fourth role",
        role5="Fifth role",
        channel="Where to post the panel (default: this channel)",
        title="Panel title",
        description="Panel description",
    )
    async def setup_roles(
        self,
        interaction: discord.Interaction,
        role1: discord.Role,
        role2: Optional[discord.Role] = None,
        role3: Optional[discord.Role] = None,
        role4: Optional[discord.Role] = None,
        role5: Optional[discord.Role] = None,
        channel: Optional[discord.TextChannel] = None,
        title: str = "Pick your roles",
        description: str = "Click a button to add or remove a role.",
    ) -> None:
        guild = interaction.guild
        assert guild is not None
        target = channel or interaction.channel
        if not isinstance(target, discord.abc.Messageable):
            await interaction.response.send_message("Invalid channel.", ephemeral=True)
            return

        roles: list[discord.Role] = []
        for r in (role1, role2, role3, role4, role5):
            if r is not None and r not in roles:
                roles.append(r)

        for r in roles:
            problem = role_problem(guild, r)
            if problem:
                await interaction.response.send_message(problem, ephemeral=True)
                return

        pairs = [(r.id, r.name) for r in roles]
        embed = discord.Embed(
            title=title,
            description=description.replace("\\n", "\n"),
            colour=discord.Colour(0x2B2D31),
        )
        embed.add_field(name="Available roles", value="\n".join(r.mention for r in roles))
        view = RolePanelView(pairs)

        try:
            message = await target.send(embed=embed, view=view)
        except discord.Forbidden:
            await interaction.response.send_message(
                "I can't send messages in that channel.", ephemeral=True
            )
            return

        await self.bot.db.save_panel(
            message.id, guild.id, message.channel.id, pairs
        )
        await interaction.response.send_message(
            f"Role panel posted: {message.jump_url}", ephemeral=True
        )

    # --------------------------------------------- classic reaction roles
    reactionrole = app_commands.Group(
        name="reactionrole",
        description="Classic reaction-role fallback.",
        guild_only=True,
        default_permissions=discord.Permissions(administrator=True),
    )

    @reactionrole.command(name="add", description="Make a reaction on a message grant a role.")
    @app_commands.checks.has_permissions(administrator=True)
    @app_commands.describe(
        message_id="ID of the target message",
        emoji="Emoji to react with",
        role="Role to grant",
        channel="Channel of the message (default: this channel)",
    )
    async def reactionrole_add(
        self,
        interaction: discord.Interaction,
        message_id: str,
        emoji: str,
        role: discord.Role,
        channel: Optional[discord.TextChannel] = None,
    ) -> None:
        guild = interaction.guild
        assert guild is not None
        target = channel or interaction.channel
        if not isinstance(target, discord.TextChannel):
            await interaction.response.send_message("Use this in a text channel.", ephemeral=True)
            return
        problem = role_problem(guild, role)
        if problem:
            await interaction.response.send_message(problem, ephemeral=True)
            return
        try:
            mid = int(message_id)
            partial = discord.PartialEmoji.from_str(emoji.strip())
            message = await target.fetch_message(mid)
            await message.add_reaction(partial)
        except ValueError:
            await interaction.response.send_message("Message ID must be a number.", ephemeral=True)
            return
        except discord.NotFound:
            await interaction.response.send_message("Message not found in that channel.", ephemeral=True)
            return
        except discord.HTTPException:
            await interaction.response.send_message(
                "I couldn't react with that emoji (is it valid and from a server I'm in?).",
                ephemeral=True,
            )
            return

        await self.bot.db.add_reaction_role(guild.id, target.id, mid, str(partial), role.id)
        await interaction.response.send_message(
            f"Reacting with {partial} on that message now grants {role.mention}.",
            ephemeral=True,
        )

    @reactionrole.command(name="remove", description="Remove a reaction-role mapping.")
    @app_commands.checks.has_permissions(administrator=True)
    @app_commands.describe(message_id="ID of the message", emoji="Emoji of the mapping")
    async def reactionrole_remove(
        self, interaction: discord.Interaction, message_id: str, emoji: str
    ) -> None:
        try:
            mid = int(message_id)
            partial = discord.PartialEmoji.from_str(emoji.strip())
        except ValueError:
            await interaction.response.send_message("Invalid message ID.", ephemeral=True)
            return
        removed = await self.bot.db.remove_reaction_role(mid, str(partial))
        await interaction.response.send_message(
            "Mapping removed." if removed else "No such mapping.", ephemeral=True
        )

    @commands.Cog.listener()
    async def on_raw_reaction_add(self, payload: discord.RawReactionActionEvent) -> None:
        if payload.guild_id is None or payload.user_id == getattr(self.bot.user, "id", None):
            return
        role_id = await self.bot.db.get_reaction_role(payload.message_id, str(payload.emoji))
        if role_id is None:
            return
        guild = self.bot.get_guild(payload.guild_id)
        if guild is None:
            return
        role = guild.get_role(role_id)
        member = payload.member
        if role is None or member is None or member.bot or role_problem(guild, role):
            return
        try:
            await member.add_roles(role, reason="Reaction role")
        except discord.HTTPException:
            log.exception("Reaction role add failed")

    @commands.Cog.listener()
    async def on_raw_reaction_remove(self, payload: discord.RawReactionActionEvent) -> None:
        if payload.guild_id is None or payload.user_id == getattr(self.bot.user, "id", None):
            return
        role_id = await self.bot.db.get_reaction_role(payload.message_id, str(payload.emoji))
        if role_id is None:
            return
        guild = self.bot.get_guild(payload.guild_id)
        if guild is None:
            return
        role = guild.get_role(role_id)
        if role is None or role_problem(guild, role):
            return
        member = guild.get_member(payload.user_id)
        if member is None:
            try:
                member = await guild.fetch_member(payload.user_id)
            except discord.HTTPException:
                return
        if member.bot:
            return
        try:
            await member.remove_roles(role, reason="Reaction role removed")
        except discord.HTTPException:
            log.exception("Reaction role remove failed")


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(Roles(bot))
