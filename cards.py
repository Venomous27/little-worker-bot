"""Embed "cards" used on both platforms.

Cards are plain dicts in the Discord embed JSON shape, which Fluxer accepts too:
  Discord:  discord.Embed.from_dict(card)
  Fluxer:   sent as-is in the "embeds" list
Also holds the embed -> Markdown converter the bridge uses.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

from levels import calc_level, xp_for_level

DARK = 0x2B2D31


def _card(
    description: str = "",
    *,
    title: str = "",
    thumbnail: Optional[str] = None,
    fields: tuple | list = (),
    footer: str = "",
    footer_icon: Optional[str] = None,
    timestamp: bool = True,
) -> dict[str, Any]:
    card: dict[str, Any] = {"color": DARK}
    if title:
        card["title"] = title
    if description:
        card["description"] = description
    if thumbnail:
        card["thumbnail"] = {"url": thumbnail}
    if fields:
        card["fields"] = [{"name": n, "value": v, "inline": inline} for n, v, inline in fields]
    if footer:
        card["footer"] = {"text": footer}
        if footer_icon:
            card["footer"]["icon_url"] = footer_icon
    if timestamp:
        card["timestamp"] = datetime.now(timezone.utc).isoformat()
    return card


def _count(value: Optional[int]) -> str:
    return f"{value:,}" if value is not None else "unknown"


def welcome_card(
    *,
    platform: str,
    mention: str,
    avatar_url: Optional[str],
    member_number: Optional[int],
    counts: dict[str, Optional[int]],
    server: str,
    server_icon: Optional[str] = None,
) -> dict[str, Any]:
    """Welcome embed that says where the member joined from and the per-platform counts."""
    fields = [("Joined from", platform, True)]
    if member_number is not None:
        fields.append(("Member", f"#{member_number:,} on {platform}", True))
    community = " · ".join(f"{name}: {n:,}" for name, n in counts.items() if n is not None)
    if community:
        fields.append(("Community", community, False))
    return _card(
        f"### Welcome, {mention}!\nHope you enjoy your time here. Grab your roles and enjoy.",
        thumbnail=avatar_url,
        fields=fields,
        footer=f"{server} · {platform}",
        footer_icon=server_icon,
    )


def levelup_card(
    *,
    platform: str,
    mention: str,
    level: int,
    xp: int,
    avatar_url: Optional[str],
    server: str,
    server_icon: Optional[str] = None,
    unlocked: str = "",
) -> dict[str, Any]:
    description = f"### Level Up, {mention}!\nYou reached **Level {level}**."
    if unlocked:
        description += f"\nUnlocked role: {unlocked}"
    return _card(
        description,
        thumbnail=avatar_url,
        fields=[
            ("Total XP", f"{xp:,}", True),
            ("Next Level", f"{xp_for_level(level + 1):,} XP", True),
        ],
        footer=f"{server} · {platform}",
        footer_icon=server_icon,
    )


def rank_card(
    *,
    platform: str,
    name: str,
    avatar_url: Optional[str],
    xp: int,
    rank: int,
    total: int,
) -> dict[str, Any]:
    level = calc_level(xp)
    floor_xp, next_xp = xp_for_level(level), xp_for_level(level + 1)
    filled = max(0, min(10, int((xp - floor_xp) / max(next_xp - floor_xp, 1) * 10)))
    bar = "█" * filled + "░" * (10 - filled)
    return _card(
        title=f"{name}'s rank",
        thumbnail=avatar_url,
        fields=[
            ("Level", str(level), True),
            ("XP", f"{xp:,}", True),
            ("Rank", f"#{rank} of {total}", True),
            (f"Progress to level {level + 1}", f"`{bar}` {xp - floor_xp:,} / {next_xp - floor_xp:,} XP", False),
        ],
        footer=platform,
        timestamp=False,
    )


def status_card(platform: str, info: dict[str, Any], bridged: Optional[int] = None) -> dict[str, Any]:
    fields = [
        ("Members", _count(info.get("members")), True),
        ("Online", _count(info.get("online")), True),
    ]
    if bridged is not None:
        fields.append(("Bridged channels", str(bridged), True))
    return _card(
        f"### {info.get('name') or platform}",
        thumbnail=info.get("icon_url"),
        fields=fields,
        footer=f"{platform} server status",
    )


def help_card(prefix: str) -> dict[str, Any]:
    return _card(
        "### Commands\n"
        f"`{prefix}rank [@user]` - show XP, level and rank\n"
        f"`{prefix}discord status` - Discord member and online counts\n"
        f"`{prefix}fluxer status` - Fluxer member and online counts",
        timestamp=False,
    )


def embeds_to_markdown(embeds: list[dict[str, Any]]) -> str:
    """Flattens embeds into quoted Markdown for platforms/places that can't show them."""
    blocks: list[str] = []
    for emb in embeds:
        lines: list[str] = []
        if emb.get("title"):
            lines.append(f"**{emb['title']}**")
        if emb.get("description"):
            lines.append(emb["description"])
        for fld in emb.get("fields") or []:
            name, value = fld.get("name", ""), fld.get("value", "")
            if name or value:
                lines.append(f"**{name}:** {value}")
        if lines:
            blocks.append("\n".join(f"> {line}" for line in "\n".join(lines).splitlines()))
    return "\n\n".join(blocks)
