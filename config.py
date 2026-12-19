"""Loads all settings from the environment (.env file)."""
from __future__ import annotations

import os

from dotenv import load_dotenv

load_dotenv()


def _str(name: str, default: str = "") -> str:
    return os.getenv(name, default).strip()


def _int(name: str, default: int = 0) -> int:
    raw = _str(name)
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        raise RuntimeError(f"{name} must be an integer, got {raw!r}") from None


def _bool(name: str, default: bool = False) -> bool:
    raw = _str(name)
    if not raw:
        return default
    return raw.lower() in ("1", "true", "yes", "on")


def _reward_map(name: str) -> dict[int, int]:
    """Parses 'level:role_id,level:role_id' into {level: role_id}."""
    result: dict[int, int] = {}
    for part in _str(name).split(","):
        part = part.strip()
        if not part:
            continue
        try:
            level, role_id = part.split(":")
            result[int(level)] = int(role_id)
        except ValueError:
            raise RuntimeError(
                f"{name} must look like '5:123456,10:654321', got {part!r}"
            ) from None
    return result


# ---- Discord ----
DISCORD_TOKEN = _str("DISCORD_TOKEN")
GUILD_ID = _int("GUILD_ID")

# ---- Welcome ----
AUTO_ROLE_ID = _int("AUTO_ROLE_ID")
WELCOME_CHANNEL_ID = _int("WELCOME_CHANNEL_ID")

# ---- Leveling ----
LEVEL_ROLE_REWARDS = _reward_map("LEVEL_ROLE_REWARDS")
XP_MIN = 15
XP_MAX = 25
XP_COOLDOWN_SECONDS = 60

# ---- Database ----
DATABASE_PATH = _str("DATABASE_PATH", "bot.db")

# ---- Bridge ----
FLUXER_BOT_TOKEN = _str("FLUXER_BOT_TOKEN")
FLUXER_GUILD_ID = _int("FLUXER_GUILD_ID")
BRIDGE_CREATE_MISSING = _bool("BRIDGE_CREATE_MISSING", True)
BRIDGE_EXCLUDE_CHANNELS = {
    n.strip().lower() for n in _str("BRIDGE_EXCLUDE_CHANNELS").split(",") if n.strip()
}
BRIDGE_SYNC_INTERVAL_SECONDS = max(60, _int("BRIDGE_SYNC_INTERVAL_SECONDS", 600))
FLUXER_API_BASE = _str("FLUXER_API_BASE", "https://api.fluxer.app").rstrip("/")
FLUXER_INTENTS = _int("FLUXER_INTENTS", 0)

# ---- Bot features on Fluxer (welcome, leveling, ! commands) ----
FLUXER_PREFIX = _str("FLUXER_PREFIX", "!")
FLUXER_AUTO_ROLE_ID = _int("FLUXER_AUTO_ROLE_ID")
# Optional. Default: the Fluxer channel that is bridged to the Discord welcome channel.
FLUXER_WELCOME_CHANNEL_ID = _int("FLUXER_WELCOME_CHANNEL_ID")
FLUXER_LEVEL_ROLE_REWARDS = _reward_map("FLUXER_LEVEL_ROLE_REWARDS")
FLUXER_AVATAR_URL_TEMPLATE = _str(
    "FLUXER_AVATAR_URL_TEMPLATE",
    "https://fluxerusercontent.com/avatars/{user_id}/{avatar}.png",
)
