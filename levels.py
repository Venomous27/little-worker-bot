"""XP math and the per-user cooldown, shared by the Discord and Fluxer leveling code."""
from __future__ import annotations

import random
import time

import config


def calc_level(xp: int) -> int:
    return int(0.1 * (xp ** 0.5))


def xp_for_level(level: int) -> int:
    """Minimum XP for a level (inverse of calc_level: xp = (level / 0.1) ** 2)."""
    return 100 * level * level


class XPGate:
    """Rolls the XP for a message and enforces the per-user cooldown."""

    def __init__(self) -> None:
        self._last: dict[tuple[int, int], float] = {}

    def roll(self, guild_id: int, user_id: int) -> int:
        """XP to award now, or 0 while the user is still on cooldown."""
        now = time.monotonic()
        if len(self._last) > 10_000:  # prune stale entries
            cutoff = now - config.XP_COOLDOWN_SECONDS
            self._last = {k: v for k, v in self._last.items() if v > cutoff}
        key = (guild_id, user_id)
        last = self._last.get(key)
        if last is not None and now - last < config.XP_COOLDOWN_SECONDS:
            return 0
        self._last[key] = now
        return random.randint(config.XP_MIN, config.XP_MAX)
