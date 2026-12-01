# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Deterministic UTC time seam (SHARED_02 § 1).

`SystemUtcClock.now_utc` is the ONLY permitted caller of `datetime.now(...)`
across the entire `mail_organizer_v1` codebase.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Final, Protocol, runtime_checkable

DEFAULT_TEST_EPOCH_UTC: Final[datetime] = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)


def _normalize_aware_utc(dt: datetime) -> datetime:
    """Validate timezone-awareness and normalize to `timezone.utc`."""
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Clock requires a timezone-aware datetime.")
    return dt.astimezone(timezone.utc)


@runtime_checkable
class ClockPort(Protocol):
    """Deterministic UTC clock interface injected into all domain & runtime layers."""

    def now_utc(self) -> datetime:
        """Return the current timezone-aware `timezone.utc` timestamp."""
        ...


class SystemUtcClock:
    """Production `ClockPort` returning `datetime.now(timezone.utc)`."""

    def now_utc(self) -> datetime:
        return datetime.now(timezone.utc)


class ManualSteppingClock:
    """Deterministic stepping test clock (`SHARED_02` § 1)."""

    def __init__(self, initial_utc: datetime = DEFAULT_TEST_EPOCH_UTC) -> None:
        self._current_utc: datetime = _normalize_aware_utc(initial_utc)

    def now_utc(self) -> datetime:
        return self._current_utc

    def advance(self, seconds: float) -> datetime:
        """Advance the clock by `seconds` (may be positive or zero; negative rewinds if needed)."""
        self._current_utc = self._current_utc + timedelta(seconds=seconds)
        return self._current_utc

    def set_utc(self, dt: datetime) -> None:
        """Pin the clock to an exact timezone-aware UTC datetime."""
        self._current_utc = _normalize_aware_utc(dt)


class FrozenTestClock(ManualSteppingClock):
    """Alias / subclass of `ManualSteppingClock` for frozen-time unit tests."""


__all__ = [
    "DEFAULT_TEST_EPOCH_UTC",
    "ClockPort",
    "SystemUtcClock",
    "ManualSteppingClock",
    "FrozenTestClock",
]
