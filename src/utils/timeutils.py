from __future__ import annotations

from datetime import UTC, datetime, timedelta


def utcnow() -> datetime:
    return datetime.now(UTC)


def floor_hour(ts: datetime) -> datetime:
    return ts.replace(minute=0, second=0, microsecond=0)


def previous_full_hour(now: datetime | None = None) -> tuple[datetime, datetime]:
    end = floor_hour(now or utcnow())
    return end - timedelta(hours=1), end
