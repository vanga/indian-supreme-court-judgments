"""Resolve a bounded monthly SC refresh in Indian calendar time."""

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo


def resolve_refresh_range(start=None, end=None, *, today=None):
    today = today or datetime.now(ZoneInfo("Asia/Kolkata")).date()
    if bool(start) != bool(end):
        raise ValueError("Provide both start_date and end_date, or neither")
    if not start:
        return date(today.year - 1, 1, 1), today
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if str(first) != start or str(last) != end:
        raise ValueError("Use YYYY-MM-DD dates")
    if last.year - first.year > 1:
        raise ValueError(
            "Monthly refresh is limited to at most two adjacent calendar years"
        )
    if first > last or last > today:
        raise ValueError("Require start_date <= end_date <= today")
    return first, last


def split_years(first, last):
    """Inclusive ranges: the task start year determines its S3 partition."""
    while first <= last:
        stop = min(date(first.year, 12, 31), last)
        yield first, stop
        first = stop + timedelta(days=1)
