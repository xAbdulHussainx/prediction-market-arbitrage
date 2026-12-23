"""Small helper: turn the various timestamp styles the exchanges use into
epoch seconds (float)."""

from datetime import datetime


def to_epoch(value):
    """Accepts epoch seconds / milliseconds / microseconds / nanoseconds (as a
    number or numeric string) or an ISO-8601 string. Returns None if unreadable."""
    if value is None or value == "":
        return None
    try:
        v = float(value)
    except (TypeError, ValueError):
        try:
            return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None
    if v > 1e17:
        return v / 1e9
    if v > 1e14:
        return v / 1e6
    if v > 1e11:
        return v / 1e3
    return v
