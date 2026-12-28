"""Shared calendar-week filtering for both ingestion crawlers."""
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
import re


def published_at(item):
    try:
        if item.get("created_utc"):
            return datetime.fromtimestamp(float(item["created_utc"]), timezone.utc)
        raw = item.get("pub_date", "")
        if not raw:
            return None
        try:
            dt = parsedate_to_datetime(raw)
        except (ValueError, TypeError):
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    except (ValueError, TypeError, OverflowError, OSError):
        return None


def week_observations(items, start, end):
    """Keep dated observations in the requested UTC week, deduplicated."""
    start, end = date.fromisoformat(start), date.fromisoformat(end)
    seen, result = set(), []
    for item in items:
        dt = published_at(item)
        title = re.sub(r"\s+", " ", str(item.get("title", "")).strip().casefold())
        if dt is None or not start <= dt.date() <= end or not title or title in seen:
            continue
        seen.add(title)
        result.append(item)
    return sorted(result, key=published_at, reverse=True)
