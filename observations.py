"""Shared calendar-week filtering for both ingestion crawlers."""
from datetime import date, datetime, timezone, timedelta
from html import unescape
from urllib.parse import urlsplit, parse_qsl, urlencode
import unicodedata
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


def completed_week(now=None):
    """Most recently completed UTC Monday–Sunday reporting period."""
    today = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).date()
    monday = today - timedelta(days=today.weekday()+7)
    return monday.isoformat(), (monday+timedelta(days=6)).isoformat()


def lookback_days(start, now=None):
    """Include the whole requested UTC week even if the job runs late."""
    today = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).date()
    return max(7, (today-date.fromisoformat(start)).days + 1)


def _norm(value):
    return re.sub(r"[^\w]+", " ", unicodedata.normalize("NFKC", unescape(str(value or ""))).casefold()).strip()


def title_key(item):
    raw = unescape(str(item.get("title") or "")).strip()
    source = _norm(item.get("source"))
    # Google RSS appends a publisher suffix; publisher feeds normally don't.
    parts = re.split(r"\s+[–—|\-]\s+", raw)
    if len(parts)>1 and source and _norm(parts[-1]) == source:
        raw = " - ".join(parts[:-1])
    return _norm(raw)


def url_key(item):
    raw = item.get("link") or item.get("permalink") or ""
    try:
        if isinstance(raw, str) and raw.startswith("/r/"):
            raw = "https://www.reddit.com" + raw
        parsed = urlsplit(raw)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            return ""
        params = [(k,v) for k,v in parse_qsl(parsed.query)
                  if not k.lower().startswith("utm_") and k.lower() not in {"fbclid","gclid"}]
        return parsed.netloc.casefold().removeprefix("www.") + parsed.path.rstrip("/") + ("?"+urlencode(sorted(params)) if params else "")
    except (ValueError, TypeError):
        return ""


def week_observations(items, start, end):
    """Keep explicitly dated observations and deduplicate titles/URLs.
    Prefer the richer observation, e.g. a publisher RSS excerpt over a
    search-engine copy of the headline.
    """
    start, end = date.fromisoformat(start), date.fromisoformat(end)
    candidates = []
    for item in items:
        dt = published_at(item)
        key = title_key(item)
        if dt is not None and start <= dt.date() <= end and key:
            candidates.append(item)
    candidates.sort(key=lambda x: (len(str(x.get("body") or x.get("description") or "")), published_at(x)), reverse=True)
    seen_titles, seen_urls, result = set(), set(), []
    for item in candidates:
        title, url = title_key(item), url_key(item)
        if title in seen_titles or (url and url in seen_urls):
            continue
        seen_titles.add(title)
        if url:
            seen_urls.add(url)
        result.append(item)
    return sorted(result,key=published_at,reverse=True)
