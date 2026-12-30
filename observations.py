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
    # A plus may distinguish product models (3C vs 3C+).
    return re.sub(r"[^\w+]+", " ", unicodedata.normalize(
        "NFKC", canonical_title(item)).casefold()).strip()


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
    candidates.sort(key=lambda x: (article_quality(x), published_at(x)), reverse=True)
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


# Conservative event classes. No generic fuzzy title matching: independent
# reviews, colourways and announcements about the same model remain separate.
_MONTHS = (
    "january february march april may june july august september october november december"
).split()
_AVAILABILITY = re.compile(
    r"\b(?:starts? shipping|begins? shipping|goes? on sale|go on sale|"
    r"will ship|ships|will be available|becomes? available|launches?|releases?)\b",
    re.I,
)
_MARKET = re.compile(
    r"\b(?:in|across|for)\s+(europe|the united states|united states|"
    r"the us|us|the uk|uk|united kingdom|china|japan|canada|australia)\b", re.I
)
_DATE = re.compile(
    r"\b(" + "|".join(_MONTHS) + r")\s+(\d{1,2})(?:st|nd|rd|th)?"
    r"(?:,?\s+(20\d{2}))?\b", re.I
)
_MARKET_ALIAS = {
    "the united states":"us", "united states":"us", "the us":"us",
    "the uk":"uk", "united kingdom":"uk",
}


def clean_text(value):
    """Decode repeated RSS HTML escaping and normalize whitespace."""
    value = unescape(unescape(str(value or "")))
    return " ".join(re.sub(r"</?[a-zA-Z][^>]*>", " ", value).split())


def canonical_title(item):
    raw = clean_text(item.get("title"))
    source = _norm(item.get("source"))
    if source:
        for separator in re.finditer(r"\s+[–—|\-]\s+", raw):
            if _norm(raw[separator.end():]) == source:
                return raw[:separator.start()]
    return raw


def combined_text(item):
    title = canonical_title(item)
    original = clean_text(item.get("title"))
    body = clean_text(item.get("body") or item.get("description"))
    source = clean_text(item.get("source"))
    # Google News RSS often repeats the headline, followed by the publisher.
    duplicates = {t.casefold() for t in (title, original)}
    if source:
        duplicates.update((t + " " + source).casefold() for t in (title, original))
    if not body or body.casefold() in duplicates:
        return title
    for prefix in sorted({title, original}, key=len, reverse=True):
        if prefix and body.casefold().startswith(prefix.casefold()+" "):
            tail = body[len(prefix):].strip()
            if tail.casefold() == source.casefold():
                return title
            return (title + " " + tail).strip()
    return (title + " " + body).strip()


def direct_publisher(item):
    """Prefer direct article links, not search-engine redirect wrappers."""
    try:
        host = (urlsplit(item.get("link") or "").hostname or "").casefold()
    except (ValueError, TypeError):
        return False
    return bool(host and not any(host == d or host.endswith("."+d)
                                for d in ("google.com", "bing.com", "news.google.com")))


def article_quality(item):
    # Direct publisher links are more useful as evidence; use actual non-
    # duplicate excerpt length, not HTML wrappers or repeated headlines.
    title = canonical_title(item)
    return (direct_publisher(item), max(0, len(combined_text(item))-len(title)))


def _availability_identity(item):
    title = canonical_title(item)
    event = _AVAILABILITY.search(title)
    if not event:
        return None
    after = title[event.end():]
    market, day = _MARKET.search(after), _DATE.search(after)
    if not market or not day:
        return None
    prefix = title[:event.start()].strip()
    # Only remove generic product nouns, not model/edition descriptors.
    prefix = re.sub(r"\b(?:controllers?|gamepads?|range)\s*$", "", prefix, flags=re.I).strip()
    model = re.sub(r"[^\w+]+", " ", unicodedata.normalize("NFKC", prefix).casefold()).strip()
    # Require a model identifier with a digit; generic brand announcements
    # or headlines such as "Review: ..." never form availability clusters.
    if not re.search(r"\b[a-z]*\d[a-z0-9]*\+?", model) or re.search(r"\b(?:review|rumou?r|leak)\b", model):
        return None
    region = market.group(1).casefold()
    month, day_num, year = day.groups()
    if not 1 <= int(day_num) <= 31:
        return None
    return ("availability", model, _MARKET_ALIAS.get(region, region), month.casefold(), int(day_num)), year or ""


def _reward_identity(item):
    # A bounded rule for recurring GT7 publisher coverage. A game title
    # alone is insufficient: require the same venue, type and reward make.
    text = combined_text(item).casefold()
    if not (re.search(r"\b(?:gran turismo 7|gt7)\b", text)
            and re.search(r"\btime[ -]trial\b", text)
            and re.search(r"\ble mans\b", text)
            and re.search(r"\bthrustmaster\b", text)
            and re.search(r"\bfree\s+ferrari\b", text)):
        return None
    reward = re.search(r"\bferrari\s+(\d[a-z0-9]*(?:\s+gt[0-9]+)?)\b", text)
    # If both excerpts name a different car, keep the events separate.
    return ("gt7", "time trial", "le mans", "thrustmaster", "free ferrari"), reward.group(1) if reward else ""


def news_event_identity(item):
    if item.get("subreddit"):
        return None
    return _availability_identity(item) or _reward_identity(item)


def cluster_news_events(items):
    """Group only strongly identified same-week competitor news events.

    The caller has already validated publication dates and brand relevance.
    Retain all publisher labels, without asserting editorial independence.
    An unknown qualifier never bridges two conflicting known qualifiers.
    """
    groups = []
    for item in items:
        identity = news_event_identity(item)
        for group in groups:
            if identity is None or group["identity"] is None:
                continue
            key, qualifier = identity
            old_key, old_qualifier = group["identity"]
            if key == old_key and (not qualifier or not old_qualifier or qualifier == old_qualifier):
                group["items"].append(item)
                group["identity"] = (key, qualifier or old_qualifier)
                break
        else:
            groups.append({"identity": identity, "items": [item]})
    output = []
    for group in groups:
        members = group["items"]
        representative = max(members, key=article_quality)
        sources = sorted({clean_text(i.get("source")) or "News" for i in members}, key=str.casefold)
        output.append((representative, " / ".join(sources)))
    return output
