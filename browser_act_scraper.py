"""
BrowserAct-enhanced scraper for MOZA Sentiment Monitor.

Multi-source data collection:
  1. Google News RSS (direct requests, BrowserAct fallback)
  2. Bing News RSS (via direct requests)
  3. Sim Racing news sites RSS (TraxionGG, GTPlanet, SimRacing604 — via direct requests)
  4. Reddit RSS (direct requests, BrowserAct fallback via .rss endpoint)

Usage:
    python browser_act_scraper.py                    # Scrape and push to Render
    python browser_act_scraper.py --dry-run          # Scrape but don't push
    python browser_act_scraper.py --local            # Push to localhost:5000

Requires:
    - browser-act CLI installed and API key configured
    - vaderSentiment for sentiment analysis
    - requests for pushing data to Render

Architecture:
    Multiple RSS sources → parse XML → VADER sentiment
    → format as dashboard JSON → POST to Render /api/ingest + /api/competitors/ingest
"""
import json
import tempfile
import os
import re
import sys
import shutil
import time
import logging
import subprocess
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime
from collections import defaultdict

import requests
from observations import published_at, week_observations

# Try to import VADER for sentiment analysis
try:
    from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
    _vader = SentimentIntensityAnalyzer()
except ImportError:
    _vader = None
    print("WARNING: vaderSentiment not installed, using keyword fallback")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
RENDER_URL = os.environ.get("RENDER_URL", "https://sentimentmonitor.onrender.com")


def _resolve_browser_act_cmd():
    """Resolve the browser-act executable.

    Priority: explicit BROWSER_ACT_CMD env var, then PATH, then the uv-tool
    install location (which is NOT on PATH in this environment, so the bare
    name 'browser-act' would otherwise raise FileNotFoundError).
    """
    explicit = os.environ.get("BROWSER_ACT_CMD")
    if explicit:
        return explicit
    if shutil.which("browser-act"):
        return "browser-act"
    tool_dir = os.environ.get(
        "UV_TOOL_DIR", "C:/Users/leo/.workbuddy/binaries/python/tools"
    )
    for rel in ("Scripts/browser-act.exe", "bin/browser-act"):
        candidate = os.path.normpath(os.path.join(tool_dir, "browser-act-cli", rel))
        if os.path.exists(candidate):
            return candidate
    return "browser-act"


BROWSER_ACT_CMD = _resolve_browser_act_cmd()
STEALTH_TIMEOUT = 60  # seconds per stealth-extract call
RENDER_WAIT = 3       # seconds to wait for JS rendering
PUSH_TIMEOUT = 30     # seconds for POST to Render

# Google News RSS search queries
MOZA_QUERIES = [
    "MOZA racing sim wheel",
    "MOZA Racing direct drive",
    "MOZA R5 R9 R12 R16",
]

COMPETITOR_QUERIES = {
    # Sim-racing wheel / peripheral brands
    "Fanatec": ["Fanatec sim racing", "Fanatec Podium CSL DD"],
    "Simagic": ["Simagic sim racing", "Simagic Alpha Mini"],
    "Thrustmaster": ["Thrustmaster sim racing wheel", "Thrustmaster T300 TS-XW"],
    "PXN": ["PXN sim racing wheel", "PXN V10 V12 steering wheel"],
    "WINCTRL": ["WINCTRL sim racing", "WINDRIVE direct drive"],
    "VIRPIL": ["VIRPIL hotas joystick", "VPC Constellation WarBRD"],
    "Conspit": ["Conspit sim racing", "Conspit pedal steering wheel"],
    "Asetek": ["Asetek SimSports", "Asetek La Prima Forte wheel"],
    # Gamepad / controller brands (separate category, own news & forum feeds)
    "GameSir": ["GameSir controller", "GameSir G7 Pro Tarantula"],
    "Flydigi": ["Flydigi controller", "Flydigi Vader Apex", "飞智 手柄"],
    "SCUF": ["SCUF Gaming controller", "SCUF Omega Valor"],
    "8BitDo": ["8BitDo controller", "8BitDo Ultimate Pro 3", "八位堂 手柄"],
    "BEITONG": ["BEITONG controller", "BEITONG PanGu Kunpeng", "北通 手柄"],
    "PDP": ["PDP gaming controller", "PDP REALMz Afterglow"],
    "PowerA": ["PowerA controller", "PowerA Fusion Battle Dragon"],
}

# Brands monitored via gamepad-specific feeds/Reddit instead of sim-racing sites
GAMEPAD_BRANDS = {
    "GameSir", "Flydigi", "SCUF", "8BitDo", "BEITONG", "PDP", "PowerA",
}

# Brand alias keywords for filtering gamepad feeds (English word-boundary +
# Chinese substring matching). Keeps short names like "PDP" precise.
GAMEPAD_BRAND_ALIASES = {
    "GameSir": ["GameSir", "盖世小鸡"],
    "Flydigi": ["Flydigi", "飞智", "Vader", "Apex"],
    "SCUF": ["SCUF"],
    "8BitDo": ["8BitDo", "八位堂"],
    "BEITONG": ["BEITONG", "Betop", "北通"],
    "PDP": ["PDP"],
    "PowerA": ["PowerA", "Power A"],
}

# Gamepad / controller news & review RSS feeds (direct requests, all verified 200)
# Covers PC / Xbox / PlayStation / Switch / mobile & PR newswires.
GAMEPAD_FEEDS = {
    "GamingTrend": {
        "feed": "https://gamingtrend.com/tag/controllers/feed/",
    },
    "PC Gamer": {
        "feed": "https://www.pcgamer.com/rss/",
    },
    "PureXbox": {
        "feed": "https://www.purexbox.com/feeds/news",
    },
    "Nintendo Life": {
        "feed": "https://www.nintendolife.com/feeds/news",
    },
    "Push Square": {
        "feed": "https://www.pushsquare.com/feeds/news",
    },
    "GameSpot": {
        "feed": "https://www.gamespot.com/feeds/news/",
    },
    "Eurogamer": {
        "feed": "https://www.eurogamer.net/feed",
    },
    "Android Central": {
        "feed": "https://www.androidcentral.com/feed",
    },
    "Windows Central": {
        "feed": "https://www.windowscentral.com/feeds.xml",
    },
    "GameWire": {
        "feed": "http://www.gamewire.com/feed/",
    },
}

# Bing News RSS — same queries as Google News, different search engine
# (returns different results, expands coverage)

# Reddit RSS — uses .rss endpoint (different from .json which gets 403)
REDDIT_SUBS = "simracing+simracingdevices"
GAMEPAD_REDDIT_SUBS = "Controller+Gamesir+GPDL+8bitdo+scufgaming+dualsense+SteamController"
REDDIT_RSS_BASE = "https://www.reddit.com/r/{subs}/search.rss"

# Sim Racing news sites — direct RSS feeds (no BrowserAct needed)
# Entries may declare a "feed" (general feed, brand-filtered) and/or a
# "search_template" (server-side brand search, no extra filtering needed).
SIM_RACING_FEEDS = {
    "TraxionGG": {
        "feed": "https://traxion.gg/feed/",
        "search_template": "https://traxion.gg/?s={query}&feed=rss2",
    },
    "BoxThisLap": {
        "feed": "https://boxthislap.org/feed/",
        "search_template": "https://boxthislap.org/?s={query}&feed=rss2",
    },
    "SimRacingSetup": {
        # Store/guides site — search endpoint only (general feed is bot-protected)
        "search_template": "https://www.simracingsetup.com/?s={query}&feed=rss2",
    },
    "iRacing": {
        # Official iRacing news (broad → brand-filtered)
        "feed": "https://www.iracing.com/feed/",
    },
    "SimRacingExpo": {
        # SimRacing Expo event news (broad → brand-filtered)
        "feed": "https://www.simracingexpo.com/feed/",
    },
    "Studio397": {
        # rFactor 2 official community forum (broad → brand-filtered)
        "feed": "https://forum.studio-397.com/index.php?forums/-/index.rss",
    },
    "GTPlanet": {
        "feed": "https://www.gtplanet.net/forum/forums/-/index.rss",
        # GTPlanet search RSS is Cloudflare-blocked, use feed + filter
    },
    "SimRacing604": {
        "feed": "https://simracing604.com/feed/",
        # No search endpoint, use feed + filter
    },
}

# Direct request settings (for feeds that don't need BrowserAct)
DIRECT_RSS_TIMEOUT = 15
DIRECT_RSS_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
}

# Category keywords
_PRODUCT_KEYWORDS = {
    "release", "launch", "new", "firmware", "update", "announce",
    "unveil", "introduce", "debut", "available", "pre-order", "ship",
    "preview", "reveal", "roadmap", "beta", "patch", "version",
    "upgraded", "pro", "ultra", "upgrade",
}
_BUSINESS_KEYWORDS = {
    "partnership", "investment", "acquisition", "layoff", "revenue",
    "deal", "funding", "merge", "restructure", "hire", "expand",
    "collaboration", "sponsorship", "endorsement", "invest", "stock",
    "ceo", "executive", "financial", "quarterly", "earnings", "partner",
    "renews", "official", "license",
}

# Fallback sentiment words
_POSITIVE_WORDS = {
    "good", "great", "excellent", "amazing", "love", "best", "perfect",
    "awesome", "fantastic", "impressed", "recommend", "quality", "solid",
    "beautiful", "smooth", "responsive", "accurate", "premium", "value",
    "worth", "improve", "better", "win", "top", "leader", "impressive",
    "sturdy", "refined", "upgrade", "innovative", "competitive", "outstanding",
    "incredible", "superb", "remarkable", "flawless", "reliable",
    # Sim racing domain positives
    "partnership", "official", "licensed", "deal", "collaboration",
    "launch", "reveal", "debut", "announce", "expand", "growth",
    "breakthrough", "award", "pro", "ultra", "upgraded", "enhanced",
    "renews", "endorsement", "exclusive",
}
_NEGATIVE_WORDS = {
    "bad", "terrible", "awful", "hate", "worst", "broken", "issue",
    "problem", "fail", "crash", "bug", "expensive", "overpriced", "cheap",
    "poor", "disappointing", "frustrating", "lag", "delay", "noise",
    "defect", "return", "refund", "complaint", "downside", "lack",
    "inferior", "unreliable", "mediocre", "subpar", "glitch", "wobble",
    "unacceptable", "scam", "ripoff",
    # Sim racing domain negatives
    "recall", "lawsuit", "bankrupt", "layoff", "controversy", "backlash",
    "shortage", "delay", "cancel", "discontinue", "obsolete", "outdated",
}


# ---------------------------------------------------------------------------
# Sentiment analysis
# ---------------------------------------------------------------------------
def analyze_sentiment(text):
    """Return (label, compound_score). Uses VADER if available.

    For news headlines (which VADER tends to classify as neutral),
    applies domain keyword boosting to detect sentimentally charged content.
    """
    if not text or not text.strip():
        return "neutral", 0.0

    text_lower = text.lower()
    words = set(re.findall(r"\w+", text_lower))

    if _vader is not None:
        scores = _vader.polarity_scores(text)
        compound = scores["compound"]

        # Domain keyword boost: news headlines are often neutral to VADER
        # but contain sentimentally meaningful business/product signals
        pos_domain = len(words & _POSITIVE_WORDS)
        neg_domain = len(words & _NEGATIVE_WORDS)

        if compound >= 0.05:
            return "positive", compound
        if compound <= -0.05:
            return "negative", compound

        # VADER says neutral — check domain keywords
        if pos_domain > neg_domain and pos_domain >= 2:
            return "positive", 0.3
        if neg_domain > pos_domain and neg_domain >= 2:
            return "negative", -0.3

        return "neutral", compound

    # Keyword fallback
    pos = len(words & _POSITIVE_WORDS)
    neg = len(words & _NEGATIVE_WORDS)
    total = pos + neg
    if total == 0:
        return "neutral", 0.0
    score = (pos - neg) / total
    if score > 0.15:
        return "positive", score
    if score < -0.15:
        return "negative", score
    return "neutral", score


# ---------------------------------------------------------------------------
# BrowserAct stealth-extract
# ---------------------------------------------------------------------------
def stealth_extract(url):
    """Use browser-act stealth-extract to fetch page content.

    Returns the raw content string, or None on failure.
    """
    env = os.environ.copy()
    env["UV_TOOL_DIR"] = env.get("UV_TOOL_DIR", "C:/Users/leo/.workbuddy/binaries/python/tools")

    cmd = [
        BROWSER_ACT_CMD,
        "stealth-extract",
        url,
        "--content-type", "markdown",
        "--timeout", str(STEALTH_TIMEOUT),
        "--render-wait", str(RENDER_WAIT),
    ]

    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=STEALTH_TIMEOUT + 30,
            env=env,
        )
        if result.returncode != 0:
            logger.warning("stealth-extract failed for %s: %s", url, result.stderr[:200])
            return None

        output = result.stdout.strip()
        if output.startswith("Error"):
            logger.warning("stealth-extract error for %s: %s", url, output[:200])
            return None

        return output

    except subprocess.TimeoutExpired:
        logger.warning("stealth-extract timed out for %s", url)
        return None
    except FileNotFoundError:
        logger.error("browser-act CLI not found. Install with: uv tool install browser-act-cli")
        return None
    except Exception as e:
        logger.warning("stealth-extract exception for %s: %s", url, e)
        return None


# ---------------------------------------------------------------------------
# Google News RSS parsing
# ---------------------------------------------------------------------------
def _strip_html(text):
    """Remove HTML tags from a string."""
    return re.sub(r"<[^>]+>", "", text).strip()


def _clean_text(text):
    """Clean HTML entities and whitespace from text."""
    if not text:
        return ""
    # Decode common HTML entities
    entities = {
        "&nbsp;": " ",
        "&amp;": "&",
        "&lt;": "<",
        "&gt;": ">",
        "&quot;": '"',
        "&apos;": "'",
        "&#39;": "'",
        "&mdash;": "—",
        "&ndash;": "–",
        "&hellip;": "…",
    }
    for entity, replacement in entities.items():
        text = text.replace(entity, replacement)
    # Decode numeric entities
    text = re.sub(r"&#(\d+);", lambda m: chr(int(m.group(1))), text)
    text = re.sub(r"&#x([0-9a-fA-F]+);", lambda m: chr(int(m.group(1), 16)), text)
    # Collapse whitespace
    text = re.sub(r"\s+", " ", text).strip()
    return text


def _clean_title(title):
    """Clean a news title: remove HTML entities and trailing source suffix."""
    title = _clean_text(title)
    # Remove trailing source pattern like " - games.gg" or " | BoxThisLap"
    title = re.sub(r"\s*[-|]\s*[A-Za-z0-9\s.]+$", "", title)
    return title.strip()


def _truncate(text, max_len=200):
    """Truncate text to max_len characters."""
    if len(text) <= max_len:
        return text
    cut = text[:max_len]
    last_space = cut.rfind(" ")
    if last_space > max_len - 50:
        cut = cut[:last_space]
    return cut + "..."


def parse_google_news_rss(rss_content, days=7):
    """Parse Google News RSS XML content into news items.

    Returns list of dicts: {title, description, pub_date, source, link}
    """
    if not rss_content:
        return []

    # stealth-extract may prepend text like "This XML file does not appear..."
    # Extract just the <rss>...</rss> portion
    rss_start = rss_content.find("<rss")
    if rss_start == -1:
        rss_start = rss_content.find("<?xml")
    if rss_start > 0:
        rss_content = rss_content[rss_start:]
    elif rss_start == -1:
        # Try to find <channel> as fallback
        ch_start = rss_content.find("<channel")
        if ch_start > 0:
            rss_content = "<?xml version=\"1.0\"?><root>" + rss_content[ch_start:] + "</root>"
        else:
            logger.warning("No RSS XML found in content (first 200 chars): %s", rss_content[:200])
            return []

    # Fix unescaped & characters in URLs (stealth-extract may un-escape entities)
    # Replace & that is NOT part of a valid entity (&amp; &lt; &gt; &quot; &apos; &#...)
    rss_content = re.sub(r'&(?!amp;|lt;|gt;|quot;|apos;|#\d+;|#x[0-9a-fA-F]+;)', '&amp;', rss_content)

    try:
        root = ET.fromstring(rss_content)
    except ET.ParseError as e:
        logger.warning("Failed to parse RSS XML: %s (first 200 chars: %s)", e, rss_content[:200])
        return []

    cutoff = datetime.now() - timedelta(days=days)
    items = []

    for item in root.findall(".//item"):
        title = item.findtext("title", "") or ""
        raw_desc = item.findtext("description", "") or ""
        desc = _clean_text(_strip_html(raw_desc))
        title = _clean_text(title)
        pub_date_str = item.findtext("pubDate", "") or ""
        source = item.findtext("source", "") or "Google News"
        link = item.findtext("link", "") or ""

        # Date filter
        pub_date = None
        if pub_date_str:
            try:
                pub_date = parsedate_to_datetime(pub_date_str)
                if pub_date and pub_date.tzinfo:
                    pub_date = pub_date.replace(tzinfo=None)
            except Exception:
                pass
        if pub_date and pub_date < cutoff:
            continue

        items.append({
            "title": title,
            "description": desc,
            "pub_date": pub_date_str,
            "source": source,
            "link": link,
        })

    return items


def crawl_google_news_rss(query, days=7):
    """Fetch Google News RSS — direct request first, BrowserAct as fallback.

    Google News RSS doesn't require stealth in practice (HTTP 200 for curl).
    """
    encoded = requests.utils.quote(query)
    url = (
        f"https://news.google.com/rss/search?q={encoded}"
        f"&hl=en-US&gl=US&ceid=US:en"
    )

    logger.info("Fetching Google News: %s", query)

    # Try direct request first
    content = fetch_rss_direct(url, source_name="Google News")
    if not content:
        # Fallback to BrowserAct stealth-extract
        logger.info("Direct fetch failed, trying BrowserAct...")
        content = stealth_extract(url)

    if not content:
        logger.warning("No content for Google News: %s", query)
        return []

    items = parse_google_news_rss(content, days=days)
    logger.info("Got %d news items for '%s'", len(items), query)
    return items


# ---------------------------------------------------------------------------
# Direct RSS fetch (no BrowserAct needed — for feeds that work with requests)
# ---------------------------------------------------------------------------
def fetch_rss_direct(url, source_name="RSS"):
    """Fetch RSS feed content via direct requests.

    Returns the raw content string, or None on failure.
    """
    try:
        resp = requests.get(url, headers=DIRECT_RSS_HEADERS, timeout=DIRECT_RSS_TIMEOUT)
        if resp.status_code != 200:
            logger.warning("Direct RSS fetch failed for %s: HTTP %d", source_name, resp.status_code)
            return None
        return resp.text
    except Exception as e:
        logger.warning("Direct RSS fetch error for %s: %s", source_name, e)
        return None


def parse_generic_rss(rss_content, brand_keywords=None, days=7, source_name="RSS"):
    """Parse standard RSS 2.0 XML content into news items.

    Args:
        rss_content: Raw RSS XML string
        brand_keywords: Optional list of keywords to filter items (case-insensitive).
                       If None, returns all items.
        days: Only include items from the past N days.
        source_name: Name to use as the source for items without a <source> tag.

    Returns list of dicts: {title, description, pub_date, source, link}
    """
    if not rss_content:
        return []

    # Handle stealth-extract preamble
    rss_start = rss_content.find("<rss")
    if rss_start == -1:
        rss_start = rss_content.find("<?xml")
    if rss_start == -1:
        rss_start = rss_content.find("<feed")  # Atom format
    if rss_start > 0:
        rss_content = rss_content[rss_start:]
    elif rss_start == -1:
        logger.warning("No RSS XML found in content from %s (first 200 chars): %s",
                       source_name, rss_content[:200])
        return []

    # Fix unescaped & characters
    rss_content = re.sub(r'&(?!amp;|lt;|gt;|quot;|apos;|#\d+;|#x[0-9a-fA-F]+;)', '&amp;', rss_content)

    try:
        root = ET.fromstring(rss_content)
    except ET.ParseError as e:
        logger.warning("Failed to parse RSS XML from %s: %s", source_name, e)
        return []

    cutoff = datetime.now() - timedelta(days=days)
    items = []
    keywords_lower = [k.lower() for k in brand_keywords] if brand_keywords else None

    # Handle both RSS 2.0 (<item>) and Atom (<entry>) formats
    entries = root.findall(".//item")
    is_atom = False
    if not entries:
        entries = root.findall(".//{http://www.w3.org/2005/Atom}entry")
        is_atom = bool(entries)

    for entry in entries:
        if is_atom:
            # Atom format
            title_elem = entry.find("{http://www.w3.org/2005/Atom}title")
            title = _clean_text(title_elem.text if title_elem is not None else "")
            summary_elem = entry.find("{http://www.w3.org/2005/Atom}summary") or \
                          entry.find("{http://www.w3.org/2005/Atom}content")
            desc = _clean_text(_strip_html(summary_elem.text if summary_elem is not None else ""))
            pub_elem = entry.find("{http://www.w3.org/2005/Atom}published") or \
                      entry.find("{http://www.w3.org/2005/Atom}updated")
            pub_date_str = pub_elem.text if pub_elem is not None else ""
            link_elem = entry.find("{http://www.w3.org/2005/Atom}link")
            link = link_elem.get("href", "") if link_elem is not None else ""
            source = source_name
        else:
            # RSS 2.0 format
            title = _clean_text(entry.findtext("title", "") or "")
            raw_desc = entry.findtext("description", "") or ""
            desc = _clean_text(_strip_html(raw_desc))
            pub_date_str = entry.findtext("pubDate", "") or ""
            source = entry.findtext("source", "") or source_name
            link = entry.findtext("link", "") or ""

        if not title:
            continue

        # Brand keyword filter
        combined = f"{title} {desc}".lower()
        if keywords_lower:
            if not any(kw in combined for kw in keywords_lower):
                continue

        # Date filter
        pub_date = None
        if pub_date_str:
            try:
                pub_date = parsedate_to_datetime(pub_date_str)
                if pub_date and pub_date.tzinfo:
                    pub_date = pub_date.replace(tzinfo=None)
            except Exception:
                # Try ISO format (Atom)
                try:
                    pub_date = datetime.fromisoformat(pub_date_str.replace("Z", "+00:00"))
                    if pub_date and pub_date.tzinfo:
                        pub_date = pub_date.replace(tzinfo=None)
                except Exception:
                    pass
        if pub_date and pub_date < cutoff:
            continue

        items.append({
            "title": title,
            "description": desc,
            "pub_date": pub_date_str,
            "source": source,
            "link": link,
        })

    return items


# ---------------------------------------------------------------------------
# Bing News RSS (via direct requests)
# ---------------------------------------------------------------------------
def crawl_bing_news(query, days=7):
    """Fetch Bing News RSS for a search query.

    Returns list of news items.
    """
    encoded = requests.utils.quote(query)
    url = f"https://www.bing.com/news/search?q={encoded}&format=rss"

    logger.info("Fetching Bing News: %s", query)
    content = fetch_rss_direct(url, source_name="Bing News")
    if not content:
        return []

    items = parse_generic_rss(content, days=days, source_name="Bing News")
    logger.info("Bing News: got %d items for '%s'", len(items), query)
    return items


# ---------------------------------------------------------------------------
# Sim Racing news sites RSS (via direct requests)
# ---------------------------------------------------------------------------
def crawl_sim_racing_sites(brand, days=7):
    """Fetch from sim racing news sites, filtered by brand keywords.

    Args:
        brand: Brand name (e.g., "MOZA", "Fanatec") for keyword filtering.
        days: Only include items from the past N days.

    Returns list of news items.
    """
    # Build brand keywords for filtering
    brand_keywords = [brand]
    # Add common variations
    if brand == "MOZA":
        brand_keywords.extend(["MOZA Racing", "R5", "R9", "R12", "R16"])
    brand_keywords_lower = [k.lower() for k in brand_keywords]

    all_items = []

    for site_name, feed_config in SIM_RACING_FEEDS.items():
        # Try search endpoint first (if available), then fall back to general feed
        urls_to_try = []

        if "search_template" in feed_config:
            search_url = feed_config["search_template"].format(query=brand)
            urls_to_try.append((search_url, f"{site_name} search"))

        if feed_config.get("feed"):
            urls_to_try.append((feed_config["feed"], f"{site_name} feed"))

        for url, label in urls_to_try:
            logger.info("Fetching %s: %s", label, brand)
            content = fetch_rss_direct(url, source_name=label)
            if not content:
                continue

            # For search endpoints, no need to filter by brand
            if "search" in label:
                items = parse_generic_rss(content, days=days, source_name=site_name)
            else:
                # For general feeds, filter by brand keywords
                items = parse_generic_rss(
                    content, brand_keywords=brand_keywords,
                    days=days, source_name=site_name
                )

            if items:
                logger.info("%s: got %d items for '%s'", site_name, len(items), brand)
                all_items.extend(items)

            time.sleep(0.5)  # brief pause

    return all_items


# ---------------------------------------------------------------------------
# Gamepad / controller news sites RSS (via direct requests)
# ---------------------------------------------------------------------------
def _match_brand_text(text, keywords):
    """Match brand aliases: word-boundary for ASCII, substring for CJK."""
    for kw in keywords:
        if any(0x4e00 <= ord(ch) <= 0x9fff for ch in kw):
            if kw in text:
                return True
        elif re.search(r"\b" + re.escape(kw) + r"\b", text, re.IGNORECASE):
            return True
    return False


def crawl_gamepad_sites(brand, days=7):
    """Fetch gamepad news sites RSS, filtered by brand aliases.

    Args:
        brand: Brand name (e.g., "GameSir", "8BitDo") for keyword filtering.
        days: Only include items from the past N days.

    Returns list of news items.
    """
    keywords = GAMEPAD_BRAND_ALIASES.get(brand, [brand])
    all_items = []

    for site_name, feed_config in GAMEPAD_FEEDS.items():
        url = feed_config.get("feed")
        if not url:
            continue
        logger.info("Fetching gamepad feed %s: %s", site_name, brand)
        content = fetch_rss_direct(url, source_name=site_name)
        if not content:
            continue

        items = parse_generic_rss(content, days=days, source_name=site_name)
        matched = [
            it for it in items
            if _match_brand_text(f"{it['title']} {it['description']}", keywords)
        ]
        if matched:
            logger.info("%s: got %d items for '%s'", site_name, len(matched), brand)
            all_items.extend(matched)
        time.sleep(0.3)

    return all_items


# ---------------------------------------------------------------------------
# Reddit RSS (via BrowserAct stealth-extract — .rss endpoint avoids 403)
# ---------------------------------------------------------------------------
def crawl_reddit_rss(query, days=7, subs=None):
    """Fetch Reddit search RSS — direct request first, BrowserAct as fallback.

    Uses .rss endpoint which is different from the .json endpoint that gets 403.
    Searches in r/simracing + r/simracingdevices by default; gamepad brands
    use controller-focused subreddits.

    Returns list of news items.
    """
    encoded = requests.utils.quote(query)
    sub_list = subs or REDDIT_SUBS
    url = (
        f"https://www.reddit.com/r/{sub_list}/search.rss"
        f"?q={encoded}&restrict_sr=1&sort=new&t=week&limit=25"
    )

    logger.info("Fetching Reddit RSS: %s", query)

    # Try direct request first (works sometimes, e.g. Simagic query got 25 items)
    content = fetch_rss_direct(url, source_name="Reddit RSS")

    if not content:
        # Fallback: try BrowserAct stealth-extract
        logger.info("Direct request failed for Reddit, trying BrowserAct...")
        content = stealth_extract(url)

    if not content:
        logger.warning("No content from Reddit for: %s", query)
        return []

    items = parse_generic_rss(
        content, brand_keywords=[query],
        days=days, source_name="Reddit"
    )
    logger.info("Reddit RSS: got %d items for '%s'", len(items), query)
    return items


# ---------------------------------------------------------------------------
# Categorization
# ---------------------------------------------------------------------------
def _categorize_update(text):
    """Classify as product_change / business_movement / community_feedback."""
    words = set(re.findall(r"\w+", text.lower()))
    if words & _BUSINESS_KEYWORDS:
        return "business_movement"
    if words & _PRODUCT_KEYWORDS:
        return "product_change"
    return "community_feedback"


# ---------------------------------------------------------------------------
# MOZA report compilation
# ---------------------------------------------------------------------------
def compile_moza_report(week_start, week_end):
    """Scrape multiple sources for MOZA and compile into weekly report format.

    Data sources (in order):
      1. Google News RSS (via BrowserAct stealth-extract)
      2. Bing News RSS (via direct requests)
      3. Sim Racing news sites (TraxionGG, GTPlanet, SimRacing604)
      4. Reddit RSS (via BrowserAct stealth-extract)

    Returns dict matching dashboard's expected format, or None.
    """
    logger.info("=== Compiling MOZA report for %s ~ %s ===", week_start, week_end)

    all_news = []
    seen_titles = set()
    active_sources = set()
    source_counts = {}  # source name -> mention count

    # --- 1. Google News (direct first, BrowserAct fallback) ---
    for query in MOZA_QUERIES:
        items = crawl_google_news_rss(query, days=7)
        for item in items:
            title = item["title"]
            if title not in seen_titles:
                seen_titles.add(title)
                all_news.append(item)
                active_sources.add("Google News")
                source_counts["Google News"] = source_counts.get("Google News", 0) + 1
        time.sleep(1)

    # --- 2. Bing News (via direct requests) ---
    for query in MOZA_QUERIES:
        items = crawl_bing_news(query, days=7)
        for item in items:
            title = item["title"]
            if title not in seen_titles:
                seen_titles.add(title)
                all_news.append(item)
                active_sources.add("Bing News")
                source_counts["Bing News"] = source_counts.get("Bing News", 0) + 1
        time.sleep(0.5)

    # --- 3. Sim Racing news sites ---
    sr_items = crawl_sim_racing_sites("MOZA", days=7)
    for item in sr_items:
        title = item["title"]
        if title not in seen_titles:
            seen_titles.add(title)
            all_news.append(item)
            src = item.get("source", "Sim Racing News")
            active_sources.add(src)
            source_counts[src] = source_counts.get(src, 0) + 1

    # --- 4. Reddit RSS (via BrowserAct) ---
    reddit_items = crawl_reddit_rss("MOZA", days=7)
    for item in reddit_items:
        title = item["title"]
        if title not in seen_titles:
            seen_titles.add(title)
            all_news.append(item)
            active_sources.add("Reddit")
            source_counts["Reddit"] = source_counts.get("Reddit", 0) + 1

    all_news = week_observations(all_news, week_start, week_end)
    source_counts = {}
    for item in all_news:
        src = item.get("source") or "News"
        source_counts[src] = source_counts.get(src, 0) + 1
    active_sources = set(source_counts)

    if not all_news:
        logger.warning("No MOZA news found from any source")
        return None

    logger.info("Total unique MOZA mentions: %d from sources: %s",
                len(all_news), ", ".join(sorted(active_sources)))

    # Sort by date (newest first)
    all_news.sort(key=published_at, reverse=True)

    # Sentiment analysis
    sentiments = []
    for item in all_news:
        text = f"{item['title']} {item['description']}"
        label, score = analyze_sentiment(text)
        sentiments.append((label, score))

    total = len(all_news)
    pos = sum(1 for s, _ in sentiments if s == "positive")
    neu = sum(1 for s, _ in sentiments if s == "neutral")
    neg = sum(1 for s, _ in sentiments if s == "negative")

    pos_pct = round(pos / total * 100) if total else 0
    neu_pct = round(neu / total * 100) if total else 0
    neg_pct = round(neg / total * 100) if total else 0

    # Extract topics (top 5 by recency)
    topics = []
    for i, item in enumerate(all_news[:5]):
        clean_title = _clean_title(item["title"])
        topics.append({
            "rank": i + 1,
            "topic": _truncate(clean_title, 120),
            "summary": _truncate(item["description"] or clean_title, 180),
        })

    # Extract sentiment samples — deduplicate by content, pick diverse sentiments
    scored_items = []
    seen_texts = set()
    for item, (label, score) in zip(all_news, sentiments):
        text = _clean_text(f"{item['title']} {item['description']}")
        # Remove source suffix from text (e.g., "Article Title - Source Name")
        text = _clean_title(text)
        # Deduplicate by first 80 chars
        text_key = text[:80].lower()
        if text_key in seen_texts:
            continue
        seen_texts.add(text_key)
        scored_items.append((label, abs(score), text, item["source"]))

    scored_items.sort(key=lambda x: x[1], reverse=True)

    samples = []
    seen_labels = set()
    # First pass: pick one of each sentiment type
    for label, _, text, source in scored_items:
        if label not in seen_labels:
            samples.append({
                "sentiment": label,
                "viewpoint": _truncate(text, 200),
                "source": source,
            })
            seen_labels.add(label)
        if len(samples) >= 3:
            break
    # If we don't have 3 yet, fill with remaining items
    if len(samples) < 3:
        for label, _, text, source in scored_items:
            if len(samples) >= 3:
                break
            if any(s["viewpoint"][:80] == text[:80] for s in samples):
                continue
            samples.append({
                "sentiment": label,
                "viewpoint": _truncate(text, 200),
                "source": source,
            })

    # Generate risks
    source_desc = "、".join(sorted(active_sources)) if active_sources else "多渠道"
    risks = []
    if neg_pct >= 20:
        risks.append({
            "level": "red",
            "content": f"负面讨论占比达 {neg_pct}%，需立即关注并制定应对方案",
            "source": "全渠道监控",
        })
    elif neg_pct >= 10:
        risks.append({
            "level": "yellow",
            "content": f"负面讨论占比 {neg_pct}%，建议持续关注社区反馈",
            "source": "全渠道监控",
        })
    else:
        risks.append({
            "level": "green",
            "content": "本周舆情整体健康，负面讨论占比处于低位",
            "source": "全渠道监控",
        })

    # Generate actions (must be list of {"action_text": "..."} objects)
    actions = []
    if pos_pct >= 50 and topics:
        actions.append({"action_text": f'借助"{topics[0]["topic"]}"的正面热度，在社交媒体加大传播力度，扩大品牌声量'})
    if neg_pct >= 15 and topics:
        actions.append({"action_text": f'针对"{topics[0]["topic"]}"相关负面反馈，建议产品团队跟进并制定改善方案'})
    if not actions:
        # Generate data-driven actions based on actual topics
        if topics:
            actions.append({"action_text": f'关注"{topics[0]["topic"]}"相关讨论动态，评估对品牌口碑的潜在影响'})
        else:
            actions.append({"action_text": "持续监测社区舆情动态，保持品牌声量稳定"})
    # Add competitive context if competitor data is available
    if topics and any("Fanatec" in t["topic"] or "Simagic" in t["topic"] for t in topics):
        actions.append({"action_text": "关注竞品在相关话题中的动向，及时调整市场策略"})
    else:
        actions.append({"action_text": "定期与社区互动，收集用户反馈用于产品迭代"})

    # Generate summary
    if pos_pct > 50:
        sentiment_desc = "偏向正面"
    elif neg_pct > 20:
        sentiment_desc = "偏向负面"
    else:
        sentiment_desc = "相对中性"

    summary = (
        f"本周 MOZA 舆情共监测到 {total} 条提及，"
        f"来源包括 {source_desc}。"
        f"整体情绪{sentiment_desc}，"
        f"正面占比 {pos_pct}%，中性占比 {neu_pct}%，负面占比 {neg_pct}%。"
    )
    if topics:
        summary += f'本周最热门话题为"{topics[0]["topic"]}"。'
    if pos_pct > 60:
        summary += "社区整体反馈积极，品牌口碑良好。"
    elif neg_pct > 20:
        summary += "负面讨论占比较高，需重点关注用户反馈。"
    else:
        summary += "舆情整体平稳，建议持续关注社区动态。"

    logger.info("MOZA report: %d mentions (%d%% pos / %d%% neu / %d%% neg)",
                total, pos_pct, neu_pct, neg_pct)

    return {
        "week_start": week_start,
        "week_end": week_end,
        "overall_summary": summary,
        "mention_count": total,
        "mention_change": 0,
        "positive_pct": pos_pct,
        "neutral_pct": neu_pct,
        "negative_pct": neg_pct,
        "topics": topics,
        "risks": risks,
        "sentiments": samples,
        "actions": actions,
        "sources": source_counts,
    }


# ---------------------------------------------------------------------------
# Competitor data compilation
# ---------------------------------------------------------------------------
def compile_competitor_data(week_start, week_end):
    """Scrape multiple sources for competitors and compile into updates format.

    Data sources per brand:
      1. Google News RSS (via BrowserAct)
      2. Bing News RSS (via direct requests)
      3. Vertical news sites:
         - Sim-racing brands: TraxionGG, BoxThisLap, SimRacingSetup, etc.
         - Gamepad brands: GamingTrend, PC Gamer, PureXbox, Nintendo Life, etc.
      4. Reddit RSS (via BrowserAct; controller subs for gamepad brands)

    Returns (data_dict, summary_string).
    """
    logger.info("=== Compiling competitor data for %s ~ %s ===", week_start, week_end)

    result = {}

    for brand, queries in COMPETITOR_QUERIES.items():
        all_items = []
        seen_titles = set()

        # 1. Google News
        for query in queries:
            items = crawl_google_news_rss(query, days=7)
            for item in items:
                if item["title"] not in seen_titles:
                    seen_titles.add(item["title"])
                    all_items.append(item)
            time.sleep(1)

        # 2. Bing News
        for query in queries:
            items = crawl_bing_news(query, days=7)
            for item in items:
                if item["title"] not in seen_titles:
                    seen_titles.add(item["title"])
                    all_items.append(item)
            time.sleep(0.5)

        # 3. Vertical news sites (sim racing vs gamepad)
        if brand in GAMEPAD_BRANDS:
            site_items = crawl_gamepad_sites(brand, days=7)
        else:
            site_items = crawl_sim_racing_sites(brand, days=7)
        for item in site_items:
            if item["title"] not in seen_titles:
                seen_titles.add(item["title"])
                all_items.append(item)

        # 4. Reddit RSS (controller-focused subs for gamepad brands)
        reddit_subs = GAMEPAD_REDDIT_SUBS if brand in GAMEPAD_BRANDS else None
        reddit_items = crawl_reddit_rss(brand, days=7, subs=reddit_subs)
        for item in reddit_items:
            if item["title"] not in seen_titles:
                seen_titles.add(item["title"])
                all_items.append(item)

        all_items = week_observations(all_items, week_start, week_end)
        if not all_items:
            result[brand] = []
            logger.info("%s: no news found from any source", brand)
            continue

        logger.info("%s: %d total unique items", brand, len(all_items))

        # Sort by date
        all_items.sort(key=published_at, reverse=True)

        # Process top items
        updates = []
        seen_content = set()
        for item in all_items[:4]:  # max 4 per brand
            text = _clean_text(f"{item['title']} {item['description']}")
            # Remove source suffix from text
            text = _clean_title(text)
            if not text.strip():
                continue
            # Deduplicate by first 80 chars
            content_key = text[:80].lower()
            if content_key in seen_content:
                continue
            seen_content.add(content_key)
            category = _categorize_update(text)
            label, _ = analyze_sentiment(text)
            source = item.get("source", "Google News")
            updates.append((category, _truncate(text, 200), source, label))

        result[brand] = updates
        logger.info("%s: %d updates", brand, len(updates))

    # Generate summary
    total_updates = sum(len(v) for v in result.values())
    if total_updates == 0:
        return None, None

    parts = []
    for brand, updates in result.items():
        if not updates:
            parts.append(f"{brand}本周暂无显著公开动态")
            continue
        pos = sum(1 for _, _, _, s in updates if s == "positive")
        neg = sum(1 for _, _, _, s in updates if s == "negative")
        notable = _clean_text(updates[0][1])[:80] if updates else ""

        if pos > neg:
            tone = "社区反馈偏正面"
        elif neg > pos:
            tone = "出现一些负面讨论"
        else:
            tone = "动态平稳"

        parts.append(f"{brand}本周{tone}" + (f"，主要动态：{notable}" if notable else ""))

    summary = "本周竞品动态：" + "；".join(parts) + "。"
    summary += "MOZA 需持续关注竞品产品发布和社区反馈，保持竞争力。"

    return result, summary


# ---------------------------------------------------------------------------
# Push to Render
# ---------------------------------------------------------------------------
def _ingest_headers():
    token = os.environ.get("SENTIMENT_INGEST_TOKEN")
    return {"Authorization": f"Bearer {token}"} if token else {}


def push_moza_report(base_url, report):
    """POST MOZA report to Render /api/ingest."""
    url = f"{base_url}/api/ingest"
    try:
        resp = requests.post(url, json=report, timeout=PUSH_TIMEOUT, headers=_ingest_headers())
        if resp.status_code == 200:
            logger.info("MOZA report pushed successfully to %s", url)
            return True
        else:
            logger.warning("Push failed: %d %s", resp.status_code, resp.text[:200])
            return False
    except Exception as e:
        logger.warning("Push failed: %s", e)
        return False


def push_competitor_data(base_url, week_start, week_end, comp_data, summary):
    """POST competitor data to Render /api/competitors/ingest.

    Expected format:
    {
        "week_start": "...",
        "week_end": "...",
        "summary": "...",
        "competitors": [
            {"name": "Fanatec", "updates": [{"category":"...","content":"...","source":"...","sentiment":"..."}]}
        ]
    }
    """
    url = f"{base_url}/api/competitors/ingest"
    competitors_list = []
    for brand, updates in comp_data.items():
        competitors_list.append({
            "name": brand,
            "updates": [
                {
                    "category": cat,
                    "content": content,
                    "source": src,
                    "sentiment": sent,
                }
                for cat, content, src, sent in updates
            ]
        })

    payload = {
        "week_start": week_start,
        "week_end": week_end,
        "summary": summary,
        "competitors": competitors_list,
    }

    try:
        resp = requests.post(url, json=payload, headers=_ingest_headers(), timeout=PUSH_TIMEOUT)
        if resp.status_code == 200:
            logger.info("Competitor data pushed successfully to %s", url)
            return True
        else:
            logger.warning("Push failed: %d %s", resp.status_code, resp.text[:200])
            return False
    except Exception as e:
        logger.warning("Push failed: %s", e)
        return False


# ---------------------------------------------------------------------------
# History ledger — durable record of every week ever compiled
# ---------------------------------------------------------------------------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
LEDGER_PATH = os.path.join(BASE_DIR, "data", "history.json")


def load_ledger():
    """Load the local history ledger.

    Shape::

        {"reports":     {"<week_start>": <ingest payload>, ...},
         "competitors": {"<week_start>": {"week_start", "week_end",
                                          "summary", "data": {...}}, ...}}
    """
    if os.path.exists(LEDGER_PATH):
        try:
            with open(LEDGER_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                data.setdefault("reports", {})
                data.setdefault("competitors", {})
                if not isinstance(data["reports"], dict) or not isinstance(data["competitors"], dict):
                    raise ValueError("Invalid ledger sections")
                return data
        except Exception as e:
            raise RuntimeError(f"Existing ledger is unreadable; refusing to overwrite {LEDGER_PATH}") from e
        raise ValueError("Existing ledger must be a JSON object")
    return {"reports": {}, "competitors": {}}


def save_ledger(ledger):
    """Persist the ledger to disk (creating data/ if needed)."""
    os.makedirs(os.path.dirname(LEDGER_PATH), exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(LEDGER_PATH))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(ledger, f, ensure_ascii=False, indent=2)
        os.replace(tmp, LEDGER_PATH)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def sync_history(base_url, ledger):
    """POST the whole ledger to Render so an ephemeral DB gets rehydrated.

    Render's free tier wipes its SQLite file on every redeploy; sending the
    full ledger here restores the complete trend series without waiting for
    weeks to re-accumulate.
    """
    reports = [ledger["reports"][k] for k in sorted(ledger["reports"])]
    payload = {"reports": reports}
    if ledger.get("competitors"):
        # Send every competitor week (oldest first) so the competitor trend
        # series is rebuilt too — not just the latest week's detail.
        payload["competitors"] = [
            ledger["competitors"][k] for k in sorted(ledger["competitors"])
        ]
    # Only ask the server to drop its own placeholder week when we actually
    # have a real ledger to replace it with.
    payload["prune_mock"] = bool(reports)

    url = f"{base_url}/api/history/sync"
    try:
        resp = requests.post(url, json=payload, headers=_ingest_headers(), timeout=PUSH_TIMEOUT * 3)
        if resp.status_code == 200:
            logger.info("History ledger synced (%d report-weeks, %d competitor-weeks) to %s",
                        len(reports), len(payload.get("competitors", [])), url)
            return True
        logger.warning("History sync failed: %d %s", resp.status_code, resp.text[:200])
    except Exception as e:
        logger.warning("History sync failed: %s", e)
    return False


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def get_current_week():
    """Get current week's Monday and Sunday dates as YYYY-MM-DD strings."""
    today = datetime.now()
    days_since_monday = today.weekday()
    monday = today - timedelta(days=days_since_monday)
    sunday = monday + timedelta(days=6)
    return monday.strftime("%Y-%m-%d"), sunday.strftime("%Y-%m-%d")


def main():
    import argparse
    parser = argparse.ArgumentParser(description="BrowserAct-enhanced scraper for MOZA Sentiment Monitor")
    parser.add_argument("--dry-run", action="store_true", help="Scrape but don't push to Render")
    parser.add_argument("--local", action="store_true", help="Push to localhost:5000 instead of Render")
    parser.add_argument("--moza-only", action="store_true", help="Only scrape MOZA data")
    parser.add_argument("--competitors-only", action="store_true", help="Only scrape competitor data")
    args = parser.parse_args()

    base_url = "http://localhost:5000" if args.local else RENDER_URL
    logger.info("Target: %s", base_url)

    ws, we = get_current_week()
    logger.info("Week: %s ~ %s", ws, we)

    ledger = load_ledger()
    updated = False

    # Scrape MOZA data
    if not args.competitors_only:
        report = compile_moza_report(ws, we)
        if report:
            logger.info("MOZA report compiled successfully")
            report.setdefault("data_source", "real")
            ledger["reports"][ws] = report
            updated = True
            if args.dry_run:
                logger.info("[Dry run] Would push MOZA report:\n%s",
                            json.dumps(report, indent=2, ensure_ascii=False)[:500])

        else:
            logger.warning("No MOZA data found")

    # Scrape competitor data
    if not args.moza_only:
        comp_data, summary = compile_competitor_data(ws, we)
        if comp_data and any(comp_data.values()):
            updated = True
            logger.info("Competitor data compiled successfully")
            ledger["competitors"][ws] = {
                "week_start": ws,
                "week_end": we,
                "summary": summary,
                "data_source": "real",
                "counts": {brand: len(updates)
                           for brand, updates in comp_data.items()},
                "data": {
                    brand: [[cat, content, src, sent]
                            for (cat, content, src, sent) in updates]
                    for brand, updates in comp_data.items()
                },
            }
            if args.dry_run:
                logger.info("[Dry run] Would push competitor data")
                for brand, updates in comp_data.items():
                    logger.info("  %s: %d updates", brand, len(updates))

        else:
            logger.warning("No competitor data found")

    if args.dry_run:
        logger.info("Dry run complete; no ledger or server changes.")
        return 0 if updated else 1
    if not updated:
        logger.warning("No fresh data; existing ledger and server unchanged.")
        return 1
    save_ledger(ledger)
    logger.info("Ledger saved: %d report-weeks, %d competitor-weeks",
                len(ledger["reports"]), len(ledger["competitors"]))
    return 0 if sync_history(base_url, ledger) else 1


if __name__ == "__main__":
    raise SystemExit(main())
