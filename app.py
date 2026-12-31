"""
MOZA Brand Sentiment Monitor - Web Dashboard
Author: WorkBuddy
"""

import os
import json
import hmac
import gzip
import io
import math
from datetime import date
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path

from flask import Flask, render_template, request, jsonify
from apscheduler.schedulers.background import BackgroundScheduler
from observations import completed_week
from private_checkpoint import read_checkpoint

# ---------------------------------------------------------------------------
# App setup
# ---------------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent
# Allow overriding the DB location (useful for local testing / migrations).
DB_PATH = Path(os.environ.get("SENTIMENT_DB_PATH") or (BASE_DIR / "data" / "sentiment.db"))

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 8 * 1024 * 1024
ALLOW_DEMO = os.environ.get("SENTIMENT_ALLOW_DEMO") == "1"
# The web worker and background crawler share one small SQLite database.
# Serialize complete transactions in this process and use rollback journaling.
DB_LOCK = threading.RLock()
DB_WAIT_SECONDS = 5.0


class DatabaseBusy(RuntimeError):
    """A short-lived database contention; the caller can retry."""


@app.before_request
def protect_ingestion():
    if request.method != "POST" or not request.path.startswith("/api/"):
        return
    token = os.environ.get("SENTIMENT_INGEST_TOKEN")
    if token and not hmac.compare_digest(request.headers.get("Authorization", ""), f"Bearer {token}"):
        return jsonify(error="Authorization required"), 401


def _validate_week(data):
    if not isinstance(data, dict):
        raise ValueError("Expected JSON object")
    try:
        start = date.fromisoformat(data["week_start"])
        end = date.fromisoformat(data["week_end"])
    except (KeyError, TypeError, ValueError):
        raise ValueError("week_start and week_end must be ISO dates") from None
    if start.weekday() != 0 or end - start != timedelta(days=6):
        raise ValueError("Expected a Monday–Sunday reporting week")


def _validate_report(data):
    _validate_week(data)
    if not isinstance(data.get("overall_summary", ""), str):
        raise ValueError("overall_summary must be text")
    for field in ("mention_count", "mention_change", "positive_pct", "neutral_pct", "negative_pct"):
        value = data.get(field, 0)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise ValueError(f"Invalid {field}")
        if field == "mention_count" and (value < 0 or int(value) != value):
            raise ValueError("mention_count must be a nonnegative integer")
        if field.endswith("_pct") and not 0 <= value <= 100:
            raise ValueError(f"Invalid {field}")
    for field in ("topics", "risks", "sentiments"):
        if not isinstance(data.get(field, []), list) or any(not isinstance(x, dict) for x in data.get(field, [])):
            raise ValueError(f"{field} must be a list of objects")
    actions = data.get("actions", [])
    if not isinstance(actions, list) or any(not isinstance(x, (str, dict)) for x in actions):
        raise ValueError("actions must be a list")


def _payload():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        raise ValueError("Expected JSON object")
    return data


@app.errorhandler(ValueError)
def bad_payload(exc):
    return jsonify(error=str(exc)), 400


@app.errorhandler(sqlite3.InterfaceError)
@app.errorhandler(sqlite3.ProgrammingError)
def invalid_database_value(exc):
    app.logger.warning("Invalid data: %s", exc)
    return jsonify(error="Invalid payload value"), 400


# ---------------------------------------------------------------------------
# Database helpers
# ---------------------------------------------------------------------------
def get_db(timeout=DB_WAIT_SECONDS):
    conn = sqlite3.connect(str(DB_PATH), timeout=timeout)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute(f"PRAGMA busy_timeout={int(timeout * 1000)}")
        conn.execute("PRAGMA synchronous=FULL")
    except Exception:
        conn.close()
        raise
    return conn


@contextmanager
def db_conn(lock_timeout=DB_WAIT_SECONDS, sqlite_timeout=DB_WAIT_SECONDS):
    """Connection context manager: commit on success, rollback on error, and
    ALWAYS close.

    sqlite3's own ``with conn:`` only commits — it never closes — so the old
    ``with db_conn() as conn:`` pattern leaked a connection (and file handle)
    on every call. Closing also releases write locks promptly, which prevents
    the "database is locked" errors that appear when two connections are open
    at once.
    """
    # No concurrent SQLite connections from the scheduler and HTTP threads.
    # The network fetch happens outside these short transactions.
    if not DB_LOCK.acquire(timeout=lock_timeout):
        raise DatabaseBusy("Database access temporarily busy")
    try:
        conn = get_db(timeout=sqlite_timeout)
        try:
            yield conn
            if conn.in_transaction:
                conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    finally:
        DB_LOCK.release()


@app.errorhandler(DatabaseBusy)
def database_busy(exc):
    return jsonify(error="Database temporarily busy", status="retry"), 503, {"Retry-After": "3"}


@app.errorhandler(sqlite3.OperationalError)
def database_operational_error(exc):
    if (getattr(exc, "sqlite_errorcode", 0) & 255) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
        return database_busy(exc)
    app.logger.error("SQLite operation failed: %s", exc)
    return jsonify(error="Database operation failed"), 500


def init_db():
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    # Configure journal mode once, before the scheduler or HTTP worker starts.
    # Avoid WAL/checkpoint interactions observed in the Render deployment.
    with db_conn() as conn:
        mode = conn.execute("PRAGMA journal_mode=DELETE").fetchone()[0]
        if mode.lower() != "delete":
            raise RuntimeError("Could not initialize SQLite rollback journal")
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS weekly_reports (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                week_start TEXT NOT NULL,
                week_end   TEXT NOT NULL,
                overall_summary TEXT,
                mention_count  INTEGER DEFAULT 0,
                mention_change REAL DEFAULT 0,
                positive_pct  REAL DEFAULT 0,
                neutral_pct   REAL DEFAULT 0,
                negative_pct  REAL DEFAULT 0,
                raw_data      TEXT,
                data_source   TEXT DEFAULT 'mock',
                sources       TEXT,
                created_at    TEXT DEFAULT (datetime('now','localtime')),
                UNIQUE(week_start, week_end)
            );

            CREATE TABLE IF NOT EXISTS hot_topics (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                report_id INTEGER,
                rank INTEGER,
                topic TEXT,
                summary TEXT,
                FOREIGN KEY(report_id) REFERENCES weekly_reports(id)
            );

            CREATE TABLE IF NOT EXISTS risk_alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                report_id INTEGER,
                level TEXT,
                content TEXT,
                source TEXT,
                FOREIGN KEY(report_id) REFERENCES weekly_reports(id)
            );

            CREATE TABLE IF NOT EXISTS sentiment_samples (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                report_id INTEGER,
                sentiment TEXT,
                viewpoint TEXT,
                source TEXT,
                FOREIGN KEY(report_id) REFERENCES weekly_reports(id)
            );

            CREATE TABLE IF NOT EXISTS action_items (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                report_id INTEGER,
                action_text TEXT,
                FOREIGN KEY(report_id) REFERENCES weekly_reports(id)
            );

            CREATE TABLE IF NOT EXISTS competitors (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL UNIQUE,
                color TEXT
            );

            CREATE TABLE IF NOT EXISTS competitor_updates (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                competitor_id INTEGER,
                week_start TEXT NOT NULL,
                week_end   TEXT NOT NULL,
                category   TEXT NOT NULL,
                content    TEXT,
                source     TEXT,
                sentiment  TEXT DEFAULT 'neutral',
                created_at TEXT DEFAULT (datetime('now','localtime')),
                FOREIGN KEY(competitor_id) REFERENCES competitors(id)
            );

            CREATE TABLE IF NOT EXISTS competitor_summaries (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                week_start TEXT NOT NULL,
                week_end   TEXT NOT NULL,
                summary    TEXT,
                created_at TEXT DEFAULT (datetime('now','localtime')),
                UNIQUE(week_start, week_end)
            );

            -- One row per brand per week: the durable mention-count series that
            -- powers the competitor trend chart. Kept separate from
            -- competitor_updates because a backfilled week has a *count* but no
            -- itemised content, and because trending should not depend on how
            -- many detail rows happen to exist.
            CREATE TABLE IF NOT EXISTS competitor_weekly_counts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                competitor_id INTEGER NOT NULL,
                week_start TEXT NOT NULL,
                week_end   TEXT NOT NULL,
                mention_count INTEGER DEFAULT 0,
                data_source TEXT DEFAULT 'real',
                UNIQUE(competitor_id, week_start, week_end),
                FOREIGN KEY(competitor_id) REFERENCES competitors(id)
            );
        """)
        # Migration: add data_source column if missing (for existing DBs)
        try:
            conn.execute("SELECT data_source FROM weekly_reports LIMIT 1")
        except sqlite3.OperationalError:
            conn.execute("ALTER TABLE weekly_reports ADD COLUMN data_source TEXT DEFAULT 'mock'")

        # Migration: add sources column (JSON source->count) if missing
        try:
            conn.execute("SELECT sources FROM weekly_reports LIMIT 1")
        except sqlite3.OperationalError:
            conn.execute("ALTER TABLE weekly_reports ADD COLUMN sources TEXT")

        # Ensure every known competitor brand exists (idempotent — backfills any
        # newly added brands into an existing DB on startup).
        seed_competitors(conn)


# Canonical competitor list: single source of truth for brand names + colours.
# Used by seed_competitors (idempotent backfill), _DEFAULT_COMPETITOR_COLORS
# (bulk-sync auto-create), and mirrored in the crawlers' query tables.
_COMPETITOR_BRANDS = [
    ("Fanatec", "#f5a623"),
    ("Simagic", "#00c2ff"),
    ("Thrustmaster", "#e53935"),
    ("PXN", "#7c4dff"),
    ("WINCTRL", "#00e676"),
    ("VIRPIL", "#ff6d00"),
    ("Conspit", "#00bcd4"),
    ("Asetek", "#ff4081"),
    # Gamepad competitors (controller category, distinct from sim-racing wheels)
    ("GameSir", "#ffd740"),
    ("Flydigi", "#ff3d00"),
    ("SCUF", "#b388ff"),
    ("8BitDo", "#69f0ae"),
    ("BEITONG", "#40c4ff"),
    ("PDP", "#ea80fc"),
    ("PowerA", "#cddc39"),
]


def seed_competitors(conn):
    """Ensure the competitor list contains every known brand (idempotent).

    Runs on every startup / fill so newly added brands are backfilled into an
    existing DB without requiring a fresh wipe.
    """
    existing = {r[0] for r in conn.execute("SELECT name FROM competitors")}
    for name, color in _COMPETITOR_BRANDS:
        if name in existing:
            continue
        conn.execute(
            "INSERT OR IGNORE INTO competitors (name, color) VALUES (?,?)",
            (name, color)
        )


# ---------------------------------------------------------------------------
# DB insertion helpers (shared by mock generator and real crawler)
# ---------------------------------------------------------------------------
def _sources_to_json(sources):
    """Serialize a source->count mapping to a JSON string for storage.

    Accepts a dict ({"TraxionGG": 3, ...}) or an already-serialised string.
    Returns None when empty so the column stays NULL rather than "{}".
    """
    if not sources:
        return None
    if isinstance(sources, str):
        return sources
    try:
        return json.dumps(sources, ensure_ascii=False)
    except (TypeError, ValueError):
        return None


def _insert_weekly_report(week_start_str, week_end_str, v, data_source="mock"):
    """Insert a weekly report and all related sub-records into the DB.
    *v* must have keys: summary, mention_count, change, pos, neu, neg,
    topics (list of {rank,topic,summary}), risks (list of {level,content,source}),
    sentiments (list of {sentiment,viewpoint,source}), actions (list of str).
    *data_source* is 'real' for crawled data and 'mock' for seeded samples.
    Returns the report ID.
    """
    with db_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        existing = conn.execute(
            "SELECT id,data_source FROM weekly_reports WHERE week_start=? AND week_end=?",
            (week_start_str, week_end_str)
        ).fetchone()
        if existing and (existing["data_source"] == "real" or data_source != "real"):
            return existing["id"]
        return _upsert_weekly_report(conn, {
            "week_start": week_start_str, "week_end": week_end_str,
            "overall_summary": v["summary"], "mention_count": v["mention_count"],
            "mention_change": v["change"], "positive_pct": v["pos"],
            "neutral_pct": v["neu"], "negative_pct": v["neg"], "data_source": data_source,
            "sources": v.get("sources"), "topics": v["topics"], "risks": v["risks"],
            "sentiments": v["sentiments"], "actions": v["actions"],
        })


_DEFAULT_COMPETITOR_COLORS = dict(_COMPETITOR_BRANDS)


def _insert_competitor_data(conn, week_start, week_end, data_dict, summary,
                            counts=None, data_source="real"):
    """Insert competitor updates, weekly summary and mention counts.

    *data_dict* maps brand name -> list of (category, content, source, sentiment).
    *counts* optionally maps brand name -> mention count for the week; it is
    authoritative for the trend series and may include brands that have no
    itemised updates (the backfill case). Falls back to ``len(updates)``.
    *data_source* is stored on the weekly count row ('real' / 'backfill' / …).
    Takes an explicit *conn* so callers can compose it inside a single
    transaction (a nested second connection would deadlock on the write lock).
    """
    competitors = {
        r["name"]: r["id"]
        for r in conn.execute("SELECT * FROM competitors").fetchall()
    }

    def _cid_for(name):
        cid = competitors.get(name)
        if not cid:
            # Auto-create so a bulk sync can rehydrate a freshly wiped DB.
            cur = conn.execute(
                "INSERT INTO competitors (name, color) VALUES (?,?)",
                (name, _DEFAULT_COMPETITOR_COLORS.get(name))
            )
            cid = cur.lastrowid
            competitors[name] = cid
        return cid

    for name, updates in data_dict.items():
        cid = _cid_for(name)
        for cat, content, source, sent in updates:
            conn.execute(
                """INSERT OR IGNORE INTO competitor_updates
                   (competitor_id, week_start, week_end, category, content, source, sentiment)
                   VALUES (?,?,?,?,?,?,?)""",
                (cid, week_start, week_end, cat, content, source, sent)
            )

    # Durable mention-count series (powers the competitor trend chart).
    weekly = dict(counts or {})
    for name, updates in data_dict.items():
        weekly.setdefault(name, len(updates))
    for name, n in weekly.items():
        conn.execute(
            """INSERT INTO competitor_weekly_counts
               (competitor_id, week_start, week_end, mention_count, data_source)
               VALUES (?,?,?,?,?)
               ON CONFLICT(competitor_id, week_start, week_end)
               DO UPDATE SET mention_count=excluded.mention_count,
                             data_source=excluded.data_source""",
            (_cid_for(name), week_start, week_end, int(n or 0), data_source)
        )

    conn.execute(
        """INSERT INTO competitor_summaries (week_start, week_end, summary)
           VALUES (?,?,?)
           ON CONFLICT(week_start, week_end) DO UPDATE SET summary=excluded.summary""",
        (week_start, week_end, summary)
    )


def _upsert_weekly_report(conn, data):
    """Insert or replace one weekly report (+ its sub-records) from a payload.

    Used by both /api/ingest and /api/history/sync so the two paths cannot
    drift apart. *data* uses the ingest JSON shape; ``data_source`` defaults
    to 'real'. Returns the report id.
    """
    src = data.get("data_source", "real")
    existing = conn.execute(
        "SELECT id FROM weekly_reports WHERE week_start=? AND week_end=?",
        (data["week_start"], data["week_end"])
    ).fetchone()

    if existing:
        rid = existing["id"]
        conn.execute("DELETE FROM hot_topics WHERE report_id=?", (rid,))
        conn.execute("DELETE FROM risk_alerts WHERE report_id=?", (rid,))
        conn.execute("DELETE FROM sentiment_samples WHERE report_id=?", (rid,))
        conn.execute("DELETE FROM action_items WHERE report_id=?", (rid,))
        conn.execute(
            """UPDATE weekly_reports SET
               overall_summary=?, mention_count=?, mention_change=?,
               positive_pct=?, neutral_pct=?, negative_pct=?, data_source=?,
               sources=?
               WHERE id=?""",
            (data.get("overall_summary", ""), data.get("mention_count", 0),
             data.get("mention_change", 0), data.get("positive_pct", 0),
             data.get("neutral_pct", 0), data.get("negative_pct", 0), src,
             _sources_to_json(data.get("sources")), rid)
        )
    else:
        cur = conn.execute(
            """INSERT INTO weekly_reports
               (week_start, week_end, overall_summary, mention_count,
                mention_change, positive_pct, neutral_pct, negative_pct,
                data_source, sources)
               VALUES (?,?,?,?,?,?,?,?,?,?)""",
            (data["week_start"], data["week_end"], data.get("overall_summary", ""),
             data.get("mention_count", 0), data.get("mention_change", 0),
             data.get("positive_pct", 0), data.get("neutral_pct", 0),
             data.get("negative_pct", 0), src,
             _sources_to_json(data.get("sources")))
        )
        rid = cur.lastrowid

    for t in data.get("topics", []):
        conn.execute(
            "INSERT INTO hot_topics (report_id, rank, topic, summary) VALUES (?,?,?,?)",
            (rid, t.get("rank", 0), t.get("topic", ""), t.get("summary", ""))
        )
    for r in data.get("risks", []):
        conn.execute(
            "INSERT INTO risk_alerts (report_id, level, content, source) VALUES (?,?,?,?)",
            (rid, r.get("level", "green"), r.get("content", ""), r.get("source", ""))
        )
    for s in data.get("sentiments", []):
        conn.execute(
            "INSERT INTO sentiment_samples (report_id, sentiment, viewpoint, source) VALUES (?,?,?,?)",
            (rid, s.get("sentiment", "neutral"), s.get("viewpoint", ""), s.get("source", ""))
        )
    for a in data.get("actions", []):
        txt = a.get("action_text", "") if isinstance(a, dict) else a
        conn.execute(
            "INSERT INTO action_items (report_id, action_text) VALUES (?,?)", (rid, txt)
        )
    return rid


# ---------------------------------------------------------------------------
# Seed mock data
# ---------------------------------------------------------------------------
def generate_mock_week(week_start_str, week_end_str, variant=0):
    """Generate a mock weekly report for the given week range.
    variant cycles through different mock content so each week looks different.
    """
    variants = [
        {
            "summary": "本周MOZA舆情整体热度小幅回落但保持稳定。产品质量口碑持续走强，但关于售后服务的负面讨论需要引起重视。Facebook用户群中出现大规模讨论，主要集中在配件兼容性和软件体验上。",
            "mention_count": 1420,
            "change": -10.1,
            "pos": 58, "neu": 27, "neg": 15,
            "topics": [
                {"rank": 1, "topic": "售后服务体验", "summary": "多位用户分享售后经历，部分正面（快速换货）但也有负面（响应慢）"},
                {"rank": 2, "topic": "第三方配件兼容性", "summary": "Reddit和Facebook讨论方向盘支架、快拆等第三方配件的兼容性问题"},
                {"rank": 3, "topic": "F1 2026游戏适配", "summary": "F1 2026新游戏发布后，MOZA方向盘配置文件成为社区热门话题"},
                {"rank": 4, "topic": "新手入门指南", "summary": "YouTube上的MOZA新手设置教程获得高播放量，品牌教育内容受欢迎"},
                {"rank": 5, "topic": "Discord社区活动", "summary": "官方Discord举行了AMA活动，用户参与度高"},
            ],
            "risks": [
                {"level": "red", "content": "售后服务负面讨论占比上升至15%，需立即制定改善方案", "source": "Facebook/Reddit"},
                {"level": "yellow", "content": "第三方配件兼容性问题可能影响用户购买决策", "source": "Reddit/论坛"},
            ],
            "sentiments": [
                {"sentiment": "positive", "viewpoint": "AMA活动拉近了品牌与用户的距离，建议定期举办", "source": "Discord"},
                {"sentiment": "neutral", "viewpoint": "配件兼容性大多是第三方的问题，MOZA应该出官方指南", "source": "Reddit"},
                {"sentiment": "negative", "viewpoint": "售后体验两极分化严重，品控一致性需要加强", "source": "Facebook用户群"},
            ],
            "actions": [
                "重点优化售后服务流程，建议引入客服SLA考核机制",
                "发布官方第三方配件兼容性列表和使用指南",
                "在Discord保持每月至少一次AMA活动频率",
            ],
        },
        {
            "summary": "本周MOZA社交媒体声量显著上升，主要受新品R12直驱基座正式发布推动。Reddit和YouTube上的早期评测反馈积极，品牌热度持续走高。Discord社区新成员增长明显。",
            "mention_count": 1890,
            "change": 23.5,
            "pos": 72, "neu": 18, "neg": 10,
            "topics": [
                {"rank": 1, "topic": "R12直驱基座发布", "summary": "R12正式发布，12Nm扭矩、紧凑设计引发热议，早期评测反馈极佳"},
                {"rank": 2, "topic": "R12 vs Fanatec CSL DD", "summary": "多个YouTuber发布对比评测，MOZA R12在扭矩和价格上占优"},
                {"rank": 3, "topic": "Pithouse 2.0更新", "summary": "新版Pithouse软件界面重构，设置更直观，社区好评"},
                {"rank": 4, "topic": "SimRacing社区口碑", "summary": "r/simracing社区称MOZA已成为Fanatec最强替代方案"},
            ],
            "risks": [
                {"level": "yellow", "content": "R12初期产能有限，需关注供货和发货时效", "source": "官方社区"},
                {"level": "green", "content": "整体舆情健康，品牌热度处于上升通道", "source": "全渠道"},
            ],
            "sentiments": [
                {"sentiment": "positive", "viewpoint": "R12是目前中端DD市场最有竞争力的产品", "source": "YouTube评测"},
                {"sentiment": "positive", "viewpoint": "Pithouse 2.0终于把软件体验提升到了硬件水准", "source": "Reddit"},
                {"sentiment": "negative", "viewpoint": "希望MOZA能推出更多方向盘款式选择", "source": "Discord"},
            ],
            "actions": [
                "跟进R12评测内容，收集用户反馈用于产品迭代",
                "建议市场部利用R12热度开展社交媒体营销活动",
            ],
        },
        {
            "summary": "本周MOZA舆情整体平稳，社区讨论主要集中在产品生态扩展和固件更新上。SimRacing Expo相关传闻持续发酵，用户期待值较高。竞品动态活跃，Fanatec年底促销对市场格局产生扰动。",
            "mention_count": 1340,
            "change": -2.8,
            "pos": 64, "neu": 24, "neg": 12,
            "topics": [
                {"rank": 1, "topic": "固件v2.4更新", "summary": "最新固件优化了力反馈算法，降低了齿槽效应，用户反馈积极"},
                {"rank": 2, "topic": "MOZA生态扩展传闻", "summary": "据传MOZA正在开发手刹和序列档，社区讨论热烈"},
                {"rank": 3, "topic": "Fanatec促销冲击", "summary": "Fanatec黑色星期五大促对MOZA部分SKU形成价格压力"},
                {"rank": 4, "topic": "新手购机咨询", "summary": "Reddit上多次出现MOZA vs Thrustmaster入门选购咨询帖"},
            ],
            "risks": [
                {"level": "yellow", "content": "Fanatec促销可能短期影响MOZA入门级产品销量", "source": "市场分析"},
                {"level": "green", "content": "固件更新反馈积极，技术口碑稳步提升", "source": "Reddit/Discord"},
            ],
            "sentiments": [
                {"sentiment": "positive", "viewpoint": "固件更新频率和质量在行业里算顶尖的", "source": "Reddit"},
                {"sentiment": "positive", "viewpoint": "MOZA如果能出手刹就完美了，现在只能用第三方方案", "source": "Discord"},
                {"sentiment": "neutral", "viewpoint": "Fanatec打折确实香，但长远看MOZA生态更有潜力", "source": "Reddit"},
            ],
            "actions": [
                "密切关注Fanatec促销对市场份额的影响",
                "如手刹/序列档在开发中，可考虑在社区释放信号维持热度",
            ],
        },
    ]
    v = variants[variant % len(variants)]
    return _insert_weekly_report(week_start_str, week_end_str, v)


def get_current_week():
    """Compatibility name: report the most recently completed UTC week."""
    return completed_week()


def ensure_current_week_data():
    """Auto-fill MOZA report + competitor data if current week is missing.
    Called on startup and by the scheduler — works even if server was asleep.

    Tries the real-data crawler first; falls back to mock on failure.
    """
    ws, we = get_current_week()
    with db_conn() as conn:
        exists = conn.execute(
            "SELECT COUNT(*) FROM weekly_reports WHERE week_start=? AND week_end=? AND data_source='real'",
            (ws, we)
        ).fetchone()[0]
    if exists:
        ensure_current_competitor_data(ws, we)
        return  # MOZA already has data; competitor refresh is independent.

    # --- Try real crawler ---
    try:
        from crawler import compile_moza_weekly_report
        real_data = compile_moza_weekly_report(ws, we)
        if real_data:
            rid = _insert_weekly_report(ws, we, real_data, data_source="real")
            app.logger.info(f"[AutoFill] Crawled real MOZA report for {ws} ~ {we} (id={rid})")
            ensure_current_competitor_data(ws, we)
            return
        app.logger.warning("[Crawler] No real data found, falling back to mock")
    except Exception as e:
        app.logger.warning(f"[Crawler] MOZA crawl failed, falling back to mock: {e}")

    if not ALLOW_DEMO:
        app.logger.warning("No real MOZA data available; leaving week unfilled")
        ensure_current_competitor_data(ws, we)
        return
    # --- Fallback: mock data ---
    with db_conn() as conn:
        total = conn.execute("SELECT COUNT(*) FROM weekly_reports").fetchone()[0]
    rid = generate_mock_week(ws, we, variant=total)
    app.logger.info(f"[AutoFill] Generated mock MOZA report for {ws} ~ {we} (id={rid})")

    # Also fill competitor data
    ensure_current_competitor_data(ws, we)


def seed_mock_data():
    """Seed initial data if DB is completely empty, then fill current week."""
    with db_conn() as conn:
        cnt = conn.execute("SELECT COUNT(*) FROM weekly_reports").fetchone()[0]
    if cnt == 0 and ALLOW_DEMO:
        # Generate one historical week so there's trend context
        today = datetime.now()
        days_since_monday = today.weekday()
        last_monday = today - timedelta(days=days_since_monday + 14)
        ws = last_monday.strftime("%Y-%m-%d")
        we = (last_monday + timedelta(days=6)).strftime("%Y-%m-%d")
        rid = generate_mock_week(ws, we, variant=0)
        app.logger.info(f"[Seed] Generated initial report for {ws} ~ {we} (id={rid})")

    # Always ensure current week has data
    ensure_current_week_data()


def get_competitor_mock_updates(variant=0):
    """Return mock competitor data. variant cycles through different content sets."""
    variants = [
        {
            "Fanatec": [
                ("product_change", "发布 ClubSport DD+ 固件 v2.1.3，优化了力反馈算法降低延迟", "官网 changelog", "positive"),
                ("product_change", "F1 官方授权方向盘 CSL Elite Steering Wheel F1ESports V2 开启预售", "官网 / Twitter", "positive"),
                ("community_feedback", "Reddit 多位用户报告 DD Pro 基座高温降功率问题，官方尚未正式回应", "Reddit r/Fanatec", "negative"),
                ("business_movement", "母公司 Endor AG 发布 Q2 财报，营收同比下滑 12%，正寻求战略投资者", "财经媒体报道", "negative"),
            ],
            "Simagic": [
                ("product_change", "Alpha Mini 基座新固件支持 15Nm 峰值扭矩模式", "官方 Discord", "positive"),
                ("product_change", "P2000 踏板模组新增液压阻尼套件可选", "YouTube 评测", "positive"),
                ("community_feedback", "社区普遍好评，认为 Simagic 性价比正在超越 Fanatec 中端产品线", "Reddit / Bilibili", "positive"),
                ("business_movement", "签约美国最大 sim racing 零售商 Micro Center 全渠道铺货", "领英 / Twitter", "positive"),
            ],
            "Thrustmaster": [
                ("product_change", "T818 直驱基座新增 GT 风格方向盘和 F1 风格方向盘两款配件", "官网公告", "positive"),
                ("community_feedback", "T598 入门级 DD 产品线因缺货导致用户不满，官方称产能受限", "Twitter / Reddit", "negative"),
                ("community_feedback", "产品线过于碎片化，用户普遍建议精简 SKU", "Reddit 讨论", "neutral"),
                ("business_movement", "无重大商业动态，社交媒体活跃度持续下降", "多渠道", "neutral"),
            ],
            "PXN": [
                ("product_change", "V12 Lite 直驱方向盘正式发布，定价 ¥1,999 主打入门市场", "官网 / 京东", "positive"),
                ("product_change", "PXN 助手 App 3.0 上线，支持云端配置文件分享", "官博", "positive"),
                ("community_feedback", "B站多位UP主发布 V12 Lite 评测，总体评价偏正面但做工细节有待提升", "Bilibili", "neutral"),
                ("business_movement", "与京东达成战略合作，获选 2026 年度京东电竞外设重点扶持品牌", "新闻稿", "positive"),
            ],
            "WINCTRL": [
                ("product_change", "无公开产品更新信息", "多渠道监控", "neutral"),
                ("community_feedback", "Discord 社区规模较小但活跃度稳定，核心用户忠诚度高", "Discord", "neutral"),
                ("business_movement", "参加 ChinaJoy 2026 设立独立展台，展示完整生态产品线", "ChinaJoy 官方", "positive"),
            ],
            "VIRPIL": [
                ("product_change", "Constellation ALPHA Prime 摇杆开启预售，采用全金属结构", "官网 / Twitter", "positive"),
                ("community_feedback", "高端飞行模拟社区对 VIRPIL 新品评价极高，但价格争议持续", "r/hotas / DCS 论坛", "neutral"),
                ("business_movement", "与 DCS World 开发商 Eagle Dynamics 达成官方外设合作伙伴关系", "DCS 官方公告", "positive"),
            ],
            "_summary": "本周竞品市场分化明显：Simagic 凭借 Micro Center 渠道合作加速北美扩张，品牌势能持续上升；"
                       "Fanatec 受母公司 Endor AG 财务危机拖累，社区信任度下滑；"
                       "PXN 借助京东合作发力国内市场，V12 Lite 入门级 DD 定价激进；"
                       "Thrustmaster 产品线碎片化和供货问题仍是主要挑战；"
                       "VIRPIL 深耕高端飞行模拟细分赛道，DCS 合作提升专业品牌形象；"
                       "WINCTRL 整体声量偏小但核心用户群体稳定。MOZA 作为直接竞品，需重点关注 Simagic 渠道扩张和 PXN 低价策略两条战线。",
        },
        {
            "Fanatec": [
                ("product_change", "DD Pro 推出散热底座配件套件，回应社区高温降功率反馈", "官网论坛", "neutral"),
                ("business_movement", "宣布进行组织架构调整，全球裁员 15% 以削减成本", "领英 / 财经媒体", "negative"),
                ("community_feedback", "裁员消息引发社区讨论，部分用户担忧售后和固件更新受影响", "Reddit", "negative"),
            ],
            "Simagic": [
                ("product_change", "发布全新 FX Pro 方向盘，碳纤维结构、4.3寸显示屏", "官网 / YouTube", "positive"),
                ("community_feedback", "FX Pro 定价 $699，社区认为性价比极高", "Reddit / Discord", "positive"),
                ("business_movement", "欧洲市场新增 5 家授权经销商，加速全球化布局", "领英", "positive"),
            ],
            "Thrustmaster": [
                ("product_change", "T-GT III 正式发布，支持 PS5/PC 双平台，零售价 ¥5,999", "官网 / 京东", "positive"),
                ("community_feedback", "T-GT III 定价偏高，社区期待降价", "Bilibili / Reddit", "neutral"),
                ("business_movement", "与 Gran Turismo 7 深度合作推出专属方向盘配置文件", "Twitter", "positive"),
            ],
            "PXN": [
                ("product_change", "V12 Lite 推出白色限定版，联名初音未来 IP", "京东 / B站", "positive"),
                ("community_feedback", "初音联名款引发二次元圈层关注，出圈效应明显", "B站 / 微博", "positive"),
                ("business_movement", "开启海外市场拓展，首批进入东南亚 3 国", "新闻稿", "positive"),
            ],
            "WINCTRL": [
                ("product_change", "发布首款直驱基座 WINDRIVE 10Nm，进入 DD 市场", "官网", "positive"),
                ("community_feedback", "WINDRIVE 软件体验被批评不够成熟，社区期待快速迭代", "Discord", "negative"),
            ],
            "VIRPIL": [
                ("product_change", "MongoosT-50CM4 油门发布，全金属 CNC 加工", "官网", "positive"),
                ("community_feedback", "飞行模拟社区一致好评，称做工和精度无可挑剔", "r/hotas", "positive"),
                ("business_movement", "在立陶宛扩建生产基地，产能提升 40%", "LinkedIn", "positive"),
            ],
            "_summary": "本周竞品格局发生显著变化：Fanatec 裁员消息冲击社区信心，品牌形象受损；"
                       "Simagic 凭借 FX Pro 方向盘巩固中高端地位，产品力持续提升；"
                       "PXN 通过初音未来 IP 联名实现破圈营销，在国内年轻用户群体中打开新局面；"
                       "WINCTRL 正式进军 DD 市场，WINDRIVE 首发但软件体验有待打磨；"
                       "Thrustmaster T-GT III 和 VIRPIL 新品各自巩固原有阵地。MOZA 需关注 Simagic 的中高端进攻和 PXN 的下沉破圈策略。",
        },
        {
            "Fanatec": [
                ("business_movement", "Endor AG 宣布获得 Corsair 战略投资，CEO 更换为 Corsair 高管", "财经媒体 / 领英", "positive"),
                ("product_change", "发布 Podium DD3 基座固件 v4.0，全面升级力反馈引擎，支持 25Nm 恒定扭矩", "官网 changelog", "positive"),
                ("community_feedback", "Corsair 入主后社区情绪明显回暖，订单交付周期从 6 周缩短至 2 周", "Reddit r/Fanatec", "positive"),
                ("community_feedback", "部分老用户担忧品牌定位变化，担心高品质定位被稀释", "Reddit / Twitter", "neutral"),
            ],
            "Simagic": [
                ("product_change", "推出 Alpha Ultimate 基座特别版，峰值扭矩 23Nm，定价 $1,199", "官网 / YouTube 评测", "positive"),
                ("community_feedback", "Reddit 对比评测: Alpha Ultimate vs Fanatec Podium DD3，Simagic 性价比胜出", "Reddit / Bilibili", "positive"),
                ("business_movement", "与 iRacing 合作举办 Simagic Cup 系列赛，奖金池 $50,000", "iRacing 官方公告", "positive"),
            ],
            "Thrustmaster": [
                ("product_change", "T-LCM PRO 踏板发布，全金属结构 + 液压阻尼升级", "官网 / Twitter", "positive"),
                ("community_feedback", "T598 供货恢复正常，入门级 DD 市场争夺白热化", "Reddit / Twitter", "neutral"),
                ("business_movement", "宣布与 Forza Motorsport 合作，成为 2026 年度官方推荐硬件", "Xbox Wire", "positive"),
            ],
            "PXN": [
                ("product_change", "V12 Pro 发布，12Nm 扭矩 + 快拆系统，定价 ¥2,999", "官网 / 京东 / B站", "positive"),
                ("community_feedback", "B站评测: V12 Pro 对标本竞品 R5/R9，做工和力反馈认可度高", "Bilibili", "positive"),
                ("business_movement", "海外市场拓展加速，入驻 Amazon US/UK/DE 三国站点", "领英 / 新闻稿", "positive"),
            ],
            "WINCTRL": [
                ("product_change", "WINDRIVE 软件 v2.1 发布，修复社区反馈的 FFB 延迟和 UI 卡顿问题", "Discord / 官网", "positive"),
                ("community_feedback", "软件更新后社区口碑明显改善，Discord 日活用户增长 40%", "Discord", "positive"),
            ],
            "VIRPIL": [
                ("product_change", "VPC Rotor TCS Plus 直升机总距控制器发布，填补市场空白", "官网 / r/hotas", "positive"),
                ("community_feedback", "DCS 和 MSFS 社区高度关注，称 VIRPIL 在专业飞行外设领域无可匹敌", "r/hotas / DCS 论坛", "positive"),
                ("business_movement", "新增日本和韩国经销商，亚太市场渠道覆盖扩大至 8 国", "领英", "positive"),
            ],
            "_summary": "本周竞品格局重大变化: Fanatec 获 Corsair 战略投资是 sim racing 行业年度最大新闻，"
                       "品牌信任度有望回升；Simagic 借 Alpha Ultimate 和 iRacing 赛事组合拳持续进攻高端市场；"
                       "Thrustmaster 获 Forza 官方合作加持；PXN 海外拓展提速，V12 Pro 定价对标一线品牌；"
                       "WINCTRL 软件体验改善后社区回暖；VIRPIL 在专业飞行模拟赛道继续巩固霸权。"
                       "MOZA 需密切关注 Corsair+Fanatec 组合可能带来的行业洗牌效应。",
        },
        {
            "Fanatec": [
                ("business_movement", "Corsair 整合后首次发布产品路线图，承诺 2026 Q3 前完成全产品线固件重构", "官方博客", "positive"),
                ("product_change", "BMW M4 GT3 官方方向盘宣发，定价 €1,499 为迄今最贵单品", "官网 / YouTube", "positive"),
                ("community_feedback", "高端方向盘定价引发争议，社区认为 Endor 在 Corsair 时代定价策略未变", "Reddit / Twitter", "neutral"),
            ],
            "Simagic": [
                ("product_change", "P2000-H 液压踏板套装正式上市，全 CNC 铝合金结构", "官网 / YouTube", "positive"),
                ("community_feedback", "P2000-H 被多位评测者称为\"千元级最强液压踏板\"", "Bilibili / Reddit", "positive"),
                ("business_movement", "签约欧洲最大 sim racing 连锁体验中心 RaceRoom，进驻 8 国 30+ 门店", "领英 / Twitter", "positive"),
            ],
            "Thrustmaster": [
                ("product_change", "推出入门级 DD 方向盘 T128 DD，定价 $199 直接对标 MOZA R3", "官网 / Twitter", "positive"),
                ("community_feedback", "T128 DD 定价激进，社区认为是 Thrustmaster 对 MOZA/PXN 下沉市场的反击", "Reddit / Bilibili", "positive"),
                ("community_feedback", "T818 用户抱怨配套方向盘选择太少，官方称 Q3 将扩展生态系统", "Twitter", "negative"),
            ],
            "PXN": [
                ("product_change", "PXN 推出赛车座椅 PS-01，配备 4 点式安全带和可调角度", "京东 / B站", "positive"),
                ("community_feedback", "PS-01 定价 ¥899 被赞\"国产性价比之王\"，首批秒罄", "Bilibili / 微博", "positive"),
                ("business_movement", "与腾讯 START 云游戏合作，PXN 设备支持云端即插即用", "新闻稿", "positive"),
            ],
            "WINCTRL": [
                ("business_movement", "启动 Pre-A 轮融资，估值目标 $50M，已获两家美元基金 TS", "36氪 / 投资界", "positive"),
                ("community_feedback", "融资消息在社区引发讨论，多数用户看好但担忧\"被大厂收购\"", "Discord", "neutral"),
            ],
            "VIRPIL": [
                ("product_change", "VPC WarBRD-D 摇杆底座升级至 v3 版本，支持双凸轮快调", "官网", "positive"),
                ("community_feedback", "WarBRD-D v3 被 DCS 玩家称为\"最适合直升机飞行的底座\"", "r/hotas", "positive"),
            ],
            "_summary": "本周行业聚焦中高端产品竞赛: Fanatec 发布 BMW M4 GT3 天价方向盘试探市场天花板；"
                       "Thrustmaster T128 DD 以 $199 超低价冲击入门市场，标志着 DD 普及化加速；"
                       "Simagic 在欧洲体验渠道大幅扩张，品牌渗透力增强；"
                       "PXN 向赛车座椅等外设周边延伸，生态闭环意图明显；"
                       "WINCTRL 融资信号显示资本对 sim racing 赛道信心；"
                       "MOZA 需警惕 Thrustmaster 低价策略对 R3/R5 产品线的直接冲击。",
        },
        {
            "Fanatec": [
                ("product_change", "ClubSport Handbrake V2 发布，终于加入线性和渐进式阻力调节", "官网 / YouTube", "positive"),
                ("community_feedback", "手刹产品线更新获拉力赛社区热烈反响，填补多年产品空白", "Reddit r/simracing", "positive"),
                ("business_movement", "Corsair 宣布将在 Computex 展示 Fanatec + Elgato 联动生态方案", "Corsair 官方", "positive"),
            ],
            "Simagic": [
                ("product_change", "发布 GT Neo X 方向盘，磁吸快拆 + 无线充电 + 5寸触摸屏", "官网 / YouTube 评测", "positive"),
                ("community_feedback", "GT Neo X 评测一致好评，用户称\"这是目前性价比最高的旗舰方向盘\"", "Reddit / Bilibili", "positive"),
                ("business_movement", "Q2 全球出货量同比增长 180%，北美市场份额首次超越 Thrustmaster", "行业分析报告", "positive"),
            ],
            "Thrustmaster": [
                ("product_change", "发布 eSwap X Racing 可换模块方向盘系统，支持赛车/卡车/方程式三种模式", "官网 / Gamescom", "positive"),
                ("community_feedback", "模块化概念受好评但首发固件 bug 较多，社区建议等 2.0 版本", "Reddit", "neutral"),
                ("business_movement", "宣布与 Renault Sport 合作，推出 Alpine F1 联名方向盘", "Twitter / 官网", "positive"),
            ],
            "PXN": [
                ("product_change", "PXN 生态 App 4.0 上线，新增 AI 驾驶分析 + 社区挑战赛功能", "官博 / B站", "positive"),
                ("community_feedback", "AI 驾驶分析功能被认可但数据准确性在复杂赛道场景中有待提升", "Bilibili", "neutral"),
                ("business_movement", "签约 LPL 知名电竞选手 Uzi 为品牌代言人，出圈营销力度加大", "微博 / 新闻稿", "positive"),
            ],
            "WINCTRL": [
                ("product_change", "WINDRIVE 方向盘发布碳纤维限量版，定价 $899 定位高端", "官网 / Twitter", "positive"),
                ("community_feedback", "碳纤维版做工获好评但软件生态仍是短板，与主流赛车游戏兼容性待完善", "Reddit / Discord", "neutral"),
            ],
            "VIRPIL": [
                ("product_change", "VPC ACE 系列座舱面板上市: 起飞/巡航/战斗三款模块化面板", "官网 / r/hotas", "positive"),
                ("community_feedback", "座舱面板填补了发烧友\"全物理座舱\"的最后一块拼图", "DCS 论坛 / Reddit", "positive"),
                ("business_movement", "与 MSFS 2026 深度集成，VIRPIL 设备全部支持即插即用识别", "微软官方 / VIRPIL", "positive"),
            ],
            "_summary": "本周竞品走势分化加剧: Simagic Q2 数据亮眼，北美市场份额突破标志着品牌质变；"
                       "Fanatec 在 Corsair 整合期稳步推出新品，手刹更新和 Computex 生态展示显示战略清晰化；"
                       "Thrustmaster 模组化方向盘和 Alpine F1 联名双双发力但首发品控需提升；"
                       "PXN 签约 Uzi 出圈营销 + AI 生态 App 构建长期用户粘性；"
                       "WINCTRL 高端化尝试碳纤维版但软件体验仍是核心短板；"
                       "VIRPIL 座舱面板生态化战略在飞行模拟赛道独占鳌头。"
                       "MOZA 需紧急关注 Simagic 北美增长态势，以及 Thrustmaster 模组化产品对中端市场的潜在分流。",
        },
    ]
    data = variants[variant % len(variants)]
    summary = data.pop("_summary", "")
    return data, summary


def ensure_current_competitor_data(week_start, week_end):
    """Auto-fill competitor data for the given week if missing.

    Tries the real-data crawler first; falls back to mock on failure.
    """
    with db_conn() as conn:
        # Check if this week's data already exists
        cnt = conn.execute(
            "SELECT COUNT(*) FROM competitor_weekly_counts WHERE week_start=? AND week_end=? AND data_source='real'",
            (week_start, week_end)
        ).fetchone()[0]
        if cnt > 0:
            return

        seed_competitors(conn)
        # Determine variant (for mock fallback)
        total = conn.execute("SELECT COUNT(DISTINCT week_start) FROM competitor_updates").fetchone()[0]

    # --- Try real crawler ---
    try:
        from crawler import compile_competitor_updates
        real_data, real_summary = compile_competitor_updates(week_start, week_end)
        if real_data is not None:
            with db_conn() as conn:
                # Recheck under a writer lock in case external ingest finished
                # while the crawler was still fetching.
                conn.execute("BEGIN IMMEDIATE")
                if not conn.execute("SELECT 1 FROM competitor_weekly_counts WHERE week_start=? AND week_end=? AND data_source='real'", (week_start, week_end)).fetchone():
                    conn.execute("DELETE FROM competitor_updates WHERE week_start=? AND week_end=?", (week_start, week_end))
                    _insert_competitor_data(conn, week_start, week_end, real_data, real_summary)
            app.logger.info(f"[AutoFill] Crawled real competitor data for {week_start} ~ {week_end}")
            return
        app.logger.warning("[Crawler] No real competitor data found, falling back to mock")
    except Exception as e:
        app.logger.warning(f"[Crawler] Competitor crawl failed, falling back to mock: {e}")

    if not ALLOW_DEMO:
        app.logger.warning("No real competitor data available; leaving week unfilled")
        return
    # --- Fallback: mock data ---
    mock_data, summary = get_competitor_mock_updates(variant=total)
    with db_conn() as conn:
        _insert_competitor_data(conn, week_start, week_end, mock_data, summary,
                                data_source="mock")
    app.logger.info(f"[AutoFill] Generated mock competitor data for {week_start} ~ {week_end}")


def seed_competitor_mock_data():
    """Seed initial competitor data, then ensure current week is filled."""
    with db_conn() as conn:
        cnt = conn.execute("SELECT COUNT(*) FROM competitor_updates").fetchone()[0]

    if cnt == 0 and ALLOW_DEMO:
        # Generate one historical week so there's trend context
        today = datetime.now()
        days_since_monday = today.weekday()
        last_monday = today - timedelta(days=days_since_monday + 14)
        ws = last_monday.strftime("%Y-%m-%d")
        we = (last_monday + timedelta(days=6)).strftime("%Y-%m-%d")
        ensure_current_competitor_data(ws, we)
        app.logger.info(f"[Seed] Generated initial competitor data for {ws} ~ {we}")

    ws, we = get_current_week()
    ensure_current_competitor_data(ws, we)


# ---------------------------------------------------------------------------
# Scheduled task: weekly data refresh
# ---------------------------------------------------------------------------
def weekly_refresh():
    """Called every Monday at 09:00 — auto-fill current week and prune ancient data."""
    # First, ensure current week has data
    ensure_current_week_data()

    # Keep a long history (2 years) so trend charts accumulate over time.
    # Previously this pruned anything older than 8 weeks (56 days), which
    # combined with the mock-purge, meant history could never build up.
    with db_conn() as conn:
        old_reports = conn.execute(
            "SELECT id FROM weekly_reports WHERE week_end < date('now', '-730 days')"
        ).fetchall()
        if old_reports:
            old_ids = [r["id"] for r in old_reports]
            placeholders = ",".join("?" * len(old_ids))
            conn.execute(f"DELETE FROM hot_topics WHERE report_id IN ({placeholders})", old_ids)
            conn.execute(f"DELETE FROM risk_alerts WHERE report_id IN ({placeholders})", old_ids)
            conn.execute(f"DELETE FROM sentiment_samples WHERE report_id IN ({placeholders})", old_ids)
            conn.execute(f"DELETE FROM action_items WHERE report_id IN ({placeholders})", old_ids)
            conn.execute(f"DELETE FROM weekly_reports WHERE id IN ({placeholders})", old_ids)
            app.logger.info(f"[Scheduler] Cleaned {len(old_ids)} reports (older than 2 years)")

        conn.execute("DELETE FROM competitor_weekly_counts WHERE week_end < date('now', '-730 days')")
        # Prune competitor data older than 2 years as well
        conn.execute(
            "DELETE FROM competitor_updates WHERE week_end < date('now', '-730 days')"
        )
        conn.execute(
            "DELETE FROM competitor_summaries WHERE week_end < date('now', '-730 days')"
        )


# ---------------------------------------------------------------------------
# Routes — API
# ---------------------------------------------------------------------------
@app.route("/api/reports")
def api_reports():
    with db_conn() as conn:
        reports = conn.execute(
            "SELECT * FROM weekly_reports ORDER BY week_start DESC"
        ).fetchall()
        # Auto-calculate mention_change only between real-data reports
        report_list = []
        for i, r in enumerate(reports):
            r_dict = dict(r)
            # Only calculate change if both current and previous are real data
            if i + 1 < len(reports):
                prev = reports[i + 1]
                if (r["data_source"] == "real" and prev["data_source"] == "real"
                        and date.fromisoformat(r["week_start"]) - date.fromisoformat(prev["week_start"]) == timedelta(days=7)
                        and prev["mention_count"] and prev["mention_count"] > 0):
                    r_dict["mention_change"] = round(
                        (r["mention_count"] - prev["mention_count"]) / prev["mention_count"] * 100, 1
                    )
                elif r["data_source"] == "real" and prev["data_source"] != "real":
                    r_dict["mention_change"] = 0  # Don't compare real vs mock
            report_list.append(r_dict)
    return jsonify(report_list)


@app.route("/api/reports/<int:report_id>")
def api_report_detail(report_id):
    with db_conn() as conn:
        report = conn.execute(
            "SELECT * FROM weekly_reports WHERE id=?", (report_id,)
        ).fetchone()
        if not report:
            return jsonify({"error": "Not found"}), 404

        topics = conn.execute(
            "SELECT * FROM hot_topics WHERE report_id=? ORDER BY rank", (report_id,)
        ).fetchall()
        risks = conn.execute(
            "SELECT * FROM risk_alerts WHERE report_id=?", (report_id,)
        ).fetchall()
        sentiments = conn.execute(
            "SELECT * FROM sentiment_samples WHERE report_id=?", (report_id,)
        ).fetchall()
        actions = conn.execute(
            "SELECT * FROM action_items WHERE report_id=?", (report_id,)
        ).fetchall()

    rep = dict(report)
    if rep.get("sources"):
        try:
            rep["sources"] = json.loads(rep["sources"])
        except (ValueError, TypeError):
            rep["sources"] = None

    return jsonify({
        "report": rep,
        "topics": [dict(t) for t in topics],
        "risks": [dict(r) for r in risks],
        "sentiments": [dict(s) for s in sentiments],
        "actions": [dict(a) for a in actions],
    })


@app.route("/api/ingest", methods=["POST"])
def api_ingest():
    """
    Ingest a weekly report. Accepts JSON matching the automation output.

    Expected JSON structure:
    {
        "week_start": "2026-07-06",
        "week_end": "2026-07-12",
        "overall_summary": "...",
        "mention_count": 1500,
        "mention_change": 5.5,
        "positive_pct": 65,
        "neutral_pct": 25,
        "negative_pct": 10,
        "topics": [
            {"rank": 1, "topic": "...", "summary": "..."}
        ],
        "risks": [
            {"level": "red/yellow/green", "content": "...", "source": "..."}
        ],
        "sentiments": [
            {"sentiment": "positive/neutral/negative", "viewpoint": "...", "source": "..."}
        ],
        "actions": [
            {"action_text": "..."}
        ]
    }
    """
    data = _payload()

    required = ["week_start", "week_end", "overall_summary"]
    for field in required:
        if field not in data:
            return jsonify({"error": f"Missing field: {field}"}), 400

    _validate_report(data)

    # NOTE: we intentionally do NOT purge historical mock reports here. Doing so
    # (as the old code did) wiped all previously seeded weeks and left the
    # dashboard with a single week — the root cause of the "only current week
    # is kept" problem. Same-week rows are upserted in place instead.
    with db_conn() as conn:
        rid = _upsert_weekly_report(conn, {**data, "data_source": "real"})

    return jsonify({"status": "ok", "report_id": rid})


@app.route("/api/history")
def api_history():
    """Lightweight trend series — one row per stored week, oldest first.

    Kept deliberately small (no topics/risks/sentiments) so the dashboard can
    render the full trend without N+1 detail requests.
    """
    with db_conn() as conn:
        rows = conn.execute(
            """SELECT id, week_start, week_end, mention_count,
                      positive_pct, neutral_pct, negative_pct, data_source
               FROM weekly_reports ORDER BY week_start ASC"""
        ).fetchall()
    return jsonify([dict(r) for r in rows])


@app.route("/api/history/sync", methods=["POST"])
def api_history_sync():
    """Bulk-upsert a full history payload (reports + optional competitor data).

    This is the durability escape hatch: Render's free tier has an ephemeral
    filesystem, so the SQLite DB is wiped on every redeploy. The weekly scraper
    keeps an authoritative ledger locally and POSTs it here on each run, which
    rehydrates the dashboard with the complete trend series.

    Payload::

        {
          "reports": [ {week_start, week_end, overall_summary, mention_count,
                        positive_pct, neutral_pct, negative_pct,
                        topics:[], risks:[], sentiments:[], actions:[]}, ... ],
          "competitors": [                     # optional (list; also accepts
              {                                #  the legacy single "competitor")
                "week_start": "...", "week_end": "...", "summary": "...",
                "data":  {"Fanatec": [[category, content, source, sentiment], ...]},
                "counts": {"Fanatec": 5, "Thrustmaster": 2, ...}   # optional
              }, ...
          ],
          "prune_mock": true    # optional: drop stored weeks that are still
                                # tagged 'mock' and absent from this payload
                                # (clears the placeholder week seeded on boot)
        }
    """
    data = _payload()
    reports = data.get("reports") or []
    if not isinstance(reports, list):
        return jsonify({"error": "'reports' must be a list"}), 400

    # Accept both the new list form and the legacy single-object form.
    comps = data.get("competitors")
    if comps is None and data.get("competitor"):
        comps = [data["competitor"]]
    if comps is None:
        comps = []
    if not isinstance(comps, list):
        return jsonify({"error": "'competitors' must be a list"}), 400

    if not isinstance(data.get("prune_mock", False), bool):
        raise ValueError("prune_mock must be boolean")
    _validate_history_entries(reports, comps)
    stats = _apply_history_sync(reports, comps, prune_mock=data.get("prune_mock", False) and bool(reports))
    return jsonify({"status": "ok", **stats})


def _validate_history_entries(reports, comps):
    """Use the same validation for HTTP ingest and private startup ledgers."""
    if not isinstance(reports, list) or not isinstance(comps, list):
        raise ValueError("History sections must be lists")
    for rep in reports:
        _validate_report(rep)
    for comp in comps:
        _validate_week(comp)
        data, counts = comp.get("data", {}), comp.get("counts", {})
        if not isinstance(data, dict) or not isinstance(counts, dict):
            raise ValueError("Competitor data and counts must be objects")
        for name, updates in data.items():
            if not isinstance(name, str) or not name.strip():
                raise ValueError("Competitor name required")
            if not isinstance(updates, list) or any(not isinstance(u, (list, tuple)) or len(u) != 4 or any(not isinstance(v, str) for v in u) for u in updates):
                raise ValueError("Competitor updates require four text fields")
            if len({tuple(u) for u in updates}) != len(updates):
                raise ValueError("Duplicate competitor updates")
        for name, count in counts.items():
            if not isinstance(name, str) or not name.strip():
                raise ValueError("Competitor name required")
            if isinstance(count, bool) or not isinstance(count, int) or count < len(data.get(name, [])):
                raise ValueError("Competitor count must be a nonnegative integer covering its updates")
    for rows in (reports, comps):
        if len({r["week_start"] for r in rows}) != len(rows):
            raise ValueError("Duplicate ledger weeks")


def _apply_history_sync(reports, comps, prune_mock=False, preserve_existing=False):
    """Shared body of /api/history/sync (also used by the boot-time rehydrate).

    Kept as a plain function so the startup path can restore the ledger without
    going through an HTTP request.
    """
    synced = comp_weeks = pruned = 0
    with db_conn() as conn:
        for rep in reports:
            if not rep.get("week_start") or not rep.get("week_end"):
                continue
            if preserve_existing and conn.execute(
                "SELECT 1 FROM weekly_reports WHERE week_start=? AND week_end=? AND data_source='real'",
                (rep["week_start"], rep["week_end"])
            ).fetchone():
                continue
            _upsert_weekly_report(conn, {**rep, "data_source": rep.get("data_source", "real")})
            synced += 1

        if prune_mock:
            keep = {r["week_start"] for r in reports
                    if r.get("week_start") and r.get("week_end")}
            rows = conn.execute(
                "SELECT id, week_start FROM weekly_reports WHERE data_source='mock'"
            ).fetchall()
            for row in rows:
                if row["week_start"] in keep:
                    continue
                conn.execute("DELETE FROM hot_topics WHERE report_id=?", (row["id"],))
                conn.execute("DELETE FROM risk_alerts WHERE report_id=?", (row["id"],))
                conn.execute("DELETE FROM sentiment_samples WHERE report_id=?", (row["id"],))
                conn.execute("DELETE FROM action_items WHERE report_id=?", (row["id"],))
                conn.execute("DELETE FROM weekly_reports WHERE id=?", (row["id"],))
                pruned += 1
            # Same for placeholder competitor weeks with no real counts behind them.
            conn.execute(
                """DELETE FROM competitor_summaries
                   WHERE week_start NOT IN (SELECT DISTINCT week_start
                                            FROM competitor_weekly_counts
                                            WHERE data_source != 'mock')"""
            )

        for comp in comps:
            if not comp or not comp.get("week_start") or not comp.get("week_end"):
                continue
            ws, we = comp["week_start"], comp["week_end"]
            # A partial RSS run must not erase another brand's verified rows.
            # On startup, restore missing brands but never replace a real
            # brand already stored in this week.
            existing = {r["name"]: (r["id"], r["data_source"])
                        for r in conn.execute(
                            """SELECT c.id, c.name, w.data_source
                               FROM competitor_weekly_counts w JOIN competitors c
                               ON c.id=w.competitor_id
                               WHERE w.week_start=? AND w.week_end=?""", (ws, we))}
            incoming_data = {k: [tuple(u) for u in v] for k, v in (comp.get("data") or {}).items()}
            incoming_counts = dict(comp.get("counts") or {})
            incoming_source = comp.get("data_source", "real")
            protected = {name for name, (_, source) in existing.items()
                         if source == "real" and (preserve_existing or
                             incoming_source != "real" or not incoming_data.get(name))}
            for name in protected:
                incoming_data.pop(name, None)
                incoming_counts.pop(name, None)
            if not incoming_data and not incoming_counts:
                if existing:
                    continue
            for name in incoming_data:
                if name in existing:
                    conn.execute(
                        "DELETE FROM competitor_updates WHERE competitor_id=? AND week_start=? AND week_end=?",
                        (existing[name][0], ws, we))
            summary = comp.get("summary", "")
            retained = sorted(name for name, (_, source) in existing.items()
                              if source == "real" and name not in incoming_data and name not in incoming_counts)
            if retained:
                summary += " 本次同步保留已有品牌历史记录：" + "、".join(retained) + "。"
            _insert_competitor_data(conn, ws, we, incoming_data, summary,
                                    counts=incoming_counts, data_source=incoming_source)
            comp_weeks += 1

    return {"reports_synced": synced, "competitor_weeks_synced": comp_weeks,
            "mock_pruned": pruned}


@app.route("/api/competitors/summary")
def api_competitor_summary():
    """Latest competitor weekly summary; pass ``?week=YYYY-MM-DD`` for one week."""
    week = request.args.get("week")
    with db_conn() as conn:
        if week:
            row = conn.execute(
                "SELECT * FROM competitor_summaries WHERE week_start=? LIMIT 1", (week,)
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT * FROM competitor_summaries ORDER BY week_end DESC LIMIT 1"
            ).fetchone()
        if not row:
            return jsonify({"summary": "暂无竞品动态数据"})
    return jsonify(dict(row))


@app.route("/api/competitors")
def api_competitors():
    """Current (or a chosen) week's competitor detail, grouped by brand.

    Pass ``?week=YYYY-MM-DD`` (a week_start) to inspect a historical week.
    Without it we prefer the most recent week that actually has itemised
    updates — a backfilled week carries counts only, and rendering it by
    default would make the tab look empty.
    """
    week = request.args.get("week")
    with db_conn() as conn:
        competitors = conn.execute("SELECT * FROM competitors ORDER BY name").fetchall()
        if week:
            week_row = conn.execute(
                "SELECT week_start, week_end FROM competitor_summaries WHERE week_start=? LIMIT 1",
                (week,)
            ).fetchone()
        else:
            week_row = conn.execute(
                """SELECT s.week_start, s.week_end FROM competitor_summaries s
                   WHERE EXISTS (SELECT 1 FROM competitor_updates u
                                 WHERE u.week_start = s.week_start
                                   AND u.week_end = s.week_end)
                   ORDER BY s.week_end DESC LIMIT 1"""
            ).fetchone()
            if not week_row:
                week_row = conn.execute(
                    "SELECT week_start, week_end FROM competitor_summaries ORDER BY week_end DESC LIMIT 1"
                ).fetchone()

        counts = {}
        if week_row:
            counts = {
                r["name"]: (r["mention_count"] or 0)
                for r in conn.execute(
                    """SELECT c.name AS name, w.mention_count AS mention_count
                       FROM competitor_weekly_counts w
                       JOIN competitors c ON c.id = w.competitor_id
                       WHERE w.week_start=? AND w.week_end=?""",
                    (week_row["week_start"], week_row["week_end"])
                ).fetchall()
            }

        result = []
        for c in competitors:
            updates = []
            if week_row:
                # Reuse the same connection — the old code called get_db() inside
                # the loop, opening (and never closing) one connection per brand.
                rows = conn.execute(
                    """SELECT * FROM competitor_updates
                       WHERE competitor_id=? AND week_start=? AND week_end=?
                       ORDER BY
                         CASE category
                           WHEN 'product_change' THEN 1
                           WHEN 'business_movement' THEN 2
                           WHEN 'community_feedback' THEN 3
                         END""",
                    (c["id"], week_row["week_start"], week_row["week_end"])
                ).fetchall()
                updates = [dict(r) for r in rows]

            result.append({
                "id": c["id"],
                "name": c["name"],
                "color": c["color"],
                "week_start": week_row["week_start"] if week_row else None,
                "week_end": week_row["week_end"] if week_row else None,
                "mention_count": counts.get(c["name"], len(updates)),
                "updates": updates,
            })

    return jsonify(result)


@app.get("/api/competitors/coverage")
def api_competitor_coverage():
    """Per-brand evidence status, with unknown distinct from a real zero or backfill."""
    start, end = completed_week()
    if "week" in request.args:
        try:
            selected = date.fromisoformat(request.args["week"])
            start, end = selected.isoformat(), (selected + timedelta(days=6)).isoformat()
            _validate_week({"week_start": start, "week_end": end})
        except ValueError:
            return jsonify(error="Expected a Monday reporting week (YYYY-MM-DD)"), 400
    with db_conn() as conn:
        rows = conn.execute("""SELECT c.name, w.mention_count, w.data_source,
                   COUNT(u.id) AS itemized
            FROM competitors c LEFT JOIN competitor_weekly_counts w
                ON w.competitor_id=c.id AND w.week_start=? AND w.week_end=?
            LEFT JOIN competitor_updates u ON u.competitor_id=c.id
                AND u.week_start=? AND u.week_end=?
            GROUP BY c.id,c.name,w.mention_count,w.data_source ORDER BY c.name""",
            (start,end,start,end)).fetchall()
    brands = []
    for r in rows:
        source = r["data_source"]
        observed = source == "real" and r["mention_count"] is not None and r["mention_count"] > 0
        brands.append(dict(name=r["name"], status="observed" if observed else "historical_nonreal" if source and source != "real" else "unknown",
                           verified_count=r["mention_count"] if observed else None,
                           recorded_count=r["mention_count"], data_source=source,
                           itemized_updates=r["itemized"]))
    return jsonify(week_start=start, week_end=end, configured_brands=len(brands),
                   observed_brands=sum(b["status"] == "observed" for b in brands), brands=brands,
                   scope="Verified evidence samples, not total online discussion. Unknown is not zero.")


@app.route("/api/competitors/history")
def api_competitors_history():
    """Competitor mention-count trend — one entry per stored week (oldest first).

    Shape::

        [{"week_start","week_end","total","brands":{"Fanatec":5,...},
          "data_source":"real", "has_detail": true}, ...]
    """
    with db_conn() as conn:
        rows = conn.execute(
            """SELECT c.name AS name, w.week_start AS week_start, w.week_end AS week_end,
                      w.mention_count AS mention_count, w.data_source AS data_source
               FROM competitor_weekly_counts w
               JOIN competitors c ON c.id = w.competitor_id
               ORDER BY w.week_start ASC"""
        ).fetchall()
        detail_weeks = {
            r["week_start"]
            for r in conn.execute(
                "SELECT DISTINCT week_start FROM competitor_updates"
            ).fetchall()
        }

    series = {}
    for r in rows:
        key = r["week_start"]
        entry = series.setdefault(key, {
            "week_start": r["week_start"],
            "week_end": r["week_end"],
            "brands": {},
            "total": 0,
            "data_source": r["data_source"] or "real",
            "has_detail": key in detail_weeks,
        })
        entry["brands"][r["name"]] = r["mention_count"] or 0
        entry["total"] += r["mention_count"] or 0

    return jsonify([series[k] for k in sorted(series)])


@app.route("/api/competitors/ingest", methods=["POST"])
def api_competitor_ingest():
    """Ingest competitor tracking data."""
    data = _payload()
    required = ["week_start", "week_end", "competitors"]
    for field in required:
        if field not in data:
            return jsonify({"error": f"Missing field: {field}"}), 400

    _validate_week(data)
    competitors = data.get("competitors")
    if not isinstance(competitors, list):
        raise ValueError("competitors must be a list")
    for comp in competitors:
        if not isinstance(comp, dict) or not isinstance(comp.get("name"), str) or not comp["name"].strip():
            raise ValueError("Competitor name required")
        updates = comp.get("updates", [])
        if not isinstance(updates, list) or any(not isinstance(u, dict) for u in updates):
            raise ValueError("updates must be a list of objects")
        count = comp.get("mention_count")
        if count is not None and (isinstance(count, bool) or not isinstance(count, int) or count < 0):
            raise ValueError("Invalid mention_count")
    with db_conn() as conn:
        # Ensure competitors exist
        name_to_id = {}
        for r in conn.execute("SELECT * FROM competitors").fetchall():
            name_to_id[r["name"]] = r["id"]

        for comp in data["competitors"]:
            cname = comp.get("name", "")
            if cname not in name_to_id:
                cur = conn.execute("INSERT INTO competitors (name) VALUES (?)", (cname,))
                name_to_id[cname] = cur.lastrowid
            cid = name_to_id[cname]

            # Remove old updates for this week
            conn.execute(
                "DELETE FROM competitor_updates WHERE competitor_id=? AND week_start=? AND week_end=?",
                (cid, data["week_start"], data["week_end"])
            )

            for u in comp.get("updates", []):
                conn.execute(
                    """INSERT INTO competitor_updates 
                       (competitor_id, week_start, week_end, category, content, source, sentiment)
                       VALUES (?,?,?,?,?,?,?)""",
                    (cid, data["week_start"], data["week_end"],
                     u.get("category", "community_feedback"),
                     u.get("content", ""),
                     u.get("source", ""),
                     u.get("sentiment", "neutral"))
                )

            # Keep the durable trend series in sync with this week's ingest.
            n = comp.get("mention_count")
            if n is None:
                n = len(comp.get("updates", []))
            conn.execute(
                """INSERT INTO competitor_weekly_counts
                   (competitor_id, week_start, week_end, mention_count, data_source)
                   VALUES (?,?,?,?,?)
                   ON CONFLICT(competitor_id, week_start, week_end)
                   DO UPDATE SET mention_count=excluded.mention_count,
                                 data_source=excluded.data_source""",
                (cid, data["week_start"], data["week_end"], int(n or 0),
                 comp.get("data_source", "real"))
            )

        # Save/update summary
        if data.get("summary"):
            conn.execute(
                "DELETE FROM competitor_summaries WHERE week_start=? AND week_end=?",
                (data["week_start"], data["week_end"])
            )
            conn.execute(
                "INSERT INTO competitor_summaries (week_start, week_end, summary) VALUES (?,?,?)",
                (data["week_start"], data["week_end"], data["summary"])
            )

    return jsonify({"status": "ok", "competitors": len(data["competitors"])})


# ---------------------------------------------------------------------------
# Routes — Pages
# ---------------------------------------------------------------------------
@app.get("/healthz")
def healthz():
    """Readiness check without network, writes or credentials."""
    try:
        with db_conn(lock_timeout=0.5, sqlite_timeout=1.0) as conn:
            conn.execute("SELECT 1 FROM weekly_reports LIMIT 1").fetchone()
            conn.execute("SELECT 1 FROM competitor_weekly_counts LIMIT 1").fetchone()
            check = conn.execute("PRAGMA quick_check(1)").fetchone()[0]
            if check != "ok":
                return jsonify(status="unavailable", service="sentiment-monitor"), 503
        return jsonify(status="ok", service="sentiment-monitor", commit=os.environ.get("RENDER_GIT_COMMIT", "")[:12])
    except (sqlite3.Error, DatabaseBusy):
        return jsonify(status="unavailable", service="sentiment-monitor"), 503, {"Retry-After": "3"}

@app.get("/api/operational-status")
def operational_status():
    """Freshness is independent of readiness; a missing brand is unknown, not zero."""
    expected, end = completed_week()
    with db_conn(lock_timeout=0.5, sqlite_timeout=1.0) as conn:
        latest_report = conn.execute(
            "SELECT MAX(week_start) FROM weekly_reports WHERE data_source='real'").fetchone()[0]
        latest_comp = conn.execute(
            "SELECT MAX(week_start) FROM competitor_weekly_counts WHERE data_source='real'").fetchone()[0]
        count = conn.execute(
            "SELECT COUNT(*) FROM competitor_weekly_counts WHERE week_start=? AND week_end=? AND data_source='real'",
            (expected,end)).fetchone()[0]
        details = conn.execute(
            "SELECT COUNT(*) FROM competitor_updates WHERE week_start=? AND week_end=?",
            (expected,end)).fetchone()[0]
        total = conn.execute("SELECT COUNT(*) FROM competitors").fetchone()[0]
    stale = latest_report != expected or latest_comp != expected
    return jsonify(service="sentiment-monitor", status="stale" if stale else "partial" if count < total else "current",
                   expected_week_start=expected, expected_week_end=end, latest_real_report_week=latest_report,
                   latest_real_competitor_week=latest_comp, observed_brands=count, configured_brands=total,
                   itemized_updates=details, stale=stale, commit=os.environ.get("RENDER_GIT_COMMIT","")[:12])


@app.route("/")
def index():
    return render_template("index.html")


# ---------------------------------------------------------------------------
# Startup
# ---------------------------------------------------------------------------
init_db()

# Set SENTIMENT_SKIP_AUTOSEED=1 to skip the background crawl/seed and the
# scheduler (used by local tests so they don't hit the network).
SKIP_AUTOSEED = os.environ.get("SENTIMENT_SKIP_AUTOSEED") == "1"


def _rehydrate_from_ledger():
    """Restore a versioned ledger before serving traffic; preserve real stored weeks."""
    file_config = os.environ.get("SENTIMENT_LEDGER_PATH")
    env_config = any(k.startswith("SENTIMENT_CHECKPOINT_") for k in os.environ)
    configured = file_config or env_config
    ledger_path = Path(file_config or (BASE_DIR / "data" / "history.json"))
    try:
        payload = read_checkpoint("SENTIMENT_CHECKPOINT")
        if payload is not None:
            if file_config:
                raise ValueError("Multiple sentiment checkpoint sources configured")
            with gzip.GzipFile(fileobj=io.BytesIO(payload), mode="rb") as stream:
                raw = stream.read(8 * 1024 * 1024 + 1)
            if len(raw) > 8 * 1024 * 1024:
                raise ValueError("Checkpoint ledger is oversized")
            ledger = json.loads(raw)
        else:
            if not ledger_path.is_file():
                if configured:
                    raise FileNotFoundError("Configured sentiment ledger is unavailable")
                app.logger.info("[Rehydrate] No bundled ledger, skipping")
                return
            with open(ledger_path, encoding="utf-8") as f:
                ledger = json.load(f)
        if not isinstance(ledger, dict):
            raise ValueError("Ledger must be an object")

        def entries(section):
            raw = ledger.get(section, {})
            if isinstance(raw, dict):
                for key, value in raw.items():
                    if not isinstance(value, dict) or value.get("week_start") != key:
                        raise ValueError(f"Invalid ledger week key in {section}")
                rows = [raw[k] for k in sorted(raw)]
            elif isinstance(raw, list):
                rows = raw
            else:
                raise ValueError(f"Invalid ledger section: {section}")
            return rows

        reports, comps = entries("reports"), entries("competitors")
        _validate_history_entries(reports, comps)
        if not reports and not comps:
            if configured:
                raise ValueError("Configured ledger contains no weeks")
            return
        stats = _apply_history_sync(reports, comps, prune_mock=bool(reports), preserve_existing=True)
        app.logger.info("[Rehydrate] Restored %d report-weeks / %d competitor-weeks from ledger (pruned %d mock)",
                        stats["reports_synced"], stats["competitor_weeks_synced"], stats["mock_pruned"])
        return stats
    except Exception:
        app.logger.exception("[Rehydrate] Ledger validation or import failed")
        # A configured private recovery source must not silently boot empty.
        if configured:
            raise


def _bg_seed_data():
    """Run data seeding in a background thread so the web server starts
    listening immediately.  The crawler may take 30-60s on Render; running
    it synchronously would block gunicorn startup and cause health-check
    timeouts.
    """
    try:
        # seed_mock_data already ensures competitor data for the completed week.
        seed_mock_data()
        if ALLOW_DEMO:
            seed_competitor_mock_data()
    except Exception as e:
        app.logger.error(f"[Startup] Background seed failed: {e}")


if not SKIP_AUTOSEED:
    # Restore the small versioned ledger before accepting traffic; only the
    # externally bound crawl belongs in the background thread.
    _rehydrate_from_ledger()
    threading.Thread(target=_bg_seed_data, daemon=True).start()

    scheduler = BackgroundScheduler(timezone="UTC")
    scheduler.add_job(weekly_refresh, "cron", day_of_week="mon", hour=9, minute=0,
                      id="weekly_refresh", coalesce=True, max_instances=1, misfire_grace_time=3600)
    scheduler.start()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False)
