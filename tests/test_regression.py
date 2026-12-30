"""Offline regressions for ingest, ledger durability and reporting weeks."""
import json
import base64
import gzip
import hashlib
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
TMP = tempfile.TemporaryDirectory()
os.environ["SENTIMENT_DB_PATH"] = str(Path(TMP.name) / "test.db")
os.environ["SENTIMENT_SKIP_AUTOSEED"] = "1"
import app
import browser_act_scraper as scraper
from observations import week_observations, completed_week, lookback_days
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor
import crawler

REPORT = {"week_start":"2026-12-21", "week_end":"2026-12-27", "overall_summary":"test",
          "mention_count": 10, "positive_pct":50, "neutral_pct":40, "negative_pct":10}


class TestSentiment(unittest.TestCase):
    def setUp(self):
        self.client = app.app.test_client()
        with app.db_conn() as conn:
            for table in ("hot_topics", "risk_alerts", "sentiment_samples", "action_items", "weekly_reports",
                          "competitor_updates", "competitor_weekly_counts", "competitor_summaries"):
                conn.execute(f"DELETE FROM {table}")

    def test_readiness_returns_promptly_when_database_busy(self):
        import threading, time
        locked, release = threading.Event(), threading.Event()
        def hold():
            with app.DB_LOCK:
                locked.set()
                release.wait(5)
        thread = threading.Thread(target=hold)
        thread.start()
        try:
            self.assertTrue(locked.wait(2))
            start = time.monotonic()
            response = self.client.get("/healthz")
            self.assertEqual(response.status_code, 503)
            self.assertLess(time.monotonic() - start, 2.0)
        finally:
            release.set()
            thread.join(2)
        self.assertEqual(self.client.get("/healthz").status_code, 200)

    def test_current_week_does_not_seed_or_crawl_twice(self):
        week = {"week_start":REPORT["week_start"], "week_end":REPORT["week_end"],
                "data_source":"real","summary":"first",
                "data":{"Fanatec":[["product_change","first","RSS","neutral"]]}}
        app._apply_history_sync([REPORT],[week])
        with patch.object(app,"seed_competitors") as seed, patch.object(crawler,"compile_competitor_updates") as crawl:
            app.ensure_current_competitor_data(week["week_start"],week["week_end"])
            seed.assert_not_called()
            crawl.assert_not_called()
        with patch.object(app,"completed_week",return_value=(week["week_start"],week["week_end"])):
            status = self.client.get("/api/operational-status").json
        self.assertEqual(status["status"],"partial")
        self.assertEqual(status["observed_brands"],1)
        self.assertFalse(status["stale"])

    def test_validation_and_token(self):
        self.assertEqual(self.client.post("/api/ingest",json=[]).status_code, 400)
        self.assertEqual(self.client.post("/api/ingest",json={**REPORT,"week_start":"bad"}).status_code, 400)
        with patch.dict(os.environ, {"SENTIMENT_INGEST_TOKEN":"secret"}):
            self.assertEqual(self.client.post("/api/ingest",json=REPORT).status_code, 401)
            self.assertEqual(self.client.post("/api/ingest",json=REPORT,headers={"Authorization":"Bearer secret"}).status_code, 200)

    def test_sync_idempotency_and_preserve_existing(self):
        payload = {"reports":[REPORT], "competitors":[{"week_start":REPORT["week_start"],
                   "week_end":REPORT["week_end"],"summary":"first","data":{"Fanatec":[["product_change","test","RSS","neutral"]]},
                   "counts":{"Fanatec":2}}]}
        self.assertEqual(self.client.post("/api/history/sync",json=payload).status_code, 200)
        payload["competitors"][0]["summary"] = "updated"
        self.assertEqual(self.client.post("/api/history/sync",json=payload).status_code, 200)
        self.assertEqual(len(self.client.get("/api/history").json), 1)
        self.assertEqual(self.client.get("/api/competitors/summary").json["summary"], "updated")
        app._apply_history_sync([{**REPORT,"mention_count":99}], [], preserve_existing=True)
        self.assertEqual(self.client.get("/api/history").json[0]["mention_count"], 10)

    def test_partial_competitor_sync_preserves_missing_brand(self):
        week = {"week_start":REPORT["week_start"], "week_end":REPORT["week_end"],
                "data_source":"real", "summary":"first",
                "data":{"Fanatec":[["product_change","first","RSS","neutral"]],
                        "Thrustmaster":[["product_change","second","RSS","neutral"]]}}
        app._apply_history_sync([], [week])
        partial = {**week, "summary":"partial",
                   "data":{"Fanatec":[["product_change","new","RSS","neutral"]]}}
        app._apply_history_sync([], [partial])
        detail = {row["name"]:row for row in self.client.get("/api/competitors?week="+REPORT["week_start"]).json}
        self.assertEqual(detail["Thrustmaster"]["updates"][0]["content"],"second")
        self.assertEqual(detail["Fanatec"]["updates"][0]["content"],"new")
        self.assertIn("Thrustmaster", self.client.get("/api/competitors/summary").json["summary"])
        self.assertEqual(self.client.get("/api/competitors/history").json[-1]["total"],2)

    def test_checkpoint_restores_missing_brand_without_replacing_real_brand(self):
        week = {"week_start":REPORT["week_start"], "week_end":REPORT["week_end"],
                "data_source":"real", "summary":"verified",
                "data":{"Fanatec":[["product_change","first","RSS","neutral"]],
                        "Thrustmaster":[["product_change","second","RSS","neutral"]]}}
        app._apply_history_sync([], [{**week,"data":{"Fanatec":[["product_change","existing","RSS","neutral"]]}}])
        self.assertEqual(app._apply_history_sync([], [week], preserve_existing=True)["competitor_weeks_synced"],1)
        self.assertEqual(app._apply_history_sync([], [week], preserve_existing=True)["competitor_weeks_synced"],0)
        detail = {row["name"]:row for row in self.client.get("/api/competitors?week="+REPORT["week_start"]).json}
        self.assertEqual(detail["Fanatec"]["updates"][0]["content"],"existing")
        self.assertEqual(detail["Thrustmaster"]["updates"][0]["content"],"second")

    def test_invalid_bulk_is_atomic(self):
        r = self.client.post("/api/history/sync",json={"reports":[REPORT, {"week_start":"bad"}]})
        self.assertEqual(r.status_code,400)
        self.assertEqual(self.client.get("/api/history").json,[])

    def test_week_deduplication(self):
        items = [{"title":"MOZA launch","pub_date":"2026-12-21T00:00:00Z"},
                 {"title":"moza  launch","pub_date":"2026-12-22T00:00:00Z"},
                 {"title":"Old","pub_date":"2026-12-20T23:59:59Z"},
                 {"title":"Undated"}]
        self.assertEqual(len(week_observations(items, REPORT["week_start"], REPORT["week_end"])),1)

    def test_closed_week_and_syndication_dedup(self):
        now=datetime(2026,12,28,9,0,tzinfo=timezone.utc)
        self.assertEqual(completed_week(now),("2026-12-21","2026-12-27"))
        self.assertEqual(lookback_days("2026-12-21",now),8)
        items=[{"title":"Roundup - BoxThisLap","source":"BoxThisLap","pub_date":"2026-12-24T01:00:00Z","description":"Roundup"},
               {"title":"Roundup","source":"BoxThisLap","pub_date":"2026-12-24T01:00:00Z","description":"Independent news mentions MOZA products in detail."}]
        rows=week_observations(items,"2026-12-21","2026-12-27")
        self.assertEqual(len(rows),1)
        self.assertIn("MOZA",rows[0]["description"])
        self.assertEqual(crawler._generate_risks(1,0,[])[0]["level"],"yellow")
        self.assertEqual(self.client.get("/healthz").status_code,200)

    def test_monday_job_keeps_completed_week(self):
        with patch.object(app,"get_current_week",return_value=("2026-12-21","2026-12-27")), \
             patch.object(crawler,"compile_moza_weekly_report",return_value=None) as compile_report, \
             patch.object(app,"ensure_current_competitor_data") as comp:
            app.ensure_current_week_data()
            compile_report.assert_called_once_with("2026-12-21","2026-12-27")
            comp.assert_called_once_with("2026-12-21","2026-12-27")

    def test_sqlite_journal_and_concurrent_reads_writes(self):
        with app.db_conn() as conn:
            self.assertEqual(conn.execute("PRAGMA journal_mode").fetchone()[0], "delete")
        def task(i):
            client = app.app.test_client()
            if i % 3 == 0:
                response = client.post("/api/ingest", json={**REPORT, "mention_count": i})
            elif i % 3 == 1:
                response = client.get("/api/history")
            else:
                response = client.get("/healthz")
            return response.status_code
        with ThreadPoolExecutor(max_workers=6) as executor:
            self.assertEqual(list(executor.map(task, range(60))), [200] * 60)
        with app.db_conn() as conn:
            self.assertEqual(conn.execute("PRAGMA integrity_check").fetchone()[0], "ok")
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM weekly_reports").fetchone()[0], 1)

    def test_private_ledger_recovery_is_validated_and_idempotent(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "ledger.json"
            with patch.dict(os.environ, {"SENTIMENT_LEDGER_PATH": str(path)}):
                with self.assertRaises(FileNotFoundError):
                    app._rehydrate_from_ledger()
                path.write_text(json.dumps({"reports": {"wrong-week": REPORT}, "competitors": {}}))
                with self.assertRaises(ValueError):
                    app._rehydrate_from_ledger()
                self.assertEqual(self.client.get("/api/history").json, [])
                path.write_text(json.dumps({"reports": {REPORT["week_start"]: REPORT}, "competitors": {}}))
                self.assertEqual(app._rehydrate_from_ledger()["reports_synced"], 1)
                self.assertEqual(app._rehydrate_from_ledger()["reports_synced"], 0)
                self.assertEqual(len(self.client.get("/api/history").json), 1)

    def test_chunked_private_checkpoint_restore(self):
        payload = gzip.compress(json.dumps({"reports":{REPORT["week_start"]:REPORT},"competitors":{}}).encode(),mtime=0)
        encoded = base64.b64encode(payload).decode()
        parts = [encoded[i:i+100] for i in range(0,len(encoded),100)]
        prefix = "SENTIMENT_CHECKPOINT"
        env = {prefix+"_PARTS":str(len(parts)),prefix+"_SHA256":hashlib.sha256(payload).hexdigest(),
               **{f"{prefix}_{i:03d}":p for i,p in enumerate(parts,1)}}
        with patch.dict(os.environ,env):
            self.assertEqual(app._rehydrate_from_ledger()["reports_synced"],1)
            self.assertEqual(app._rehydrate_from_ledger()["reports_synced"],0)
            with patch.dict(os.environ,{prefix+"_SHA256":"0"*64}):
                with self.assertRaisesRegex(ValueError,"checksum"):
                    app._rehydrate_from_ledger()
            self.assertEqual(len(self.client.get("/api/history").json),1)

    def test_percentages_sum_and_competitor_source_isolation(self):
        self.assertEqual(crawler.sentiment_percentages(1, 1, 1), (34, 33, 33))
        self.assertEqual(crawler.sentiment_percentages(0, 0, 0), (0, 0, 0))
        for counts in [(1, 3, 5), (0, 1, 8), (100, 17, 18)]:
            self.assertEqual(sum(crawler.sentiment_percentages(*counts)), 100)
        def source(query, **kwargs):
            if "Fanatec" in query:
                raise RuntimeError("one source failure")
            return [{"title":"Simagic product announcement", "pub_date":"2026-12-22T00:00:00Z",
                     "source":"Fixture", "description":"Simagic announced a new product"}]
        with patch.object(crawler, "COMPETITOR_QUERIES", {"Fanatec":"Fanatec", "Simagic":"Simagic"}), \
                patch.object(crawler, "crawl_google_news", side_effect=source), \
                patch.object(crawler, "crawl_shared_feeds", return_value=[]):
            result, summary = crawler.compile_competitor_updates("2026-12-21","2026-12-27")
        self.assertEqual(set(result), {"Simagic"})
        self.assertIn("1/2", summary)

    def test_cli_partial_collection_retains_missing_brand_and_count(self):
        week = REPORT["week_start"]
        existing = {"reports": {}, "competitors": {week:{
            "week_start":week, "week_end":REPORT["week_end"],"data_source":"real",
            "counts":{"Thrustmaster":2}, "data":{"Thrustmaster":[
                ["product_change","old 1","RSS","neutral"],["product_change","old 2","RSS","neutral"]]}}}}
        result = {"Fanatec":[("product_change","new","RSS","neutral")]}
        with patch.object(scraper,"get_current_week",return_value=(week,REPORT["week_end"])), \
             patch.object(scraper,"compile_competitor_data",return_value=(result,"new summary")), \
             patch.object(scraper,"load_ledger",return_value=existing), \
             patch.object(scraper,"save_ledger") as save, patch.object(scraper,"sync_history",return_value=True), \
             patch.object(sys,"argv",["scraper","--competitors-only"]):
            self.assertEqual(scraper.main(),0)
        saved=save.call_args.args[0]["competitors"][week]
        self.assertEqual(saved["counts"],{"Thrustmaster":2,"Fanatec":1})
        self.assertEqual(len(saved["data"]["Thrustmaster"]),2)

    def test_dry_run_does_not_save_or_sync(self):
        with patch.object(scraper, "compile_moza_report", return_value=REPORT), \
             patch.object(scraper, "load_ledger", return_value={"reports":{},"competitors":{}}), \
             patch.object(scraper, "save_ledger") as save, patch.object(scraper, "sync_history") as sync, \
             patch.object(sys,"argv",["scraper","--dry-run","--moza-only"]):
            self.assertEqual(scraper.main(),0)
            save.assert_not_called(); sync.assert_not_called()


if __name__ == "__main__":
    unittest.main()
