"""Offline regressions for ingest, ledger durability and reporting weeks."""
import json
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
from observations import week_observations

REPORT = {"week_start":"2026-12-21", "week_end":"2026-12-27", "overall_summary":"test",
          "mention_count": 10, "positive_pct":50, "neutral_pct":40, "negative_pct":10}


class TestSentiment(unittest.TestCase):
    def setUp(self):
        self.client = app.app.test_client()
        with app.db_conn() as conn:
            for table in ("hot_topics", "risk_alerts", "sentiment_samples", "action_items", "weekly_reports",
                          "competitor_updates", "competitor_weekly_counts", "competitor_summaries"):
                conn.execute(f"DELETE FROM {table}")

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

    def test_dry_run_does_not_save_or_sync(self):
        with patch.object(scraper, "compile_moza_report", return_value=REPORT), \
             patch.object(scraper, "load_ledger", return_value={"reports":{},"competitors":{}}), \
             patch.object(scraper, "save_ledger") as save, patch.object(scraper, "sync_history") as sync, \
             patch.object(sys,"argv",["scraper","--dry-run","--moza-only"]):
            self.assertEqual(scraper.main(),0)
            save.assert_not_called(); sync.assert_not_called()


if __name__ == "__main__":
    unittest.main()
