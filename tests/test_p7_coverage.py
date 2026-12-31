import unittest
from unittest.mock import patch
import crawler
from test_regression import app

class EvidenceCoverage(unittest.TestCase):
    def test_secondary_query_only_on_gap(self):
        call=[]
        item={"title":"Simagic racing wheel launched", "pub_date":"2026-12-23T00:00:00Z","source":"RSS"}
        def source(query,**kw):
            call.append(query)
            return [item] if query=="Simagic wheelbase" else []
        with patch.object(crawler,"COMPETITOR_QUERIES",{"Simagic":"Simagic"}), patch.object(crawler,"crawl_shared_feeds",return_value=[]), patch.object(crawler,"crawl_google_news",side_effect=source):
            result,_=crawler.compile_competitor_updates("2026-12-21","2026-12-27")
        self.assertEqual(call,["Simagic sim racing","Simagic wheelbase"])
        self.assertEqual(len(result["Simagic"]),1)
        self.assertFalse(crawler.matches_competitor("PDP",{"title":"PDP election results"}))

    def test_unknown_not_zero_and_backfill_separate(self):
        week="2026-11-02"
        with app.db_conn() as conn:
            conn.execute("DELETE FROM competitor_weekly_counts WHERE week_start=?",(week,))
            for brand,count,source in (("Fanatec",2,"real"),("Simagic",9,"backfill"),("PXN",0,"real")):
                conn.execute("INSERT INTO competitor_weekly_counts (competitor_id,week_start,week_end,mention_count,data_source) SELECT id,?,?,?,? FROM competitors WHERE name=?",(week,"2026-11-08",count,source,brand))
        try:
            response=app.app.test_client().get("/api/competitors/coverage?week="+week)
            self.assertEqual(response.status_code,200)
            rows={r["name"]:r for r in response.json["brands"]}
            self.assertEqual(rows["Fanatec"]["verified_count"],2)
            self.assertEqual(rows["Simagic"]["status"],"historical_nonreal")
            self.assertIsNone(rows["Simagic"]["verified_count"])
            self.assertIsNone(rows["PXN"]["verified_count"])
            self.assertEqual(response.json["observed_brands"],1)
            self.assertEqual(app.app.test_client().get("/api/competitors/coverage?week=2026-11-03").status_code,400)
        finally:
            with app.db_conn() as conn:
                conn.execute("DELETE FROM competitor_weekly_counts WHERE week_start=?",(week,))
