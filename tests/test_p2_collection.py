"""Offline tests for calendar coverage and multi-source evidence."""
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import crawler
from observations import week_observations

class CollectionQuality(unittest.TestCase):
    @patch.object(crawler.requests, "get")
    def test_reddit_window_covers_completed_week_after_monday(self, get):
        response = Mock(status_code=200)
        response.json.return_value = {"data": {"children": []}}
        get.return_value = response
        crawler.crawl_reddit("MOZA", limit=100, days=9)
        self.assertEqual(get.call_args.kwargs["params"]["t"], "month")
        self.assertEqual(get.call_args.kwargs["params"]["limit"], 100)

    def test_relative_reddit_links_deduplicate(self):
        base = {"created_utc": 1797984000, "subreddit": "simracing"}
        rows = [{**base,"title":"MOZA questions","permalink":"/r/simracing/comments/abc/post/"},
                {**base,"title":"MOZA different headline","link":"https://www.reddit.com/r/simracing/comments/abc/post/?utm_source=x"}]
        self.assertEqual(len(week_observations(rows,"2026-12-21","2026-12-27")),1)

    def test_shared_sources_fill_google_gap(self):
        item = {"title":"Fanatec new release","description":"Fanatec launched a wheel.",
                "pub_date":"2026-12-23T00:00:00Z","source":"Publisher"}
        with patch.object(crawler,"COMPETITOR_QUERIES",{"Fanatec":"Fanatec","Simagic":"Simagic"}), \
             patch.object(crawler,"crawl_shared_feeds",return_value=[item]) as shared, \
             patch.object(crawler,"crawl_google_news",return_value=[]):
            result,summary = crawler.compile_competitor_updates("2026-12-21","2026-12-27")
        shared.assert_called_once()
        self.assertEqual(set(result),{"Fanatec"})
        self.assertEqual(result["Fanatec"][0][2],"Publisher")
        self.assertIn("1/2",summary)

    def test_news_description_not_double_counted_for_analysis(self):
        self.assertEqual(crawler._combined_text({"title":"MOZA great","description":"MOZA great"}),"MOZA great")

    def test_sample_selection_never_repeats_same_observation(self):
        items = [{"title":"MOZA great","source":"A"},{"title":"MOZA excellent","source":"B"}]
        with patch.object(crawler,"analyze_sentiment",return_value=("positive",0.8)):
            samples=crawler._extract_sentiment_samples([],items)
        self.assertEqual(len(samples),2)
        self.assertEqual(len({s["viewpoint"] for s in samples}),2)

if __name__ == "__main__":
    unittest.main()
