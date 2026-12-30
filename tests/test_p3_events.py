"""Regressions for conservative news deduplication and evidence quality."""
import sys
from pathlib import Path
import unittest
from unittest.mock import patch
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import crawler
from observations import combined_text, cluster_news_events, week_observations, title_key

WEEK = ("2026-12-21", "2026-12-27")

def news(title, source="Publisher", description="", link="https://publisher.example/item", date="2026-12-24"):
    return {"title": title, "source": source, "description": description,
            "link": link, "pub_date": date + "T00:00:00Z"}

class EventQuality(unittest.TestCase):
    def test_repeated_html_title_and_publisher_do_not_inflate_text(self):
        row = news("8BitDo Ultimate 3C+ ships - Example Media", "Example Media",
                   "8BitDo Ultimate 3C+ ships&amp;nbsp;&amp;nbsp;Example Media")
        self.assertEqual(combined_text(row), "8BitDo Ultimate 3C+ ships")
        row["description"] = "8BitDo Ultimate 3C+ ships Additional launch details."
        self.assertEqual(combined_text(row), "8BitDo Ultimate 3C+ ships Additional launch details.")

    def test_publisher_suffix_does_not_change_internal_dash(self):
        row = news("PXN model – Review - Wolf Media", "Wolf Media",
                   "PXN model – Review &amp;nbsp; Wolf Media")
        self.assertEqual(combined_text(row), "PXN model – Review")

    def test_same_release_cross_headlines_and_sources(self):
        a = news("8BitDo Ultimate 3C+ Controllers Start Shipping in Europe on January 15 - A",
                 "A", link="https://news.google.com/rss/articles/1")
        b = news("8BitDo Ultimate 3C+ Range Goes on Sale in Europe on January 15, 2027",
                 "B", "Release details", "https://b.example/1")
        events = cluster_news_events([a, b])
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0], (b, "A / B"))

    def test_different_models_regions_dates_editions_are_not_merged(self):
        titles = [
            "8BitDo Ultimate 3C+ range goes on sale in Europe on January 15, 2027",
            "8BitDo Ultimate 3C range goes on sale in Europe on January 15, 2027",
            "8BitDo Ultimate 3C+ range goes on sale in Japan on January 15, 2027",
            "8BitDo Ultimate 3C+ range goes on sale in Europe on January 16, 2027",
            "8BitDo Ultimate 3C+ Pink range goes on sale in Europe on January 15, 2027",
            "8BitDo Ultimate 3C+ range goes on sale in Europe on January 15, 2028",
        ]
        items = [news(t, str(i), link=f"https://example.com/{i}") for i, t in enumerate(titles)]
        self.assertNotEqual(title_key(items[0]), title_key(items[1]))
        self.assertEqual(len(cluster_news_events(items)), len(items))

    def test_gt7_event_and_car_conflict(self):
        a = news("Gran Turismo 7 offers free Ferrari 499P to all players", "A",
                 "Thrustmaster time trial at Le Mans.")
        b = news("Gran Turismo 7 free Ferrari for players", "B",
                 "Thrustmaster time trial at Le Mans.")
        c = news("Gran Turismo 7 offers free Ferrari 296 GT3", "C",
                 "Thrustmaster time trial at Le Mans.")
        self.assertEqual(len(cluster_news_events([a, b])), 1)
        self.assertEqual(len(cluster_news_events([a, b, c])), 2)
        b["description"] = "Thrustmaster time trial at Spa."
        self.assertEqual(len(cluster_news_events([a, b])), 2)

    def test_distinct_reviews_and_variant_announcements(self):
        items = [news(t, str(i), link=f"https://example.com/{i}") for i, t in enumerate([
            "GameSir launches G7 Pro Pink",
            "GameSir launches Like a Dragon G7 Pro",
            "GameSir G7 Pro review from a controller enthusiast",
            "GameSir G7 Pro testing and comparison",
        ])]
        self.assertEqual(len(cluster_news_events(items)), 4)

    def test_exact_title_prefers_direct_publisher_and_valid_week(self):
        a = news("MOZA excellent - A", "A", "MOZA excellent A", "https://news.google.com/rss/articles/1")
        b = news("MOZA excellent", "A", "Details", "https://a.example/item")
        c = news("MOZA unrelated", "B", date="2026-12-29")
        self.assertEqual(week_observations([a,b,c], *WEEK), [b])

    def test_event_clustering_happens_before_cap_and_shape_unchanged(self):
        a = news("8BitDo Ultimate 3C+ controllers start shipping in Europe on January 15",
                 "A", link="https://a.example/1", date="2026-12-27")
        b = news("8BitDo Ultimate 3C+ range goes on sale in Europe on January 15, 2027",
                 "B", link="https://b.example/1", date="2026-12-26")
        items = [a,b]+[news(f"8BitDo independent product {i}", "A", link=f"https://a.example/{i}", date="2026-12-25") for i in (2,3,4)]
        with patch.object(crawler,"COMPETITOR_QUERIES",{"8BitDo":"8BitDo"}), \
             patch.object(crawler,"crawl_shared_feeds",return_value=items), \
             patch.object(crawler,"crawl_google_news",return_value=[]):
            result, summary = crawler.compile_competitor_updates(*WEEK)
        self.assertEqual(len(result["8BitDo"]), 4)
        self.assertTrue(all(len(row)==4 for row in result["8BitDo"]))
        self.assertEqual(result["8BitDo"][0][2], "A / B")
        self.assertEqual(result["8BitDo"][0][0], "product_change")
        self.assertIn("并非用户或全网情绪调查", summary)

if __name__ == "__main__":
    unittest.main()
