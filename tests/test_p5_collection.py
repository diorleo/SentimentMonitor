"""Coverage extension does not weaken brand/calendar validation."""
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import crawler


class BroaderEvidence(unittest.TestCase):
    def test_exact_model_requires_controller_context(self):
        self.assertTrue(crawler.matches_competitor('Flydigi', {'title': 'APEX 6 Pro ZZZ Edition: a cute controller'}))
        for title in ('APEX 6 Pro laptop review', 'APEX 6 controller review', 'APEX 6 Pro phone release'):
            self.assertFalse(crawler.matches_competitor('Flydigi', {'title': title}))
        self.assertFalse(crawler.matches_competitor('GameSir', {'title': 'APEX 6 Pro controller'}))

    def test_public_controller_feed_excludes_unrelated_headline(self):
        response = Mock()
        response.content = b'<rss><channel><item><title>GameSir new controller</title><link>https://example.org/one</link></item><item><title>Notebook PC price</title></item></channel></rss>'
        with patch.object(crawler, 'SIM_RACING_FEEDS', {}), patch.object(crawler, 'CONTROLLER_FEEDS', {'Example': 'https://example.org/rss'}), patch.object(crawler.requests, 'get', return_value=response):
            rows = crawler.crawl_shared_feeds()
        self.assertEqual([r['title'] for r in rows], ['GameSir new controller'])

    def test_model_alias_still_needs_exact_week(self):
        item = {'title': 'APEX 6 Pro controller review', 'source': 'Publisher', 'pub_date': '2026-12-28T00:00:00Z', 'link': 'https://example.org/1'}
        with patch.object(crawler, 'COMPETITOR_QUERIES', {'Flydigi': 'Flydigi controller'}), patch.object(crawler, 'crawl_shared_feeds', return_value=[item]), patch.object(crawler, 'crawl_google_news', return_value=[]):
            data, _ = crawler.compile_competitor_updates('2026-12-21','2026-12-27')
        self.assertIsNone(data)


if __name__ == '__main__':
    unittest.main()
