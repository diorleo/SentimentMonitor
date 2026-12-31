"""Recovery rejects duplicate or inconsistent evidence, merges new brands only."""
import os
import tempfile
import unittest
from pathlib import Path
from scripts.merge_verified_week import merge_new_brands

# The main regression suite shares the same isolated app instance.
from test_regression import app, REPORT


class IncrementalRecovery(unittest.TestCase):
    def setUp(self):
        self.week = {"week_start": "2026-12-21", "week_end": "2026-12-27", "summary": "baseline",
                     "data_source": "real", "counts": {"Fanatec": 2},
                     "data": {"Fanatec": [["product_change", "one", "RSS", "neutral"]]}}
        self.new = {**self.week, "summary": "new partial", "counts": {"Flydigi": 1, "Unknown": 0},
                    "data": {"Flydigi": [["product_change", "two", "RSS", "positive"]]}}

    def test_disjoint_merge_is_lossless_and_idempotent(self):
        result = merge_new_brands(self.week, self.new)
        self.assertEqual(result["counts"], {"Fanatec": 2, "Flydigi": 1})
        self.assertEqual(result["data"]["Fanatec"], self.week["data"]["Fanatec"])
        self.assertIn("Flydigi", result["summary"])
        self.assertEqual(merge_new_brands(result, self.new), result)
        self.assertEqual(self.week["counts"], {"Fanatec": 2})

    def test_conflicting_existing_brand_refused(self):
        with self.assertRaisesRegex(ValueError, "conflicting brand"):
            merge_new_brands(self.week, {**self.week, "counts": {"Fanatec": 9}})

    def test_checkpoint_validation_rejects_bad_counts_and_duplicates(self):
        app._validate_history_entries([], [self.week])
        with self.assertRaisesRegex(ValueError, "covering its updates"):
            app._validate_history_entries([], [{**self.week, "counts": {"Fanatec": 0}}])
        with self.assertRaisesRegex(ValueError, "Duplicate competitor updates"):
            app._validate_history_entries([], [{**self.week, "data": {"Fanatec": self.week["data"]["Fanatec"] * 2}}])
        with self.assertRaisesRegex(ValueError, "Duplicate ledger"):
            app._validate_history_entries([], [self.week, self.week])
        with self.assertRaisesRegex(ValueError, "Duplicate ledger"):
            app._validate_history_entries([REPORT, REPORT], [])


if __name__ == "__main__":
    unittest.main()
