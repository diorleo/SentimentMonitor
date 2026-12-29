"""Recovery merge cannot replace history, invent zero counts, or accept altered files."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
import zipfile
from scripts.merge_verified_week import merge_week, write_new

WS, WE = "2026-12-21", "2026-12-27"


class TestPrivateRecovery(unittest.TestCase):
    def test_week_merge_integrity_and_conflict(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            base, archive, target = (root / name for name in ("base.json", "week.zip", "out.json"))
            base.write_text(json.dumps({"reports": {}, "competitors": {}}))
            detail = {"report": {"week_start": WS, "week_end": WE, "overall_summary": "sample",
                      "mention_count": 1, "mention_change": 0, "positive_pct": 0, "neutral_pct": 100,
                      "negative_pct": 0, "data_source": "real", "sources": {"RSS": 1}},
                      "topics": [], "risks": [], "sentiments": [], "actions": []}
            comp = [{"name":"Fanatec","week_start":WS,"week_end":WE,"mention_count":1,
                     "updates":[{"category":"product_change","content":"sample","source":"RSS","sentiment":"neutral"}]},
                    {"name":"Uncovered","week_start":WS,"week_end":WE,"mention_count":0,"updates":[]}]
            files = {"report.json":json.dumps(detail).encode(), "competitors.json":json.dumps(comp).encode(),
                     "summary.json":json.dumps({"week_start":WS,"week_end":WE,"summary":"sample"}).encode()}
            manifest = {"week_start":WS,"week_end":WE,"moza_report_mentions":1,"competitor_updates":1,
                        "files":{k:hashlib.sha256(v).hexdigest() for k,v in files.items()}}
            def pack():
                with zipfile.ZipFile(archive,"w") as z:
                    for k,v in files.items(): z.writestr(k,v)
                    z.writestr("MANIFEST.json", json.dumps(manifest))
            pack()
            merged = merge_week(base,archive)
            self.assertEqual(merged["competitors"][WS]["counts"], {"Fanatec":1})
            write_new(target,merged)
            self.assertEqual(merge_week(target,archive), merged)
            with self.assertRaises(FileExistsError):
                write_new(target,merged)
            changed = json.loads(target.read_text())
            changed["reports"][WS]["overall_summary"] = "conflicting"
            base.write_text(json.dumps(changed))
            with self.assertRaisesRegex(ValueError,"conflicting"):
                merge_week(base,archive)
            files["report.json"] += b" "
            pack()
            with self.assertRaisesRegex(ValueError,"Checksum"):
                merge_week(target,archive)


if __name__ == "__main__":
    unittest.main()
