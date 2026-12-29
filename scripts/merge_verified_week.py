"""Build a new private rehydration ledger from a verified API week archive.

Never replace the original ledger or a conflicting existing week. Keep the
output outside the public repository. Archives are data; no extracted code runs.
"""
import argparse
import copy
from datetime import date, timedelta
import hashlib
import json
import os
from pathlib import Path
import tempfile
import zipfile

MAX_BYTES = 16 * 1024 * 1024
DETAIL_FIELDS = {"topics": ("rank", "topic", "summary"), "risks": ("level", "content", "source"),
                 "sentiments": ("sentiment", "viewpoint", "source"), "actions": ("action_text",)}
REPORT_FIELDS = ("week_start", "week_end", "overall_summary", "mention_count", "mention_change",
                 "positive_pct", "neutral_pct", "negative_pct", "data_source", "sources")
UPDATE_FIELDS = ("category", "content", "source", "sentiment")


def merge_week(base, archive):
    with open(base, encoding="utf-8") as f:
        ledger = json.load(f)
    if not isinstance(ledger, dict) or any(not isinstance(ledger.get(k), dict) for k in ("reports", "competitors")):
        raise ValueError("Expected a week-keyed history ledger")
    with zipfile.ZipFile(archive) as z:
        expected = {"report.json", "summary.json", "competitors.json", "MANIFEST.json"}
        infos = z.infolist()
        if len(infos) != len(expected) or set(z.namelist()) != expected or sum(i.file_size for i in infos) > MAX_BYTES:
            raise ValueError("Unexpected or oversized archive")
        manifest = json.loads(z.read("MANIFEST.json"))
        if set(manifest["files"]) != expected - {"MANIFEST.json"}:
            raise ValueError("Incomplete manifest")
        for name, digest in manifest["files"].items():
            if hashlib.sha256(z.read(name)).hexdigest() != digest:
                raise ValueError(f"Checksum mismatch: {name}")
        detail, summary, competitors = (json.loads(z.read(n)) for n in ("report.json", "summary.json", "competitors.json"))
    ws, we = manifest["week_start"], manifest["week_end"]
    start, end = date.fromisoformat(ws), date.fromisoformat(we)
    if start.weekday() != 0 or end - start != timedelta(days=6):
        raise ValueError("Invalid reporting week")
    report = {k: detail["report"][k] for k in REPORT_FIELDS}
    if (report["week_start"], report["week_end"]) != (ws, we) or (summary["week_start"], summary["week_end"]) != (ws, we):
        raise ValueError("Report/summary week mismatch")
    if report["data_source"] != "real" or report["mention_count"] != manifest["moza_report_mentions"]:
        raise ValueError("Report provenance or count mismatch")
    for section, fields in DETAIL_FIELDS.items():
        report[section] = [{k: item[k] for k in fields} for item in detail[section]]
    comp = {"week_start": ws, "week_end": we, "summary": summary["summary"], "data_source": "real",
            "counts": {}, "data": {}}
    names = set()
    for item in competitors:
        name = item["name"]
        if name in names or (item["week_start"], item["week_end"]) != (ws, we):
            raise ValueError("Duplicate competitor or wrong week")
        names.add(name)
        count, updates = item["mention_count"], item["updates"]
        if isinstance(count, bool) or not isinstance(count, int) or count < len(updates):
            raise ValueError("Invalid competitor count")
        # The detail API defaults missing brands to zero. Do not create
        # artificial zero-observation trend rows for uncovered brands.
        if count or updates:
            comp["counts"][name] = count
            comp["data"][name] = [[u[k] for k in UPDATE_FIELDS] for u in updates]
    if sum(len(v) for v in comp["data"].values()) != manifest["competitor_updates"]:
        raise ValueError("Competitor detail count mismatch")
    result = copy.deepcopy(ledger)
    for section, row in (("reports", report), ("competitors", comp)):
        previous = result[section].get(ws)
        if previous is not None and previous != row:
            raise ValueError(f"Refusing to replace a conflicting {section} week: {ws}")
        result[section][ws] = row
    return result


def write_new(path, ledger):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".ledger-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(ledger, f, ensure_ascii=False, indent=2)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.link(tmp, path)
    finally:
        Path(tmp).unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True)
    parser.add_argument("--archive", required=True)
    parser.add_argument("--destination", required=True)
    args = parser.parse_args()
    result = merge_week(args.base, args.archive)
    write_new(args.destination, result)
    print(f"Verified ledger: {len(result['reports'])} report weeks; {len(result['competitors'])} competitor weeks")


if __name__ == "__main__":
    main()
