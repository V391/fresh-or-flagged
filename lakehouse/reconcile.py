"""Compare the pipeline's gold tables with results/price_lag.json, which DuckDB computed from the same recordings.

usage: reconcile.py <gold.json>, a file holding {"age": [rows of gold_age_by_source], "drift": [rows of gold_drift_by_source]}
"""
import json
import sys
from pathlib import Path

PUBLISHED = json.loads((Path(__file__).parent.parent / "results" / "price_lag.json").read_text())
TOLERANCE = {"readings": 0, "tokens": 0, "median_age_s": 0.1, "p95_age_s": 0.1, "max_age_s": 0.1,
             "pct_older_than_60s": 0.01, "median_gap_bps": 0.1, "median_drift_bps": 0.1, "p95_drift_bps": 0.1}


def compare(gold):
    out = []
    for key, published in (("age", "age_by_provider"), ("drift", "gap_by_provider")):
        ours = {r["provider"]: r for r in gold[key]}
        for row in PUBLISHED[published]:
            for column, value in row.items():
                if column in TOLERANCE and column in ours[row["provider"]]:
                    got = float(ours[row["provider"]][column])
                    out.append({"source": row["provider"], "measure": f"{key}.{column}", "published": value, "lakehouse": got,
                                "match": abs(got - value) <= TOLERANCE[column] + 1e-9})
    return out


if __name__ == "__main__":
    rows = compare(json.loads(Path(sys.argv[1]).read_text(encoding="utf-8-sig")))
    for r in rows:
        print("ok  " if r["match"] else "DIFF", r["source"], r["measure"], r["published"], r["lakehouse"])
    print(sum(r["match"] for r in rows), "of", len(rows), "match")
    sys.exit(0 if all(r["match"] for r in rows) else 1)
