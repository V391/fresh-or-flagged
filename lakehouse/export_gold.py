"""Save the result tables and run history from Databricks to one file, which reconcile.py then checks.

usage: export_gold.py <warehouse_id> <job_id> <out.json> [--profile fresh-or-flagged]
Uses the Databricks CLI's own sign-in, so no token is read or stored here.
"""
import argparse
import json
import subprocess
import time
from datetime import datetime, timezone

TABLES = {"age": "gold_age_by_source", "drift": "gold_drift_by_source", "checks": "gold_data_checks"}
LOADS = "select loaded_at, count(*) as readings, count(distinct source_file) as files from bronze_served group by 1 order by 1"
SLO = "select provider, count(*) as windows, sum(int(met)) as windows_met from gold_freshness_slo group by 1 order by 1"


def number(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return value


class Workspace:
    def __init__(self, profile, warehouse, schema):
        self.profile, self.warehouse = profile, warehouse
        self.catalog, self.schema = schema.split(".")

    def api(self, method, path, *more):
        done = subprocess.run(["databricks", "api", method, path, "-p", self.profile, *more],
                              capture_output=True, text=True, encoding="utf-8")
        if done.returncode:
            raise SystemExit(done.stderr)
        return json.loads(done.stdout)

    def sql(self, statement):
        body = {"warehouse_id": self.warehouse, "statement": statement, "wait_timeout": "50s",
                "catalog": self.catalog, "schema": self.schema}
        r = self.api("post", "/api/2.0/sql/statements", "--json", json.dumps(body))
        while r["status"]["state"] in ("PENDING", "RUNNING"):
            time.sleep(2)
            r = self.api("get", f"/api/2.0/sql/statements/{r['statement_id']}")
        if r["status"]["state"] != "SUCCEEDED":
            raise SystemExit(r["status"])
        columns = [c["name"] for c in r["manifest"]["schema"]["columns"]]
        return [dict(zip(columns, map(number, row))) for row in r["result"].get("data_array", [])]

    def runs(self, job_id):
        found = self.api("get", f"/api/2.2/jobs/runs/list?job_id={job_id}&expand_tasks=true").get("runs", [])
        return [{"started_utc": datetime.fromtimestamp(r["start_time"] / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                 "result": r["state"].get("result_state"), "seconds": round(r["run_duration"] / 1000, 1),
                 "task_seconds": {t["task_key"]: t["execution_duration"] / 1000
                                  for t in sorted(r["tasks"], key=lambda t: t["start_time"])}}
                for r in sorted(found, key=lambda r: r["start_time"])]


def main():
    args = argparse.ArgumentParser()
    args.add_argument("warehouse")
    args.add_argument("job")
    args.add_argument("out")
    args.add_argument("--profile", default="fresh-or-flagged")
    args.add_argument("--schema", default="workspace.fresh_or_flagged")
    a = args.parse_args()
    w = Workspace(a.profile, a.warehouse, a.schema)
    out = {name: w.sql(f"select * from {table} order by 1") for name, table in TABLES.items()}
    out.update(loads=w.sql(LOADS), freshness_objective=w.sql(SLO), runs=w.runs(a.job))
    with open(a.out, "w", encoding="utf-8", newline="\n") as f:
        json.dump(out, f, indent=1)
        f.write("\n")


if __name__ == "__main__":
    main()
