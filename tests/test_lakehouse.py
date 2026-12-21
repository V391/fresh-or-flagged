"""The Databricks pipeline on local Spark. Runs in docker/lakehouse.Dockerfile; skipped where Spark is not installed."""
import json
import sys
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
sys.path.insert(0, str(Path(__file__).parent.parent / "lakehouse"))

from pyspark.sql import SparkSession  # noqa: E402

from pipeline import Pipeline, asof  # noqa: E402

T0 = 1_800_000_000.0
OFFSET = 2.0


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    return (SparkSession.builder.master("local[4]").config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("wh")))
            .config("spark.ui.enabled", "false").getOrCreate())


def iso(t):
    from datetime import datetime, timezone
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def land(folder, name, source, rows):
    (folder / source).mkdir(parents=True, exist_ok=True)
    (folder / source / f"{name}.json").write_text("\n".join(map(json.dumps, rows)) + "\n")


def reading(symbol, received, age, price=100.0, provider="slow", status=200):
    return {"symbol": symbol, "provider": provider, "price": price, "received": received, "status": status,
            "updated": iso(received + OFFSET - age)}


def quotes(start, price):
    return [{"symbol": s, "at": start + i, "bid": p, "ask": p} for i in range(5)
            for s, p in (("BTC", 100.0), ("USDC", 1.0), ("ZRX", price))]


@pytest.fixture()
def lake(spark, tmp_path, request):
    schema = "t_" + request.node.name[-40:].replace("[", "_").replace("]", "")
    spark.sql(f"create schema {schema}")
    landing = tmp_path / "landing"
    land(landing, "1", "clock", [{"at": T0 - 1, "offset": OFFSET}])
    land(landing, "1", "quotes", quotes(T0, 100.0))
    land(landing, "1", "served", [reading("BTC", T0 + 5, 4, provider="fast"), reading("ZRX", T0 + 5, 4)])
    yield Pipeline(spark, schema, str(landing), str(tmp_path / "cp"), reader="json"), landing
    spark.sql(f"drop schema {schema} cascade")


def run(p):
    for step in (p.ingest, p.silver, p.gold, p.check):
        step()


def test_asof_takes_latest_at_or_before(spark):
    left = spark.createDataFrame([("a", 5.0), ("a", 0.5), ("b", 9.0)], "k STRING, t DOUBLE")
    right = spark.createDataFrame([("a", 1.0, 1), ("a", 5.0, 2), ("a", 6.0, 3)], "k STRING, rt DOUBLE, v INT")
    assert {(r.k, r.t): r.v for r in asof(left, right, "t", "rt", ["k"]).collect()} == {
        ("a", 5.0): 2, ("a", 0.5): None, ("b", 9.0): None}


def test_age_is_on_the_exchange_clock_and_drift_is_market_movement(lake):
    p, landing = lake
    # The market moves 1% after the update, and the old price is served 100 seconds later.
    land(landing, "2", "quotes", quotes(T0 + 100, 101.0))
    land(landing, "2", "served", [reading("ZRX", T0 + 105, 102)])
    run(p)
    ages = {(r.symbol, r.received): r.age_seconds for r in p.table("silver_served").collect()}
    assert ages[("ZRX", T0 + 105)] == pytest.approx(102, abs=0.01)
    worst = p.table("gold_gaps").orderBy("t", ascending=False).first()
    assert worst.drift_bps == pytest.approx(100, abs=0.1)
    met = {(r.provider, r.pct_fresh): r.met for r in p.table("gold_freshness_slo").collect()}
    assert met == {("fast", 100.0): True, ("slow", 50.0): False}


def test_second_run_loads_only_new_files_and_replay_adds_nothing(lake):
    p, landing = lake
    run(p)
    run(p)
    assert p.table("silver_served").count() == 2 == p.table("bronze_served").count()
    land(landing, "2", "served", [reading("ZRX", T0 + 8, 7)])
    run(p)
    assert p.table("silver_served").count() == 3 == p.table("bronze_served").count()


def test_bad_rows_are_quarantined_and_too_many_fail_the_job(lake):
    p, landing = lake
    land(landing, "2", "served", [reading("ZRX", T0 + 6, 5, status=500), reading("ZRX", T0 + 7, 5, price=None)])
    with pytest.raises(RuntimeError, match="under 5%"):
        run(p)
    assert {r.reason for r in p.table("silver_quarantine").collect()} == {"request failed", "no price"}
    assert p.table("silver_served").count() == 2
