"""The price history on Databricks: bronze, silver and gold Delta tables, with a gate that stops bad data before gold.

  ingest  new landing files -> bronze tables. Each file is loaded once, tracked by a streaming checkpoint.
  silver  served prices on the exchange's clock with their age, merged on (symbol, received). Bad rows go to quarantine.
  check   data quality gate. Any failure raises, so the job run fails before gold is touched.
  gold    price age and drift by source and token, and each source scored against a freshness objective.

It runs as four tasks of one job (databricks.yml). tests/test_lakehouse.py runs the same code on local Spark.
The measures match src/analyse.py, which computes them separately in DuckDB.
"""
import argparse
import json

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

SCHEMAS = {
    "served": "symbol STRING, provider STRING, price DOUBLE, received DOUBLE, status INT, updated STRING",
    "quotes": "symbol STRING, at DOUBLE, bid DOUBLE, ask DOUBLE",
    "clock": "at DOUBLE, offset DOUBLE",
}
SLO_SECONDS = 60       # a price should be younger than this
SLO_TARGET_PCT = 99.0  # for this share of readings
FEED_ALIVE_SECONDS = 10


def asof(left, right, left_time, right_time, keys=()):
    """Give every left row the latest right row at or before it. Right columns must not clash with left ones."""
    keys = list(keys)
    values = [c for c in right.columns if c not in keys and c != right_time]
    payload = F.struct(F.col(right_time).alias("_t"), *values)
    r = right.select(*keys, F.col(right_time).alias("_time"), F.lit(0).alias("_side"), payload.alias("_right"))
    l = left.select(*keys, F.col(left_time).alias("_time"), F.lit(1).alias("_side"),
                    F.struct(*left.columns).alias("_left"))
    window = (Window.partitionBy(*(keys or [F.lit(0)])).orderBy("_time", "_side")
              .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    both = r.unionByName(l, allowMissingColumns=True).withColumn("_match", F.last("_right", ignorenulls=True).over(window))
    return both.where("_side = 1").select(
        "_left.*", F.col("_match._t").alias(f"{right_time}_matched"), *[F.col(f"_match.{v}").alias(v) for v in values])


class Pipeline:
    def __init__(self, spark, schema, landing, checkpoints, reader="cloudFiles"):
        self.spark, self.schema, self.landing = spark, schema, landing
        self.checkpoints, self.reader = checkpoints, reader

    def name(self, table):
        return f"{self.schema}.{table}"

    def table(self, table):
        return self.spark.read.table(self.name(table))

    def save(self, df, table):
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(self.name(table))

    def ingest(self):
        for source, schema in SCHEMAS.items():
            stream = self.spark.readStream.format(self.reader).schema(schema)
            if self.reader == "cloudFiles":
                stream = stream.option("cloudFiles.format", "json")
            (stream.load(f"{self.landing}/{source}")
             .withColumn("source_file", F.col("_metadata.file_path")).withColumn("loaded_at", F.current_timestamp())
             .writeStream.format("delta").option("checkpointLocation", f"{self.checkpoints}/{source}")
             .trigger(availableNow=True).toTable(self.name(f"bronze_{source}")).awaitTermination())

    def silver(self):
        clock = self.table("bronze_clock").select("at", "offset")
        served = self.table("bronze_served").select(
            "symbol", "provider", "price", "received", "status", "updated",
            F.expr("try_cast(updated as timestamp)").cast("double").alias("updated_t"))
        reason = (F.when(F.coalesce("status", F.lit(0)) != 200, "request failed")
                  .when(F.coalesce("price", F.lit(0.0)) <= 0, "no price")
                  .when(F.col("updated_t").isNull(), "no update time"))
        self.save(served.withColumn("reason", reason).where("reason is not null"), "silver_quarantine")
        aged = (asof(served.where(reason.isNull()), clock, "received", "at")
                .where("offset is not null")
                .withColumn("t", F.col("received") + F.col("offset"))
                .withColumn("age_seconds", F.greatest(F.lit(0.0), F.col("t") - F.col("updated_t")))
                .select("symbol", "provider", "price", "received", "updated_t", "t", "age_seconds")
                .dropDuplicates(["symbol", "received"]))
        aged.createOrReplaceTempView("incoming_served")
        self.spark.sql(f"""create table if not exists {self.name('silver_served')} (symbol string, provider string,
            price double, received double, updated_t double, t double, age_seconds double) using delta""")
        # A replayed run changes nothing: a reading already stored is matched, never added twice.
        self.spark.sql(f"""merge into {self.name('silver_served')} s using incoming_served i
            on s.symbol = i.symbol and s.received = i.received
            when not matched then insert *""")
        offset = clock.agg(F.expr("percentile(offset, 0.5)").alias("typical_offset"))
        self.save(self.table("bronze_quotes").where("bid > 0 and ask > 0").crossJoin(F.broadcast(offset))
                  .select("symbol", (F.col("at") + F.col("typical_offset")).alias("quote_t"),
                          ((F.col("bid") + F.col("ask")) / 2).alias("mid")), "silver_quotes")

    def gold(self):
        served = self.table("silver_served")
        age = [F.count("*").alias("readings"), F.expr("round(percentile(age_seconds, 0.5), 1)").alias("median_age_s"),
               F.expr("round(percentile(age_seconds, 0.95), 1)").alias("p95_age_s"),
               F.round(F.max("age_seconds"), 1).alias("max_age_s"),
               F.expr(f"round(100 * avg(int(age_seconds > {SLO_SECONDS})), 2)").alias("pct_older_than_60s")]
        self.save(served.groupBy("provider").agg(F.countDistinct("symbol").alias("tokens"), *age), "gold_age_by_source")
        self.save(served.groupBy("symbol", "provider").agg(*age), "gold_age_by_token")
        self.save(served.groupBy("provider", F.window(F.timestamp_seconds("t"), "5 minutes").alias("w")).agg(
            F.count("*").alias("readings"),
            F.expr(f"round(100 * avg(int(age_seconds <= {SLO_SECONDS})), 2)").alias("pct_fresh"))
            .select("provider", F.col("w.start").alias("window_start"), "readings", "pct_fresh",
                    F.lit(SLO_TARGET_PCT).alias("target_pct"), (F.col("pct_fresh") >= SLO_TARGET_PCT).alias("met")),
            "gold_freshness_slo")

        quotes = self.table("silver_quotes")
        usd = quotes.where("symbol = 'USDC'").select(F.col("quote_t").alias("usd_t"), (1 / F.col("mid")).alias("usd_per_usdt"))
        alive = quotes.where("symbol = 'BTC'").select(F.col("quote_t").alias("alive_t"), F.lit(1).alias("alive"))
        now = quotes.select("symbol", F.col("quote_t").alias("now_t"), F.col("mid").alias("mid_now"))
        then = quotes.select("symbol", F.col("quote_t").alias("then_t"), F.col("mid").alias("mid_then"))
        priced = asof(served, now, "t", "now_t", ["symbol"])
        priced = asof(priced, then, "updated_t", "then_t", ["symbol"])
        priced = asof(asof(priced, usd, "t", "usd_t"), alive, "t", "alive_t")
        # The exchange sends nothing while a quiet token does not move, so a quote stands while the feed is alive.
        gaps = priced.where(f"mid_now is not null and usd_per_usdt is not null and t - alive_t_matched < {FEED_ALIVE_SECONDS}"
                            ).select("symbol", "provider", "t", "age_seconds",
                                     ((F.col("price") / (F.col("mid_now") * F.col("usd_per_usdt")) - 1) * 1e4).alias("gap_bps"),
                                     ((F.col("mid_now") / F.col("mid_then") - 1) * 1e4).alias("drift_bps"))
        self.save(gaps, "gold_gaps")
        self.save(self.table("gold_gaps").groupBy("provider").agg(
            F.count("*").alias("readings"),
            F.expr("round(percentile(abs(gap_bps), 0.5), 1)").alias("median_gap_bps"),
            F.expr("round(percentile(abs(drift_bps), 0.5), 1)").alias("median_drift_bps"),
            F.expr("round(percentile(abs(drift_bps), 0.95), 1)").alias("p95_drift_bps")), "gold_drift_by_source")

    def checks(self):
        served, bronze = self.table("silver_served"), self.table("bronze_served")
        first_clock = self.table("bronze_clock").agg(F.min("at")).first()[0]
        good = bronze.where("status = 200 and price > 0 and try_cast(updated as timestamp) is not null")
        expected = good.where(F.col("received") >= first_clock).select("symbol", "received").distinct().count()
        total, bad = bronze.count(), self.table("silver_quarantine").count()
        found = {
            "every good reading reached silver": served.count() == expected and expected > 0,
            "no reading stored twice": served.count() == served.select("symbol", "received").distinct().count(),
            "every reading is in good or quarantine": good.count() + bad == total,
            "under 5% of readings quarantined": bad <= 0.05 * total,
            "every token has one source": served.select("symbol", "provider").distinct().count()
            == served.select("symbol").distinct().count(),
        }
        return [{"check": name, "passed": bool(passed)} for name, passed in found.items()]

    def check(self):
        results = self.checks()
        self.save(self.spark.createDataFrame(results, "check STRING, passed BOOLEAN")
                  .withColumn("checked_at", F.current_timestamp()), "gold_data_checks")
        print(json.dumps(results, indent=1))
        failed = [r["check"] for r in results if not r["passed"]]
        if failed:
            raise RuntimeError(f"data quality gate failed: {failed}")


def main():
    args = argparse.ArgumentParser()
    args.add_argument("step", choices=["ingest", "silver", "gold", "check"])
    args.add_argument("--schema", required=True)
    args.add_argument("--landing", required=True)
    args.add_argument("--checkpoints", required=True)
    a = args.parse_args()
    spark = SparkSession.builder.getOrCreate()
    getattr(Pipeline(spark, a.schema, a.landing, a.checkpoints), a.step)()


if __name__ == "__main__":
    main()
