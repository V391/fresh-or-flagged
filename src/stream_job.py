"""Spark Structured Streaming: Kafka to Delta history, latest price to Redis, bad events to a dead letter topic."""
import json
import os
import time

import redis
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from contract_ddl import DEAD_LETTER_TOPIC, EVENT_DDL, SCHEMA_VERSION, TOPIC

KAFKA = os.environ.get("KAFKA", "kafka:9092")
LAKE = os.environ.get("LAKE", "/lake")
RETRY_SECONDS = 120

# Write only when the event is newer, so a replayed batch can never put an old price back.
SET_IF_NEWER = """
local current = redis.call('HGET', KEYS[1], 'confirmed_at_ms')
if current and tonumber(current) >= tonumber(ARGV[1]) then return 0 end
redis.call('HSET', KEYS[1], 'confirmed_at_ms', ARGV[1], 'record', ARGV[2])
return 1
"""


def write_latest(batch, _batch_id):
    # A one second batch is a few hundred rows, so picking the newest here is quicker than a Spark shuffle.
    newest = {}
    for row in batch.where("kind <> 'trade'").select(
            "symbol", "price", "bid", "ask", "source", "exchange_time_ms", "confirmed_at_ms",
            "clock_offset_ms").collect():
        if row.symbol not in newest or row.confirmed_at_ms > newest[row.symbol].confirmed_at_ms:
            newest[row.symbol] = row
    if not newest:
        return
    deadline = time.time() + RETRY_SECONDS
    while True:
        try:
            client = redis.Redis(host=os.environ.get("REDIS", "redis"), socket_timeout=2, socket_connect_timeout=2)
            pipe = client.pipeline(transaction=False)
            for row in newest.values():
                record = row.asDict()
                pipe.eval(SET_IF_NEWER, 1, f"price:{row.symbol}", record["confirmed_at_ms"], json.dumps(record))
            pipe.execute()
            return
        except redis.RedisError as error:
            if time.time() > deadline:
                raise
            print("redis unavailable, retrying", repr(error)[:200], flush=True)
            time.sleep(1)


def main():
    spark = SparkSession.builder.appName("fresh-or-flagged").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    raw = (
        spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("subscribe", TOPIC)
        .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", 200000)
        .option("failOnDataLoss", "false").load()
        .select(F.col("value").cast("string").alias("raw"), F.col("timestamp").alias("kafka_time"))
        .withColumn("e", F.from_json("raw", EVENT_DDL))
    )
    ok = F.coalesce(
        (F.col("e.schema_version") == SCHEMA_VERSION) & F.col("e.event_id").isNotNull()
        & F.col("e.symbol").isNotNull() & (F.col("e.price") > 0) & (F.col("e.exchange_time_ms") > 0)
        & (F.col("e.confirmed_at_ms") > 0),
        F.lit(False),
    )
    events = (
        raw.where(ok).select("e.*", "kafka_time")
        .withColumn("event_time", F.timestamp_millis("exchange_time_ms"))
        .withColumn("event_date", F.to_date("event_time"))
    )
    # Each query gets its own share of the CPU, so writing history cannot hold up the latest price.
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "history")
    (events.where("kind <> 'heartbeat'").withWatermark("event_time", "2 minutes").dropDuplicatesWithinWatermark(["event_id"])
     .writeStream.format("delta").partitionBy("event_date").queryName("history")
     .option("checkpointLocation", f"{LAKE}/checkpoints/history")
     .trigger(processingTime="20 seconds").start(f"{LAKE}/price_history"))
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "latest")
    (events.writeStream.foreachBatch(write_latest).queryName("latest")
     .option("checkpointLocation", f"{LAKE}/checkpoints/latest").trigger(processingTime="1 second").start())
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "dead_letter")
    (raw.where(~ok).select(F.to_json(F.struct(F.lit("failed contract").alias("error"), "raw")).alias("value"))
     .writeStream.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("topic", DEAD_LETTER_TOPIC)
     .queryName("dead_letter").option("checkpointLocation", f"{LAKE}/checkpoints/dead_letter")
     .trigger(processingTime="10 seconds").start())
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
