"""The price event as Spark reads it. tests/test_core.py keeps it equal to contract.PriceEvent."""
SCHEMA_VERSION = 1
TOPIC = "prices.v1"
DEAD_LETTER_TOPIC = "prices.dead-letter"
EVENT_DDL = (
    "schema_version INT, event_id STRING, symbol STRING, source STRING, kind STRING, price DOUBLE, "
    "bid DOUBLE, ask DOUBLE, exchange_time_ms BIGINT, confirmed_at_ms BIGINT, produced_at_ms BIGINT, clock_offset_ms BIGINT"
)
