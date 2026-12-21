"""The one rule for how old a price is and whether it may be served as fresh."""
import os

STALE_AFTER_MS = int(os.environ.get("STALE_AFTER_MS", "10000"))


def age_ms(confirmed_at_ms, local_now_ms, clock_offset_ms=0):
    """Age on the exchange's clock, so a slow local clock cannot make a price look younger."""
    return max(0, int(local_now_ms + clock_offset_ms - confirmed_at_ms))


def describe(record, local_now_ms, served_from, stale_after_ms=STALE_AFTER_MS):
    age = age_ms(record["confirmed_at_ms"], local_now_ms, record.get("clock_offset_ms", 0))
    return {
        "symbol": record["symbol"],
        "price": record["price"],
        "currency": "USDT",
        "source": record["source"],
        "price_changed_ms": record["exchange_time_ms"],
        "price_confirmed_ms": record["confirmed_at_ms"],
        "age_ms": age,
        "stale": age > stale_after_ms,
        "stale_after_ms": stale_after_ms,
        "served_from": served_from,
    }
