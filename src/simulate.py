"""What would the delays measured on Trust Wallet's API cost if a token moved 15% in an hour?

This is a simulation. The delays are real (data/trust_wallet) and are replayed over two kinds of price path:
  steady    a straight 15% fall over one hour
  real      past hours in which the same token moved 15% or more on the exchange (one minute prices)
The served price at any second is the market price at the moment of the last update. Nothing else is modelled.
A token may be updated more often when it moves fast, so results are repeated with delays 2, 5 and 10 times shorter.
"""
import gzip
import http.client
import json
import os
import statistics
import threading
import time
from bisect import bisect_right
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb

import analyse
from tokens import PAIRS

HOST = "data-api.binance.vision"
MOVE, HOUR, STEP = 0.15, 3600, 10
SPEEDUPS = (1, 2, 5, 10)
STABLE = {"USDC", "USDT", "DAI"}
RESULTS = Path(os.environ.get("RESULTS_DIR", "results"))
CACHE = Path(analyse.DATA) / "klines"
local = threading.local()


def klines(pair, interval, start_ms, limit=1000):
    """Past prices, kept in data/klines so a rerun downloads nothing. One open connection per thread."""
    saved = CACHE / f"{pair}-{interval}-{int(start_ms)}-{limit}.json"
    if saved.exists():
        return json.loads(saved.read_text())
    path = f"/api/v3/klines?symbol={pair}&interval={interval}&startTime={int(start_ms)}&limit={limit}"
    for attempt in range(4):
        try:
            if not hasattr(local, "connection"):
                local.connection = http.client.HTTPSConnection(HOST, timeout=15)
            local.connection.request("GET", path, headers={"Accept-Encoding": "gzip"})
            response = local.connection.getresponse()
            body = response.read()
            if response.status != 200:
                raise OSError(f"status {response.status}")
            break
        except (OSError, http.client.HTTPException):
            del local.connection
            if attempt == 3:
                raise
            time.sleep(1 + attempt)
    text = (gzip.decompress(body) if response.getheader("Content-Encoding") == "gzip" else body).decode()
    CACHE.mkdir(parents=True, exist_ok=True)
    saved.write_text(text)
    return json.loads(text)

def swing_days(symbol, days=365):
    """Only a day whose high and low are 15% apart can hold an hour that moved 15%."""
    rows = klines(PAIRS[symbol], "1d", (time.time() // 86400 - days) * 86_400_000, days)
    return [(symbol, r[0]) for r in rows if float(r[2]) / float(r[3]) - 1 >= MOVE]


def steep_hours(day):
    """Hours whose close was 15% or more away from their open."""
    symbol, start = day
    return [(symbol, r[0] / 1000, float(r[4]) / float(r[1]) - 1) for r in klines(PAIRS[symbol], "1h", start, 24)
            if abs(float(r[4]) / float(r[1]) - 1) >= MOVE]

def real_path(symbol, start):
    """Market price by second from 6 hours before the hour to its end, from one minute closes."""
    rows = klines(PAIRS[symbol], "1m", (start - 6 * HOUR) * 1000, 420)
    times, closes = [r[0] / 1000 + 60 for r in rows], [float(r[4]) for r in rows]

    def price(t):
        i = bisect_right(times, t)
        if i == 0:
            return closes[0]
        if i == len(times):
            return closes[-1]
        share = (t - times[i - 1]) / (times[i] - times[i - 1])
        return closes[i - 1] + share * (closes[i] - closes[i - 1])

    return lambda second: price(start + second)


def steady_path(second):
    return 100 * (1 - MOVE * min(1, max(0, second / HOUR)))


def errors(path, delays, speedup):
    """Percent error of the served price through the hour, averaged over where in the delay record we start."""
    out = []
    for first in range(0, len(delays), max(1, len(delays) // 20)):
        for n, second in enumerate(range(0, HOUR + 1, STEP)):
            delay = delays[(first + n) % len(delays)] / speedup
            out.append(abs(path(second - delay) / path(second) - 1) * 100)
    return out


def summary(values):
    ordered = sorted(values)
    return {"typical_error_pct": round(statistics.median(ordered), 2),
            "worst_5pct_error_pct": round(ordered[int(len(ordered) * 0.95)], 2),
            "share_of_time_over_1pct": round(100 * sum(v > 1 for v in ordered) / len(ordered), 1),
            "share_of_time_over_5pct": round(100 * sum(v > 5 for v in ordered) / len(ordered), 1)}


def main():
    db = duckdb.connect()
    db.execute("set timezone = 'UTC'")
    db.execute(analyse.SETUP)
    delays, provider = defaultdict(list), {}
    for symbol, source, age in db.execute("select symbol, provider, age from served order by symbol, t").fetchall():
        delays[symbol].append(age)
        provider[symbol] = source
    moving = [s for s in PAIRS if s in delays and s not in STABLE]
    by_source = {p: [s for s in moving if provider[s] == p] for p in sorted(set(provider.values()))}

    steady = {}
    for source, symbols in by_source.items():
        steady[source] = {f"delays_divided_by_{k}": summary([e for s in symbols for e in errors(steady_path, delays[s], k)])
                          for k in SPEEDUPS}
    tokens = sorted(({"symbol": s, "source": provider[s], "typical_delay_s": round(statistics.median(delays[s]), 1),
                      **summary(errors(steady_path, delays[s], 1))} for s in moving),
                    key=lambda r: -r["typical_error_pct"])

    with ThreadPoolExecutor(12) as pool:
        days = [d for found in pool.map(swing_days, moving) for d in found]
        print("days with a 15% swing", len(days), flush=True)
        hours = [h for found in pool.map(steep_hours, days) for h in found]
        print("steep hours", len(hours), flush=True)
        paths = list(pool.map(lambda h: real_path(h[0], h[1]), hours))
    real = {}
    for source, symbols in by_source.items():
        chosen = [(h, p) for h, p in zip(hours, paths) if h[0] in symbols]
        if chosen:
            real[source] = {"hours": len(chosen), "tokens": len({h[0] for h, _ in chosen}),
                            **{f"delays_divided_by_{k}": summary([e for h, p in chosen for e in errors(p, delays[h[0]], k)])
                               for k in SPEEDUPS}}
    result = {
        "note": "Simulation: measured delays replayed over a 15% hourly move. Not an observed Trust Wallet error.",
        "tracking_hours": round(db.execute("select (max(t) - min(t)) / 3600 from served").fetchone()[0], 2),
        "steady_15pct_hour": steady, "steady_by_token": tokens, "real_steep_hours": real,
        "real_hours_used": [{"symbol": s, "hour_utc": time.strftime("%Y-%m-%d %H:%M", time.gmtime(t)),
                             "move_pct": round(m * 100, 1)} for s, t, m in sorted(hours, key=lambda h: h[1])],
    }
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / "steep_move_simulation.json").write_text(json.dumps(result, indent=1) + "\n")
    print("tracked hours", result["tracking_hours"])
    for name in ("steady_15pct_hour", "real_steep_hours"):
        print(name)
        for source, r in result[name].items():
            print(" ", source, {k: v for k, v in r.items() if not isinstance(v, dict)})
            for k, v in r.items():
                if isinstance(v, dict):
                    print("    ", k, v)
    print("tokens, steady move")
    for r in tokens[:12]:
        print("  ", r)
    print("real hours", len(hours), result["real_hours_used"][-8:])


if __name__ == "__main__":
    main()
