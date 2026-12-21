"""Versioned price API. Every price carries its age and a stale flag; no failure returns a silent old price."""
import asyncio
import json
import os
import time

import redis.asyncio as redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from fastapi import FastAPI, HTTPException, Query, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from freshness import describe
from tokens import PAIRS

app = FastAPI(title="Fresh or flagged", version="1.0")
store = redis.Redis(host=os.environ.get("REDIS", "redis"), socket_timeout=0.3, socket_connect_timeout=0.3,
                    retry=Retry(NoBackoff(), 0))
last_known = {}
STORE_LIMIT_SECONDS = 0.3  # covers the name lookup too, which the socket timeouts do not
RETRY_STORE_SECONDS = 1
skip_store_until = 0

LATENCY = Histogram("price_request_seconds", "Time to answer a price request",
                    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1))
SERVED = Counter("prices_served_total", "Prices served", ["stale", "served_from"])
STORE_ERRORS = Counter("price_store_errors_total", "Reads that Redis did not answer")
AGE = Gauge("price_age_seconds", "Age of the latest price at the last scrape", ["symbol"])
STALE = Gauge("price_stale", "1 when the token's price is past its freshness target or missing", ["symbol"])


async def fetch(symbols):
    async with store.pipeline(transaction=False) as pipe:
        for symbol in symbols:
            pipe.hget(f"price:{symbol}", "record")
        return await pipe.execute()


async def read(symbols):
    """Prices by symbol, from Redis, else this process's last known copy (whose age keeps counting)."""
    global skip_store_until
    served_from = "last_known"
    if time.monotonic() >= skip_store_until:
        try:
            for symbol, value in zip(symbols, await asyncio.wait_for(fetch(symbols), STORE_LIMIT_SECONDS)):
                if value:
                    last_known[symbol] = json.loads(value)
            served_from = "redis"
        except (redis.RedisError, OSError, asyncio.TimeoutError):
            STORE_ERRORS.inc()
            skip_store_until = time.monotonic() + RETRY_STORE_SECONDS
    now = int(time.time() * 1000)
    return {s: describe(last_known[s], now, served_from) for s in symbols if s in last_known}


@app.get("/v1/prices")
async def prices(symbols: str = Query(description="Comma separated, for example BTC,ETH"),
                 require_fresh: bool = False):
    with LATENCY.time():
        wanted = list(dict.fromkeys(s.strip().upper() for s in symbols.split(",") if s.strip()))
        unknown = [s for s in wanted if s not in PAIRS]
        if unknown or not wanted:
            raise HTTPException(404, {"error": "unknown symbols", "symbols": unknown})
        found = await read(wanted)
        missing = [s for s in wanted if s not in found]
        stale = [s for s, p in found.items() if p["stale"]]
        if not found or (require_fresh and (stale or missing)):
            raise HTTPException(503, {"error": "no fresh price", "stale": stale, "missing": missing})
        for price in found.values():
            SERVED.labels(str(price["stale"]).lower(), price["served_from"]).inc()
        return {"version": "v1", "prices": list(found.values()), "missing": missing}


@app.get("/v1/prices/{symbol}")
async def price(symbol: str, require_fresh: bool = False):
    return (await prices(symbol, require_fresh))["prices"][0]


@app.get("/healthz")
async def healthz():
    return {"ok": True}


@app.get("/readyz")
async def readyz(response: Response):
    """Ready while at least 90% of tokens are within their freshness target."""
    found = await read(list(PAIRS))
    fresh = sum(not p["stale"] for p in found.values())
    ready = fresh >= 0.9 * len(PAIRS)
    response.status_code = 200 if ready else 503
    return {"ready": ready, "fresh": fresh, "tokens": len(PAIRS)}


@app.get("/metrics")
async def metrics():
    found = await read(list(PAIRS))
    for symbol in PAIRS:
        item = found.get(symbol)
        STALE.labels(symbol).set(1 if item is None or item["stale"] else 0)
        if item:
            AGE.labels(symbol).set(item["age_ms"] / 1000)
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
