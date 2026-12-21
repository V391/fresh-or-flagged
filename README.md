# Fresh or flagged

**What this is:** I tracked 50 tokens on Trust Wallet's live price API and compared them with the exchange market. Nearly half came from a source whose prices are typically 2.6 minutes old, and nothing in the response flags it. I then built a small streaming price service that puts an age and a stale flag on every price, and broke it on purpose to check the flag holds.

![What I did and what I found](results/overview.png)

## The gap

Trust Wallet's API answers from two price sources. Every token I asked for by contract address came from `cmcdex`. Every native coin came from `coinmarketcap`.

| | `cmcdex` | `coinmarketcap` |
|---|---|---|
| Tokens tracked | 24 (LINK, UNI, AAVE, GRT, TWT and others) | 26 (BTC, ETH, SOL, BNB and others) |
| Typical price age | **159 seconds** | 4.3 seconds |
| Readings older than 60 seconds | **69%** | 0% |
| Oldest price served | 2 hours 6 minutes (ZRX) | 18 seconds |

The response does carry `last_updated_time`. The [public API reference](https://github.com/trustwallet/tw-agent-skills/blob/main/skills/api/references/market-data.md) doesn't mention it, and describes the endpoint as "real-time token prices". A developer reading the docs has no reason to check.

## What it costs

**In a calm market, little.** On the slower source, the market had typically moved 0.05% since the price was updated, and 0.39% or more in the worst 5% of readings.

**In a steep move, a lot.** This is a simulation: I replayed the measured delays through an hour in which the price falls 15%.

| During that hour | `cmcdex` | `coinmarketcap` |
|---|---|---|
| Typical price error | 0.85% | 0.02% |
| Error in the worst 5% of readings | 7.5% or more | 0.02% |
| Time spent more than 1% wrong | **46%** | 0% |
| Time spent more than 5% wrong | 10.5% | 0% |

- **The slowest token:** GRT would typically be 8.1% off, so a $1,000 holding would show as about $1,081.
- **Real steep hours:** I replayed the same delays through 10 past hours when these tokens moved 15% or more. Prices were over 1% wrong 56% of the time.
- **If updates sped up 5 times in a fast market:** the time spent over 1% wrong falls from 46% to 14%.
- **How often it happens:** 16 such hours in the past year, across the 46 tokens checked.

## How I would close it

1. **Return the age.** `last_updated_time` is already there. Add `age_ms` and `stale` beside it, and document all three.
2. **Set a freshness target for each source**, and alert when a token misses it.
3. **Fall back when a price is past its target.** 47 of the 50 tokens have a live pair on the one exchange I used.

## The service

Live quotes and trades go into Kafka under a versioned event contract. Spark Structured Streaming writes the history to Delta Lake and the latest price to Redis. A versioned API serves it:

```json
{"symbol": "ZRX", "price": 0.06135, "currency": "USDT", "source": "binance",
 "price_changed_ms": 1797855956484, "price_confirmed_ms": 1797856042680,
 "age_ms": 1707, "stale": false, "stale_after_ms": 10000, "served_from": "redis"}
```

A caller that must not act on an old price sends `require_fresh=true` and gets an error instead.

I killed each part while asking for all 47 prices several times a second:

| Part killed | Every price flagged after | Fresh again after restart | Failed requests | Old prices served unflagged |
|---|---|---|---|---|
| Exchange feed | 9.9 s | 11.8 s | 0 | 0 |
| Redis | 9.2 s | 5.2 s | 0 | 0 |
| Spark | 7.7 s | 10.9 s | 0 | 0 |
| Kafka | 5.8 s | 14.4 s | 0 | 0 |

The first run of this test found two faults of my own. Requests hung when Redis was down, and quiet tokens took 129.5 seconds to come back after a feed outage. Both are fixed and covered by tests.

Under load it answered 1,080 requests a second on one laptop: 7.0 ms typical, 13.2 ms at the 99th percentile, with prices typically 1.9 seconds old.

**A design choice worth knowing:** an exchange sends nothing while a quiet token isn't moving. Counting age from the last price change would flag good prices as stale, so age counts from the last moment the live feed confirmed the price.

## The history on Databricks

The recordings also run through a Databricks job, defined in code as an asset bundle ([lakehouse](lakehouse)):

1. **Ingest:** Auto Loader reads only the files it has not seen into bronze Delta tables.
2. **Silver:** every reading gets its age on the exchange's clock and is merged once. Failed requests and rows with no price go to a quarantine table.
3. **Check:** five data quality checks. If one fails, the job stops before the result tables change.
4. **Gold:** price age and market drift by source and token, and a freshness objective: 99% of readings younger than 60 seconds, scored every 5 minutes.

![The job run on Databricks](results/databricks_run.png)

| | `cmcdex` | `coinmarketcap` |
|---|---|---|
| 5 minute windows that met the objective | **0 of 14** | 14 of 14 |

- **Same answer twice:** the analysis above was done in DuckDB. This pipeline is separate code, and all 20 figures compared are the same.
- **Only new data is loaded:** I landed the recording in two halves. The second run read the 7 new files and left the first 8 alone. A third run with nothing new added no rows.
- **Time per run:** 69 to 111 seconds on serverless compute.

## Run it

You need Docker, plus Python 3 for the outage test.

```
docker compose up -d --build
curl "http://127.0.0.1:8088/v1/prices?symbols=BTC,ETH,ZRX"
docker compose run --rm --no-deps -w /app api python -m pytest -q tests
python src/failure_test.py producer redis stream kafka
```

To repeat the tracking, create a free key at [portal.trustwallet.com](https://portal.trustwallet.com), copy `.env.example` to `.env` and fill it in. Then follow [HOW-IT-WAS-BUILT.md](HOW-IT-WAS-BUILT.md).

## What the numbers rest on

- **Window:** 21 December 2026, 11:23 to 12:25 UTC. 18,850 readings, one request for all 50 tokens every 10 seconds.
- **Market price:** the middle of Binance's best bid and ask, converted from USDT to USD.
- **Delay kept apart from blending:** Trust Wallet averages several venues, so its price never matches one exchange exactly. I measured only how far the market moved between a price's update time and the moment it was served.
- **Clock:** the laptop's clock ran 2 seconds slow. I measured the offset against the exchange every 30 seconds and corrected every age.

Every figure comes from a file in [results](results). What to do when prices go stale is in the [runbook](RUNBOOK.md).
