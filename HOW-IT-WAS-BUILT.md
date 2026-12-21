# How it was built

The steps in order, and where each number in the README comes from. Run everything from the repository root.

## 1. Read the API

- [Market data reference](https://github.com/trustwallet/tw-agent-skills/blob/main/skills/api/references/market-data.md): the price endpoint, up to 50 tokens per request.
- [Setup reference](https://github.com/trustwallet/tw-agent-skills/blob/main/skills/api/references/setup.md): how requests are signed.

`src/tw_client.py` signs and sends a request. `src/tokens.py` lists the 50 tokens. `src/probe.py` is the first look that showed two sources with very different ages.

## 2. Track

Create a key at [portal.trustwallet.com](https://portal.trustwallet.com), copy `.env.example` to `.env` and fill it in.

```
docker compose -f tracker/docker-compose.yml up -d --build
```

| Tracker | Records | Every |
|---|---|---|
| `track_trust_wallet.py` | price, source and update time for 50 tokens | 10 seconds |
| `track_exchange.py` | best bid, best ask and last trade for the 47 tokens with an exchange pair | 1 second, when something changed |
| `clock.py` | how far this machine's clock is from the exchange's | 30 seconds |

Recordings go to `data/`, which is not in the repository. Your own run will give different numbers, because the market will be different.

## 3. Analyse, simulate, draw

```
docker build -t fresh-or-flagged-analysis -f docker/analysis.Dockerfile docker
docker run --rm -v "${PWD}:/work" fresh-or-flagged-analysis python src/analyse.py
docker run --rm -v "${PWD}:/work" fresh-or-flagged-analysis python src/simulate.py
docker run --rm -v "${PWD}:/work" fresh-or-flagged-analysis python src/diagram.py
```

- **Analysis:** splits the gap between a served price and the market into blend (their average against one exchange, at the moment of the update) and drift (how far the market moved after it). Only drift is counted as the cost of delay.
- **Simulation:** the served price at any second is the market price at the last update, using the recorded delays. It runs over a steady 15% fall, then over real hours in the past year whose close was 15% or more from their open. Each run is repeated with delays 2, 5 and 10 times shorter.

## 4. Build the service

```
docker compose up -d --build
```

| File | Job |
|---|---|
| `src/contract.py` | the versioned price event and its checks |
| `src/producer.py` | exchange feed to Kafka, with rejected events sent to a dead letter topic |
| `src/stream_job.py` | Kafka to Delta Lake and Redis with Spark Structured Streaming |
| `src/freshness.py` | the one rule for age and the stale flag |
| `src/api.py` | the price API, readiness check and metrics |

## 5. Test

```
docker compose run --rm --no-deps -w /app api python -m pytest -q tests
python src/failure_test.py producer redis stream kafka
docker compose run --rm --no-deps -T api python load_test.py
```

The outage test works out each price's age with its own clock reading, so it does not rely on the service's own answer. It writes `results/failure_tests.json`. The load test prints its result, which is saved as `results/load_test.json`.

## Where each number comes from

| In the README | File |
|---|---|
| Price age, share over 60 seconds, market movement since update, window, clock | `results/price_lag.json` |
| Everything about 15% moves | `results/steep_move_simulation.json` |
| Outage table | `results/failure_tests.json` |
| Requests a second, response time, price age under load | `results/load_test.json` |
| 129.5 seconds before the fix | first outage run, 21 December 2026, before the opening quotes were added to `src/producer.py` |
