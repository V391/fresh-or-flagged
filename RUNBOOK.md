# Runbook

What to do when the price service is not fresh. All commands run from the repository root.

## Targets

| Target | Value | Where it is measured |
|---|---|---|
| Price age | under 10 seconds for every token | `price_age_seconds` on `/metrics` |
| Service ready | at least 90% of tokens within the age target | `/readyz` |
| Old price served without a flag | never | `src/failure_test.py` |

## Alerts

| Alert | Rule | Means |
|---|---|---|
| Prices stale | `sum(price_stale) > 4` for 1 minute | The feed, Kafka or the Spark job has stopped |
| Store unreachable | `increase(price_store_errors_total[1m]) > 0` | Redis is down; callers get last known prices with their true age |

## Find the broken part

Every price carries `served_from` and `age_ms`, so start with one request:

```
curl "http://127.0.0.1:8088/v1/prices?symbols=BTC,ETH"
```

| What you see | Broken part | Next step |
|---|---|---|
| `served_from` is `last_known` | Redis | `docker compose logs redis`, then `docker compose up -d redis` |
| Every token stale, `served_from` is `redis` | Feed, Kafka or Spark | Check the three logs below, in this order |
| A few tokens missing | They have not been quoted since Redis restarted | Wait one minute |
| 503 `no fresh price` | Nothing has ever been stored, or the caller asked for `require_fresh` | Treat as every token stale |

```
docker compose logs --tail 20 producer
docker compose logs --tail 20 kafka
docker compose logs --tail 20 stream
```

- Producer says `feed lost, reconnecting`: the exchange connection dropped. It retries every 2 seconds.
- Spark says `redis unavailable, retrying`: fix Redis first. Spark waits up to 2 minutes, then restarts itself.
- Spark says `falling behind` for more than a minute: it is short of CPU, or replaying after an outage.

## Restarting is safe

- Spark resumes from its checkpoint. Replayed events are dropped from the history by event id.
- Redis accepts a price only when it is newer than the one it holds, so a replay cannot put an old price back.
- Redis keeps nothing on disk. It is refilled from the live stream within seconds of the next batch.

## Rejected events

Events that break the contract go to `prices.dead-letter` with the reason.

```
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic prices.dead-letter --from-beginning --timeout-ms 5000
```
