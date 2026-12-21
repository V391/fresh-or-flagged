"""How old are Trust Wallet's served prices, and what does that age cost? Reads data/, writes results/.

The gap between a served price and the live market is split in two:
  blend = served price vs the market at the moment Trust Wallet says the price was updated
  drift = how far the market moved between that moment and the moment the price was served
Blend is expected (their price averages many venues). Drift is the cost of serving an old price.
The exchange sends nothing while a quiet token does not move, so its last quote stands for as long as the feed
as a whole is alive (BTC quoted in the last 10 seconds).
All times are put on the exchange's clock using data/clock.
"""
import json
import os
from pathlib import Path

import duckdb

DATA = os.environ.get("DATA_DIR", "data")
RESULTS = Path(os.environ.get("RESULTS_DIR", "results"))
OLD_SECONDS = 60
SHARP_BPS = 100

SETUP = f"""
create table clock as select "at", "offset" from read_json_auto('{DATA}/clock/*.jsonl') order by "at";
create view mid as
  select symbol, "at" + (select median("offset") from clock) as t, (bid + ask) / 2 as mid
  from read_json('{DATA}/exchange/*.jsonl', format='newline_delimited',
                 columns={{symbol: 'VARCHAR', "at": 'DOUBLE', bid: 'DOUBLE', ask: 'DOUBLE'}})
  where bid > 0 and ask > 0;
create table m as select * from mid order by symbol, t;
create table usd as select t, 1 / mid as usd_per_usdt from m where symbol = 'USDC' order by t;
create table raw as
  select symbol, provider, price, received, status,
         epoch(updated::TIMESTAMPTZ) as updated_t
  from read_json('{DATA}/trust_wallet/*.jsonl', format='newline_delimited',
                 columns={{symbol: 'VARCHAR', provider: 'VARCHAR', price: 'DOUBLE', received: 'DOUBLE',
                          status: 'INTEGER', updated: 'VARCHAR'}});
create table served as
  select r.symbol, r.provider, r.price, r.updated_t, r.received + c."offset" as t,
         greatest(0, r.received + c."offset" - r.updated_t) as age
  from (select * from raw where price is not null) r
  asof left join clock c on r.received >= c."at"
  where c."offset" is not null;
create table priced as
  select s.*, now_m.mid * u.usd_per_usdt as market_now, then_m.mid * u.usd_per_usdt as market_then,
         ago_m.mid * u.usd_per_usdt as market_5m_ago
  from served s
  asof join m now_m on s.symbol = now_m.symbol and s.t >= now_m.t
  asof join usd u on s.t >= u.t
  asof join (select t from m where symbol = 'BTC') alive on s.t >= alive.t
  asof left join m then_m on s.symbol = then_m.symbol and s.updated_t >= then_m.t
  asof left join (select symbol, t + 300 as t, mid from m) ago_m on s.symbol = ago_m.symbol and s.t >= ago_m.t
  where s.t - alive.t < 10;
create table gaps as
  select *, (price / market_now - 1) * 1e4 as gap_bps, (price / market_then - 1) * 1e4 as blend_bps,
         (market_now / market_then - 1) * 1e4 as drift_bps,
         abs(market_now / market_5m_ago - 1) * 1e4 as move_5m_bps
  from priced;
"""

AGE = """count(*) as readings, round(median(age), 1) as median_age_s, round(quantile_cont(age, 0.95), 1) as p95_age_s,
round(max(age), 1) as max_age_s, round(100 * avg((age > {old})::INT), 2) as pct_older_than_{old}s"""
GAP = """count(*) as readings, round(median(abs(gap_bps)), 1) as median_gap_bps,
round(median(abs(blend_bps)), 1) as median_blend_bps, round(median(abs(drift_bps)), 1) as median_drift_bps,
round(quantile_cont(abs(drift_bps), 0.95), 1) as p95_drift_bps, round(max(abs(drift_bps)), 1) as max_drift_bps"""


def rows(db, sql):
    cursor = db.execute(sql)
    names = [d[0] for d in cursor.description]
    return [dict(zip(names, r)) for r in cursor.fetchall()]


def analyse():
    db = duckdb.connect()
    db.execute("set timezone = 'UTC'")
    db.execute(SETUP)
    age = AGE.format(old=OLD_SECONDS)
    return {
        "window": rows(db, """select strftime(to_timestamp(min(t)), '%Y-%m-%d %H:%M') as start_utc,
            strftime(to_timestamp(max(t)), '%Y-%m-%d %H:%M') as end_utc,
            round((max(t) - min(t)) / 3600, 2) as hours, count(distinct symbol) as tokens from served""")[0],
        "polls": rows(db, """select count(distinct received) as polls,
            count(distinct received) filter (where status = 200) as ok from raw""")[0],
        "clock": rows(db, 'select round(median("offset"), 2) as median_offset_s, round(min("offset"), 2) as min_s, '
                          'round(max("offset"), 2) as max_s from clock')[0],
        "age_by_provider": rows(db, f"select provider, count(distinct symbol) as tokens, {age} from served group by 1 order by 1"),
        "age_by_token": rows(db, f"select symbol, provider, {age} from served group by 1, 2 order by median_age_s desc"),
        "gap_by_provider": rows(db, f"select provider, {GAP} from gaps group by 1 order by 1"),
        "gap_calm_vs_sharp": rows(db, f"""select provider,
            case when move_5m_bps >= {SHARP_BPS} then 'sharp' else 'calm' end as market, {GAP}
            from gaps where move_5m_bps is not null group by 1, 2 order by 1, 2"""),
        "gap_by_token": rows(db, f"select symbol, provider, {GAP} from gaps group by 1, 2 order by p95_drift_bps desc nulls last"),
        "definitions": {"old_seconds": OLD_SECONDS, "sharp": f"market moved {SHARP_BPS} bps or more in 5 minutes",
                        "bps": "1 bps = 0.01%"},
    }


if __name__ == "__main__":
    summary = analyse()
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / "price_lag.json").write_text(json.dumps(summary, indent=1) + "\n")
    for key in ("window", "polls", "clock"):
        print(key, summary[key])
    for key in ("age_by_provider", "gap_by_provider", "gap_calm_vs_sharp"):
        print(key)
        for r in summary[key]:
            print("  ", r)
    print("oldest tokens")
    for r in summary["age_by_token"][:12]:
        print("  ", r)
