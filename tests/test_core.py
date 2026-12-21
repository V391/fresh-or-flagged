import asyncio
import json
import time

import pytest
import redis.asyncio as redis
from fastapi import HTTPException
from pydantic import ValidationError

import api
import freshness
import producer
from contract import PriceEvent
from contract_ddl import EVENT_DDL
from tw_client import sign

QUOTE = {"event_id": "q-1", "symbol": "BTC", "source": "binance", "kind": "quote", "price": 100.0, "bid": 99.0,
         "ask": 101.0, "exchange_time_ms": 1_000_000, "confirmed_at_ms": 1_000_000,
         "produced_at_ms": 1_000_100}


def test_contract_matches_what_spark_reads():
    assert [c.split()[0] for c in EVENT_DDL.split(", ")] == list(PriceEvent.model_fields)


@pytest.mark.parametrize("bad", [{"price": 0}, {"price": float("nan")}, {"ask": 98.0}, {"bid": None},
                                 {"schema_version": 2}, {"symbol": "btc"}, {"surprise": 1}, {"confirmed_at_ms": 999_999}])
def test_contract_rejects_bad_events(bad):
    with pytest.raises(ValidationError):
        PriceEvent(**{**QUOTE, **bad})


def test_feed_messages_become_events():
    quote = producer.to_event("btcusdt@ticker", {"E": 5000, "b": "99", "a": "101"}, 1500, 4000)
    trade = producer.to_event("ethusdt@aggTrade", {"T": 6000, "a": 7, "p": "12.5"}, 0, 6000)
    assert (quote.symbol, quote.price, quote.exchange_time_ms, quote.clock_offset_ms) == ("BTC", 100, 5000, 1500)
    assert (trade.symbol, trade.kind, trade.price, trade.event_id) == ("ETH", "trade", 12.5, "t-ethusdt-7")


def test_heartbeat_confirms_only_quotes_the_feed_has_gone_quiet_on():
    quiet = PriceEvent(**QUOTE)
    busy = PriceEvent(**{**QUOTE, "symbol": "ETH", "confirmed_at_ms": 1_009_500})
    beats = producer.heartbeats({"BTC": quiet, "ETH": busy}, 500, 1_009_500)
    assert [(b.symbol, b.kind, b.confirmed_at_ms, b.exchange_time_ms) for b in beats] == [
        ("BTC", "heartbeat", 1_010_000, 1_000_000)]


def test_slow_local_clock_does_not_hide_age():
    assert freshness.age_ms(10_000, 10_500, clock_offset_ms=1_500) == 2_000
    assert freshness.age_ms(10_000, 9_000) == 0


def test_stale_flag_turns_on_just_past_the_target():
    record = {**QUOTE, "clock_offset_ms": 0}
    assert not freshness.describe(record, 1_010_000, "redis", 10_000)["stale"]
    assert freshness.describe(record, 1_010_001, "redis", 10_000)["stale"]


class FakeStore:
    def __init__(self, records=None, down=False):
        self.records, self.down, self.asked = records or {}, down, []

    def pipeline(self, transaction=False):
        self.asked = []
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return False

    def hget(self, key, _field):
        self.asked.append(key.split(":")[1])

    async def execute(self):
        if self.down == "hanging":
            await asyncio.sleep(5)
        if self.down:
            raise redis.ConnectionError("down")
        return [json.dumps(self.records[s]) if s in self.records else None for s in self.asked]


def record(age_ms):
    confirmed = int(time.time() * 1000) - age_ms
    return {**QUOTE, "exchange_time_ms": confirmed - 60_000, "confirmed_at_ms": confirmed, "clock_offset_ms": 0}


@pytest.fixture(autouse=True)
def empty_memory():
    api.last_known.clear()
    api.skip_store_until = 0


def call(store, monkeypatch, **kwargs):
    monkeypatch.setattr(api, "store", store)
    return asyncio.run(api.prices(**kwargs))


def test_api_flags_old_price_and_refuses_it_when_fresh_is_required(monkeypatch):
    store = FakeStore({"BTC": record(60_000)})
    assert call(store, monkeypatch, symbols="btc")["prices"][0]["stale"] is True
    with pytest.raises(HTTPException) as refused:
        call(store, monkeypatch, symbols="btc", require_fresh=True)
    assert refused.value.status_code == 503


def test_api_serves_last_known_price_with_its_true_age_when_redis_is_down(monkeypatch):
    call(FakeStore({"BTC": record(9_000)}), monkeypatch, symbols="BTC")
    api.last_known["BTC"]["confirmed_at_ms"] -= 5_000
    price = call(FakeStore(down=True), monkeypatch, symbols="BTC")["prices"][0]
    assert price["served_from"] == "last_known" and price["stale"] and price["age_ms"] >= 14_000


def test_api_answers_fast_when_redis_hangs(monkeypatch):
    call(FakeStore({"BTC": record(0)}), monkeypatch, symbols="BTC")
    start = time.time()
    price = call(FakeStore(down="hanging"), monkeypatch, symbols="BTC")["prices"][0]
    assert price["served_from"] == "last_known" and time.time() - start < 1


def test_quiet_tokens_have_a_quote_as_soon_as_the_feed_connects():
    book = [{"symbol": "ZRXUSDT", "bidPrice": "0.061", "askPrice": "0.063"},
            {"symbol": "NOTOURS", "bidPrice": "1", "askPrice": "2"},
            {"symbol": "BTCUSDT", "bidPrice": "0", "askPrice": "0"}]
    quotes = producer.opening_quotes(book, 500, 1_000_000)
    assert list(quotes) == ["ZRX"]
    assert (quotes["ZRX"].price, quotes["ZRX"].confirmed_at_ms) == (pytest.approx(0.062), 1_000_500)


def test_opening_request_asks_for_our_pairs_only_and_never_raises(monkeypatch):
    asked = []

    def broken(url, timeout):
        asked.append(url)
        raise OSError("network down")

    monkeypatch.setattr(producer.urllib.request, "urlopen", broken)
    assert producer.fetch_book()[0] == []
    assert asked[0].count("USDT") == len(producer.PAIRS) and "%5B%22" in asked[0]


def test_api_never_invents_a_price(monkeypatch):
    with pytest.raises(HTTPException) as no_data:
        call(FakeStore(down=True), monkeypatch, symbols="BTC")
    with pytest.raises(HTTPException) as unknown:
        call(FakeStore(), monkeypatch, symbols="NOPE")
    assert (no_data.value.status_code, unknown.value.status_code) == (503, 404)
    api.skip_store_until = 0  # the pause after a failed read has passed
    assert call(FakeStore({"BTC": record(0)}), monkeypatch, symbols="BTC,ETH")["missing"] == ["ETH"]


def test_signature_covers_every_signed_field():
    base = ["POST", "/v2/market/tickers", "", "id", "secret", "nonce", "date"]
    signatures = {sign(*base)} | {sign(*base[:i], base[i] + "x", *base[i + 1:]) for i in range(len(base))}
    assert len(signatures) == len(base) + 1
