"""Live exchange quotes and trades to Kafka, as version 1 price events."""
import asyncio
import json
import os
import time
import urllib.request
from urllib.parse import quote

import websockets
from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import TopicAlreadyExistsError

import clock
from contract import PriceEvent
from contract_ddl import DEAD_LETTER_TOPIC, TOPIC
from tokens import PAIRS

BOOTSTRAP = os.environ.get("KAFKA", "kafka:9092")
HOST = "wss://data-stream.binance.vision/stream?streams="
SYMBOLS = {pair: symbol for symbol, pair in PAIRS.items()}
HEARTBEAT_SECONDS = 2
# Only our pairs: the full list is thousands of rows and slow to download.
BOOK = "https://data-api.binance.vision/api/v3/ticker/bookTicker?symbols=" + quote(
    json.dumps(list(SYMBOLS), separators=(",", ":")))


def to_event(stream, data, offset_ms, now_ms):
    pair, _, kind = stream.partition("@")
    common = {"symbol": SYMBOLS[pair.upper()], "source": "binance", "produced_at_ms": now_ms,
              "clock_offset_ms": offset_ms}
    if kind == "ticker":
        bid, ask = float(data["b"]), float(data["a"])
        return PriceEvent(event_id=f"q-{pair}-{data['E']}", kind="quote", price=(bid + ask) / 2, bid=bid, ask=ask,
                          exchange_time_ms=data["E"], confirmed_at_ms=data["E"], **common)
    return PriceEvent(event_id=f"t-{pair}-{data['a']}", kind="trade", price=float(data["p"]),
                      exchange_time_ms=data["T"], confirmed_at_ms=data["T"], **common)


def heartbeats(quotes, offset_ms, now_ms):
    """The feed is alive, so every quote that has not been replaced is still the price: say so."""
    confirmed = now_ms + offset_ms
    return [q.model_copy(update={"event_id": f"h-{q.symbol}-{confirmed}", "kind": "heartbeat",
                                 "confirmed_at_ms": confirmed, "produced_at_ms": now_ms,
                                 "clock_offset_ms": offset_ms})
            for q in quotes.values() if confirmed - q.confirmed_at_ms >= HEARTBEAT_SECONDS * 1000]


def opening_quotes(book, offset_ms, now_ms):
    """Current quotes for every token. The stream alone says nothing about a quiet token until it next moves."""
    confirmed, quotes = now_ms + offset_ms, {}
    for row in book:
        bid, ask = float(row["bidPrice"]), float(row["askPrice"])
        if row["symbol"] in SYMBOLS and bid > 0 and ask > 0:
            symbol = SYMBOLS[row["symbol"]]
            quotes[symbol] = PriceEvent(
                event_id=f"o-{symbol}-{confirmed}", symbol=symbol, source="binance", kind="quote",
                price=(bid + ask) / 2, bid=bid, ask=ask, exchange_time_ms=confirmed, confirmed_at_ms=confirmed,
                produced_at_ms=now_ms, clock_offset_ms=offset_ms)
    return quotes


def fetch_book():
    """The current book, or nothing: the live stream must keep running when this request fails."""
    asked_at = int(time.time() * 1000)
    try:
        with urllib.request.urlopen(BOOK, timeout=10) as response:
            return json.load(response), asked_at
    except (OSError, ValueError) as error:
        print("opening quotes unavailable, waiting for the stream", repr(error)[:200], flush=True)
        return [], asked_at


async def create_topics():
    admin = AIOKafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    await admin.start()
    try:
        for name in (TOPIC, DEAD_LETTER_TOPIC):
            try:
                await admin.create_topics([NewTopic(name, num_partitions=3, replication_factor=1)])
            except TopicAlreadyExistsError:
                pass
    finally:
        await admin.close()


async def keep_offset(state):
    while True:
        try:
            state["offset_ms"] = round((await asyncio.to_thread(clock.measure))[0] * 1000)
        except Exception as error:
            print("clock check failed", repr(error)[:200], flush=True)
        await asyncio.sleep(30)


async def main():
    await create_topics()
    producer = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP, enable_idempotence=True, linger_ms=20,
                                compression_type="gzip")
    await producer.start()
    state = {"offset_ms": round(clock.measure()[0] * 1000)}
    clock_task = asyncio.create_task(keep_offset(state))
    streams = "/".join(f"{p.lower()}@{k}" for p in SYMBOLS for k in ("ticker", "aggTrade"))
    sent = rejected = 0
    try:
        while True:
            try:
                async with websockets.connect(HOST + streams, ping_interval=20, max_queue=4096) as socket:
                    print("connected", len(SYMBOLS), "pairs", flush=True)
                    quotes, next_beat = {}, time.time() + HEARTBEAT_SECONDS
                    opening = asyncio.create_task(asyncio.to_thread(fetch_book))
                    while True:
                        message = json.loads(await asyncio.wait_for(socket.recv(), timeout=15))
                        try:
                            event = to_event(message["stream"], message["data"], state["offset_ms"],
                                             int(time.time() * 1000))
                        except ValueError as error:
                            rejected += 1
                            body = {"error": str(error)[:500], "raw": message}
                            await producer.send(DEAD_LETTER_TOPIC, json.dumps(body).encode())
                            continue
                        outgoing = [event]
                        if opening and opening.done():
                            book, asked_at = opening.result()
                            for symbol, item in opening_quotes(book, state["offset_ms"], asked_at).items():
                                if symbol not in quotes:
                                    quotes[symbol] = item
                                    outgoing.append(item)
                            opening = None
                        if event.kind == "quote":
                            quotes[event.symbol] = event
                        # Beats are sent only on arrival of a live message, so a dead feed stops them at once.
                        if time.time() >= next_beat:
                            outgoing += heartbeats(quotes, state["offset_ms"], int(time.time() * 1000))
                            next_beat = time.time() + HEARTBEAT_SECONDS
                        for item in outgoing:
                            await producer.send(TOPIC, item.model_dump_json().encode(), key=item.symbol.encode())
                        sent += 1
                        if sent % 10000 == 0:
                            print("sent", sent, "rejected", rejected, flush=True)
            except (OSError, asyncio.TimeoutError, websockets.WebSocketException) as error:
                print("feed lost, reconnecting", repr(error)[:200], flush=True)
                await asyncio.sleep(2)
    finally:
        clock_task.cancel()
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(main())
