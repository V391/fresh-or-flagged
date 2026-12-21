"""Record the live exchange market once a second per token: best bid, best ask and last trade."""
import asyncio
import json
import os
import time

import websockets

from recorder import Recorder
from tokens import PAIRS

HOST = "wss://data-stream.binance.vision/stream?streams="


async def snapshots(out, state):
    last = {}
    while True:
        await asyncio.sleep(1 - time.time() % 1)
        now, rows = time.time(), []
        for symbol, s in list(state.items()):
            key = (s.get("bid"), s.get("ask"), s.get("trade_id"))
            # An unchanged quote is repeated every 30 s so silence and "no change" can be told apart.
            if key != last.get(symbol, (None, 0))[0] or now - last[symbol][1] >= 30:
                if now - s.get("quote_at", 0) < 10:
                    rows.append({"at": now, "symbol": symbol, **s})
                    last[symbol] = (key, now)
        if rows:
            out.write(rows)


async def listen(state):
    by_pair = {pair: symbol for symbol, pair in PAIRS.items()}
    streams = "/".join(f"{p.lower()}@{k}" for p in PAIRS.values() for k in ("depth5@1000ms", "aggTrade"))
    while True:
        try:
            async with websockets.connect(HOST + streams, ping_interval=20, max_queue=4096) as socket:
                print("connected", len(PAIRS), "pairs", flush=True)
                async for raw in socket:
                    message, now = json.loads(raw), time.time()
                    pair, _, kind = message["stream"].partition("@")
                    s, data = state.setdefault(by_pair[pair.upper()], {}), message["data"]
                    if kind.startswith("depth"):
                        if data["bids"] and data["asks"]:
                            s.update(bid=float(data["bids"][0][0]), ask=float(data["asks"][0][0]), quote_at=now)
                    else:
                        s.update(trade=float(data["p"]), trade_at=data["T"] / 1000, trade_id=data["a"],
                                 trade_received=now)
        except Exception as error:
            print("stream lost, reconnecting", repr(error)[:200], flush=True)
            await asyncio.sleep(3)


async def main():
    state = {}
    out = Recorder(os.environ.get("DATA_DIR", "data") + "/exchange")
    await asyncio.gather(listen(state), snapshots(out, state))


if __name__ == "__main__":
    asyncio.run(main())
