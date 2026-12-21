"""One snapshot: Trust Wallet price vs Binance mid price, with the age Trust Wallet reports."""
import json
import urllib.request
from datetime import datetime

from tokens import ASSETS
from tw_client import get_tickers, load_env

BOOK = "https://data-api.binance.vision/api/v3/ticker/bookTicker"


def exchange_mids():
    with urllib.request.urlopen(BOOK, timeout=15) as response:
        rows = json.load(response)
    out = {}
    for r in rows:
        bid, ask = float(r["bidPrice"]), float(r["askPrice"])
        if bid > 0 and ask > 0:
            out[r["symbol"]] = ((bid + ask) / 2, (ask - bid) / ((ask + bid) / 2) * 1e4)
    return out


def main():
    load_env()
    result = get_tickers(list(ASSETS.values()))
    mids = exchange_mids()
    names = {v.lower(): k for k, v in ASSETS.items()}
    usdt = 1.0
    if "USDCUSDT" in mids:
        usdt = 1 / mids["USDCUSDT"][0]
    rows, missing = [], []
    for t in result["body"]["tickers"]:
        symbol = names[t["id"].lower()]
        pair = mids.get(symbol + "USDT")
        if not pair:
            missing.append(symbol)
            continue
        stamp = datetime.fromisoformat(t["last_updated_time"].replace("Z", "+00:00")).timestamp()
        market = pair[0] * usdt
        rows.append((symbol, t["provider"], result["received"] - stamp, t["price"], market,
                     (t["price"] / market - 1) * 1e4, pair[1]))
    print("no exchange pair:", missing)
    print(f"{'token':7}{'provider':15}{'age s':>9}{'TW price':>14}{'market':>14}{'gap bps':>9}{'spread bps':>11}")
    for r in sorted(rows, key=lambda r: -abs(r[5])):
        print(f"{r[0]:7}{r[1]:15}{r[2]:9.0f}{r[3]:14.6g}{r[4]:14.6g}{r[5]:9.1f}{r[6]:11.1f}")


if __name__ == "__main__":
    main()
