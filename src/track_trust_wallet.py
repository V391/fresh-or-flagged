"""Record what Trust Wallet's price API serves, every POLL_SECONDS, for all tracked tokens."""
import os
import time

from recorder import Recorder
from tokens import ASSETS
from tw_client import get_tickers, load_env

POLL_SECONDS = float(os.environ.get("POLL_SECONDS", "10"))


def main():
    load_env()
    out = Recorder(os.environ.get("DATA_DIR", "data") + "/trust_wallet")
    names = {asset_id.lower(): symbol for symbol, asset_id in ASSETS.items()}
    next_poll, polls = time.time(), 0
    while True:
        base = {}
        try:
            result = get_tickers(list(ASSETS.values()))
            base = {"sent": result["sent"], "received": result["received"], "status": result["status"],
                    "server_date": result["headers"].get("Date")}
            tickers = result["body"].get("tickers") or []
            rows = [{**base, "symbol": names.get(t["id"].lower(), t["id"]), "price": t.get("price"),
                     "provider": t.get("provider"), "updated": t.get("last_updated_time")} for t in tickers]
            out.write(rows or [{**base, "error": str(result["body"])[:200]}])
        except Exception as error:
            out.write([{"received": time.time(), **base, "error": repr(error)[:200]}])
            print("poll failed", repr(error), flush=True)
        polls += 1
        if polls % 60 == 1:
            print("polls", polls, "last status", base.get("status"), flush=True)
        next_poll = max(next_poll + POLL_SECONDS, time.time() + 1)
        time.sleep(max(0, next_poll - time.time()))


if __name__ == "__main__":
    main()
