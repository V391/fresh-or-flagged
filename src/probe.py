"""Short probe: how old are the prices Trust Wallet serves, by token and provider?"""
import statistics
import sys
import time
from collections import defaultdict
from datetime import datetime

from tokens import ASSETS
from tw_client import get_tickers, load_env


def main(polls=8, gap=6):
    load_env()
    names = {v.lower(): k for k, v in ASSETS.items()}
    ages, updates, providers = defaultdict(list), defaultdict(set), {}
    for n in range(polls):
        result = get_tickers(list(ASSETS.values()))
        if result["status"] != 200:
            print("poll", n, "status", result["status"], result["body"])
        for t in result["body"].get("tickers", []):
            symbol = names.get(t["id"].lower(), t["id"])
            providers[symbol] = t.get("provider")
            stamp = t.get("last_updated_time")
            if stamp:
                updated = datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()
                ages[symbol].append(result["received"] - updated)
                updates[symbol].add(stamp)
        if n < polls - 1:
            time.sleep(gap)
    print("asked", len(ASSETS), "priced", len(providers), "no timestamp", sorted(set(providers) - set(ages)))
    print("missing", sorted(set(ASSETS) - set(providers)))
    print(f"{'token':7}{'provider':15}{'median age s':>13}{'max age s':>11}{'distinct updates':>18}")
    for s in sorted(ages, key=lambda k: -statistics.median(ages[k])):
        print(f"{s:7}{str(providers[s]):15}{statistics.median(ages[s]):13.1f}{max(ages[s]):11.1f}{len(updates[s]):18}")


if __name__ == "__main__":
    main(*(int(a) for a in sys.argv[1:]))
