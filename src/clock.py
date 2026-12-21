"""How far the local clock is behind the exchange clock, in seconds."""
import json
import os
import time
import urllib.request

URL = "https://data-api.binance.vision/api/v3/time"


def measure(samples=5):
    """Offset from the sample with the shortest round trip, plus its uncertainty."""
    best = None
    for _ in range(samples):
        sent = time.time()
        with urllib.request.urlopen(URL, timeout=5) as response:
            server = json.load(response)["serverTime"] / 1000
        received = time.time()
        sample = (received - sent, server - (sent + received) / 2)
        best = min(best, sample) if best else sample
    return best[1], best[0] / 2


def main():
    from recorder import Recorder

    out = Recorder(os.environ.get("DATA_DIR", "data") + "/clock")
    while True:
        try:
            offset, uncertainty = measure()
            out.write([{"at": time.time(), "offset": offset, "uncertainty": uncertainty}])
        except Exception as error:
            print("clock check failed", repr(error)[:200], flush=True)
        time.sleep(30)


if __name__ == "__main__":
    main()
