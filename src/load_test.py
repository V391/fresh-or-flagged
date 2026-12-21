"""Load the price API for a few seconds and print request rate, latency and price age as JSON."""
import http.client
import json
import os
import random
import time
from concurrent.futures import ProcessPoolExecutor

from tokens import PAIRS

HOST, PORT = os.environ.get("API_HOST", "api"), int(os.environ.get("API_PORT", "8080"))
CLIENTS, SECONDS = int(os.environ.get("CLIENTS", "8")), int(os.environ.get("SECONDS", "20"))


def client(_):
    """One caller in its own process, asking again as soon as it is answered."""
    connection = http.client.HTTPConnection(HOST, PORT, timeout=5)
    latencies, ages, statuses, end = [], [], {}, time.time() + SECONDS
    while time.time() < end:
        path = "/v1/prices?symbols=" + ",".join(random.sample(list(PAIRS), 10))
        start = time.perf_counter()
        connection.request("GET", path)
        response = connection.getresponse()
        body = response.read()
        latencies.append((time.perf_counter() - start) * 1000)
        statuses[response.status] = statuses.get(response.status, 0) + 1
        if response.status == 200:
            ages.extend(p["age_ms"] for p in json.loads(body)["prices"])
    return latencies, ages, statuses


def percentile(values, q):
    values = sorted(values)
    return values[min(len(values) - 1, int(len(values) * q))]


def main():
    with ProcessPoolExecutor(CLIENTS) as pool:
        parts = list(pool.map(client, range(CLIENTS)))
    latencies = [x for p in parts for x in p[0]]
    ages = [x for p in parts for x in p[1]]
    statuses = {}
    for _, _, counts in parts:
        for status, n in counts.items():
            statuses[status] = statuses.get(status, 0) + n
    print(json.dumps({
        "clients": CLIENTS, "seconds": SECONDS, "tokens_per_request": 10, "requests": len(latencies),
        "requests_per_second": round(len(latencies) / SECONDS), "statuses": statuses,
        "latency_ms": {f"p{int(q * 100)}": round(percentile(latencies, q), 1) for q in (0.5, 0.95, 0.99)},
        "price_age_ms": {f"p{int(q * 100)}": percentile(ages, q) for q in (0.5, 0.95, 0.99)},
    }, indent=1))


if __name__ == "__main__":
    main()
