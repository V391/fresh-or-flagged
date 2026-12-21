"""Kill one part of the running service, watch what the API tells callers, bring it back. Needs only Python + Docker.

usage: python src/failure_test.py producer stream redis kafka
"""
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import clock
from tokens import PAIRS

ROOT = Path(__file__).resolve().parent.parent
URL = "http://127.0.0.1:8088/v1/prices?symbols=" + ",".join(PAIRS)
DOWN_SECONDS, RECOVERY_LIMIT = 25, 150


def compose(*args):
    subprocess.run(["docker", "compose", "-f", str(ROOT / "docker-compose.yml"), *args], check=True,
                   capture_output=True)


def ask(offset):
    sent = time.time()
    try:
        with urllib.request.urlopen(URL, timeout=5) as response:
            prices = json.load(response)["prices"]
    except urllib.error.HTTPError as error:
        return {"at": sent, "status": error.code}
    except OSError as error:
        return {"at": sent, "status": 0, "error": repr(error)}
    # Checked against a clock and an age this test works out itself, not the API's own age_ms.
    true_age = [(sent + offset) * 1000 - p["price_confirmed_ms"] for p in prices]
    return {"at": sent, "status": 200, "stale": sum(p["stale"] for p in prices), "count": len(prices),
            "silent": sum(a > p["stale_after_ms"] + 1000 and not p["stale"] for a, p in zip(true_age, prices)),
            "fallback": sum(p["served_from"] != "redis" for p in prices)}


def all_fresh(a):
    return a["status"] == 200 and a["stale"] == 0 and a["count"] == len(PAIRS) and a["fallback"] == 0


def watch(offset, seconds, until=None):
    answers, end = [], time.time() + seconds
    while time.time() < end:
        answers.append(ask(offset))
        if until and until(answers[-1]):
            break
        time.sleep(0.25)
    return answers


def scenario(service, offset):
    if not all_fresh(watch(offset, 60, all_fresh)[-1]):
        raise SystemExit("service is not healthy before the test; fix that first")
    killed = time.time()
    compose("kill", service)
    during = watch(offset, DOWN_SECONDS)
    restarted = time.time()
    compose("start", service)
    after = watch(offset, RECOVERY_LIMIT, all_fresh)
    answers = during + after

    def first(test):
        return next((round(a["at"] - killed, 1) for a in answers if test(a)), None)

    return {
        "killed": service, "down_seconds": round(restarted - killed, 1), "answers": len(answers),
        "errors": sum(a["status"] != 200 for a in answers),
        "silent_stale_prices": sum(a.get("silent", 0) for a in answers),
        "first_fallback_after_s": first(lambda a: a.get("fallback")),
        "first_flag_after_s": first(lambda a: a.get("stale")),
        "all_flagged_after_s": first(lambda a: a["status"] == 200 and a["stale"] == a["count"]),
        "recovered": all_fresh(answers[-1]),
        "recovery_s": round(answers[-1]["at"] - restarted, 1) if all_fresh(answers[-1]) else None,
    }


def main():
    offset = clock.measure()[0]
    path = ROOT / "results" / "failure_tests.json"
    path.parent.mkdir(exist_ok=True)
    results = json.loads(path.read_text()) if path.exists() else {}
    for service in sys.argv[1:]:
        results[service] = scenario(service, offset)
        print(json.dumps(results[service]), flush=True)
        path.write_text(json.dumps(results, indent=1) + "\n")


if __name__ == "__main__":
    main()
