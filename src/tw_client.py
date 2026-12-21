"""Signed client for Trust Wallet's documented token price endpoint."""
import base64
import hashlib
import hmac
import json
import os
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path

BASE_URL = "https://tws.trustwallet.com"
TICKERS_PATH = "/v2/market/tickers"
MAX_ASSETS = 50


def load_env(path=None):
    path = Path(path or Path(__file__).resolve().parent.parent / ".env")
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            key, sep, value = line.partition("=")
            if sep and value.strip():
                os.environ.setdefault(key.strip(), value.strip())


def sign(method, path, sorted_query, access_id, secret, nonce, date):
    plaintext = ";".join([method.upper(), path, sorted_query, access_id, nonce, date])
    digest = hmac.new(secret.encode(), plaintext.encode(), hashlib.sha256).digest()
    return base64.b64encode(digest).decode()


def headers(method, path, sorted_query=""):
    access_id = os.environ["TWAK_ACCESS_ID"]
    nonce = str(uuid.uuid4())
    date = datetime.now(timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")
    signature = sign(method, path, sorted_query, access_id, os.environ["TWAK_HMAC_SECRET"], nonce, date)
    return {
        "X-TW-CREDENTIAL": access_id,
        "X-TW-NONCE": nonce,
        "X-TW-DATE": date,
        "Authorization": f"HMAC-SHA256 Signature={signature}",
        "Content-Type": "application/json",
        "User-Agent": "fresh-or-flagged/0.1",
    }


def get_tickers(assets, currency="USD", timeout=10):
    """Return status, parsed body, response headers and local send/receive times."""
    if len(assets) > MAX_ASSETS:
        raise ValueError(f"at most {MAX_ASSETS} assets per request")
    body = json.dumps({"currency": currency, "assets": assets}).encode()
    request = urllib.request.Request(
        BASE_URL + TICKERS_PATH, data=body, method="POST", headers=headers("POST", TICKERS_PATH)
    )
    sent = time.time()
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            status, raw, response_headers = response.status, response.read(), dict(response.headers)
    except urllib.error.HTTPError as error:
        status, raw, response_headers = error.code, error.read(), dict(error.headers)
    received = time.time()
    try:
        parsed = json.loads(raw)
    except ValueError:
        parsed = {"unparsed": raw[:300].decode("utf-8", "replace")}
    return {"status": status, "body": parsed, "headers": response_headers, "sent": sent, "received": received}


if __name__ == "__main__":
    load_env()
    result = get_tickers(["c0", "c60", "c501"])
    keep = {"date", "age", "cache-control", "cf-cache-status", "x-cache", "last-modified", "etag"}
    print("status", result["status"], "round trip ms", round((result["received"] - result["sent"]) * 1000))
    print("cache headers", {k: v for k, v in result["headers"].items() if k.lower() in keep})
    print(json.dumps(result["body"], indent=1)[:1800])
