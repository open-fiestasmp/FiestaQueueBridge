#!/usr/bin/env python3
"""Send fresh backend health from the other disposable edge."""
import hashlib
import hmac
import json
from pathlib import Path
import secrets
import sys
import time
from urllib.request import Request, urlopen


port, key_file = sys.argv[1:]
key = bytes.fromhex(Path(key_file).read_text())
while True:
    body = json.dumps({"action": "refresh", "backendHealth": {"tps": 20, "mspt": 15, "ageMs": 0}}).encode()
    timestamp = str(int(time.time()))
    nonce = secrets.token_urlsafe(24)
    canonical = "\n".join((timestamp, nonce, "luna", hashlib.sha256(body).hexdigest())).encode()
    request = Request(f"http://127.0.0.1:{port}/v1/queue", data=body, headers={
        "Content-Type": "application/json", "X-Fiesta-Node": "luna", "X-Fiesta-Timestamp": timestamp,
        "X-Fiesta-Nonce": nonce, "X-Fiesta-Signature": hmac.new(key, canonical, hashlib.sha256).hexdigest(),
    })
    with urlopen(request, timeout=4) as response:
        if not json.load(response)["ok"]:
            raise RuntimeError("health report rejected")
    print("HEALTH_READY", flush=True)
    time.sleep(1)
