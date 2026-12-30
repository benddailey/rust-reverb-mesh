#!/usr/bin/env python3
"""Publishes one event through a Reverb server's signed HTTP API (standard library only).

    scripts/publish.py http://127.0.0.1:8080 my-channel my-event '{"hello":"world"}'

Reads REVERB_APP_ID, REVERB_APP_KEY and REVERB_APP_SECRET like the server does.
"""
import hashlib, hmac, json, os, sys, time, urllib.parse, urllib.request

base, channel, event, data = sys.argv[1:5]
app_id = os.environ.get("REVERB_APP_ID", "local")
key = os.environ.get("REVERB_APP_KEY", "local-key")
secret = os.environ.get("REVERB_APP_SECRET", "local-secret")

path = f"/apps/{app_id}/events"
body = json.dumps({"name": event, "channel": channel, "data": data}).encode()
query = {
    "auth_key": key,
    "auth_timestamp": str(int(time.time())),
    "auth_version": "1.0",
    "body_md5": hashlib.md5(body).hexdigest(),
}
canonical = "&".join(f"{k}={v}" for k, v in sorted(query.items()))
query["auth_signature"] = hmac.new(secret.encode(), f"POST\n{path}\n{canonical}".encode(), hashlib.sha256).hexdigest()
request = urllib.request.Request(
    f"{base}{path}?{urllib.parse.urlencode(query)}",
    data=body,
    headers={"Content-Type": "application/json"},
)
with urllib.request.urlopen(request) as response:
    print(response.status, response.read().decode())
