#!/usr/bin/env python3
"""Record what aiohttp, upstream's HTTP client, makes of each `live_peer.py` response.

usage: <python with aiohttp installed> tools/oracle/live_http_client.py > testdata/live/http_client.json
"""
import asyncio, json, pathlib, subprocess, sys
import aiohttp

ROOT = pathlib.Path(__file__).resolve().parents[2]
SECRET = {"Authorization": "Bearer t", "X-Test": "1"}
JSON = {"Content-Type": "application/json", **SECRET}
CASES = [
    ("GET", "/stream", {}, ""), ("GET", "/continue", {}, ""), ("GET", "/until-close", {}, ""), ("GET", "/empty", {}, ""),
    ("GET", "/status/404", {}, ""), ("GET", "/status/500", {}, ""), ("HEAD", "/status/200", {}, ""),
    ("GET", "/echo", SECRET, ""), ("POST", "/echo", JSON, '{"a": "\u00e9"}'), ("POST", "/echo", SECRET, ""),
    ("DELETE", "/echo", SECRET, ""),
    *[(m, f"/redirect/{s}", JSON if m == "POST" else SECRET, "body" if m == "POST" else "") for m in ("GET", "POST") for s in (301, 302, 303, 307, 308)],
    ("GET", "/redirect/300", {}, ""), ("GET", "/redirect-away", SECRET, ""), ("GET", "/redirect-loop", {}, ""),
    ("GET", "/cut", {}, ""), ("GET", "/cut-chunked", {}, ""), ("GET", "/no-answer", {}, ""), ("POST", "/no-answer", {}, "x"),
    ("GET", "/garbage", {}, ""), ("GET", "/big", {}, ""),
]


async def run(port, method, path, headers, body):
    # A fresh session each time: connection reuse has its own tests.
    async with aiohttp.ClientSession() as session:
        status, got = 0, b""
        try:
            async with session.request(method, f"http://127.0.0.1:{port}{path}", headers=headers, data=body.encode() or None) as r:
                status = r.status
                async for data in r.content.iter_any():
                    got += data
                error = False
        except aiohttp.ClientError as e:
            error = True
    if path == "/echo" or path.startswith("/redirect") and got.startswith(b"{"):
        echo = json.loads(got)
        # aiohttp names a type for any body it is given, and we do not.
        if echo["headers"].get("content-type") == "application/octet-stream":
            del echo["headers"]["content-type"]
        got = json.dumps(echo, sort_keys=True).encode()
    return {"method": method, "path": path, "headers": [list(h) for h in headers.items()], "body": body, "status": status,
            "length": len(got), "got": got[:400].decode("latin-1"), "error": error}


async def main():
    peer = subprocess.Popen([sys.executable, str(ROOT / "tools/oracle/live_peer.py"), "serve", str(ROOT / "testdata/live/server.pem"),
                             str(ROOT / "testdata/live/server.key")], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    port = json.loads(peer.stdout.readline())["http"]
    print(json.dumps([await run(port, *c) for c in CASES], indent=0))
    peer.stdin.close()


asyncio.run(main())
