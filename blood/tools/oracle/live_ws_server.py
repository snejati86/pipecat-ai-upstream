#!/usr/bin/env python3
"""Record how the `websockets` server upstream uses answers raw client bytes.

usage: <python with websockets installed> tools/oracle/live_ws_server.py > testdata/live/ws_server.json

Each case sends `request` and then `frames` over TCP and records the HTTP status and body of the
answer, the messages the handler received, and every frame the server sent back (a close frame as its
code alone, since only the wording of reasons is ours).
"""
import asyncio, json, logging, os, struct
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

logging.disable(logging.CRITICAL)
MASK = b"\x11\x22\x33\x44"


def frame(op, data=b"", fin=True, mask=MASK, rsv=0):
    head = bytes([(0x80 if fin else 0) | rsv | op])
    bit = 0x80 if mask else 0
    if len(data) < 126:
        head += bytes([bit | len(data)])
    elif len(data) < 65536:
        head += bytes([bit | 126]) + struct.pack("!H", len(data))
    else:
        head += bytes([bit | 127]) + struct.pack("!Q", len(data))
    if mask:
        head += mask
        data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
    return head + data


def request(drop=(), line="GET /ws?x=1 HTTP/1.1", **over):
    headers = {
        "Host": "localhost", "Upgrade": "websocket", "Connection": "Upgrade",
        "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ==", "Sec-WebSocket-Version": "13",
    }
    headers.update({k.replace("_", "-"): v for k, v in over.items()})
    return line + "\r\n" + "".join(f"{k}: {v}\r\n" for k, v in headers.items() if k not in drop) + "\r\n"


T, B, C, CLOSE, PING, PONG = 1, 2, 0, 8, 9, 10
close = frame(CLOSE, struct.pack("!H", 1000) + b"bye")
OK = request()
CASES = [
    ("text and binary", OK, [frame(T, "héllo".encode()), frame(B, b"\0\1\2"), close], [], 1 << 20),
    ("empty messages", OK, [frame(T), frame(B), close], [], 1 << 20),
    ("126 byte payload", OK, [frame(B, b"a" * 126), close], [], 1 << 20),
    ("fragments with a ping between", OK, [frame(T, "h\u00e9".encode()[:2], False), frame(PING, b"p"), frame(C, "\u00e9".encode()[1:]), close], [], 1 << 20),
    ("pong is ignored", OK, [frame(PONG, b"x"), frame(T, b"after"), close], [], 1 << 20),
    ("close without a code", OK, [frame(CLOSE)], [], 1 << 20),
    ("close with a one byte body", OK, [frame(CLOSE, b"\x03")], [], 1 << 20),
    ("close with an invalid code", OK, [frame(CLOSE, struct.pack("!H", 1005))], [], 1 << 20),
    ("close with a bad reason", OK, [frame(CLOSE, struct.pack("!H", 1000) + b"\xff")], [], 1 << 20),
    ("close inside a fragmented message", OK, [frame(T, b"a", False), close], [], 1 << 20),
    ("unmasked frame", OK, [frame(T, b"a", mask=None)], [], 1 << 20),
    ("reserved bit", OK, [frame(T, b"a", rsv=0x40)], [], 1 << 20),
    ("unknown opcode", OK, [frame(3, b"a")], [], 1 << 20),
    ("continuation of nothing", OK, [frame(C, b"a")], [], 1 << 20),
    ("message inside a message", OK, [frame(T, b"a", False), frame(T, b"b")], [], 1 << 20),
    ("fragmented ping", OK, [frame(PING, b"a", False)], [], 1 << 20),
    ("oversized ping", OK, [frame(PING, b"a" * 126)], [], 1 << 20),
    ("text that is not UTF-8", OK, [frame(T, b"ok"), frame(T, b"\xff\xfe")], [], 1 << 20),
    ("too big in one frame", OK, [frame(B, b"a" * 11)], [], 10),
    ("too big in fragments", OK, [frame(B, b"a" * 6, False), frame(C, b"a" * 6)], [], 10),
    ("client vanishes", OK, [frame(T, b"last")], [], 1 << 20),
    ("connection header is a list", request(Connection="keep-alive, Upgrade"), [close], [], 1 << 20),
    ("not GET", request(line="POST / HTTP/1.1"), [], [], 1 << 20),
    ("HTTP/1.0", request(line="GET / HTTP/1.0"), [], [], 1 << 20),
    ("plain HTTP request", request(drop=("Upgrade", "Connection")), [], [], 1 << 20),
    ("wrong upgrade", request(Upgrade="h2c"), [], [], 1 << 20),
    ("no key", request(drop=("Sec-WebSocket-Key",)), [], [], 1 << 20),
    ("bad key", request(Sec_WebSocket_Key="short"), [], [], 1 << 20),
    ("no version", request(drop=("Sec-WebSocket-Version",)), [], [], 1 << 20),
    ("old version", request(Sec_WebSocket_Version="8"), [], [], 1 << 20),
    ("allowed origin", request(Origin="https://app.example"), [close], ["https://other.example", "https://app.example"], 1 << 20),
    ("allowed origin in another case", request(Origin="https://App.example"), [], ["https://app.example"], 1 << 20),
    ("other origin", request(Origin="https://evil.example"), [], ["https://app.example"], 1 << 20),
    ("no origin", OK, [], ["https://app.example"], 1 << 20),
]


async def run(req, frames, origins, max_size):
    got, done = [], asyncio.Event()

    async def handler(ws):
        try:
            async for m in ws:
                got.append({"text": m} if isinstance(m, str) else {"hex": m.hex()})
        except ConnectionClosed:
            pass
        done.set()

    async with serve(handler, "127.0.0.1", 0, origins=origins or None, max_size=max_size, ping_interval=None) as server:
        reader, writer = await asyncio.open_connection("127.0.0.1", server.sockets[0].getsockname()[1])
        writer.write(req.encode())
        head = (await reader.readuntil(b"\r\n\r\n")).decode()
        status = int(head.split()[1])
        if status != 101:
            return {"status": status, "body": (await reader.read()).decode(), "messages": [], "sent": []}
        writer.write(b"".join(frames))
        if not frames or frames[-1][0] & 0x0F != CLOSE:
            await asyncio.sleep(0.1)
            writer.write_eof()
        out = await asyncio.wait_for(reader.read(), 5)
        writer.close()
        await done.wait()
    sent, at = [], 0
    while at < len(out):
        op, n = out[at] & 0x0F, out[at + 1]
        assert n < 126
        body = out[at + 2 : at + 2 + n]
        sent.append({"op": op, "hex": (body[:2] if op == CLOSE else body).hex()})
        at += 2 + n
    return {"status": status, "body": "", "messages": got, "sent": sent}


async def main():
    out = []
    for name, req, frames, origins, max_size in CASES:
        want = await run(req, frames, origins, max_size)
        out.append({"name": name, "request": req, "frames": b"".join(frames).hex(), "origins": origins, "max_size": max_size, **want})
    print(json.dumps(out, indent=0))


asyncio.run(main())
