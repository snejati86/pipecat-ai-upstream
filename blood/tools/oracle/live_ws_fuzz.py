#!/usr/bin/env python3
"""Record how the `websockets` server answers random frames, hostile frames and odd handshakes.

usage: <python with websockets installed> tools/oracle/live_ws_fuzz.py > testdata/live/ws_fuzz.json

The record has the shape of `ws_server.json`, with requests as latin-1 text. Every client ends its
side of the stream after its last byte, so the answers here are the ones a half-closed client gets.
"""
import asyncio, json, logging, random, struct
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

logging.disable(logging.CRITICAL)
R = random.Random(20)
KEY = "dGhlIHNhbXBsZSBub25jZQ=="
BASE = [("Host", "localhost"), ("Upgrade", "websocket"), ("Connection", "Upgrade"), ("Sec-WebSocket-Key", KEY), ("Sec-WebSocket-Version", "13")]


def request(headers=BASE, line="GET / HTTP/1.1"):
    return line + "\r\n" + "".join(f"{k}: {v}\r\n" for k, v in headers) + "\r\n"


def swap(name, *values):
    """The usual headers with `name` given once for each of `values`."""
    return request([h for h in BASE if h[0] != name] + [(name, v) for v in values])


HANDSHAKES = [
    ("Connection given twice", swap("Connection", "keep-alive", "Upgrade"), []),
    ("Connection with empty items", swap("Connection", ", Upgrade ,,"), []),
    ("Upgrade given twice", swap("Upgrade", "websocket", "websocket"), []),
    ("Upgrade list of one", swap("Upgrade", "websocket,"), []),
    ("Upgrade list of two", swap("Upgrade", "websocket, h2c"), []),
    ("Upgrade in capitals", swap("Upgrade", "WebSocket"), []),
    ("key given twice", swap("Sec-WebSocket-Key", KEY, KEY), []),
    ("empty key", swap("Sec-WebSocket-Key", ""), []),
    ("key of 15 bytes", swap("Sec-WebSocket-Key", "AAAAAAAAAAAAAAAAAAAA"), []),
    ("key of 17 bytes", swap("Sec-WebSocket-Key", "AAAAAAAAAAAAAAAAAAAAAAA="), []),
    ("key with stray bits", swap("Sec-WebSocket-Key", "AAAAAAAAAAAAAAAAAAAAAB=="), []),
    ("version given twice", swap("Sec-WebSocket-Version", "13", "13"), []),
    ("origin given twice", request(BASE + [("Origin", "https://a.example")] * 2), ["https://a.example"]),
    ("origin given twice to an open server", request(BASE + [("Origin", "https://a.example")] * 2), []),
    ("no host", request(BASE[1:]), []),
    ("two hosts", request([("Host", "a"), *BASE]), []),
    ("odd path", request(line="GET /a?b=%zz|{} HTTP/1.1"), []),
    ("path without a slash", request(line="GET x HTTP/1.1"), []),
    ("lower-case method", request(line="get / HTTP/1.1"), []),
    ("made-up method", request(line="BREW / HTTP/1.1"), []),
    ("a body of nothing", request(BASE + [("Content-Length", "0")]), []),
    ("latin-1 header value", request(BASE + [("X-Name", "caf\u00e9")]), []),
    ("many headers", request(BASE + [(f"X-{i}", "v") for i in range(120)]), []),
    ("too many headers", request(BASE + [(f"X-{i}", "v") for i in range(130)]), []),
    ("a long header", request(BASE + [("X-Long", "v" * 9000)]), []),
    ("a long path", request(line="GET /" + "a" * 9000 + " HTTP/1.1"), []),
    ("offers compression", request(BASE + [("Sec-WebSocket-Protocol", "a, b")]), []),
    ("Connection of separators", swap("Connection", ","), []),
    ("Connection that is no list", swap("Connection", "Upgrade; now"), []),
    ("Upgrade with a version", swap("Upgrade", "websocket/13"), []),
    ("key with a space", swap("Sec-WebSocket-Key", "AAAAAAAAAA AAAAAAAAAAA=="), []),
    ("empty version", swap("Sec-WebSocket-Version", ""), []),
    ("empty origin", request(BASE + [("Origin", "")]), ["https://a.example"]),
    ("a body", request(BASE + [("Content-Length", "3")]), []),
    ("chunked body", request(BASE + [("Transfer-Encoding", "chunked")]), []),
    ("bare line feeds", request().replace("\r\n", "\n"), []),
    ("a header without a colon", request(BASE).replace("Host: localhost", "Host localhost"), []),
    ("a header name with a space", request(BASE + [("X Y", "z")]), []),
    ("a folded header", request(BASE + [("X-A", "1\r\n 2")]), []),
    ("HTTP/2", request(line="GET / HTTP/2"), []),
    ("two words", request(line="GET /"), []),
    ("an empty line first", "\r\n" + request(), []),
    ("path that is not ASCII", request(line="GET /\u00e9 HTTP/1.1"), []),
]


def frame(op, data=b"", fin=True, mask=True, rsv=0, width=None):
    n = len(data)
    head = bytes([(0x80 if fin else 0) | rsv | op])
    bit = 0x80 if mask else 0
    width = width or (0 if n < 126 else 2 if n < 65536 else 8)
    head += bytes([bit | n]) if width == 0 else bytes([bit | 126]) + struct.pack("!H", n) if width == 2 else bytes([bit | 127]) + struct.pack("!Q", n)
    if mask:
        key = R.randbytes(4)
        head += key
        data = bytes(b ^ key[i % 4] for i, b in enumerate(data))
    return head + data


def payload():
    n = R.choice([0, 0, 1, 2, 5, 20, 125, 126, 200])
    return R.choice([b"a" * n, ("\u00e9\u20ac" * n).encode()[:n], R.randbytes(n)])


def random_frames():
    out = []
    for _ in range(R.randint(1, 6)):
        roll = R.random()
        if roll < 0.30:
            out.append(frame(R.choice([1, 2]), "h\u00e9\u20ac\U0001f600".encode()[: R.choice([1, 3, 6, 10])], R.random() < 0.6))
        elif roll < 0.50:
            out.append(frame(0, R.choice([b"", b"tail", b"\x82\xac", b"\xa9"]), R.random() < 0.6))
        elif roll < 0.65:
            out.append(frame(R.choice([9, 10]), payload()[:125]))
        elif roll < 0.70:
            out.append(frame(8, struct.pack("!H", R.choice([1000, 1001, 1005, 1006, 1011, 1014, 1015, 2999, 3000, 4999, 5000, 0])) + R.choice([b"", b"bye", b"\xff"]), mask=R.random() < 0.9))
        elif roll < 0.91:
            out.append(frame(R.choice([0, 1, 1, 2, 2, 9, 10, R.randrange(16)]), payload(), R.random() < 0.8, R.random() < 0.95, R.choice([0] * 9 + [0x10, 0x40]), R.choice([None] * 6 + [2, 8])))
        elif roll < 0.92:
            out.append(frame(R.choice([1, 2]), payload(), mask=False)[: R.randint(1, 6)])
        elif roll < 0.94:
            out.append(R.randbytes(R.randint(1, 12)))
    return out


HOSTILE = [
    ("unmasked close with an invalid code", frame(8, b"\x00\x00", mask=False)),
    ("unmasked close with a bad reason", frame(8, b"\x03\xe8\xff", mask=False)),
    ("one byte", b"\x81"),
    ("only half a header of a fragmented ping", b"\x09"),
    ("a length of 2^64 - 1", b"\x82\xff" + b"\xff" * 8 + b"\0\0\0\0"),
    ("a length of 2^63 - 1", b"\x82\xff\x7f" + b"\xff" * 7 + b"\0\0\0\0"),
    ("a header without a mask and no body yet", b"\x81\x05"),
    ("a fragment larger than the limit", frame(2, b"a" * 90, False) + frame(0, b"b" * 200)),
    ("exactly the limit", frame(2, b"a" * 256)),
    ("one more than the limit", frame(2, b"a" * 257)),
    ("fragments of exactly the limit", frame(2, b"a" * 200, False) + frame(0, b"b" * 56)),
    ("a thousand empty fragments", frame(1, b"", False) + frame(0, b"", False) * 1000 + frame(0, b"x")),
]


async def run(req, frames, origins):
    got, done = [], asyncio.Event()

    async def handler(ws):
        try:
            async for m in ws:
                got.append({"text": m} if isinstance(m, str) else {"hex": m.hex()})
        except ConnectionClosed:
            pass
        done.set()

    async with serve(handler, "127.0.0.1", 0, origins=origins or None, max_size=256, ping_interval=None, compression=None) as server:
        reader, writer = await asyncio.open_connection("127.0.0.1", server.sockets[0].getsockname()[1])
        writer.write(req.encode("latin-1"))
        try:
            head = (await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 2)).decode()
        except asyncio.IncompleteReadError as e:
            # Not HTTP: the connection ends without a word.
            assert not e.partial
            writer.close()
            return {"status": 0, "body": "", "messages": [], "sent": []}
        status = int(head.split()[1])
        if status != 101:
            body = (await reader.read()).decode()
            writer.close()
            return {"status": status, "body": body, "messages": [], "sent": []}
        # One at a time: bad UTF-8 is only noticed when the handler reads the message.
        for f in frames:
            writer.write(f)
            await asyncio.sleep(0.002)
        writer.write_eof()
        out = await asyncio.wait_for(reader.read(), 5)
        writer.close()
        await done.wait()
    sent, at = [], 0
    while at < len(out):
        op, n = out[at] & 0x0F, out[at + 1]
        assert n < 126
        body = out[at + 2 : at + 2 + n]
        sent.append({"op": op, "hex": (body[:2] if op == 8 else body).hex()})
        at += 2 + n
    accept = head.split("Sec-WebSocket-Accept: ")[1].split("\r\n")[0]
    return {"status": status, "body": "", "accept": accept, "messages": got, "sent": sent}


async def main():
    cases = [(name, req, [], origins) for name, req, origins in HANDSHAKES]
    cases += [(name, request(), [frames], []) for name, frames in HOSTILE]
    cases += [(f"random {i}", request(), random_frames(), []) for i in range(250)]
    out = []
    for name, req, frames, origins in cases:
        want = await run(req, frames, origins)
        out.append({"name": name, "request": req, "frames": b"".join(frames).hex(), "origins": origins, "max_size": 256, **want})
    print("[" + ",\n".join(json.dumps(c) for c in out) + "]")


asyncio.run(main())
