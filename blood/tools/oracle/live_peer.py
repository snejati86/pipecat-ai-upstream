#!/usr/bin/env python3
"""The other end of the live driver's integration tests, all on 127.0.0.1.

usage: python3 tools/oracle/live_peer.py serve <cert.pem> <key.pem>
       python3 tools/oracle/live_peer.py client <port> <scenario> [message...]

`serve` prints one JSON line naming its ports and runs until stdin closes. `client` plays a scenario
against a WebSocket server under test and prints what it saw as JSON. HTTP is written by hand so that
bytes split exactly where a test wants. WebSockets use the `websockets` library when this interpreter
has it, as upstream does, and the small implementation below otherwise.
"""
import asyncio, base64, hashlib, json, os, socket, ssl, struct, sys

try:
    import websockets
    from websockets.asyncio.client import connect as lib_connect
    from websockets.asyncio.server import serve as lib_serve
except ImportError:
    websockets = None

TEXT, BINARY, CLOSE, PING, PONG = 1, 2, 8, 9, 10


class Closed(Exception):
    def __init__(self, code, reason):
        super().__init__(code, reason)
        self.code, self.reason = code, reason


class MiniWs:
    """One RFC 6455 connection after its handshake."""

    def __init__(self, reader, writer, mask):
        self.reader, self.writer, self.mask, self.closing, self.pongs = reader, writer, mask, False, 0

    def frame(self, op, data, fin=True):
        bit = 0x80 if self.mask else 0
        head = bytes([(0x80 if fin else 0) | op])
        n = len(data)
        if n < 126:
            head += bytes([bit | n])
        elif n < 65536:
            head += bytes([bit | 126]) + struct.pack("!H", n)
        else:
            head += bytes([bit | 127]) + struct.pack("!Q", n)
        if self.mask:
            key = os.urandom(4)
            pad = (key * (n // 4 + 1))[:n]
            head += key
            data = (int.from_bytes(data, "big") ^ int.from_bytes(pad, "big")).to_bytes(n, "big") if n else b""
        return head + data

    async def send(self, message):
        op, data = (TEXT, message.encode()) if isinstance(message, str) else (BINARY, message)
        self.writer.write(self.frame(op, data))
        await self.writer.drain()

    async def close(self, code=1000, reason=""):
        if not self.closing:
            self.closing = True
            self.writer.write(self.frame(CLOSE, struct.pack("!H", code) + reason.encode()))
            await self.writer.drain()
            try:
                while True:
                    await self.recv()
            except Closed:
                pass

    async def recv(self):
        parts, kind = b"", None
        while True:
            try:
                a, b = await self.reader.readexactly(2)
                n = b & 0x7F
                if n == 126:
                    n = struct.unpack("!H", await self.reader.readexactly(2))[0]
                elif n == 127:
                    n = struct.unpack("!Q", await self.reader.readexactly(8))[0]
                key = await self.reader.readexactly(4) if b & 0x80 else b"\0\0\0\0"
                data = await self.reader.readexactly(n)
            except (asyncio.IncompleteReadError, OSError):
                self.writer.close()
                raise Closed(1006, "")
            if n:
                pad = (key * (n // 4 + 1))[:n]
                data = (int.from_bytes(data, "big") ^ int.from_bytes(pad, "big")).to_bytes(n, "big")
            op = a & 0x0F
            if op == PING:
                self.writer.write(self.frame(PONG, data))
            elif op == PONG:
                self.pongs += 1
            elif op == CLOSE:
                if not self.closing:
                    self.closing = True
                    self.writer.write(self.frame(CLOSE, data))
                self.writer.close()
                raise Closed(struct.unpack("!H", data[:2])[0] if n >= 2 else 1005, data[2:].decode())
            else:
                kind = op or kind
                parts += data
                if a & 0x80:
                    return parts.decode() if kind == TEXT else parts


def accept_key(key):
    return base64.b64encode(hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()


async def read_head(reader):
    head = (await reader.readuntil(b"\r\n\r\n")).decode()
    lines = head.split("\r\n")
    headers = [line.split(": ", 1) for line in lines[1:] if line]
    return lines[0].split(" ", 2), headers


# ---- HTTP server ----

aborted = 0
endings = []
connections = 0
visits = {}


async def http_conn(reader, writer, other_port):
    global aborted, connections
    connections += 1
    me, served, method = connections, 0, ""

    def reply(status, body, extra=""):
        writer.write(f"HTTP/1.1 {status} X\r\nContent-Length: {len(body)}\r\n{extra}\r\n".encode() + (b"" if method == "HEAD" else body))

    try:
        while True:
            (method, path, _), headers = await read_head(reader)
            lower = {k.lower(): v for k, v in headers}
            body = await reader.readexactly(int(lower.get("content-length", 0)))
            served += 1
            if path == "/stream":
                # Every boundary falls somewhere awkward: inside the head, a chunk size, a chunk and a line end.
                raw = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nX-Kind: stream\r\n\r\n6\r\none \xe2\x82\r\n1;ext=1\r\n\xac\r\nA\r\n two three\r\n0\r\nX-Trailer: t\r\n\r\n"
                cuts = [0, 20, 66, 67, 68, 69, 74, 76, 78, 90, 93, 94, 95, 100, 110, len(raw) - 3, len(raw) - 1, len(raw)]
                for a, b in zip(cuts, cuts[1:]):
                    writer.write(raw[a:b])
                    await writer.drain()
                    await asyncio.sleep(0.003)
            elif path == "/continue":
                writer.write(b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Early Hints\r\nLink: </a>\r\n\r\n")
                reply(200, b"after")
            elif path == "/until-close":
                writer.write(b"HTTP/1.1 200 OK\r\n\r\nto the ")
                await writer.drain()
                await asyncio.sleep(0.01)
                writer.write(b"end")
                break
            elif path == "/empty":
                writer.write(b"HTTP/1.1 204 No Content\r\n\r\n")
            elif path.startswith("/status/"):
                reply(int(path[8:]), b"status body")
            elif path == "/echo":
                shown = {k: v for k, v in lower.items() if k in ("authorization", "content-type", "content-length", "x-test")}
                reply(200, json.dumps({"method": method, "headers": shown, "body": body.decode()}, sort_keys=True).encode())
            elif path.startswith("/redirect/"):
                reply(int(path[10:]), b"moved", "Location: /echo\r\n")
            elif path.startswith("/raw/"):
                writer.write(bytes.fromhex(path[5:]))
                break
            elif path.startswith("/hop/"):
                n = int(path[5:])
                reply(302, b"moved", f"Location: /hop/{n - 1}\r\n") if n else reply(200, b"landed")
            elif path.startswith("/flaky/"):
                # The first request for each path is swallowed, one way or another.
                visits[path] = visits.get(path, 0) + 1
                if visits[path] > 1:
                    reply(200, str(visits[path]).encode())
                elif "reset" in path:
                    writer.get_extra_info("socket").setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                    writer.transport.abort()
                    break
                else:
                    writer.write(b"HTTP/1.1 200 OK\r\nContent-" if "head" in path else b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\npart" if "body" in path else b"")
                    break
            elif path == "/redirect-away":
                reply(302, b"moved", f"Location: http://127.0.0.1:{other_port}/echo\r\n")
            elif path in ("/redirect-far", "/redirect-near"):
                reply(302, b"moved", f"Location: http://127.0.0.1:{other_port}/names\r\n" if path.endswith("far") else "Location: /names\r\n")
            elif path == "/names":
                reply(200, " ".join(sorted(set(lower) - {"host", "accept", "user-agent"})).encode())
            elif path == "/endings":
                reply(200, ", ".join(endings).encode())
            elif path == "/redirect-loop":
                reply(302, b"moved", "Location: redirect-loop\r\n")
            elif path == "/cut":
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\npartial")
                break
            elif path == "/cut-chunked":
                writer.write(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n7\r\npartial\r\n")
                break
            elif path == "/no-answer":
                break
            elif path == "/garbage":
                writer.write(b"SSH-2.0-not-http\r\n\r\n")
                break
            elif path == "/silent":
                await reader.read()
                break
            elif path == "/endless":
                writer.write(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
                try:
                    while not reader.at_eof():
                        writer.write(b"4\r\ntick\r\n")
                        await writer.drain()
                        await asyncio.sleep(0.005)
                finally:
                    aborted += 1
                break
            elif path == "/aborted":
                for _ in range(200):
                    if aborted:
                        break
                    await asyncio.sleep(0.01)
                reply(200, str(aborted).encode())
            elif path == "/conn":
                reply(200, f"{me}.{served}".encode())
            elif path == "/conn-then-close":
                reply(200, f"{me}.{served}".encode())
                break
            elif path == "/big":
                reply(200, bytes(i % 251 for i in range(3_000_000)))
            elif path == "/count":
                reply(200, str(len(body)).encode())
            else:
                reply(404, b"no such path")
            await writer.drain()
    except (asyncio.IncompleteReadError, OSError):
        pass
    finally:
        try:
            await writer.drain()
        except OSError:
            pass
        writer.close()


# ---- WebSocket server ----


async def ws_script(ws, path, headers):
    """Answer one client. `ws` is a `MiniWs` or a `websockets` connection."""
    if path == "/headers":
        await ws.send(json.dumps({"auth": headers.get("Authorization"), "protocol": headers.get("Sec-WebSocket-Protocol")}))
    elif path.startswith("/close/"):
        await ws.close(int(path[7:]), "as asked")
        return
    elif path == "/big":
        await ws.send("x" * 1_000_000)
    elif path == "/sum":
        total = 0
        while (m := await ws.recv()) != "end":
            total += len(m)
        await ws.send(str(total))
    while True:
        await ws.send(await ws.recv())


async def lib_ws(ws):
    try:
        await ws_script(ws, ws.request.path, ws.request.headers)
    except websockets.ConnectionClosed:
        pass


async def raw_ws(reader, writer):
    try:
        (_, path, _), headers = await read_head(reader)
        headers = {k.title().replace("Websocket", "WebSocket"): v for k, v in headers}
        if path == "/reject":
            writer.write(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 2\r\n\r\nno")
            await writer.drain()
            return
        if path.startswith("/reject-"):
            how, text = path[8:], b'{"message": "no such key"}'
            sized = b"HTTP/1.1 403 Forbidden\r\nContent-Length: %d\r\n\r\n" % len(text)
            for part in {
                "sized": [sized[:20], sized[20:], text[:5], text[5:]],
                "chunked": [b"HTTP/1.1 403 Forbidden\r\nTransfer-Encoding: chunked\r\n\r\n5\r\n", text[:5] + b"\r\n", b"%x\r\n" % (len(text) - 5) + text[5:] + b"\r\n0\r\n\r\n"],
                "until-close": [b"HTTP/1.1 403 Forbidden\r\n\r\n" + text[:5], text[5:]],
                "cut": [sized + text[:6]],
                "empty": [b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n"],
                "silent": [sized],
                "huge": [b"HTTP/1.1 500 Oops\r\n\r\n" + b"x" * 3_000_000],
            }[how]:
                writer.write(part)
                await writer.drain()
                await asyncio.sleep(0.01)
            if how in ("sized", "chunked", "empty", "silent"):
                await reader.read()  # Stays open: only the framing says where the answer ends.
            return
        if path == "/hang":
            await reader.read()
            return
        accept = accept_key(headers["Sec-WebSocket-Key"])
        if path == "/bad-accept":
            accept = accept_key("other")
        head = f"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n"
        if "Sec-WebSocket-Protocol" in headers:
            head += f"Sec-WebSocket-Protocol: {headers['Sec-WebSocket-Protocol']}\r\n"
        head = (head + "\r\n").encode()
        ws = MiniWs(reader, writer, False)
        if path == "/split":
            # The greeting arrives with the handshake, then a fragmented message a byte at a time around a ping.
            writer.write(head + ws.frame(TEXT, b"hello"))
            raw = ws.frame(TEXT, "h\u00e9l".encode()[:2], False) + ws.frame(PING, b"are you there") + ws.frame(0, "h\u00e9l".encode()[2:])
            for b in raw:
                writer.write(bytes([b]))
                await writer.drain()
                await asyncio.sleep(0.001)
        else:
            writer.write(head)
        if path == "/note-end":
            endings.append("close frame" if await reader.read(100) else "cut")
            return
        if path == "/vanish":
            await ws.send("going")
            writer.close()
            return
        if path == "/deaf":
            writer.transport.pause_reading()
            await asyncio.sleep(3600)
        if path == "/broken":
            writer.write(b"\xff\xff")
            await reader.read()
            return
        await ws_script(ws, path, headers)
    except (Closed, asyncio.IncompleteReadError, OSError):
        pass
    finally:
        writer.close()


async def serve(cert, key):
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(cert, key)
    ports = {}
    here = "127.0.0.1"

    def port(server):
        return server.sockets[0].getsockname()[1]

    other = await asyncio.start_server(lambda r, w: http_conn(r, w, 0), here, 0)
    ports["http"] = port(await asyncio.start_server(lambda r, w: http_conn(r, w, port(other)), here, 0))
    ports["https"] = port(await asyncio.start_server(lambda r, w: http_conn(r, w, 0), here, 0, ssl=tls))
    ports["raw"] = port(await asyncio.start_server(raw_ws, here, 0))
    if websockets:
        ports["ws"] = port(await lib_serve(lib_ws, here, 0, select_subprotocol=lambda ws, offered: offered[0] if offered else None).__aenter__())
        ports["wss"] = port(await lib_serve(lib_ws, here, 0, ssl=tls).__aenter__())
    else:
        ports["ws"] = ports["raw"]
        ports["wss"] = port(await asyncio.start_server(raw_ws, here, 0, ssl=tls))
    with socket.socket() as s:
        s.bind((here, 0))
        ports["refused"] = s.getsockname()[1]
    ports["library"] = bool(websockets)
    print(json.dumps(ports), flush=True)
    await asyncio.get_running_loop().run_in_executor(None, sys.stdin.read)
    os._exit(0)


# ---- WebSocket client ----


class Client:
    """A client that notes what it hears."""

    def __init__(self, port):
        self.port, self.seen, self.ws, self.closed = port, [], None, None

    async def open(self, origin=None):
        for attempt in range(100):
            try:
                if websockets:
                    self.ws = await lib_connect(f"ws://127.0.0.1:{self.port}/", origin=origin, proxy=None)
                    return self
                reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
                extra = f"Origin: {origin}\r\n" if origin else ""
                writer.write(f"GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {base64.b64encode(os.urandom(16)).decode()}\r\n{extra}\r\n".encode())
                (_, status, _), _ = await read_head(reader)
                if status != "101":
                    self.closed = int(status)
                    return self
                self.ws = MiniWs(reader, writer, True)
                return self
            except ConnectionRefusedError:
                await asyncio.sleep(0.02)
            except Exception as e:
                if websockets and isinstance(e, websockets.InvalidStatus):
                    self.closed = e.response.status_code
                    return self
                raise
        raise SystemExit("could not connect")

    async def hear(self, count=None):
        """Collect `count` messages, or all until the server closes."""
        try:
            while count is None or count > 0:
                m = await asyncio.wait_for(self.ws.recv(), 10)
                self.seen.append(m if isinstance(m, str) else "hex:" + m.hex())
                count = None if count is None else count - 1
        except Closed as e:
            self.closed = e.code
        except Exception as e:
            if not (websockets and isinstance(e, websockets.ConnectionClosed)):
                raise
            self.closed = e.rcvd.code if e.rcvd else 1006


async def twilio(c):
    """A Twilio media stream: speak, talk over the bot's answer, press the pound key, hear it say goodbye."""

    def event(kind, **more):
        return json.dumps({"event": kind, "streamSid": "MZ1", **more})

    async def next_event():
        message = json.loads(await asyncio.wait_for(c.ws.recv(), 10))
        assert message["streamSid"] == "MZ1", message
        return message["event"], base64.b64decode(message.get("media", {}).get("payload", ""))

    now = asyncio.get_running_loop().time
    await c.open()
    await c.ws.send(json.dumps({"event": "connected", "protocol": "Call", "version": "1.0.0"}))
    start = {"streamSid": "MZ1", "callSid": "CA1", "accountSid": "AC1", "customParameters": {"from_number": "+15550001"}}
    await c.ws.send(event("start", start=start))
    # 200 ms of a loud square wave in mu-law, which the bot waits for before it answers.
    for _ in range(10):
        await c.ws.send(event("media", media={"payload": base64.b64encode((b"\x80" * 10 + b"\x00" * 10) * 8).decode()}))
        await asyncio.sleep(0.02)
    heard, times, sizes = b"", [], []
    while len(times) < 8:
        kind, audio = await next_event()
        assert kind == "media", kind
        heard += audio
        times.append(now())
        sizes.append(len(audio))
    await c.ws.send(event("dtmf", dtmf={"digit": "1"}))
    late = 0
    while (kind := (await next_event())[0]) == "media":
        late += 1
    assert kind == "clear", kind
    await c.ws.send(event("dtmf", dtmf={"digit": "#"}))
    goodbye = b""
    try:
        while True:
            kind, audio = await next_event()
            assert kind == "media", kind
            goodbye += audio
    except Closed as e:
        closed = e.code
    except Exception as e:
        if not (websockets and isinstance(e, websockets.ConnectionClosed)):
            raise
        closed = e.rcvd.code if e.rcvd else 1006
    # The first two chunks are sent at once, and six more take 40 ms each.
    paced = round(1000 * (times[-1] - times[0]))
    print(json.dumps({"sizes": sorted(set(sizes[1:])), "paced": paced, "late": late, "goodbye": len(goodbye), "voices": [len(set(heard)) > 4, len(set(goodbye)) > 4], "closed": closed}))


async def client(port, scenario):
    c = Client(port)
    if scenario == "twilio":
        await twilio(c)
        return
    if scenario == "listen":
        await c.open()
        await c.ws.send("ready")
        await c.hear()
    elif scenario == "send":
        await c.open()
        for m in sys.argv[4:]:
            await c.ws.send(m)
        await c.hear()
    elif scenario == "echo":
        await c.open()
        for m in ("one", "tw\u00f6", "x" * 70_000):
            await c.ws.send(m)
            await c.hear(1)
        c.seen[2] = len(c.seen[2])
        await c.ws.close()
    elif scenario == "two":
        await c.open()
        await c.ws.send("ready")
        await c.hear(1)
        second = await Client(port).open()
        await second.hear()
        await c.ws.send("still here")
        await c.hear(1)
        await c.ws.close()
        third = await Client(port).open()
        await third.ws.send("next")
        await third.hear(1)
        await third.ws.close()
        print(json.dumps({"first": c.seen, "second": second.closed, "third": third.seen}))
        return
    elif scenario == "half-close":
        # Ends its side right after a message, a ping and a frame that is refused, and waits for the answers.
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        ws = MiniWs(reader, writer, True)
        writer.write(f"GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {base64.b64encode(b'k' * 16).decode()}\r\n\r\n".encode())
        await read_head(reader)
        writer.write(ws.frame(TEXT, b"last") + ws.frame(PING, b"p") + b"\x81\x01a")
        writer.write_eof()
        answer = await reader.read()
        print(json.dumps({"seen": answer[:3].hex(), "closed": struct.unpack("!H", answer[5:7])[0] if len(answer) > 6 else None}))
        return
    elif scenario == "times":
        loop = asyncio.get_running_loop()
        await c.open()
        await c.ws.send("ready")
        start, at = None, []
        try:
            while True:
                m = await asyncio.wait_for(c.ws.recv(), 10)
                start = start or loop.time()
                at.append([round((loop.time() - start) * 1000), len(m)])
        except Exception:
            pass
        print(json.dumps({"times": at, "start_ms": round(start * 1000)}))
        return
    elif scenario == "origin":
        await c.open("https://evil.example")
        ok = await Client(port).open("https://app.example")
        await ok.ws.close()
        print(json.dumps({"refused": c.closed, "allowed": ok.closed}))
        return
    print(json.dumps({"seen": c.seen, "closed": c.closed}))


if __name__ == "__main__":
    if sys.argv[1] == "serve":
        asyncio.run(serve(sys.argv[2], sys.argv[3]))
    else:
        asyncio.run(client(int(sys.argv[2]), sys.argv[3]))
