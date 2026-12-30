"""Clients of the runner, for `pipecat/runner/server_tests.blood`. Needs the standard library only.

`runner_client.py PORT http|page|phone|token|hostile|refused` prints a line of JSON about what happened.
"""

import base64, json, os, socket, struct, sys, time


def connect(port):
    s = socket.create_connection(("127.0.0.1", port), 10)
    s.settimeout(10)
    return s


def read_all(s):
    out = b""
    while True:
        try:
            got = s.recv(65536)
        except ConnectionResetError:
            break
        if not got:
            break
        out += got
    return out


def request(port, method, path, headers=(), body=b""):
    s = connect(port)
    head = [f"{method} {path} HTTP/1.1", "Host: bot.example", f"Content-Length: {len(body)}", *(f"{k}: {v}" for k, v in headers)]
    s.sendall("\r\n".join(head).encode() + b"\r\n\r\n" + body)
    raw = read_all(s)
    s.close()
    head, _, rest = raw.partition(b"\r\n\r\n")
    lines = head.decode().split("\r\n")
    return int(lines[0].split()[1]), dict(l.lower().split(": ", 1) for l in lines[1:]), rest


class Socket:
    def __init__(self, port, path, headers=()):
        self.s = connect(port)
        key = base64.b64encode(os.urandom(16)).decode()
        head = [f"GET {path} HTTP/1.1", "Host: x", "Upgrade: websocket", "Connection: Upgrade", f"Sec-WebSocket-Key: {key}", "Sec-WebSocket-Version: 13"]
        self.s.sendall("\r\n".join(head + [f"{k}: {v}" for k, v in headers]).encode() + b"\r\n\r\n")
        self.rx = b""
        while b"\r\n\r\n" not in self.rx:
            got = self.s.recv(65536)
            if not got:
                break
            self.rx += got
        head, _, self.rx = self.rx.partition(b"\r\n\r\n")
        self.head = head.decode().split("\r\n")
        self.status = int(self.head[0].split()[1])

    def send(self, op, data):
        mask = os.urandom(4)
        n = len(data)
        size = bytes([0x80 | n]) if n < 126 else bytes([0x80 | 126]) + struct.pack(">H", n)
        self.s.sendall(bytes([0x80 | op]) + size + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(data)))

    def need(self, n):
        while len(self.rx) < n:
            got = self.s.recv(65536)
            if not got:
                raise EOFError
            self.rx += got

    def recv(self):
        while True:
            self.need(2)
            op, n, at = self.rx[0] & 15, self.rx[1] & 127, 2
            if n == 126:
                self.need(4)
                n, at = struct.unpack(">H", self.rx[2:4])[0], 4
            self.need(at + n)
            data, self.rx = self.rx[at : at + n], self.rx[at + n :]
            if op == 9:
                self.send(10, data)
            elif op != 10:
                return op, data


def text_frame(text):
    inner = b"\x0a\x01n\x12\x01n\x1a" + bytes([len(text)]) + text.encode()
    return b"\x0a" + bytes([len(inner)]) + inner


def text_of(data):
    """The text of a protobuf `Frame` that holds a `TextFrame`."""
    if data[:1] != b"\x0a":
        return None
    i = 2
    while i < len(data):
        if data[i] == 0x08:
            i += 2
            while data[i - 1] & 0x80:
                i += 1
            continue
        n = data[i + 1]
        if data[i] == 0x1A:
            return data[i + 2 : i + 2 + n].decode()
        i += 2 + n
    return None


def talk(ws, says, greeted=False):
    """Hear the greeting, unless it has been, then say something and listen until the bot hangs up."""
    seen, closed = [], None
    while not greeted:
        if t := text_of(ws.recv()[1]):
            seen.append(t)
            greeted = True
    ws.send(2, text_frame(says))
    try:
        while True:
            op, data = ws.recv()
            if op == 8:
                closed = struct.unpack(">H", data[:2])[0] if data else 1005
                ws.send(8, data)
                break
            if op == 2 and (t := text_of(data)):
                seen.append(t)
    except EOFError:
        pass
    return seen, closed


def http(port):
    out = {}
    status, headers, body = request(port, "GET", "/status", [("Origin", "https://a.example")])
    out["status"] = [status, json.loads(body), headers.get("access-control-allow-origin"), headers.get("connection")]
    out["missing"] = request(port, "GET", "/nope")[0]
    chunked = connect(port)
    chunked.sendall(b"POST /start HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n8\r\n{\"transp\r\n")
    time.sleep(0.05)
    chunked.sendall(b"10\r\nort\":\"twilio\"}  \r\n0\r\n\r\n")
    raw = read_all(chunked)
    out["chunked"] = json.loads(raw.partition(b"\r\n\r\n")[2])
    form = b'--b\r\nContent-Disposition: form-data; name="file"; filename="a.png"\r\nContent-Type: image/png\r\n\r\nPNG\r\n--b--\r\n'
    status, _, body = request(port, "POST", "/files", [("Content-Type", "multipart/form-data; boundary=b")], form)
    out["upload"] = [status, json.loads(body)["name"]]
    # A client that waits to be told to go on.
    s = connect(port)
    s.sendall(b"POST /start HTTP/1.1\r\nHost: x\r\nContent-Length: 22\r\nExpect: 100-continue\r\n\r\n")
    first = s.recv(100)
    s.sendall(b'{"transport":"plivo"} ')
    out["expect"] = [first.startswith(b"HTTP/1.1 100"), read_all(s).startswith(b"HTTP/1.1 200")]
    # The bot of a session without a place refuses it, and the runner goes on.
    out["after"] = request(port, "GET", "/status")[0]
    return out


def page(port):
    a, b = Socket(port, "/ws-client"), Socket(port, "/ws-client?x=1")
    a.send(2, text_frame("hi"))
    first = []
    while len(first) < 2:
        if t := text_of(a.recv()[1]):
            first.append(t)
    # The greeting and the answer can overtake each other.
    out = {"status": a.status, "first": sorted(first), "second": talk(b, "bye")}
    # The first is still there.
    out["last"] = talk(a, "bye", True)
    # One that leaves without a word does no harm.
    gone = Socket(port, "/ws-client")
    gone.s.close()
    out["again"] = talk(Socket(port, "/ws-client"), "bye")
    return out


def phone(port):
    out = {}
    ws = Socket(port, "/ws")
    # Exotel, because it has no API to hang up with.
    ws.send(1, json.dumps({"event": "connected"}).encode())
    start = {"stream_sid": "MZ1", "call_sid": "CA1", "account_sid": "AC1", "custom_parameters": {"who": "me"}}
    ws.send(1, json.dumps({"event": "start", "stream_sid": "MZ1", "start": start}).encode())
    ws.send(1, json.dumps({"event": "media", "stream_sid": "MZ1", "media": {"payload": base64.b64encode(b"\0" * 640).decode()}}).encode())
    heard, closed = [], None
    try:
        while True:
            op, data = ws.recv()
            if op == 8:
                closed = struct.unpack(">H", data[:2])[0]
                ws.send(8, data)
                break
            heard.append(json.loads(data)["event"])
    except EOFError:
        pass
    out["call"] = [sorted(set(heard)), closed]
    ws = Socket(port, "/ws", [("a2a-extensions", "x"), ("Authorization", "Bearer key")])
    out["connect"] = [ws.status, [h for h in ws.head if h.lower().startswith("a2a")]]
    ws.s.close()
    out["stranger"] = Socket(port, "/ws", [("a2a-extensions", "x"), ("Authorization", "Bearer no")]).status
    return out


def token(port):
    token = json.loads(request(port, "POST", "/start", body=b'{"transport":"websocket"}')[2])["token"]
    out = {"none": Socket(port, "/ws-client").status}
    out["origin"] = Socket(port, "/ws-client", [("Origin", "https://evil.example"), ("Authorization", "Bearer " + token)]).status
    token = json.loads(request(port, "POST", "/start", body=b'{"transport":"websocket"}')[2])["token"]
    good = Socket(port, "/ws-client/" + token, [("Origin", "https://a.example")])
    out["good"] = [good.status, talk(good, "bye")]
    out["replay"] = Socket(port, "/ws-client/" + token, [("Origin", "https://a.example")]).status
    return out


def refused(port):
    ws = Socket(port, "/ws-client")
    return {"open": ws.status, "rest": len(read_all(ws.s))}


def hostile(port):
    """Connections that say nothing, leave early or make no sense don't keep the runner from serving others."""
    idle = [connect(port) for _ in range(20)]
    gone = connect(port)
    gone.sendall(b"POST /start HTTP/1.1\r\nContent-Length: 99999\r\n\r\n{")
    gone.close()
    out = {"garbage": 0, "big": 0}
    s = connect(port)
    s.sendall(b"\x16\x03\x01\x02\x00\x01\x00\r\n\r\n")
    out["garbage"] = read_all(s)[:12].decode()
    s = connect(port)
    s.sendall(b"POST /files HTTP/1.1\r\nHost: x\r\nContent-Length: 99999999999\r\n\r\n")
    out["big"] = read_all(s)[:12].decode()
    ws = Socket(port, "/ws")
    ws.send(1, b"nonsense")
    ws.s.close()
    out["status"] = request(port, "GET", "/status")[0]
    [i.close() for i in idle]
    return out


print(json.dumps(globals()[sys.argv[2]](int(sys.argv[1])), sort_keys=True), flush=True)
