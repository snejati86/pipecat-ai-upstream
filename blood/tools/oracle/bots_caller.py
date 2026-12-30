"""A caller who talks to a bot under test: a Twilio media stream, or an RTVI client over protobuf.

`Caller(port, "twilio" | "rtvi", ...).run(steps)` plays its steps with real audio at the pace of a phone, and reports what
it heard and how fast. Steps:

    {"listen": 1}          wait until the bot has said something and is quiet again
    {"say": line}          say one of `bots_voice.LINES`
    {"hear_ms": n}         wait until the bot has spoken for n ms of its current turn
    {"control": {..}}      tell the fake providers to misbehave
    {"sleep": s}           wait
    {"send": message}      send an RTVI message
    {"raw": message}       send a WebSocket message as it is: text, or bytes given as a list of numbers
    {"hangup": how}        "stop" as Twilio ends a stream, "close" the socket, or "drop" the connection
    {"until_closed": s}    wait for the bot to hang up
"""
import asyncio, base64, json, os, struct, urllib.request

from bots_voice import LINES, loud, pcm_to_ulaw, recognize_line, speak, ulaw_to_pcm
from live_peer import CLOSE, Closed, MiniWs, read_head

QUIET = 1.5


def varint(n):
    out = bytearray()
    while n > 127:
        out.append(n & 127 | 128)
        n >>= 7
    return bytes(out + bytes([n]))


def field(number, value):
    if isinstance(value, int):
        return varint(number << 3) + varint(value)
    return varint(number << 3 | 2) + varint(len(value)) + value


def parse_proto(data):
    """The fields of a protobuf message whose types are varints and byte strings."""
    out, i = {}, 0

    def number():
        nonlocal i
        n = shift = 0
        while True:
            b = data[i]
            i += 1
            n |= (b & 127) << shift
            shift += 7
            if b < 128:
                return n

    while i < len(data):
        tag = number()
        if tag & 7 == 0:
            out[tag >> 3] = number()
        else:
            n = number()
            out[tag >> 3] = data[i : i + n]
            i += n
    return out


async def post(port, what):
    def go():
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        opener.open(urllib.request.Request(f"http://127.0.0.1:{port}/control", json.dumps(what).encode()), timeout=5).read()

    await asyncio.get_running_loop().run_in_executor(None, go)


class Caller:
    def __init__(self, port, kind, providers=0, sid="1", name=None, path="/ws"):
        self.port, self.kind, self.providers, self.sid, self.name, self.path = port, kind, providers, sid, name, path
        self.rate = 8000 if kind == "twilio" else 16000
        self.out_rate = 8000 if kind == "twilio" else 24000
        self.closed = None
        self.voice = asyncio.Queue()
        self.turns, self.turn, self.turn_ms, self.last_voice, self.clears = [], None, 0.0, None, 0
        self.said_at, self.spoke_at, self.latencies, self.messages, self.sizes = None, 0.0, [], [], {}
        self.ended = asyncio.Event()

    def now(self):
        return asyncio.get_running_loop().time()

    def connection(self, *args):
        return MiniWs(*args)

    async def open(self):
        for attempt in range(400):
            try:
                self.reader, self.writer = await asyncio.open_connection("127.0.0.1", self.port)
                break
            except ConnectionRefusedError:
                await asyncio.sleep(0.05)
        self.writer.write(f"GET {self.path} HTTP/1.1\r\nHost: 127.0.0.1:{self.port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {base64.b64encode(os.urandom(16)).decode()}\r\n\r\n".encode())
        (_, status, _), _ = await read_head(self.reader)
        assert status == "101", status
        self.ws = self.connection(self.reader, self.writer, True)
        if self.kind == "twilio":
            await self.ws.send(json.dumps({"event": "connected", "protocol": "Call", "version": "1.0.0"}))
            given = {"from_number": "+15550001", "to_number": "+15550002", **({"caller_name": self.name} if self.name else {})}
            start = {"streamSid": f"MZ{self.sid}", "accountSid": "AC1", "callSid": f"CA{self.sid}", "tracks": ["inbound"], "mediaFormat": {"encoding": "audio/x-mulaw", "sampleRate": 8000, "channels": 1}, "customParameters": given}
            await self.ws.send(json.dumps({"event": "start", "sequenceNumber": "1", "start": start, "streamSid": f"MZ{self.sid}"}))
        else:
            await self.send_message({"label": "rtvi-ai", "type": "client-ready", "id": "ready", "data": {"version": "2.5.0", "about": {"library": "fake-caller"}}})

    async def send_message(self, message):
        await self.ws.send(field(4, field(1, json.dumps(message).encode())))

    async def send_audio(self, pcm):
        if self.kind == "twilio":
            await self.ws.send(json.dumps({"event": "media", "streamSid": f"MZ{self.sid}", "media": {"track": "inbound", "payload": base64.b64encode(pcm_to_ulaw(pcm)).decode()}}))
        else:
            await self.ws.send(field(2, field(3, pcm) + field(4, self.rate) + field(5, 1)))

    async def microphone(self):
        """20 ms every 20 ms, silent unless something is being said."""
        size = self.rate // 50 * 2
        speech, done, due = b"", None, self.now()
        while not self.ended.is_set():
            if not speech and not self.voice.empty():
                speech, done = self.voice.get_nowait()
            chunk, speech = speech[:size], speech[size:]
            await self.send_audio(chunk.ljust(size, b"\0"))
            if done and not speech:
                self.said_at = self.spoke_at = self.now()
                done.set()
                done = None
            due += 0.02
            await asyncio.sleep(max(0, due - self.now()))

    def heard(self, pcm):
        n = len(pcm) // 2
        self.sizes[n] = self.sizes.get(n, 0) + 1
        now = self.now()
        if not loud(pcm):
            return
        if self.turn is None or self.said_at or now - self.last_voice > QUIET:
            self.turn = {"pcm": b"", "at": now}
            self.turns.append(self.turn)
            self.turn_ms = 0.0
        if self.said_at:
            self.latencies.append(round((now - self.said_at) * 1000))
            self.said_at = None
        self.turn["pcm"] += pcm
        self.turn_ms += n / self.out_rate * 1000
        self.last_voice = now

    async def listen(self):
        try:
            while True:
                m = await self.ws.recv()
                if self.kind == "twilio":
                    e = json.loads(m)
                    assert e["streamSid"] == f"MZ{self.sid}", e
                    if e["event"] == "media":
                        self.heard(ulaw_to_pcm(base64.b64decode(e["media"]["payload"])))
                    elif e["event"] == "clear":
                        self.clears += 1
                    else:
                        self.messages.append(e)
                    continue
                f = parse_proto(m)
                if 2 in f:
                    a = parse_proto(f[2])
                    assert a[4] == self.out_rate, a[4]
                    self.heard(a[3])
                elif 4 in f:
                    self.messages.append(json.loads(parse_proto(f[4])[1]))
                elif 5 in f:
                    self.clears += 1
                else:
                    self.messages.append({"proto": sorted(f)})
        except Closed as e:
            self.closed = e.code
        self.ended.set()

    async def sent(self, sending):
        """Whether a message that crosses the bot's goodbye still goes out is chance. The next step that waits finds the bot gone."""
        try:
            await sending
        except ConnectionError:
            pass

    async def step(self, s):
        if "listen" in s:
            # An answer to what was said last, or whatever comes first.
            while self.turn is None or self.turn["at"] < self.spoke_at or self.now() - self.last_voice <= QUIET:
                await asyncio.sleep(0.02)
        elif "say" in s:
            done = asyncio.Event()
            # Without the pilot tone's first moments a phone's VAD would cut, so every line is over a second long.
            ms = s.get("ms", max(900, 40 * len(s["say"])))
            self.voice.put_nowait((speak(LINES.index(s["say"]), ms, self.rate), done))
            await done.wait()
        elif "hear_ms" in s:
            while self.turn is None or self.now() - self.last_voice > QUIET or self.turn_ms < s["hear_ms"]:
                await asyncio.sleep(0.01)
        elif "control" in s:
            await post(self.providers, s["control"])
        elif "send" in s:
            self.spoke_at = self.now()  # It may be a message that wants an answer.
            await self.sent(self.send_message(s["send"]))
        elif "raw" in s:
            await self.sent(self.ws.send(s["raw"] if isinstance(s["raw"], str) else bytes(s["raw"])))
        elif "sleep" in s:
            await asyncio.sleep(s["sleep"])
        elif "until_closed" in s:
            await asyncio.wait_for(self.ended.wait(), s["until_closed"])
        elif s["hangup"] == "stop":
            self.ended.set()
            await self.ws.send(json.dumps({"event": "stop", "streamSid": f"MZ{self.sid}", "stop": {"accountSid": "AC1", "callSid": f"CA{self.sid}"}}))
            await self.close()
        elif s["hangup"] == "close":
            self.ended.set()
            await self.close()
        else:
            self.ended.set()
            self.writer.transport.abort()

    async def close(self):
        """Say goodbye. The listener gets the answer."""
        self.ws.closing = True
        self.writer.write(self.ws.frame(CLOSE, struct.pack("!H", 1000)))
        await asyncio.wait({self.listener}, timeout=5)

    async def run(self, steps, limit=20):
        await self.open()
        listener = self.listener = asyncio.create_task(self.listen())
        microphone = asyncio.create_task(self.microphone())
        problem = None
        for i, s in enumerate(steps):
            if "hangup" in s:
                await self.step(s)
                break
            step = asyncio.create_task(self.step(s))
            over = asyncio.create_task(self.ended.wait())
            await asyncio.wait({step, over}, timeout=limit, return_when=asyncio.FIRST_COMPLETED)
            if not step.done():
                await asyncio.sleep(0)
            over.cancel()
            if not step.done() or step.exception():
                problem = f"step {i} {json.dumps(s)}: " + (repr(step.exception()) if step.done() else "the bot hung up" if self.ended.is_set() else "timed out")
                step.cancel()
                break
        if self.closed is None and not self.ended.is_set():
            self.ended.set()
            await self.close()
        self.ended.set()
        for t in (listener, microphone):
            t.cancel()
        heard = []
        for t in self.turns:
            lines, size = [], self.out_rate // 10 * 2
            for i in range(0, len(t["pcm"]) - size + 1, size):
                slot = recognize_line(t["pcm"][i : i + size], self.out_rate)
                if slot is not None and lines and lines[-1][0] == slot:
                    lines[-1][1] += 100
                elif slot is not None:
                    lines.append([slot, 100])
            heard.append([l for l in lines if l[1] >= 200])
        return {"problem": problem, "heard": heard, "latencies": self.latencies, "clears": self.clears, "closed": self.closed, "messages": self.messages, "sizes": {str(k): v for k, v in sorted(self.sizes.items())}}
