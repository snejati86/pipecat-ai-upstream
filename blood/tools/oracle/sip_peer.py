"""The other end of the calls in pipecat/sip/live_tests.blood, on 127.0.0.1.

    sip_peer.py callee '{"port": P, ...}'     take one call
    sip_peer.py caller '{"port": P, "to": Q}' place one call, hang up after `talk` ms
    sip_peer.py registrar '{"tls": [cert, key]}'  accept REGISTERs with digest authentication

A call is upstream's SIPConnection (pipecat.transports.sip.connection on the baresip binding) if this Python has it, and a
small endpoint of our own if not: no encryption, PCMU over UDP only. Either sends a 440 Hz tone and the digits given, and
prints what it saw as one line of JSON.
"""

import asyncio
import hashlib
import json
import math
import os
import re
import secrets
import socket
import ssl
import struct
import sys
import time

try:
    from loguru import logger

    from pipecat.transports.sip.connection import SIPConnection
    from pipecat.transports.sip.media_encryption import SIPMediaEncryption
    import baresip  # noqa: F401
except ImportError:
    SIPConnection = None

HERE = "127.0.0.1"


def say(value):
    print(json.dumps(value), flush=True)


def tone(rate, ms):
    return [round(9000 * math.sin(2 * math.pi * 440 * i / rate)) for i in range(rate * ms // 1000)]


def loudness(samples):
    return max((abs(s) for s in samples), default=0)


def tone_share(samples, rate, freq):
    """How much of the power is this frequency, in percent. Goertzel's algorithm."""
    n = len(samples)
    if not n:
        return 0
    w = 2 * math.cos(2 * math.pi * freq / rate)
    a = b = 0.0
    for s in samples:
        a, b = s + w * a - b, a
    power = (a * a + b * b - w * a * b) * 2 / n
    total = sum(s * s for s in samples)
    return round(100 * power / total) if total else 0


def report_of(seen, heard, rate):
    # A stretch from the middle, where the far end talks.
    loud = [i for i, s in enumerate(heard) if abs(s) > 1000]
    talk = heard[loud[0] : loud[-1]] if loud else []
    middle = talk[len(talk) // 4 : len(talk) // 4 + rate // 10]
    seen.update(rate=rate, loud=loudness(heard), talked_ms=len(talk) * 1000 // rate, share=tone_share(middle, rate, 1000))
    return seen


# ---- upstream ----


async def upstream(mode, o):
    c = SIPConnection(
        user="peer",
        domain=o.get("domain", f"{HERE}:{o['port']}"),
        reg_interval=0,
        transport=o.get("transport", "udp"),
        net_interface=HERE,
        sip_port=o["port"],
        audio_codecs=tuple(o["codecs"]) if "codecs" in o else None,
        dtmf_mode=o.get("dtmf", "rtpevent"),
        media_encryption=SIPMediaEncryption.SRTP if o.get("srtp") else SIPMediaEncryption.NONE,
        expose_headers=("X-Case",),
        extra_config=("rtp_ports 21000-21100",),
    )
    seen = {"stack": "upstream", "digits": "", "holds": []}
    established, closed = asyncio.Event(), asyncio.Event()

    def on(name, fn):
        async def handler(_, *args):
            logger.debug(f"PEER {name} {args}")
            fn(*args)

        c.add_event_handler(name, handler)

    on("dtmf", lambda e, *_: seen.update(digits=seen["digits"] + str(getattr(e, "digit", e))))
    on("remote_hold", lambda d: seen["holds"].append(d["on"]))
    on("info", lambda d: seen.update(info=[d["contentType"], d["body"].decode()]))
    on("call_established", lambda d: established.set())

    def end(d):
        seen["reason"] = d["reason"]
        seen["transferred"] = d.get("transferred")
        closed.set()

    on("call_closed", end)
    on("call_failed", lambda d: seen.update(failed=[d["error"], d["message"]]))

    async def incoming(_, data):
        seen["headers"] = data["sipHeaders"]
        seen["from"] = data["sipFrom"]
        if "reject" in o:
            await c.reject(o["reject"])
        else:
            await c.answer()

    c.add_event_handler("incoming", incoming)
    await c.connect()
    say({"ready": True, "stack": "upstream"})
    if mode == "caller":
        await c.dial(f"sip:bot@{HERE}:{o['to']}", headers={"X-Case": "7"})
    if "reject" not in o:
        await asyncio.wait_for(established.wait(), 10)
        seen["encrypted"] = c.media_encrypted
        info = c.audio_info()
        heard, rate = bytearray(), info.rx_sample_rate
        c.write_audio(struct.pack(f"<{rate * o.get('tone', 300) // 1000}h", *tone(rate, o.get("tone", 300))))
        if o.get("digits"):
            await c.send_dtmf(o["digits"])
        until = time.monotonic() + o.get("talk", 10_000) / 1000
        while not closed.is_set() and time.monotonic() < until:
            heard += c.read_audio(1 << 16)
            await asyncio.sleep(0.01)
        heard = list(struct.unpack(f"<{len(heard) // 2}h", bytes(heard)))
        if not closed.is_set():
            await c.hangup()
        report_of(seen, heard, rate)
    await asyncio.wait_for(closed.wait(), 10)
    await asyncio.sleep(0.2)
    await c.disconnect()
    say(seen)


# ---- our own ----


def ulaw(s):
    s = max(-32635, min(32635, s))
    sign, s = (0x80, -s) if s < 0 else (0, s)
    s += 132
    e = s.bit_length() - 8
    return ~(sign | e << 4 | s >> (e + 3) & 15) & 255


def linear(u):
    u = ~u & 255
    s = ((u & 15) * 8 + 132 << (u >> 4 & 7)) - 132
    return -s if u & 0x80 else s


class Message:
    def __init__(self, raw):
        head, _, self.body = raw.partition(b"\r\n\r\n")
        lines = head.decode().split("\r\n")
        self.first = lines[0]
        self.fields = [(k.strip().lower(), v.strip()) for k, _, v in (x.partition(":") for x in lines[1:])]
        self.method = None if self.first.startswith("SIP/") else self.first.split()[0]

    def all(self, name):
        return [v for k, v in self.fields if k == name]

    def __getitem__(self, name):
        return self.all(name)[0]


def reply(m, status, extra=(), body="", tag="peer"):
    to = m["to"] if ";tag=" in m["to"] else m["to"] + f";tag={tag}"
    lines = [f"SIP/2.0 {status}", *(f"Via: {v}" for v in m.all("via")), f"From: {m['from']}", f"To: {to}"]
    lines += [f"Call-ID: {m['call-id']}", f"CSeq: {m['cseq']}", *extra, f"Content-Length: {len(body)}", "", body]
    return "\r\n".join(lines).encode()


def plain(mode, o):
    """One call over UDP, by the letter of RFC 3261 as far as one call over loopback needs it."""
    sip, rtp = socket.socket(type=socket.SOCK_DGRAM), socket.socket(type=socket.SOCK_DGRAM)
    sip.bind((HERE, o["port"]))
    rtp.bind((HERE, 0))
    sip.settimeout(0.002)
    rtp.setblocking(False)
    seen = {"stack": "plain", "digits": "", "holds": [], "encrypted": False}
    ours = f"<sip:peer@{HERE}:{o['port']}>"

    def sdp(way="sendrecv"):
        port = rtp.getsockname()[1]
        return (
            f"v=0\r\no=- 1 1 IN IP4 {HERE}\r\ns=-\r\nc=IN IP4 {HERE}\r\nt=0 0\r\nm=audio {port} RTP/AVP 0 101\r\n"
            f"a=rtpmap:0 PCMU/8000\r\na=rtpmap:101 telephone-event/8000\r\na={way}\r\n"
        )

    def media(m):
        text = m.body.decode()
        return HERE, int(re.search(r"m=audio (\d+)", text)[1]), re.search(r"a=(sendonly|sendrecv|recvonly|inactive)", text)

    head = [f"Contact: {ours}", "Content-Type: application/sdp"]
    call = secrets.token_hex(8)

    def request(method, cseq, to, extra=(), body=""):
        lines = [f"{method} sip:bot@{HERE}:{o['to']} SIP/2.0", f"Via: SIP/2.0/UDP {HERE}:{o['port']};branch=z9hG4bK{secrets.token_hex(4)}"]
        lines += ["Max-Forwards: 70", f"From: {ours};tag=caller", f"To: {to}", f"Call-ID: {call}", f"CSeq: {cseq} {method}", *extra]
        return "\r\n".join([*lines, f"Content-Length: {len(body)}", "", body]).encode()

    say({"ready": True, "stack": "plain"})
    if mode == "caller":
        sip.sendto(request("INVITE", 1, f"<sip:bot@{HERE}>", [*head, "X-Case: 7"], sdp()), (HERE, o["to"]))
    far, heard, started, sent, key, ended = None, [], 0.0, 0, None, None
    speech = [ulaw(s) for s in tone(8000, o.get("tone", 300))]
    give_up = time.monotonic() + 20
    while time.monotonic() < give_up and not ended:
        try:
            raw, source = sip.recvfrom(65535)
        except TimeoutError:
            raw = b""
        if raw.strip():
            m = Message(raw)
            if m.method == "INVITE" and "reject" in o:
                sip.sendto(reply(m, f"{o['reject']} Refused"), source)
            elif m.method == "INVITE":
                ip, port, way = media(m)
                held = bool(way) and way[1] == "sendonly"
                if far is None:
                    started = time.monotonic()
                    seen["headers"] = {"X-Case": v for v in m.all("x-case")}
                    seen["from"] = re.search(r"<(.*?)>", m["from"])[1]
                    sip.sendto(reply(m, "180 Ringing"), source)
                elif not seen["holds"] and held or seen["holds"] and seen["holds"][-1] != held:
                    seen["holds"].append(held)
                far = ip, port
                sip.sendto(reply(m, "200 OK", head, sdp("recvonly" if held else "sendrecv")), source)
            elif m.method == "ACK":
                if "reject" in o:
                    ended = "refused"
            elif m.method == "BYE":
                sip.sendto(reply(m, "200 OK"), source)
                ended = "Connection reset by peer [104]"
            elif m.method == "INFO":
                sip.sendto(reply(m, "200 OK"), source)
                seen["info"] = [m["content-type"], m.body.decode()]
            elif m.first.startswith("SIP/2.0 200") and m["cseq"].endswith("INVITE"):
                sip.sendto(request("ACK", 1, m["to"]), source)
                if far is None:
                    far, started, to = media(m)[:2], time.monotonic(), m["to"]
            elif m.first.startswith("SIP/2.0 200") and m["cseq"].endswith("BYE"):
                ended = "Rejected by user"
        while True:
            try:
                packet = rtp.recv(2048)
            except BlockingIOError:
                break
            kind, data = packet[1] & 127, packet[12:]
            if kind == 0:
                heard += [linear(b) for b in data]
            elif kind == 101 and data[1] & 0x80 and packet[4:8] != key:
                key = packet[4:8]
                seen["digits"] += "0123456789*#ABCD"[data[0]]
        if far and not ended:
            now = time.monotonic()
            while sent * 0.02 <= now - started:
                part = bytes(speech[sent * 160 : sent * 160 + 160])
                first, k = len(speech) // 160 + 2, sent - len(speech) // 160 - 2
                digits = o.get("digits", "")
                if 0 <= k < len(digits) * 20:
                    at, step = divmod(k, 20)
                    if step < 8:
                        event = struct.pack("!BBH", "0123456789*#ABCD".index(digits[at]), 0x80 * (step > 4) | 10, 160 * min(step + 1, 5))
                        rtp.sendto(struct.pack("!BBHII", 128, 101 | 128 * (step == 0), sent, (first + at * 20) * 160, 77) + event, far)
                else:
                    rtp.sendto(struct.pack("!BBHII", 128, 0, sent, sent * 160, 77) + part.ljust(160, b"\xff"), far)
                sent += 1
            if mode == "caller" and now - started > o.get("talk", 1000) / 1000:
                sip.sendto(request("BYE", 2, to), (HERE, o["to"]))
                time.sleep(0.05)
    seen["reason"] = ended
    say(report_of(seen, heard, 8000))


# ---- registrar ----


async def registrar(o):
    """A registrar over UDP, TCP and TLS on ports of its own. Digest authentication is checked with hashlib."""
    user, realm, password = "1001", "pipecat", "secret"
    log = []

    def digest(text, algorithm):
        return hashlib.new({"MD5": "md5", "SHA-256": "sha256"}[algorithm], text.encode()).hexdigest()

    def answer(raw):
        m = Message(raw)
        given = m.all("authorization")
        algorithm = o.get("algorithm", "MD5")
        if not given:
            log.append("challenged")
            return reply(m, "401 Unauthorized", [f'WWW-Authenticate: Digest realm="{realm}", nonce="{secrets.token_hex(8)}", algorithm={algorithm}, qop="auth"'])
        f = {k: a or b for k, a, b in re.findall(r'(\w+)=(?:"([^"]*)"|([^\s,]+))', given[0])}
        ha1 = digest(f"{user}:{realm}:{password}", algorithm)
        ha2 = digest(f"REGISTER:{f['uri']}", algorithm)
        good = f["response"] == digest(f"{ha1}:{f['nonce']}:{f['nc']}:{f['cnonce']}:{f['qop']}:{ha2}", algorithm) and f["username"] == user
        expires = m["expires"] if m.all("expires") else re.search(r"expires=(\d+)", m["contact"])[1]
        log.append(f"{'accepted' if good else 'refused'} {expires}")
        return reply(m, "200 OK", [f"Contact: {m['contact']};expires={expires}"]) if good else reply(m, "403 Forbidden")

    class Udp(asyncio.DatagramProtocol):
        def connection_made(self, t):
            self.t = t

        def datagram_received(self, data, addr):
            if data.strip():
                self.t.sendto(answer(data), addr)

    async def stream(r, w):
        try:
            while True:
                head = await r.readuntil(b"\r\n\r\n")
                while head.startswith(b"\r\n"):
                    head = head[2:]
                if not head.strip():
                    continue
                n = int(re.search(rb"content-length: *(\d+)", head.lower())[1])
                w.write(answer(head + await r.readexactly(n)))
        except (asyncio.IncompleteReadError, ConnectionError):
            w.close()

    loop = asyncio.get_running_loop()
    t, _ = await loop.create_datagram_endpoint(Udp, local_addr=(HERE, 0))
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(*o["tls"])
    tcp = await asyncio.start_server(stream, HERE, 0)
    secure = await asyncio.start_server(stream, HERE, 0, ssl=tls)
    say({"udp": t.get_extra_info("sockname")[1], "tcp": tcp.sockets[0].getsockname()[1], "tls": secure.sockets[0].getsockname()[1]})
    await loop.run_in_executor(None, sys.stdin.read)
    say({"log": log})
    sys.stdout.flush()
    os._exit(0)


if __name__ == "__main__":
    mode, options = sys.argv[1], json.loads(sys.argv[2])
    if mode == "registrar":
        asyncio.run(registrar(options))
    elif SIPConnection:
        # The binding logs to stdout otherwise.
        logger.remove()
        logger.add(sys.stderr, level=os.environ.get("SIP_PEER_LOG", "ERROR"))
        asyncio.run(upstream(mode, options))
    else:
        plain(mode, options)
