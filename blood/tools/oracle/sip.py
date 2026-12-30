"""Record upstream's SIP rules, for pipecat/sip/oracle_tests.blood.

usage: <python with pipecat and baresip-python> tools/oracle/sip.py testdata/sip/rules.json

Settings, headers, transfer targets, call quality, the ring tone, and the runner's account. HTTP requests go to a fake
aiohttp session; nothing touches the network.
"""

import asyncio
import hashlib
import json
import os
import random
import re
import sys
import uuid
from unittest.mock import patch

from loguru import logger

logger.remove()

from baresip.call import _REASON_CLASSES, _REASON_PHRASES, _transfer_target
from baresip.config import Account, checked_display_name
from baresip.stats import CallStats

from pipecat.runner.sip import cleanup, configure, parse_jitter_buffer, resolve_media_nat_params, sip_runner_arguments
from pipecat.runner.sip import SIPClientConfig
from pipecat.transports.sip.connection import SIPConnection, _normalize_jitter_buffer, _validate_headers
from pipecat.transports.sip.media_encryption import SIPMediaEncryption
from pipecat.transports.sip.transport import _RingToneMixer, _SIP_FAILURE

rng = random.Random(7)
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("SIP_", "DAILY_"))}


def attempt(fn, *args, **kwargs):
    """The result, or the kind of failure: [true, value] or [false, message]."""
    try:
        return [True, fn(*args, **kwargs)]
    except Exception as e:
        return [False, str(e)]


def pick(alphabet, most):
    return "".join(rng.choice(alphabet) for _ in range(rng.randint(0, most)))


def jitter():
    specs = [None, "", "  ", "off", "OFF ", "fixed:40-60", "Adaptive: 20 - 100", "40-60", "sometimes:20-40", "fixed", "fixed:20",
             "fixed:60-40", "fixed:0-40", "20", "off:1-2", "fixed:off", ":1-2", "fixed:1-2-3", "fixed:1:2-3", "fixed :1-2", "007-8"]
    specs += [pick("fixedapv:-- 0129", 12) for _ in range(60)] + [f"{rng.choice(['fixed:', 'adaptive:', ''])}{rng.randint(0, 99)}-{rng.randint(0, 99)}" for _ in range(20)]
    return [[s, attempt(parse_jitter_buffer, s)] for s in specs]


def choices():
    out = []
    for mode in (None, "off", "fixed", "adaptive", "x"):
        for ms in (None, (40, 60), (0, 5), (9, 3), (7, 7)):
            out.append([mode, ms, attempt(_normalize_jitter_buffer, mode, ms)[0]])
    return out


def nat():
    out = []
    for explicit in (None, "", " , ", "medianat=ice,stunserver=stun:x:3478", " a=1 ,, b=2,"):
        for server in (None, "", "off", " None ", "false", "0", "stun.example.com:3478", "stuns:x", " stun:y:1 ", "STUN:z"):
            env = dict(ENV, **({} if server is None else {"SIP_STUN_SERVER": server}))
            with patch.dict("os.environ", env, clear=True):
                out.append([explicit, server, list(resolve_media_nat_params(explicit) or ())])
    return out


def headers():
    cases = [{"X-A": "b"}, {"": "x"}, {"a b": "x"}, {"a:b": "x"}, {"Via": "x"}, {"i": "1"}, {"CSEQ": "1"}, {"X": "a\r\nb"}, {"X": "a\0"},
             {"Route": "<sip:x>"}, {"Subject": "é"}, {"X": "a" * 2042}, {"X": "a" * 2043}, {"X": "é" * 1021}, {"X": "é" * 1022}, {}]
    names = ["X-A", "X-B", "via", "To", "Contact", "Reason", "bad name", "X\n"]
    cases += [{rng.choice(names): pick("ab &=%?;<>\"é\r", 6) for _ in range(rng.randint(1, 3))} for _ in range(40)]
    return [[h, attempt(_validate_headers, h)[0]] for h in cases]


def targets():
    uris = ["sip:a@b", "<sip:a@b>", "<sip:a@b;x=y>;z", "sip:a@b?C=d", "SIPS:a@b", "alice", "a@b", "tel:1", "<sip:a", "+1555", "sip:a@b;transport=tcp", "<sip:a@b?x=1>"]
    sets = [{}, {"X-A": "b"}, {"X-A": "b c", "X-B": "&=%?;<>\"é+/[]()~*'!$:@,"}, {"Contact": "x"}, {"Content-Type": "x"}, {"Replaces": "a;to-tag=1;from-tag=2"}, {"Route": "x"}, {"m": "x"}]
    out = []
    for uri in uris:
        for h in sets:
            ok, got = attempt(_transfer_target, uri, h)
            if ok:
                # The native part completes a bare user from the account, with the headers after a line break.
                user, _, attached = got.partition("\n")
                if not got.startswith("<"):
                    got = f"<sip:{user}@example.test{'?' if attached else ''}{attached}>" if "@" not in user and ":" not in user else None
            if not ok or got:
                out.append([uri, h, got if ok else None])
    return out


def names():
    cases = ["", "Ann", 'a"b', "a\\b", "a\nb", "é" * 70, "é" * 71, "\U0001f600" * 35, "\U0001f600" * 36, "x" * 70, "x" * 71, "a\x7fb", " "]
    return [[n, attempt(checked_display_name, n)[0]] for n in cases]


def accounts():
    base = {"user": "bob", "domain": "a.test"}
    odd = ["", "a b", "a@b", "a:5", "a;b", "a<b", 'a"b', "a\\b", "a?b", "a\n", "a\x7f", "a/b", "é", "a.b", "a,b", "a=b", "a'b", "a\tb"]
    out = []
    for field in ("user", "domain", "password", "auth_user", "registrar"):
        for value in odd:
            settings = dict(base, **{field: value})
            out.append([settings, attempt(lambda s: SIPConnection(**s)._settings.to_config() and None, settings)[0]])
    for field, values in {
        "instance_id": ["", "x", "0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0", "0F1E2D3C-4b5a-6978-8796-a5b4c3d2e1f0", "0f1e2d3c4b5a69788796a5b4c3d2e1f0"],
        "transport": ["udp", "tcp", "tls", "ws", ""],
        "sip_port": [0, 1, 65535, 65536],
        "max_concurrent_calls": [0, 1, None],
        "rtp_timeout": [0, 4294967, 4294968],
        "dtmf_mode": ["rtpevent", "info", "auto", "inband"],
        "expose_headers": [["X-A"], ["bad name"], [""], ["a" * 63], ["a" * 64], ["X"] * 16, ["X"] * 17],
    }.items():
        for value in values:
            settings = dict(base, **{field: value})
            out.append([settings, attempt(lambda s: SIPConnection(**s)._settings.to_config() and None, settings)[0]])
    return out


def quality():
    out = []
    for _ in range(80):
        s = {"rx_packets": rng.randint(0, 5000), "rx_lost": rng.randint(-5, 400), "rx_jitter_ms": rng.choice([0.0, round(rng.uniform(0, 150), 3)]),
             "rtt_ms": rng.choice([0.0, round(rng.uniform(0, 900), 3)])}
        fields = {f: 0 for f in CallStats.__dataclass_fields__}
        out.append([s, CallStats(**dict(fields, **s)).mos_estimate])
    return out


def failures():
    texts = ['486 Busy Here,Q.850;cause=17;text="USER_BUSY"', "call failed: 603 Decline", "Connection refused", "rejected after 2 s", "a: 200 OK",
             "a: b: 404 Not Found;x", "x 486 Busy", ": 300 ", "486", "4860 x", ": 48 6", "699 a, b", "call failed: 486 A: 503 B", " 486 x", "a:486 x"]
    texts += [pick("34: 5a,;", 12) for _ in range(150)]
    found = [(t, _SIP_FAILURE.search(t)) for t in texts]
    return [[t, [int(m[1]), m[2]] if m else None] for t, m in found]


def ring():
    out = []
    for rate in (8000, 16000, 24000, 44100, 48000):
        m = _RingToneMixer()

        async def run():
            await m.start(rate)
            return [await m.mix(b"\0" * n) for n in (2 * rate // 50, 2 * rate, 14 * rate, 2)]

        parts = asyncio.run(run())
        out.append([rate, [hashlib.sha256(p).hexdigest() for p in parts], parts[0][:40].hex()])
    return out


class Response:
    def __init__(self, status, text):
        self.status, self._text = status, text

    async def text(self):
        return self._text

    async def json(self):
        return json.loads(self._text)


class Session:
    def __init__(self, status, text):
        self.requests, self.response = [], Response(status, text)

    def _ask(self, method, url, **kw):
        self.requests.append([method, url, kw["headers"], kw.get("json")])
        session = self

        class Context:
            async def __aenter__(self):
                return session.response

            async def __aexit__(self, *_):
                return False

        return Context()

    def post(self, url, **kw):
        return self._ask("POST", url, **kw)

    def delete(self, url, **kw):
        return self._ask("DELETE", url, **kw)


MADE = {"username": "bot-01020304", "domain": "d.daily.co", "sip_uri": "sip:bot-01020304@d.daily.co", "password": "pw", "expires_at": None}


def runner():
    envs = [{}, {"SIP_USER": "1001", "SIP_PASS": "s", "SIP_DOMAIN": "e.com"}, {"SIP_USER": "1001"}, {"SIP_USER": "", "SIP_DOMAIN": "e.com", "DAILY_API_KEY": "k"},
            {"SIP_USER": "1", "SIP_DOMAIN": "e", "SIP_TRANSPORT": ""}, {"DAILY_API_KEY": "k"}, {"DAILY_API_KEY": "k", "SIP_TRANSPORT": "tcp", "DAILY_API_URL": "http://x/v2"}, {"DAILY_API_KEY": ""}]
    full = {"username": "u", "password": "p", "domain": "d", "sip_uri": "sip:u@x", "transport": "udp"}
    bodies = [None, {}, {"sip_client": None}, {"sip_client": {"username": "only"}}, {"sip_client": full}, {"sip_client": {"username": "u", "domain": "d"}},
              {"sip_client": {"username": "u", "domain": "d", "transport": "", "password": None}}, {"sip_client": "x"}, [1]]
    out = []
    for env in envs:
        for body in bodies:
            for hours, key, status, text in ((2.0, None, 200, json.dumps(MADE)), (0.5, "mine", 403, "limit"), (1.0, "mine", 200, '{"username": "u"}')):
                session = Session(status, text)

                async def go():
                    c = await configure(session, body=body, api_key=key, client_exp_duration=hours, prefix="bot")
                    return c.model_dump()

                with patch.dict("os.environ", dict(ENV, **env), clear=True), patch("pipecat.runner.sip.uuid.uuid4", lambda: uuid.UUID("01020304" + "0" * 24)):
                    result = attempt(lambda: asyncio.run(go()))
                if not result[0] and result[1].startswith("Invalid response"):
                    result[1] = "Invalid response"
                out.append([env, body, hours, key, status, text, session.requests, result])
                # Only a client that has to be made depends on the rest.
                if not session.requests:
                    break
    return out


def cleanups():
    out = []
    for provisioned in (True, False):
        for env in ({}, {"DAILY_API_KEY": "k"}, {"DAILY_API_KEY": "k", "DAILY_API_URL": "http://x/v2"}):
            for key in (None, "mine"):
                for status in (200, 404, 500):
                    session, said = Session(status, "boom"), []
                    sink = logger.add(lambda m: said.append(m.record["message"]), level="WARNING")
                    config = SIPClientConfig(user="u", password="p", domain="d", transport="tls", provisioned=provisioned)
                    with patch.dict("os.environ", dict(ENV, **env), clear=True):
                        asyncio.run(cleanup(session, config, api_key=key))
                    logger.remove(sink)
                    out.append([provisioned, env, key, status, session.requests, said[0] if said else None])
    return out


def arguments():
    values = {
        "SIP_AUDIO_CODECS": ["", "opus/48000/2, PCMU/8000/1", " ,", "PCMU"], "SIP_AUTH_USER": ["", "d"], "SIP_EXTRA_PARAMS": ["a=1, b=2", ""],
        "SIP_REG_INTERVAL": ["0", " 90 ", "soon", "+5", "-5", "1_000", "_1", "1__0", "", "3.5", "- 5"], "SIP_RTP_TIMEOUT": ["45", "x"], "SIP_INSTANCE_ID": ["i"],
        "SIP_NATIVE_LOG_LEVEL": ["debug"], "SIP_TRACE": ["true", "YES", "1", "on", ""], "SIP_NET_INTERFACE": ["", "127.0.0.1"], "SIP_PORT": ["5060", "", "five", "0"],
        "SIP_JITTER_BUFFER": ["adaptive:20-100", "fixed:60-40", "off"], "SIP_MEDIA_ENCRYPTION": ["SRTP", "dtls", "", " none "],
        "SIP_EXTRA_CONFIG": ["a no; b 1-2;", ";"], "SIP_STUN_SERVER": ["off", "s:1"],
    }
    envs = [{}] + [{k: v} for k, vs in values.items() for v in vs] + [{k: rng.choice(vs) for k, vs in values.items() if rng.random() < 0.5} for _ in range(40)]
    account = SIPClientConfig(user="u1", password="p1", domain="d.example", transport="tcp")
    keep = ["user", "domain", "password", "transport", "audio_codecs", "auth_user", "extra_params", "reg_interval", "rtp_timeout", "instance_id", "native_log_level",
            "sip_trace", "net_interface", "sip_port", "jitter_buffer_mode", "jitter_buffer_ms", "media_encryption", "extra_config"]
    out = []
    for env in envs:
        with patch.dict("os.environ", dict(ENV, **env), clear=True):
            ok, a = attempt(sip_runner_arguments, account)
        out.append([env, [ok, {k: getattr(a, k) for k in keep} if ok else a]])
    return out


def phrases():
    return [[n, _REASON_PHRASES.get(n) or _REASON_CLASSES[n // 100]] for n in range(300, 700) if n in _REASON_PHRASES or n % 100 == 99]


record = {
    "jitter": jitter(), "choices": choices(), "nat": nat(), "headers": headers(), "targets": targets(), "names": names(), "accounts": accounts(),
    "quality": quality(), "failures": failures(), "ring": ring(), "runner": runner(), "cleanups": cleanups(), "arguments": arguments(), "phrases": phrases(),
    "encryption": [[v, attempt(lambda x: str(SIPMediaEncryption.parse(x)), v)] for v in ("none", " SRTP", "Srtp", "", "dtls")],
}
with open(sys.argv[1], "w") as f:
    f.write("{\n" + ",\n".join(f" {json.dumps(k)}: [\n" + ",\n".join("  " + json.dumps(x, separators=(",", ":")) for x in v) + "\n ]" for k, v in record.items()) + "\n}\n")
print({k: len(v) for k, v in record.items()})
