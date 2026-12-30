"""Record what upstream makes of awkward input, for pipecat/sip/edge_tests.blood.

usage: <python with pipecat and baresip-python> tools/oracle/sip_edges.py testdata/sip/edges.json

Where sip.py records the usual cases, these are drawn from alphabets with characters of several bytes, near misses and
values at the limits. A failure is recorded with its message where Python shows the culprit as it was written.
"""

import asyncio
import json
import os
import random
import sys
from unittest.mock import patch

from loguru import logger

logger.remove()

from baresip.call import _transfer_target
from baresip.config import Account, checked_display_name
from baresip.errors import CallFailed
from baresip.stats import CallStats

from pipecat.runner.sip import SIPClientConfig, configure, parse_jitter_buffer, resolve_media_nat_params, sip_runner_arguments
from pipecat.transports.sip.connection import _validate_headers
from pipecat.transports.sip.transport import _SIP_FAILURE

rng = random.Random(20261230)
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("SIP_", "DAILY_"))}


def draw(parts, most):
    return "".join(rng.choice(parts) for _ in range(rng.randint(0, most)))


def plain(value):
    """Whether repr() shows a text as it is, between single quotes."""
    return repr(value) == f"'{value}'"


def attempt(shown, fn, *args):
    """[true, result], or [false, message], the message null where Python escapes `shown` in it."""
    try:
        return [True, fn(*args)]
    except Exception as e:
        return [False, str(e) if plain(shown) else None]


def failures():
    texts = [draw(["4", "8", "6", "3", " ", ": ", ":", "é", "€", ",", ";", "Busy", "call failed", "486 ", "😀"], 9) for _ in range(300)]
    out = []
    for t in texts:
        m = _SIP_FAILURE.search(t)
        out.append([t, f"{m[1]} {m[2].strip()}" if m else None])
    return out


def closings():
    out = []
    for t in ["", "486", "603", "486 ", "603  x"] + [draw(["486", "603", "404", " ", "é", "Busy", "4", "€ "], 5) for _ in range(150)]:
        e = CallFailed.from_close_reason(t)
        out.append([t, type(e).__name__, str(e), e.status, e.reason])
    return out


def quality():
    out = []
    for _ in range(1500):
        s = [rng.randint(0, 3000), rng.randint(-20, 60), round(rng.uniform(0, 60), 3), round(rng.uniform(0, 500), 3)]
        fields = {f: 0 for f in CallStats.__dataclass_fields__}
        out.append(s + [CallStats(**dict(fields, rx_packets=s[0], rx_lost=s[1], rx_jitter_ms=s[2], rtt_ms=s[3])).mos_estimate])
    return out


def jitter():
    parts = ["fixed", "adaptive", "off", ":", "-", " ", "1", "20", "060", "é", "\t", "FIXED:", "4-", "+", "_"]
    return [[t, attempt(t, parse_jitter_buffer, t)] for t in [draw(parts, 7) for _ in range(300)]]


def numbers():
    account = SIPClientConfig(user="u", password="", domain="d", transport="udp")
    out = []
    for t in [draw(["-", "+", "_", " ", "1", "0", "23", "é", "\n", "9", "."], 5) for _ in range(250)]:
        with patch.dict("os.environ", dict(ENV, SIP_REG_INTERVAL=t, SIP_PORT=t), clear=True):
            try:
                a = sip_runner_arguments(account)
                out.append([t, [a.reg_interval, a.sip_port]])
            except ValueError as e:
                out.append([t, str(e)])
    return out


def nat():
    out = []
    for _ in range(120):
        t = draw(["off", "none", "stun:", "stuns:", " ", "é", "0", "x.test", ":3478", "STUN:", "false"], 4)
        extra = draw(["a=1", ",", " ", "é=ü", ""], 5)
        with patch.dict("os.environ", dict(ENV, SIP_STUN_SERVER=t), clear=True):
            out.append([t, extra, list(resolve_media_nat_params(extra) or ())])
    return out


def headers():
    out = []
    parts = ["X", "-", "é", " ", ":", "\n", "\r", "Via", "l", "\t", "a", "\x00", "m", "@"]
    for _ in range(250):
        h = {draw(parts, 3): draw(["a", "é", " ", "\n", "\x00", "€", ":", "\t"], 4) for _ in range(rng.randint(1, 2))}
        out.append([h, attempt("".join(h), _validate_headers, h)[0]])
    for n in (2040, 2041, 2042, 2043, 2044):
        out.append([{"X": "a" * n}, attempt("X", _validate_headers, {"X": "a" * n})[0]])
    return out


def targets():
    out = []
    for _ in range(300):
        uri = draw(["sip:", "SIPS:", "<", ">", "a", "é", "@", "b.test", "?", "x=1", ";", "tel:", "€"], 5)
        h = {rng.choice(["X-A", "Route", "é", "C", "x y"]): draw(["a", "é", "%", " ", "&", "€", "~"], 4) for _ in range(rng.randint(0, 1))}
        # `transfer` checks both before it completes the target.
        if not uri or " " in uri or attempt("", _validate_headers, h)[0] is False:
            continue
        ok = attempt(uri, _transfer_target, uri, h)
        # A bare user goes to the native part, which completes it.
        if ok[0] and not ok[1].startswith("<"):
            continue
        out.append([uri, h, ok])
    return out


def names():
    parts = ["a", "é", "€", "😀", "x" * 17, "é" * 9, "😀" * 5, '"', "\\", "\t", "\x7f", "\x1f", "\x80", " "]
    out = []
    for _ in range(150):
        n = draw(parts, 6)
        try:
            checked_display_name(n)
            out.append([n, None])
        except ValueError as e:
            out.append([n, str(e)])
    return out


def accounts():
    out = []
    parts = ["a", "é", "@", ";", "<", '"', "\\", "?", " ", "\t", "\x7f", ":", "€", ".", "/", ","]
    for field in ("user", "password", "auth_user"):
        for _ in range(60):
            value = draw(parts, 3)
            settings = {"user": "bob", "domain": "a.test", "password": "", field: value}
            try:
                Account(**settings)
                out.append([field, value, None])
            except ValueError as e:
                out.append([field, value, str(e)])
    return out


def bodies():
    """What a request may say its account is; the environment has another one."""
    odd = [None, "", 0, 5, False, True, [], ["x"], {}, {"a": 1}, "x"]
    cases = [{"username": "u", "domain": "d", k: v} for k in ("username", "domain", "password", "transport", "sip_uri") for v in odd]
    out = []
    for c in cases:
        with patch.dict("os.environ", dict(ENV, SIP_USER="env", SIP_DOMAIN="e"), clear=True):
            try:
                a = asyncio.run(configure(None, body={"sip_client": c}))
                out.append([c, [a.user, a.password, a.domain, a.transport, a.sip_uri]])
            except Exception:
                out.append([c, None])
    return out


record = {f.__name__: f() for f in (failures, closings, quality, jitter, numbers, nat, headers, targets, names, accounts, bodies)}
with open(sys.argv[1], "w") as f:
    f.write("{\n" + ",\n".join(f" {json.dumps(k)}: [\n" + ",\n".join("  " + json.dumps(x, separators=(",", ":")) for x in v) + "\n ]" for k, v in record.items()) + "\n}\n")
print({k: len(v) for k, v in record.items()})
