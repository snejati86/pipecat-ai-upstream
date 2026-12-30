#!/usr/bin/env python3
"""Record what upstream's telephony serializers do, for pipecat/serializers/telephony_oracle_tests.blood.

usage: <python with pipecat installed> tools/oracle/telephony_serializers.py testdata/serializers/telephony.json

Every REST request is captured by a fake aiohttp session; nothing touches the network. The
resampler runs its `generic` kernel, whose arithmetic the Blood port reproduces: the SIMD kernels
add the same products in another order and may differ from it by one in the last bit.
"""
import os

os.environ["PIPECAT_RESAMPLER_KERNEL"] = "generic"

import asyncio, base64, contextlib, hashlib, json, random, sys
from types import SimpleNamespace
from unittest.mock import patch

import aiohttp
import numpy as np
from loguru import logger

from pipecat.audio import g711
from pipecat.frames.frames import (
    CancelFrame, EndFrame, InputAudioRawFrame, InputDTMFFrame, InterruptionFrame, OutputAudioRawFrame,
    OutputTransportMessageFrame, OutputTransportMessageUrgentFrame, TextFrame, TTSAudioRawFrame,
)
from pipecat.serializers.exotel import ExotelFrameSerializer
from pipecat.serializers.jambonz import JambonzFrameSerializer
from pipecat.serializers.plivo import PlivoFrameSerializer
from pipecat.serializers.telnyx import TelnyxFrameSerializer
from pipecat.serializers.twilio import TwilioFrameSerializer
from pipecat.serializers.vonage import VonageFrameSerializer

CLASSES = {
    "twilio": TwilioFrameSerializer, "telnyx": TelnyxFrameSerializer, "plivo": PlivoFrameSerializer,
    "exotel": ExotelFrameSerializer, "vonage": VonageFrameSerializer, "jambonz": JambonzFrameSerializer,
}
rng = random.Random(7)
b64 = lambda b: base64.b64encode(b).decode()


class FakeSession:
    """Records requests, and answers them with `status` and `body`."""

    def __init__(self, status=200, body=""):
        self.requests, self.status, self.body = [], status, body

    def __call__(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        pass

    def _request(self, method, url, auth=None, headers=None, data=None):
        headers = dict(headers or {})
        if auth:
            headers["Authorization"] = auth.encode()
        if data is not None:
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        body = aiohttp.FormData(data)().decode() if data is not None else ""
        self.requests.append({"method": method, "url": url, "headers": headers, "body": body})
        return self

    def post(self, url, **kwargs):
        return self._request("POST", url, **kwargs)

    def delete(self, url, **kwargs):
        return self._request("DELETE", url, **kwargs)

    async def json(self):
        return json.loads(self.body)

    async def text(self):
        return self.body


def build(provider, options, params):
    cls = CLASSES[provider]
    return cls(**options, params=cls.InputParams(**params))


def frame_of(step):
    kind = step["send"]
    if kind in ("audio", "tts", "input"):
        cls = {"audio": OutputAudioRawFrame, "tts": TTSAudioRawFrame, "input": InputAudioRawFrame}[kind]
        return cls(audio=base64.b64decode(step["pcm"]), sample_rate=step["rate"], num_channels=1)
    if kind == "message":
        return OutputTransportMessageFrame(message=step["message"])
    if kind == "urgent":
        return OutputTransportMessageUrgentFrame(message=step["message"])
    return {"interruption": InterruptionFrame, "end": EndFrame, "cancel": CancelFrame,
            "text": lambda: TextFrame("hi")}[kind]()


async def run(provider, options, params, rate, steps):
    """Fill in what each step gives."""
    session = FakeSession()
    with patch("aiohttp.ClientSession", session):
        serializer = build(provider, options, params)
        if rate is not None:
            await serializer.setup(SimpleNamespace(audio_in_sample_rate=rate))
        for step in steps:
            session.requests.clear()
            try:
                if "send" in step:
                    result = [{"text": p} if isinstance(p, str) else {"binary": b64(p)}
                              for p in await serializer.serialize(frame_of(step))]
                else:
                    data = step["text"] if "text" in step else base64.b64decode(step["binary"])
                    result = [{"dtmf": f.button.value} if isinstance(f, InputDTMFFrame) else
                              {"audio": b64(f.audio), "rate": f.sample_rate, "channels": f.num_channels}
                              for f in await serializer.deserialize(data)]
                assert len(result) <= 1
                if result:
                    step["gives"] = result[0]
            except Exception as e:
                step["raises"] = "message is not UTF-8" if isinstance(e, UnicodeDecodeError) else str(e)
            if session.requests:
                [step["request"]] = session.requests
    return {"provider": provider, "options": options, "params": params, "rate": rate, "steps": steps}


def noise(samples):
    return np.random.default_rng(rng.randrange(1 << 30)).normal(0, 9000, samples).clip(-32768, 32767).astype("<i2").tobytes()


PLAIN = {
    "twilio": ({"stream_sid": "MZ1"}, {"auto_hang_up": False}),
    "telnyx": ({"stream_id": "tx1", "outbound_encoding": "PCMU", "inbound_encoding": "PCMU"}, {"auto_hang_up": False}),
    "plivo": ({"stream_id": 'pl"\u00e91'}, {"auto_hang_up": False}),
    "exotel": ({"stream_sid": "ex1"}, {}),
    "vonage": ({}, {}),
    "jambonz": ({}, {}),
}
ALAW = ({"stream_id": "tx1", "outbound_encoding": "PCMA", "inbound_encoding": "PCMA"}, {"auto_hang_up": False})
PREAMBLE = json.dumps({"sampleRate": 16000, "mixType": "mono", "callSid": "c1", "traceId": "t1", "sipReason": "OK"})


def media(payload):
    return json.dumps({"event": "media", "media": {"payload": payload}})


def audio_steps(provider, wire_in, frame_rate, chunks=8, odd=False):
    steps = [{"text": PREAMBLE}] if provider == "jambonz" else []
    for i in range(chunks):
        extra = rng.randrange(0, 60) if odd else 0
        n = wire_in // 50 + extra
        if provider in ("vonage", "jambonz"):
            steps.append({"binary": b64(noise(n))})
        else:
            steps.append({"text": media(b64(noise(n) if provider == "exotel" else rng.randbytes(n)))})
        steps.append({"send": "tts" if i % 2 else "audio", "rate": frame_rate, "pcm": b64(noise(frame_rate // 50 + extra))})
        if i == 4:
            steps.append({"send": "interruption"})
    return steps


SENDS = [
    {"send": "message", "message": {"foo": "bar", "n": [1, 2.5, None, True], "caf\u00e9 \U0001f600\u007f": "\n\t\"\\/\u2028\u0001"}},
    {"send": "urgent", "message": {"foo": "urgent"}},
    {"send": "message", "message": {"label": "rtvi-ai", "type": "bot-ready"}},
    {"send": "urgent", "message": {"label": "rtvi-ai"}},
    {"send": "message", "message": {"label": ["rtvi-ai"]}},
    {"send": "message", "message": ["a", {}]},
    {"send": "message", "message": "rtvi-ai"},
    {"send": "message", "message": None},
    {"send": "interruption"},
    {"send": "text"},
    {"send": "input", "rate": 8000, "pcm": "AAAA"},
    {"send": "audio", "rate": 8000, "pcm": ""},
    {"send": "audio", "rate": 24000, "pcm": ""},
    {"send": "audio", "rate": 8000, "pcm": "AAEC"},
    {"send": "audio", "rate": 24000, "pcm": "AAEC"},
    {"send": "audio", "rate": 24000, "pcm": "AAE="},
    {"send": "audio", "rate": 24000, "pcm": "AAEAAQAB"},
    {"send": "audio", "rate": 8000, "pcm": "AAEAAQAB"},
    {"send": "audio", "rate": 0, "pcm": "AAEAAQAB"},
    {"send": "end"}, {"send": "cancel"}, {"send": "end"},
]
TEXTS = [
    "not json", "", "   ", '"hello"', "[]", "null", "42", "{}", "{} x", '{"foo": "bar"}', '\ufeff{"event":"dtmf"}',
    '{"event": "dtmf"}', '{"event": "dtmf", "dtmf": {}}', '{"event": "dtmf", "dtmf": null}',
    '{"event": "dtmf", "dtmf": [1]}', '{"event": "dtmf", "dtmf": "5"}', '{"event": "dtmf", "dtmf": 5}',
    '{"event": "dtmf", "dtmf": "A"}', '{"event": "dtmf", "dtmf": ""}', '{"event": "dtmf", "dtmf": "1.5"}',
    '{"event": "dtmf", "dtmf": 5.5}', '{"event": "dtmf", "dtmf": true}', '{"event": null}', '{"event": ["media"]}',
    *(json.dumps({"event": "dtmf", "dtmf": {"digit": d}}) for d in [*"0123456789*#ABCD", "", "10", " 1", 1, None, [], {}, True, "\u0661"]),
    *(json.dumps({"event": "dtmf", "dtmf": d}) for d in "0123456789*#D"),
    *(json.dumps({"event": "websocket:dtmf", "digit": d}) for d in [*"0123456789*#D", "", 7, 0, 7.0, 12, None, True, [], [1], {"a": 1}]),
    *(json.dumps({"event": "websocket:dtmf", "dtmf": {"digit": d}}) for d in ["3", "", 0, 7, 0.0, None, False]),
    '{"event": "websocket:dtmf", "digit": -0}', '{"event": "websocket:dtmf", "dtmf": {"digit": -0}}',
    '{"event": "websocket:dtmf", "dtmf": "3"}', '{"event": "websocket:dtmf"}', '{"event": "websocket:connected", "content-type": "x"}',
    '{"event": "websocket:cleared"}', '{"event": "websocket:notify", "payload": 1}',
    '{"event": "media"}', '{"event": "media", "media": {}}', '{"event": "media", "media": null}',
    '{"event": "media", "media": "x"}', '{"event": "media", "media": 3}', '{"event": "media", "media": 3e2}',
    '{"event": "media", "media": true}', '{"event": "media", "media": []}',
    *(media(p) for p in ["", None, 0, 0.0, False, [], {}, 5, 1.5, True, [1], {"a": 1}]),
    *(media(p) for p in ["A", "AB", "ABC", "ABCD", "ABCDE", "AB==", "ABC=", "A===", "=", "====", "AB=C", "AB=C=", "AB=CD=",
                         "ABCD=", "ABCDE===", "A B\nC*D", "AB==CDEF", "ABC=DEFG", "__--", "//++", "\u00e9ABC", "!!!!"]),
    '{"event": "start", "event": "dtmf", "dtmf": {"digit": "1", "digit": "2"}}',
    '{"type": "mark", "data": {}}', '{"type": "playDone"}',
]
BINARIES = [b"", b"\x01", b"\x01\x02", b"\x01\x02\x03", b"\xff\xfe\x00\x80", b'{"event":"dtmf","dtmf":{"digit":"4"}}',
            b'\xef\xbb\xbf{"event":"dtmf","dtmf":{"digit":"4"}}', b'{"event":"dtmf","dtmf":{"digit":"\xff"}} ']


def fuzz_text():
    """A provider message with a random piece of it replaced."""
    scalar = lambda: rng.choice([None, True, False, 0, 1, 5, -1, 2.5, "", "1", "#", "x", [], [1], {}, {"digit": "2"},
                                 {"payload": "AAECAw=="}, {"payload": "".join(rng.choice("ABab01+/=-_ =") for _ in range(rng.randrange(12)))}])
    message = {"event": rng.choice(["media", "media", "dtmf", "websocket:dtmf", "stop", scalar()])}
    for key in ("media", "dtmf", "digit"):
        if rng.random() < 0.6:
            message[key] = scalar()
    text = json.dumps(message)
    if rng.random() < 0.15:
        i = rng.randrange(len(text))
        text = text[:i] + rng.choice('{}[]",:0a ') + text[i + rng.randrange(2):]
    return text


async def scenarios():
    copy = lambda steps: [dict(s) for s in steps]
    for provider, (options, params) in PLAIN.items():
        incoming = [{"text": t} for t in TEXTS] + [{"binary": b64(b)} for b in BINARIES]
        incoming += [{"text": fuzz_text()} for _ in range(150)]
        yield await run(provider, options, params, 8000 if provider != "vonage" else 16000, copy(incoming))
        yield await run(provider, options, params, 8000, [{"text": PREAMBLE}, *copy(incoming[:8]), *copy(SENDS)])
        yield await run(provider, options, {**params, "ignore_rtvi_messages": False}, None, copy(SENDS[2:5]))
        wire_in = 16000 if provider in ("vonage", "jambonz") else 8000
        yield await run(provider, options, params, 16000, audio_steps(provider, wire_in, 24000))
        yield await run(provider, options, params, 24000, audio_steps(provider, wire_in, 16000, odd=True))
        # Audio before setup, and a pipeline rate that changes under the resampler.
        yield await run(provider, options, params, None, audio_steps(provider, wire_in, 48000, 2))
    yield await run("telnyx", *ALAW, 8000, audio_steps("telnyx", 8000, 8000, 3))
    yield await run("telnyx", *ALAW, 16000, audio_steps("telnyx", 8000, 24000, 6))
    yield await run("telnyx", {**ALAW[0], "outbound_encoding": "L16", "inbound_encoding": "opus"}, ALAW[1], 8000,
                    audio_steps("telnyx", 8000, 8000, 1))
    yield await run("twilio", PLAIN["twilio"][0], {"auto_hang_up": False, "audio_in_sample_rate": 16000,
                    "audio_out_sample_rate": 48000}, 48000, audio_steps("twilio", 16000, 22050, 4))
    yield await run("plivo", PLAIN["plivo"][0], {"auto_hang_up": False, "audio_in_sample_rate": 16000,
                    "audio_out_sample_rate": 16000}, 16000, audio_steps("plivo", 16000, 44100, 4, odd=True))
    # Audio whose rate changes starts a new resampler.
    changing = [s for r in (24000, 8000, 24000, 16000) for s in audio_steps("exotel", 8000, r, 2)]
    yield await run("exotel", *PLAIN["exotel"], 16000, changing)
    tiny = [{"send": "audio", "rate": 24000, "pcm": b64(noise(n))} for n in (1, 1, 1, 2, 0, 5, 1, 3)]
    yield await run("vonage", {}, {"audio_out_sample_rate": 8000}, 16000, tiny)

    # jambonz preambles.
    for change in ({"sampleRate": 8000}, {"sampleRate": 0}, {"sampleRate": -5}, {"sampleRate": "16000"}, {"sampleRate": 16000.0},
                   {"sampleRate": None}, {"mixType": "stereo"}, {"mixType": "mixed"}, {"mixType": ""}, {"mixType": 3}):
        first = json.dumps({**json.loads(PREAMBLE), **change})
        yield await run("jambonz", {}, {}, 16000, [{"text": first}, *audio_steps("jambonz", 8000, 24000, 2)])
    for params in ({"audio_in_sample_rate": 8000}, {"audio_out_sample_rate": 8000}, {"audio_in_sample_rate": 0},
                   {"disconnect_on_end": False}):
        yield await run("jambonz", {}, params, 16000, [*audio_steps("jambonz", 16000, 24000, 2), {"send": "end"}, {"send": "cancel"}])
    for first in ("not json", "[1, 2]", "", '{"event": "dtmf", "dtmf": "5"}'):
        yield await run("jambonz", {}, {}, 16000, [{"text": first}, *audio_steps("jambonz", 16000, 24000, 1), {"text": '{"event": "dtmf", "dtmf": "5"}'}])

    # Hang-up requests.
    twilio = {"stream_sid": "MZ1", "call_sid": "CAyyyy", "account_sid": "ACxxxx"}
    token, key = {"auth_token": "Auth_token"}, {"api_key_sid": "SKxxxx", "api_key_secret": "s\u00e9cret"}
    end = [{"send": "end"}, {"send": "cancel"}, {"send": "interruption"}]
    for extra in (token, key, {**key, "auth_token": ""}, {**key, "base_url": "https://api.example.test"},
                  {**token, "region": "au1", "edge": "sydney"}, {**token, "base_url": "https://api.example.test//", "region": "au1"},
                  {**token, "base_url": "https://api.example.test", "region": "au1", "edge": "sydney"},
                  {"auth_token": "\u20ac"}, {**token, "account_sid": "AC:1"}):
        yield await run("twilio", {**twilio, **extra}, {}, 8000, copy(end))
    yield await run("twilio", {**twilio, **token}, {"auto_hang_up": False}, 8000, copy(end))
    yield await run("telnyx", {**PLAIN["telnyx"][0], "call_control_id": "v3:abc", "api_key": "KEY1"}, {}, 8000, copy(end)[::-1])
    yield await run("plivo", {"stream_id": "p", "call_id": "c-1", "auth_id": "MA1", "auth_token": "t:k"}, {}, 8000, copy(end))


def refusals():
    """Constructor arguments upstream refuses, and those it takes."""
    twilio = {"stream_sid": "MZ1", "call_sid": "CA1", "account_sid": "AC1"}
    cases = [("twilio", {"stream_sid": "MZ1"}), ("twilio", twilio), ("twilio", {**twilio, "call_sid": "", "auth_token": "t"}),
             ("twilio", {**twilio, "auth_token": "t"}), ("twilio", {**twilio, "auth_token": "t", "region": "au1"}),
             ("twilio", {**twilio, "auth_token": "t", "edge": "sydney"}), ("twilio", {**twilio, "auth_token": "t", "edge": "sydney", "region": ""}),
             ("twilio", {**twilio, "auth_token": "t", "region": "au1", "base_url": "https://x"}),
             ("twilio", {**twilio, "auth_token": "t", "region": "au1", "base_url": ""}),
             ("twilio", {**twilio, "api_key_sid": "SK"}), ("twilio", {**twilio, "api_key_secret": "s"}),
             ("twilio", {**twilio, "api_key_sid": "SK", "api_key_secret": "s"})]
    cases += [("twilio", {**twilio, "auth_token": "t", **k}) for k in ({"api_key_sid": "SK"}, {"api_key_secret": "s"}, {"api_key_sid": "SK", "api_key_secret": "s"})]
    telnyx = PLAIN["telnyx"][0]
    cases += [("telnyx", telnyx), ("telnyx", {**telnyx, "api_key": "k"}), ("telnyx", {**telnyx, "call_control_id": "c", "api_key": ""}),
              ("telnyx", {**telnyx, "call_control_id": "c", "api_key": "k"})]
    plivo = {"stream_id": "p"}
    cases += [("plivo", plivo), ("plivo", {**plivo, "auth_id": "a"}), ("plivo", {**plivo, "call_id": "c", "auth_id": "a"}),
              ("plivo", {**plivo, "call_id": "c", "auth_id": "a", "auth_token": "t"})]
    for provider, options in cases:
        case = {"provider": provider, "options": options}
        try:
            build(provider, options, {})
        except ValueError as e:
            case["raises"] = str(e)
        yield case


async def answers():
    """How upstream reads a provider's answer to a hang-up."""
    options = {
        "twilio": {"stream_sid": "s", "call_sid": "CA1", "account_sid": "AC1", "auth_token": "t"},
        "telnyx": {**PLAIN["telnyx"][0], "call_control_id": "cc1", "api_key": "k"},
        "plivo": {"stream_id": "s", "call_id": "c1", "auth_id": "a", "auth_token": "t"},
    }
    bodies = ["", "oops", "[]", "{}", '{"code": 20404}', '{"code": "20404"}', '{"code": 20003}', '{"errors": [{"code": "90018"}]}',
              '{"errors": [{"code": 1}, {"code": "90018"}]}', '{"errors": [3, {"code": "90018"}]}', '{"errors": [{"code": "90018"}, 3]}',
              '{"errors": null}', '{"errors": [{"code": 90018}]}', '{"errors": {"code": "90018"}}']
    for provider, given in options.items():
        for status in (200, 204, 404, 422, 500):
            for body in bodies:
                logs = []
                sink = logger.add(lambda m: logs.append((m.record["level"].name, m.record["message"])), level="DEBUG")
                with patch("aiohttp.ClientSession", FakeSession(status, body)):
                    await build(provider, given, {}).serialize(EndFrame())
                logger.remove(sink)
                level, message = logs[-1]
                outcome = message if level == "ERROR" else "already" if "already" in message else "terminated"
                yield {"provider": provider, "options": given, "status": status, "body": body, "outcome": outcome}


async def main(path):
    logger.remove()
    every = np.arange(-32768, 32768).astype("<i2").tobytes()
    codes = bytes(range(256))
    digest = lambda b: hashlib.sha256(b).hexdigest()
    data = {
        "g711": {"to_ulaw": digest(g711.pcm_to_ulaw(every)), "to_alaw": digest(g711.pcm_to_alaw(every)),
                 "from_ulaw": digest(g711.ulaw_to_pcm(codes)), "from_alaw": digest(g711.alaw_to_pcm(codes))},
        "refusals": list(refusals()),
        "answers": [a async for a in answers()],
        "scenarios": [s async for s in scenarios()],
    }
    with open(path, "w") as f:
        f.write("{\n")
        for i, (name, value) in enumerate(data.items()):
            f.write(f'"{name}": ')
            if isinstance(value, list):
                f.write("[\n" + ",\n".join(json.dumps(v) for v in value) + "\n]")
            else:
                f.write(json.dumps(value))
            f.write(",\n" if i < len(data) - 1 else "\n")
        f.write("}\n")
    steps = [s for c in data["scenarios"] for s in c["steps"]]
    print(len(data["scenarios"]), "scenarios,", len(steps), "steps,", sum("raises" in s for s in steps), "raise,",
          sum("gives" in s for s in steps), "give")


asyncio.run(main(sys.argv[1]))
