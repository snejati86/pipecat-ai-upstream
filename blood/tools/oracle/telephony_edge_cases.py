#!/usr/bin/env python3
"""Record upstream's telephony serializers on hostile and unusual input, for
pipecat/serializers/telephony_edge_tests.blood.

usage: <python with pipecat installed> tools/oracle/telephony_edge_cases.py testdata/serializers/telephony_edges.json

Written apart from telephony_serializers.py, whose scenario format it keeps: JSON that Python reads
more or less strictly than others, bytes in every encoding `json.loads` detects, random base64, unusual
sample rates, and interruptions at random points. Nothing touches the network.
"""
import os

os.environ["PIPECAT_RESAMPLER_KERNEL"] = "generic"

import asyncio, base64, json, random, sys
from types import SimpleNamespace

from loguru import logger

from pipecat.frames import frames as F
from pipecat.serializers.exotel import ExotelFrameSerializer
from pipecat.serializers.jambonz import JambonzFrameSerializer
from pipecat.serializers.plivo import PlivoFrameSerializer
from pipecat.serializers.telnyx import TelnyxFrameSerializer
from pipecat.serializers.twilio import TwilioFrameSerializer
from pipecat.serializers.vonage import VonageFrameSerializer

rng = random.Random(20261230)
OFF = {"auto_hang_up": False}
MAKERS = {
    "twilio": (TwilioFrameSerializer, {"stream_sid": "MZ9"}, OFF),
    "telnyx": (TelnyxFrameSerializer, {"stream_id": "t", "outbound_encoding": "PCMA", "inbound_encoding": "PCMU"}, OFF),
    "plivo": (PlivoFrameSerializer, {"stream_id": "p"}, OFF),
    "exotel": (ExotelFrameSerializer, {"stream_sid": "e"}, {}),
    "vonage": (VonageFrameSerializer, {}, {}),
    "jambonz": (JambonzFrameSerializer, {}, {}),
}
SENDS = {
    "audio": lambda s: F.OutputAudioRawFrame(base64.b64decode(s["pcm"]), s["rate"], 1),
    "tts": lambda s: F.TTSAudioRawFrame(base64.b64decode(s["pcm"]), s["rate"], 1),
    "message": lambda s: F.OutputTransportMessageFrame(message=s["message"]),
    "speech": lambda s: F.SpeechOutputAudioRawFrame(base64.b64decode(s["pcm"]), s["rate"], 1),
    "interruption": lambda s: F.InterruptionFrame(),
}


def b64(data):
    return base64.b64encode(data).decode()


async def record(provider, steps, rate=16000, options=None, params=None):
    cls, base_options, base_params = MAKERS[provider]
    options, params = {**base_options, **(options or {})}, {**base_params, **(params or {})}
    s = cls(**options, params=cls.InputParams(**params))
    if rate is not None:
        await s.setup(SimpleNamespace(audio_in_sample_rate=rate))
    out = []
    for step in steps:
        step = dict(step)
        try:
            if "send" in step:
                got = await s.serialize(SENDS[step["send"]](step))
                gives = [{"text": p} if isinstance(p, str) else {"binary": b64(p)} for p in got]
            else:
                got = await s.deserialize(step["text"] if "text" in step else base64.b64decode(step["binary"]))
                gives = [{"dtmf": f.button.value} if isinstance(f, F.InputDTMFFrame)
                         else {"audio": b64(f.audio), "rate": f.sample_rate, "channels": f.num_channels} for f in got]
            if gives:
                [step["gives"]] = gives
        except UnicodeDecodeError:
            step["raises"] = "undecodable"
        except OverflowError:  # Worded by whichever integer conversion overflowed.
            step["raises"] = "number too large to fit in target type"
        except Exception as e:
            step["raises"] = str(e)
        out.append(step)
    return {"provider": provider, "options": options, "params": params, "rate": rate, "steps": out}


def pcm(samples):
    """Loud square-ish noise with full-scale runs, so clamping is exercised."""
    level, data = 0, bytearray()
    for _ in range(samples):
        if rng.random() < 0.1:
            level = rng.choice([-32768, 32767, 0, rng.randrange(-32768, 32768)])
        data += max(-32768, min(32767, level + rng.randrange(-300, 300))).to_bytes(2, "little", signed=True)
    return bytes(data)


# `@` stands for a member whose odd value must or must not spoil the digit beside it.
MEMBERS = [
    r'"\ud800"', r'"\udc00\ud800"', r'"\ud83d\ude00"', r'"\ud83dx"', r'"\u12"', r'"\u00g0"', r'"\x41"', r'"\/\b\f\n\r\t"',
    '"\t"', '"\x01"', '"\x7f\u2028"', "'a'", "01", "-01", "-", "+1", "1.", ".5", "1.e2", "1e", "1e+", "1E+05", "1e400", "-1e400",
    "1e-9999", "123456789012345678901234567890", "-0", "-0.0", "0x10", "1_0", "tru", "True", "nul", "nullx", "[1,]", "[,1]", "{,}",
    '{"a":1,}', '{"a" 1}', '{"a":}', "{1:2}", "[1 2]", "[1]]", "/*c*/1", "1//c", "[[[[]]]]", "\f1", "\u00a01", " \t\r\n1 \t\r\n",
    '"a\\', '"', "[" * 200 + "]" * 200, "\x00", "9" * 400, "0." + "3" * 400,
]
WHOLE = ["\u00a0{}", "\f{}", '{"event":"dtmf","dtmf":{"digit":"1"}}\x00', '{"event":"dtmf","dtmf":{"digit":"1"}} \r\n\t',
         '{"event":"dtmf","dtmf":{"digit":"1"}},', '{"\\u0065vent":"dt\\u006df","dtmf":{"digit":"\\u0037"}}',
         '{"event":"dtmf","dtmf":{"digit":"1"},"dtmf":{"digit":"2"}}', '{"event":"dtmf","dtmf":{"digit":"1"},"dtmf":null}',
         '{"event":"dtmf","event":"other","dtmf":{"digit":"1"}}', '{"event":"dtmf\\u0000","dtmf":{"digit":"1"}}',
         '{"event":"DTMF","dtmf":{"digit":"1"}}', '{"event":"dtmf","dtmf":{"digit":"\uff11"}}', '{"event":"dtmf","dtmf":{"digit":"1\\u0000"}}',
         '{"event":"dtmf","dtmf":{"digit":"\\ud800"}}', '{"event":"media","media":{"payload":"\\ud800"}}',
         '{"event":"websocket:dtmf","digit":"\\ud800"}', '{"event":"websocket:dtmf","digit":1e0}', '{"event":"websocket:dtmf","digit":1E1}',
         '{"event":"websocket:dtmf","digit":0,"dtmf":{"digit":3}}', '{"event":"websocket:dtmf","digit":0e5,"dtmf":{"digit":3}}',
         '{"event":"websocket:dtmf","digit":1e-999,"dtmf":{"digit":3}}', '{"event":"websocket:dtmf","digit":"","dtmf":"x"}',
         '{"event":"websocket:dtmf","digit":"5","dtmf":"x"}', '{"event":"websocket:dtmf","digit":[],"dtmf":[]}']


def spoiled():
    """Keypad messages for every provider, each with one member of MEMBERS in it."""
    texts = []
    for m in MEMBERS:
        texts += [f'{{"event":"dtmf","x":{m},"dtmf":{{"digit":"4"}}}}', f'{{"event":"dtmf","dtmf":"6","x":{m}}}',
                  f'{{"event":"websocket:dtmf","digit":"8","x":{m}}}']
    return [{"text": t} for t in texts + WHOLE]


def encoded():
    out = []
    keys = ('{"event":"dtmf","dtmf":{"digit":"4"}}', '{"event":"websocket:dtmf","digit":"\u00e9"}', "4", "", "[]", "\u20ac")
    for text in keys:
        for codec in ("utf-8", "utf-8-sig", "utf-16", "utf-16-le", "utf-16-be", "utf-32", "utf-32-le", "utf-32-be", "latin-1"):
            try:
                data = text.encode(codec)
            except UnicodeEncodeError:
                continue
            out += [data, data[:-1]]
    out += [b"\x00", b"\x00\x00", b"\x00\x00\x00", b"\x00\x00\x00\x00", b"\xff\xfe", b"\xfe\xff", b"\xff\xfe\x00\x00", b"\x00\x00\xfe\xff",
            b"\x00\x00\x11\x00", b"{\x00\x00\xd8", b"\x00{\xd8\x00", b"\xef\xbb", b"\xef\xbb\xbf\xef\xbb\xbf{}", b'"\xed\xa0\x80"', b'"\xc0\x80"',
            b'{"event":"dtmf","dtmf":{"digit":"4"},"x":"\xed\xa0\x80"}']
    out += [rng.randbytes(rng.randrange(1, 12)) for _ in range(60)]
    out += [bytes(rng.choice([0, 0, 0x7B, 0xFF, 0xFE, 0x20]) for _ in range(rng.randrange(1, 9))) for _ in range(60)]
    return [{"binary": b64(d)} for d in out]


def payloads(count):
    out = []
    for _ in range(count):
        n = rng.randrange(1, 24)
        alphabet = rng.choice(["AZaz09+/", "AQgw/+==", "AB=", "Ab1-_ \\n=", "AAAA=\u00e9"])
        out.append({"text": '{"event":"media","media":{"payload":"%s"}}' % "".join(rng.choice(alphabet) for _ in range(n)).replace("\\", "").strip()})
    return out


def chatter(provider, wire_in, rates, count):
    """Audio both ways in uneven chunks with interruptions at random points."""
    steps = []
    rate = rates[0]
    for _ in range(count):
        roll = rng.random()
        if roll < 0.1:
            steps.append({"send": "interruption"})
        elif roll < 0.55:
            data = pcm(rng.choice([0, 1, 2, 7, 80, 160, 331]))
            if provider in ("vonage", "jambonz"):
                steps.append({"binary": b64(data)})
            else:
                body = data if provider == "exotel" else data[::2]
                steps.append({"text": json.dumps({"event": "media", "media": {"payload": b64(body)}})})
        else:
            if rng.random() < 0.15:
                rate = rng.choice(rates)
            steps.append({"send": rng.choice(["audio", "tts", "speech"]), "rate": rate, "pcm": b64(pcm(rng.choice([0, 1, 3, 100, 240, 441])))})
    return steps


async def scenarios():
    for provider in MAKERS:
        start = [{"text": "{}"}] if provider == "jambonz" else []
        yield await record(provider, start + spoiled())
        yield await record(provider, start + encoded())
        yield await record(provider, start + payloads(150))
        wire = 16000 if provider in ("vonage", "jambonz") else 8000
        opening = [{"text": '{"sampleRate": 16000}'}] if provider == "jambonz" else []
        yield await record(provider, opening + chatter(provider, wire, [24000, 22050, 8000, 16000], 60), rate=22050)
        yield await record(provider, opening + chatter(provider, wire, [44100, 11025, 48000], 40), rate=44100)
    # Rates no provider uses, but a peer or a configuration may state.
    for rate in (1, 7, 4000, 11025, 64000, 96000, 192000, 65537):
        data = [{"binary": b64(pcm(n))} for n in (1, 0, 5, 40)] + [{"send": "audio", "rate": 16000, "pcm": b64(pcm(n))} for n in (1, 40, 200)]
        yield await record("jambonz", [{"text": json.dumps({"sampleRate": rate})}, *data], rate=8000)
    for rate in (2147483647, 2147483648, 4294967295, 4294967296, 2**62, 2**64 - 1, 2**64, 10**40):
        yield await record("jambonz", [{"text": json.dumps({"sampleRate": rate})}, {"binary": b64(pcm(4))}, {"binary": ""}], rate=8000)
    for number in ("1e4", "16000.0", "-0", "0", "true", "false", "null", '"8000"', "[8000]", "-1", "08000", "1E4"):
        yield await record("jambonz", [{"text": f'{{"sampleRate": {number}, "mixType": "mono"}}'}, {"binary": b64(pcm(4))}], rate=8000)
    # The rate and layout stated twice, and a layout that differs only in case.
    for text in ('{"sampleRate": 8000, "sampleRate": 16000}', '{"sampleRate": 16000, "mixType": "Mono"}', '{"sampleRate": 8000, "mixType": "stereo", "mixType": "mono"}'):
        yield await record("jambonz", [{"text": text}, {"binary": b64(pcm(160))}], rate=16000)
    # Every escape json.dumps makes, in keys, values and stream identifiers.
    chars = "".join(map(chr, [*range(0x180), 0x2028, 0x2029, 0xD7FF, 0xE000, 0xFEFF, 0xFFFD, 0xFFFF, 0x10000, 0x1F600, 0x10FFFF]))
    messages = [chars, {chars: chars}, {"": ""}, {}, [], [[], {}, [{}]], 0, -5, 2**63, -(2**70), 0.1, 1.0, -0.0, 1e16, 1e22, 1.5e300, 1e-7, 0.0001, True, False,
                {"label": "RTVI-AI"}, {"label": "rtvi-ai "}, {"label": None}, {"data": {"label": "rtvi-ai"}}]
    for provider, key in (("twilio", "stream_sid"), ("plivo", "stream_id"), ("exotel", "stream_sid"), ("vonage", None)):
        steps = [{"send": "message", "message": m} for m in messages] + [{"send": "interruption"}, {"send": "audio", "rate": 8000, "pcm": "AAE="}]
        yield await record(provider, steps, options={key: chars} if key else None)


async def sent_classes():
    """The frame classes a serializer sends something for, given no audio."""
    names = []
    for name, cls in vars(F).items():
        if isinstance(cls, type) and issubclass(cls, F.Frame):
            frame = cls.__new__(cls)
            vars(frame).update(audio=b"", sample_rate=8000, num_channels=1, message={})
            s = JambonzFrameSerializer()
            await s.deserialize('{"sampleRate": 16000}')
            if await s.serialize(frame):
                names.append(name)
    return names


async def main(path):
    logger.remove()
    sent = await sent_classes()
    recorded = [s async for s in scenarios()]
    with open(path, "w") as f:
        f.write('{"sent_classes": ' + json.dumps(sent) + ',\n"scenarios": [\n' + ",\n".join(json.dumps(s) for s in recorded) + "\n]}\n")
    steps = [s for r in recorded for s in r["steps"]]
    print(sent)
    print(len(recorded), "scenarios,", len(steps), "steps,", sum("raises" in s for s in steps), "raise,", sum("gives" in s for s in steps), "give")


asyncio.run(main(sys.argv[1]))
