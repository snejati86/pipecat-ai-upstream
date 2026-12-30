#!/usr/bin/env python3
"""Record what upstream's serializers do with edge cases that tools/oracle/wire.py does not reach: raw
JSON numbers and escapes, base64, positions, fragments, malformed commands, every frame class.

usage: <python with pipecat installed> tools/oracle/wire_edges.py testdata/wire/edges.jsonl [FUZZ [SEED]]

Same file format as wire.py, and independent of it: pipecat/wire/oracle_tests.blood replays both.
"""
import os

os.environ["PIPECAT_RESAMPLER_KERNEL"] = "generic"

import asyncio, base64, json, random, struct, sys, time, uuid
from types import SimpleNamespace

from loguru import logger

import pipecat.frames.protobufs.frames_pb2 as pb
from pipecat.frames import frames as F
from pipecat.serializers import amazon_connect, genesys
from pipecat.serializers.protobuf import ProtobufFrameSerializer
from pipecat.serializers.rtvi_client import RTVIClientSerializer

FUZZ = int(sys.argv[2]) if len(sys.argv) > 2 else 1
rng = random.Random(int(sys.argv[3]) if len(sys.argv) > 3 else 2718)
b64 = lambda b: base64.b64encode(b).decode()
M = (1 << 64) - 1
now = SimpleNamespace(mono=0, unix=0)
amazon_connect.time = SimpleNamespace(
    time=lambda: now.unix / 1e9, time_ns=lambda: now.unix, monotonic=lambda: now.mono / 1e9,
    strftime=time.strftime, gmtime=lambda: time.gmtime(now.unix // 10**9))


class SplitMix:
    def __init__(self, state):
        self.state = state

    def next(self):
        self.state = z = (self.state + 0x9E3779B97F4A7C15) & M
        z = ((z ^ z >> 30) * 0xBF58476D1CE4E5B9) & M
        z = ((z ^ z >> 27) * 0x94D049BB133111EB) & M
        return z ^ z >> 31

    def uuid4(self):
        return uuid.UUID(int=self.next() << 64 | self.next(), version=4)


def make(fields):
    fields = dict(fields)
    name, id, pts = fields.pop("class"), fields.pop("id", 0), fields.pop("pts", None)
    if "audio" in fields:
        fields["audio"] = base64.b64decode(fields["audio"])
    f = getattr(F, name)(**fields)
    f.id, f.pts, f.name = id, pts, f"{name}#{id}"
    return f


def show(f, id):
    d = json.dumps
    body = {
        "InputAudioRawFrame": lambda: f"audio {f.sample_rate} {f.num_channels} {b64(f.audio)}",
        "InputDTMFFrame": lambda: f"dtmf {f.button.value}",
        "OutputTransportMessageUrgentFrame": lambda: f"urgent {d(f.message)}",
        "InputTransportMessageFrame": lambda: f"message {d(f.message)}",
        "LLMMessagesAppendFrame": lambda: f"append {f.run_llm} {d(f.messages)}",
        "TranscriptionFrame": lambda: f"transcription {d([f.text, f.user_id, f.timestamp])}",
        "TextFrame": lambda: f"text {d(f.text)}",
        "InterruptionFrame": lambda: "interruption",
    }[type(f).__name__]()
    return f"id={f.id} pts={f.pts} {body}" if id and f.id == id else body


def wire_id(data):
    p = pb.Frame.FromString(data)
    return getattr(getattr(p, p.WhichOneof("frame")), "id", None)


async def record(codec, steps, params={}, rate=16000):
    seed = rng.getrandbits(64)
    amazon_connect.uuid = genesys.uuid = SimpleNamespace(uuid4=SplitMix(seed).uuid4)
    events = []
    G, C = genesys.GenesysAudioHookSerializer, amazon_connect.ConnectA2ASerializer
    s = {"protobuf": lambda: ProtobufFrameSerializer(), "rtvi": lambda: RTVIClientSerializer(),
         "genesys": lambda: G(G.InputParams(**params)), "connect": lambda: C(C.InputParams(**params))}[codec]()
    for name in {"genesys": "open close ping paused resumed update error dtmf", "connect": "init_session ready text interruption error"}.get(codec, "").split():
        def handler(_, *args, name=name):
            if name == "text":
                args = (str(args[0]), args[1])
            events.append(" ".join([name, *map(json.dumps, args)]))
        s.add_event_handler("on_" + name, handler)
    await s.setup(SimpleNamespace(audio_in_sample_rate=rate))
    now.mono, now.unix = 9_000_000_000, 1_900_000_000_123_000_000
    done = []
    for step in steps:
        step = dict(step)
        events.clear()
        now.mono += step.pop("wait", 1_000_000)
        now.unix += 777_000_000
        step |= {"mono": now.mono, "unix": now.unix}
        try:
            if "frame" in step:
                gives = ["text " + p if isinstance(p, str) else "binary " + b64(p) for p in await s.serialize(make(step["frame"]))]
            else:
                data = step["text"] if "text" in step else base64.b64decode(step["binary"])
                frames = await s.deserialize(data)
                gives = [show(f, wire_id(data) if codec == "protobuf" else None) for f in frames]
            if gives:
                step["gives"] = gives
        except OverflowError as e:
            step["raises"] = str(e) if "infinity" in str(e) else "date value out of range"
        except Exception as e:
            step["raises"] = str(e)
        for _ in range(4):
            await asyncio.sleep(0)
        if events:
            step["events"] = list(events)
        done.append(step)
    out = {"codec": codec, "params": params, "rate": rate, "seed": str(seed), "steps": done}
    state = {
        "genesys": lambda: (s.session_id, s.conversation_id, s.is_open, s.is_paused, s.participant, s.input_variables, s.output_variables,
                            s._params.channel.value, s._custom_config, s._media_info),
        "connect": lambda: (s.context_id, s.instance_arn, s.contact_arn, s.supported_finish_types, s.interaction_mode, s.is_delegated, s.is_audio_session,
                            s.is_ready, s.contact_context, s.history, s.audio_in_sample_rate, s.audio_out_sample_rate),
    }.get(codec)
    if state:
        out["state"] = [json.dumps(x) for x in state()]
    COUNTS[codec] = COUNTS.get(codec, 0) + len(done)
    OUT.write(json.dumps(out) + "\n")


COUNTS = {}
pick = rng.choice
frame = lambda cls, id=7, **k: {"frame": {"class": cls, "id": id, **k}}
command = lambda m: frame("OutputTransportMessageFrame", message=m)
text = lambda t: {"text": t if isinstance(t, str) else json.dumps(t)}
binary = lambda b: {"binary": b64(b)}

# ---- JSON as text, so that numbers and escapes keep their spelling ----

NUMBERS = ["-0", "-0.0", "0e5", "-0E-9", "1e400", "-1e400", "5e-324", "2e-324", "4.9406564584124654e-324", "2.2250738585072011e-308", "1.7976931348623157e308",
           "1.7976931348623159e308", "9007199254740993.0", "123456789012345678.0", "1e15", "1e16", "9999999999999998.0", "99999999999999990.0", "1e-4", "1e-5", "0.00012345",
           "0.000099999", "0.1000000000000000055511151231257827021181583404541015625", "1" + "0" * 400, "0." + "0" * 400 + "1", "9" * 400 + ".5", "1e00005", "1E+05",
           "1e99999999999999999999", "1e-99999999999999999999", "0e99999999999999999999", "9" * 4300, "-" + "9" * 4300, "9" * 4301, "-" + "1" * 5000, "00", "-", "-a", "1.e5", "+1", "0x1", "1_0", "- 1"]
STRINGS = ['""', '"\\u0000"', '"\\u001f\\u007f"', '"\x7f"', '"\x80\x9f"', '"\\u00E9"', '"\\uD83D\\uDE00"', '"\\/"', '"\\x41"', '"\\u12"', '"\\u12G4"', '"\\', '"a\nb"', '"a\x1fb"',
           '"\u2028\u2029"', '"\U0010ffff"', '"label"', '"\\u006cabel"', '"\ufeff"', "'a'", '"\\"\\\\\\b\\f\\n\\r\\t"']
SPACES = ["", "", "", " ", "\n", "\t\r\n", "\f", "\u00a0", "\v"]


def number():
    kind = rng.randrange(6)
    if kind == 0:
        return pick(NUMBERS)
    if kind == 1:
        return str(rng.getrandbits(rng.randrange(1, 90)) * pick([1, -1]))
    if kind == 2:
        x = struct.unpack("<d", rng.randbytes(8))[0]
        return repr(x) if x == x and abs(x) != float("inf") else "1.0"
    if kind == 3:
        return f"{rng.uniform(-1, 1) * 10 ** rng.randrange(-8, 22):.{rng.randrange(1, 9)}f}"
    if kind == 4:
        return f"{rng.randrange(-99, 99)}{pick('eE')}{pick(['', '+', '-'])}{rng.randrange(0, 40)}"
    return f"{rng.randrange(10**6)}.{rng.randrange(10**17)}{pick(['', 'e-3', 'E5', 'e+300', 'e-320'])}"


def raw_json(depth=0):
    kind = rng.randrange(10 if depth < 4 else 7)
    pad = lambda: pick(SPACES[:6]) if rng.random() > 0.02 else pick(SPACES)
    if kind < 3:
        return pad() + number() + pad()
    if kind < 6:
        return pad() + (pick(STRINGS) if rng.random() < 0.5 else json.dumps(chars(), ensure_ascii=rng.random() < 0.5)) + pad()
    if kind == 6:
        return pick(["true", "false", "null", "True", "nul", "nulll"]) if rng.random() < 0.3 else pick(["true", "false", "null"])
    if kind == 7:
        return pad() + "[" + ",".join(raw_json(depth + 1) for _ in range(rng.randrange(4))) + pick(["]"] * 20 + [",]", ""]) + pad()
    keys = ['"a"', '"b"', '"\\u0061"', '"label"', '""', json.dumps(chars())]
    return pad() + "{" + ",".join(f"{pad()}{pick(keys)}{pad()}:{raw_json(depth + 1)}" for _ in range(rng.randrange(5))) + pick(["}"] * 20 + [",}", "", "}}"]) + pad()


def chars():
    return "".join(pick(["a", "b", " ", "'", '"', "\\", "/", "\n", "\x7f", "\x00", "\u00e9", "\u200b", "\uffff", "\U0001f600", "="]) for _ in range(rng.randrange(7)))


async def json_cases():
    steps = []
    for v in NUMBERS + STRINGS:
        steps += [f'{{"label":"rtvi-ai","v":{v}}}', f'{{"label":{v}}}', v]
    steps += [f'{{"label": "rtvi-ai", "v": {raw_json()}}}' for _ in range(80 * FUZZ)]
    steps += ['{"label": "x", "label": "rtvi-ai", "a": {"b": 1, "c": 2, "b": {"d": 3}}}', '{"label": "rtvi-ai", "label": 1}', '{"label": "rtvi-ai"} x', '\ufeff{"label": "rtvi-ai"}']
    steps += ["[" * n + "]" * n for n in (1, 100, 255)] + ['{"label": "rtvi-ai", "v": ' + "[" * 200 + "]" * 200 + "}"]
    await record("rtvi", [text(t) for t in steps])
    await record("rtvi", [binary(t.encode()) for t in steps[-60:]] + [
        binary(b) for b in (b"\xef\xbb\xbf", b"\xef\xbb\xbf\xef\xbb\xbf{}", b"\xef\xbb", b'{"label": "rtvi-ai", "v": "\xc0\x80"}', b'{"label": "rtvi-ai", "v": "\xf4\x90\x80\x80"}',
                            b'{"label": "rtvi-ai", "v": "\xe2\x82"}', b'{"label": "rtvi-ai"}\n', b'{"label": "rtvi-ai"}\xff')])
    await record("protobuf", [binary(pb.Frame(message=pb.MessageFrame(data=t)).SerializeToString()) for t in steps])
    await record("rtvi", [command({"label": "rtvi-ai", "v": v}) for v in [0.1, 1e16, 1e-5, 123456789.125, -0.0, 5e-324, 2**70, chars(), {chars(): chars()}]])
    # A number too long for Python raises ValueError, which only some serializers catch.
    for codec in ("genesys", "connect"):
        await record(codec, [text('{"type": "ping", "seq": %s}' % v) for v in NUMBERS + STRINGS])


# ---- protobuf ----

def varint(n):
    out = b""
    while n > 127:
        out += bytes([n & 127 | 128])
        n >>= 7
    return out + bytes([n])


async def protobuf_cases():
    field = lambda n, t, body: varint(n << 3 | t) + body
    block = lambda n, body: field(n, 2, varint(len(body)) + body)
    steps = []
    # Every field of every message in every wire type, alone and after a good value.
    for which in range(0, 7):
        for number in range(0, 8):
            for kind in range(8):
                body = {0: varint(300), 1: b"12345678", 2: b"\x02hi", 3: varint(number << 3 | 4), 5: b"1234"}.get(kind, b"")
                steps.append(block(which, field(number, kind, body)))
                if which == 2:
                    steps.append(block(which, field(5, 0, b"\x01") + field(number, kind, body)))
    good = pb.Frame(audio=pb.AudioRawFrame(id=5, name="n", audio=b"abcd", sample_rate=8000, num_channels=2, pts=9)).SerializeToString()
    steps += [good[:i] for i in range(len(good))] + [good + good[:i] for i in range(len(good))]
    steps += [block(2, block(3, b"one") + block(3, b"two") + field(5, 0, varint(n)) + field(4, 0, varint(n)) + field(6, 0, varint(n))) for n in (0, 1, 2**31, 2**32, 2**32 + 1, 2**35, M)]
    steps += [field(1, 2, varint(n) + b"abc") for n in (4, 2**31 - 1, 2**31, 2**32, 2**63, M)]
    steps += [block(1, field(2, 2, varint(n) + b"abc")) for n in (4, 2**31 - 1, 2**31, 2**32, 2**63, M)]
    steps += [b"\x0a" + b"\x80" * n + b"\x00" for n in range(12)] + [b"\x8a" + b"\x80" * n + b"\x00\x00" for n in range(8)]
    steps += [block(which, block(n, t)) for which in range(1, 6) for n in range(1, 6) for t in (b"\xed\xa0\x80", b"\xc0\x80", b"\xf4\x90\x80\x80", b"\xf4\x8f\xbf\xbf", b"\x00")]
    steps += [bytes(pick([0, 1, 2, 8, 10, 16, 18, 24, 26, 34, 40, 42, 48, 50, 128, 255, rng.randrange(256)]) for _ in range(rng.randrange(1, 14))) for _ in range(300 * FUZZ)]
    await record("protobuf", [binary(b) for b in steps])


# ---- every frame class through every codec ----

ANY = [
    ("TextFrame", {"text": "t"}), ("LLMTextFrame", {"text": "l"}), ("VisionTextFrame", {"text": "v"}), ("TTSTextFrame", {"text": "w", "text_type": "x"}),
    ("TranscriptionFrame", {"text": "t", "user_id": "u", "timestamp": "0"}), ("OutputAudioRawFrame", {"audio": "AAABAA==", "sample_rate": 8000, "num_channels": 1}),
    ("TTSAudioRawFrame", {"audio": "AAABAA==", "sample_rate": 8000, "num_channels": 1}), ("SpeechOutputAudioRawFrame", {"audio": "AAABAA==", "sample_rate": 8000, "num_channels": 1}),
    ("InputAudioRawFrame", {"audio": "AAABAA==", "sample_rate": 8000, "num_channels": 1}), ("OutputTransportMessageFrame", {"message": {"version": 1}}),
    ("OutputTransportMessageUrgentFrame", {"message": {"label": "rtvi-ai", "version": 1}}), ("BotStartedSpeakingFrame", {}), ("TTSStoppedFrame", {}),
    ("LLMFullResponseStartFrame", {}), ("VisionFullResponseStartFrame", {}), ("LLMFullResponseEndFrame", {}), ("VisionFullResponseEndFrame", {}),
    ("UserTurnResponseCancelFrame", {}), ("EagerEndOfTurnCancelFrame", {}), ("InterruptionFrame", {}), ("EndFrame", {}), ("CancelFrame", {}),
]
EVENT = amazon_connect._EVENT_TYPE


def request(event=None, data=None, parts=None, id="r"):
    return {"jsonrpc": "2.0", "method": "SendMessage", "id": id, "params": {"message": {
        "contextId": "ctx", "parts": [{"data": data}] if parts is None else parts, "metadata": {EVENT: event} if event else None}}}


rates = lambda i, o: {"audioInputConfiguration": {"sampleRateHertz": i}, "audioOutputConfiguration": {"sampleRateHertz": o}}
init = lambda **f: text(request("INIT_SESSION", {"initSession": f}))
READY = text(request("CHANNEL_STATE", {"channelState": {"state": "READY"}}))
VOICE = init(supportedFinishTypes=["COMPLETE"], **rates(8000, 8000))
CHAT = init(supportedFinishTypes=["COMPLETE"])
fragment = lambda n, total, payload="e30=", id="f": text(request("FRAGMENT", {"fragment": {"fragmentId": id, "partNumber": n, "totalParts": total, "payload": payload}}))
llm = lambda t="a": frame("LLMTextFrame", text=t)


async def class_cases():
    everything = [frame(c, i + 1, **k) for i, (c, k) in enumerate(ANY)]
    shuffled = [rng.sample(everything, len(everything)) for _ in range(2 * FUZZ)]
    opened = text({"type": "open", "id": "s", "parameters": {}})
    for order in [everything, *shuffled]:
        await record("protobuf", order)
        await record("rtvi", order)
        await record("genesys", [*order[:6], opened, *order])
        for session in (VOICE, CHAT, init(interactionMode="DELEGATE")):
            await record("connect", [*order[:6], session, *order, READY, *order, *order])


# ---- Genesys positions and mu-law ----

async def genesys_cases():
    def spelled():
        x = rng.uniform(-1, 1) * 10 ** rng.randrange(-7, 15)
        t = pick([repr(x), f"{x:.{rng.randrange(8)}f}", f"{x:.3e}", str(int(x)), f"{int(x)}.{rng.randrange(1000):03d}5"])
        return pick(["", " ", "\u00a0", "\u2003", "+", "\x1f"]) * (rng.random() < 0.1) + t + pick([" ", "\n", "\x85", "_", "0"]) * (rng.random() < 0.1)
    odd = ["1 2", "1e", "e1", ".", "1..2", "1.2.3", "1e2e3", "1e2.0", "1e+-2", "+-1", "-", "+", "+.5", "-.5", "-5.", "1-2", "INF", "-Inf", "+infinity", "infinit", "-nan", "+NaN", "nan0",
           "1_2.3_4e1_0", "1._2", "1e_2", "1_e2", "0_0", "0.0004999999", "0.0005", "0.0015", "0.0025", "1.0005", "86399999999999.999999", "86399999999999.9999999", "86400000000000", "-86399999999999.5", "-86399999913600", "-86399999913600.02",
           "-86400000000000", "-0", "-0.0001", "-0.0005", "-0.0015", "-1.9995", "1e-400", "0.00000049999", "0.0000005", "0.0000015", "0.0000025", "9007199254.7409925", "4503599627.3704955", "1\x00", "1\x001"]
    ping = lambda p: text({"type": "ping", "seq": 1, "position": p})
    await record("genesys", [ping(f"PT{t}S") for t in odd + [spelled() for _ in range(150 * FUZZ)]])
    opened = lambda channels: text({"type": "open", "parameters": {"media": [{"channels": channels}]}})
    samples = range(-32768, 32768, 13 if FUZZ == 1 else 1)
    pcm = struct.pack(f"<{len(samples)}h", *samples)
    await record("genesys", [opened(["external"]), binary(bytes(range(256))), frame("OutputAudioRawFrame", audio=b64(pcm), sample_rate=8000, num_channels=1)], rate=8000)
    for _ in range(4 * FUZZ):
        wire_in, wire_out, pipeline, source = (pick([8000, 11025, 16000, 22050, 24000, 44100, 48000]) for _ in range(4))
        steps = [opened(pick([["external"], ["external", "internal"], []]))]
        for _ in range(12):
            n = pick([1, 2, 3, 7, 80, 160])
            steps += [binary(rng.randbytes(n)), frame(pick(["TTSAudioRawFrame", "SpeechOutputAudioRawFrame"]), audio=b64(rng.randbytes(2 * n)), sample_rate=source, num_channels=1)]
            if rng.random() < 0.15:
                steps.append(frame("InterruptionFrame"))
        await record("genesys", steps, {"audio_in_sample_rate": wire_in, "audio_out_sample_rate": wire_out}, pipeline)
    await record("genesys", [text({"type": t, "seq": q, "parameters": p}) for t in ("open", "close", "paused", "resumed", "update", "error", "dtmf", "ping", ["ping"], None, 5)
                             for q in (3, None, [1], 1.50) for p in (None, [], ["participant"], "participant", "x", 5, {"participant": "a"}, {"participant": 0, "digit": "1"}, {"media": "x"}, {"media": {"0": 1}}, {"media": [[]]}, {"digit": "\u0661"}, {"digit": {}})])


# ---- Amazon Connect ----

async def connect_cases():
    odd = [None, False, 0, "", "x", 5, 2.5, True, [], ["x"], {}, {"errorCode": 1}, {"errorReason": None}, {"errorReason": ["it's", 1.50, "\u00e9\n"], "errorCategory": True}]
    # A failure that says nothing, with and without a response open.
    for before in ([], [llm(), llm("b")]):
        for v in odd:
            await record("connect", [CHAT, READY, *before, command({"connect_a2a_fail": v}), llm("after"), frame("LLMFullResponseEndFrame")])
    audio = frame("OutputAudioRawFrame", audio="AAABAA==", sample_rate=8000, num_channels=1)
    for v in (None, {}, {"errorReason": "r"}, "x"):
        await record("connect", [VOICE, READY, audio, command({"connect_a2a_fail": v}), audio, frame("TTSStoppedFrame")])
    for types in ([], None, ["COMPLETE"], "COMPLETE", {"COMPLETE": 1}, [5], ["5"], [None], [2.0], [True], [["x"]], [{"a": 1, "b": 2}], 5, True, 0):
        for kind in ("COMPLETE", "COMP", "5", 5, None, 2, 1, True, ["x"], {"b": 2, "a": 1}):
            if rng.random() > 0.2 * FUZZ:
                continue
            await record("connect", [init(supportedFinishTypes=types), READY, llm(), command({"connect_a2a_finish": {"type": kind, "reason": None}}), llm("b")])
    for spec in (None, [], "type", 5, {"type": "COMPLETE", "reason": {"a": [1.0]}}):
        await record("connect", [CHAT, READY, command({"connect_a2a_finish": spec}), llm("b")])
    # Rates of every spelling, with and without a preferred one.
    for params in ({}, {"preferred_output_rate": 8000}, {"preferred_output_rate": 0}):
        for rate in (8000, 0, -8000, 44100, 2**70, "8000", [8000], {}, None, True):
            await record("connect", [init(**rates(8000, rate)), READY, audio, frame("TTSStoppedFrame")], params)
    for config in ("x", 5, ["sampleRateHertz"], {"x": 1}, {}, [], 0):
        await record("connect", [init(audioInputConfiguration=config), init(audioOutputConfiguration=config), READY, audio, text(request(parts=[{"raw": "AAAA", "mediaType": "audio/x"}]))])
    await record("connect", [init(audioOutputConfiguration={"sampleRateHertz": 8000.0, "a": 1}), READY, audio], {"preferred_output_rate": 8000})
    # Fragments with hostile totals and numbers, and requests split in fragments of fragments.
    for total in (2**31, 2**63, 2**64, 10**30, 1e18, 1e308, -(10**30), -0.0, False, 2, 1):
        await record("connect", [fragment(0, total), fragment(1, total), fragment(0, 1), fragment(1, 2)])
    await record("connect", [text(json.dumps(request("FRAGMENT", {"fragment": {"fragmentId": "f", "partNumber": 0, "totalParts": 1, "payload": ""}})).replace('"totalParts": 1', '"totalParts": 1' + "0" * n)) for n in (18, 19, 20, 400)])
    for n in (10**16, 1e16, 2**63, 1e22, 10**22, "0", 0.0, -0.0, False):
        await record("connect", [fragment(0, 9, id=10**16), fragment(n, 9, id=1e16), fragment(n, 1, id=n), fragment(0, 1, id=n)])
    nested = json.dumps(request(parts=[{"text": "deep"}]))
    for depth in range(5):
        nested = json.dumps(request("FRAGMENT", {"fragment": {"fragmentId": "f", "partNumber": 0, "totalParts": 1, "payload": b64(nested.encode())}}))
        await record("connect", [text(nested)])
    for missing in ("fragmentId", "partNumber", "totalParts", "payload"):
        f = {"fragmentId": "f", "partNumber": 0, "totalParts": 2, "payload": "e30="}
        broken = {k: v for k, v in f.items() if k != missing}
        await record("connect", [text(request("FRAGMENT", {"fragment": broken})), fragment(1, 1), fragment(0, 2, ""), fragment(1, 2)])
    # Base64 as Python reads it: caller audio leniently, fragments strictly.
    codes = ["".join(pick("ABCDwx019+/== \n-_\u00e9"[: pick([12, 14, 16, 18])]) for _ in range(rng.randrange(1, 13))) for _ in range(50 * FUZZ)]
    codes += [b64(b)[: pick([None, None, -1, -2])] for b in (rng.randbytes(rng.randrange(9)) for _ in range(20 * FUZZ))]
    await record("connect", [VOICE, *(text(request(parts=[{"raw": c, "mediaType": "audio/lpcm"}])) for c in codes)], rate=8000)
    sayings = [b64(json.dumps(request(parts=[{"text": t}])).encode()) for t in ("hi", "\u00e9")]
    await record("connect", [fragment(0, 1, c) for c in codes + sayings + [s[:-1] for s in sayings] + [s + "=" for s in sayings] + [s[:8] + "\n" + s[8:] for s in sayings]])
    # Parts and events of odd types.
    for parts in ("text", "", {}, {"0": {"text": "a"}}, {"a": 1}, 5, [None], ["text"], [["text"]], [["raw"]], [["raw", "text"]], [{"text": None}], [{"text": 1.50}], [{"text": ["it's"]}], [{"text": {"a": "\u00e9'\"\\\n\x01"}}],
                  [{"raw": None, "mediaType": "audio/x"}], [{"raw": "AAAA"}], [{"raw": "AAAA", "mediaType": None}], [{"raw": "AAAA", "mediaType": "audi", "text": "t"}], [{"raw": 1, "mediaType": "audio/"}]):
        await record("connect", [CHAT, READY] + [text(request(e, parts=parts)) for e in (None, "ERROR", "INTERRUPTION", "DTMF_INPUT_COMPLETE", "CHANNEL_STATE", "FRAGMENT", "INIT_SESSION", 5, ["ERROR"], {})])
    await record("connect", [text(r) for r in ({"method": "SendMessage"}, {"params": 0}, {"params": "x"}, {"params": {"message": 0}}, {"params": {"message": []}}, {"params": {"message": {}}}, {"params": {"message": {"metadata": 5}}},
                                              {"params": {"message": {"contextId": 5, "metadata": [], "parts": 0}}}, {"id": {"a": 1.0}, "method": 1.50}, {"id": "", "method": ["\u00e9", 1e16, None, {"a": []}]})])
    # Conversations that cross sessions, responses and tool calls.
    tool = lambda c, **k: frame("FunctionCallResultFrame", function_name="f", tool_call_id=c, arguments=pick([{}, None, "x", {"q": 1.0}]), **{"result": pick([None, "", "r", {"n": 1e16}]), **k})
    for _ in range(6 * FUZZ):
        steps = [pick([VOICE, CHAT]), READY]
        for _ in range(40):
            c = pick(["c1", "c2", ""])
            steps.append(pick([
                lambda: audio, lambda: {**audio, "frame": {**audio["frame"], "audio": b64(rng.randbytes(2 * rng.randrange(40)))}}, lambda: llm(pick(["", "x", "y "])), lambda: frame("VisionTextFrame", text="v"),
                lambda: frame("TTSTextFrame", text=pick(["", "w"]), text_type="x"), lambda: frame("TTSStoppedFrame"), lambda: frame("LLMFullResponseStartFrame"), lambda: frame("LLMFullResponseEndFrame"),
                lambda: frame("VisionFullResponseEndFrame"), lambda: frame("LLMContextUserTurnFrame", rng.randrange(20), text=pick(["", "q", "q2"]), timestamp="0", speculation=rng.random() < 0.7),
                lambda: frame(pick(["UserTurnResponseCancelFrame", "EagerEndOfTurnCancelFrame"]), rng.randrange(20)), lambda: frame("FunctionCallInProgressFrame", function_name="f", tool_call_id=c, arguments={"a": 1.0}),
                lambda: tool(c), lambda: tool(c, error=pick([None, "", "e"]), run_llm=pick([None, True, False])), lambda: frame("FunctionCallCancelFrame", function_name="f", tool_call_id=c, run_llm=rng.random() < 0.5),
                lambda: {**frame("InterruptionFrame"), "wait": rng.randrange(6_000_000)}, lambda: text(request(parts=[{"text": pick(["hey", "<EMPTY_USER_INPUT>"])}])), lambda: pick([VOICE, CHAT, READY]),
                lambda: text(request("DTMF_INPUT_COMPLETE", {"dtmfInputComplete": {"inputString": pick(["1#", "", ["1"]])}})),
            ])())
        steps.append(pick([command({"connect_a2a_fail": None}), command({"connect_a2a_finish": {"type": "COMPLETE", "reason": "r"}}), VOICE]))
        await record("connect", steps + [audio, llm(), command({"connect_a2a_raw": "late"})], pick([{}, {"model": "", "agent_name": ""}, {"max_audio_chunk_bytes": 2}, {"audio_in_sample_rate": 8000, "audio_out_sample_rate": 8000}]))


async def main():
    logger.remove()
    for cases in (json_cases, protobuf_cases, class_cases, genesys_cases, connect_cases):
        await cases()


with open(sys.argv[1], "w") as OUT:
    asyncio.run(main())
print(COUNTS, "steps")
