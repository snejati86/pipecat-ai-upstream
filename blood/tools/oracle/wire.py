#!/usr/bin/env python3
"""Record what upstream's protobuf, RTVI client, Genesys and Amazon Connect serializers do, for
pipecat/wire/oracle_tests.blood.

usage: <python with pipecat installed> tools/oracle/wire.py testdata/wire/cases.jsonl [FUZZ]

One JSON scenario a line. FUZZ (default 1) multiplies the random cases. Upstream's random IDs come
from the generator the Blood codecs use, its clocks are set at each step, and the resampler runs the
`generic` kernel the Blood port reproduces. Nothing touches the network.
"""
import os

os.environ["PIPECAT_RESAMPLER_KERNEL"] = "generic"

import asyncio, base64, copy, dataclasses, json, random, sys, time, uuid
from types import SimpleNamespace

import numpy as np
from loguru import logger

import pipecat.frames.protobufs.frames_pb2 as pb
from pipecat.frames import frames as F
from pipecat.serializers import amazon_connect, genesys
from pipecat.serializers.protobuf import ProtobufFrameSerializer
from pipecat.serializers.rtvi_client import RTVIClientSerializer

rng = random.Random(11)
FUZZ = int(sys.argv[2]) if len(sys.argv) > 2 else 1
b64 = lambda b: base64.b64encode(b).decode()
MASK = (1 << 64) - 1


class Ids:
    """SplitMix64, as `std.rand.Rng`."""

    def __init__(self, seed):
        self.state = seed

    def next(self):
        self.state = (self.state + 11400714819323198485) & MASK
        z = self.state
        z = ((z ^ (z >> 30)) * 13787848793156543929) & MASK
        z = ((z ^ (z >> 27)) * 10723151780598845931) & MASK
        return z ^ (z >> 31)

    def uuid4(self):
        high = self.next()
        return uuid.UUID(int=high << 64 | self.next(), version=4)


CLOCK = SimpleNamespace(mono=0, unix=0)
amazon_connect.time = SimpleNamespace(
    time=lambda: CLOCK.unix / 1e9, time_ns=lambda: CLOCK.unix, monotonic=lambda: CLOCK.mono / 1e9,
    strftime=time.strftime, gmtime=lambda: time.gmtime(CLOCK.unix // 10**9))


def make_frame(d):
    """Build the frame a step describes."""
    d = dict(d)
    cls = getattr(F, d.pop("class"))
    id, pts = d.pop("id", 0), d.pop("pts", None)
    if "audio" in d:
        d["audio"] = base64.b64decode(d["audio"])
    if d.get("properties"):
        d["properties"] = F.FunctionCallResultProperties(**d["properties"])
    if "function_calls" in d:
        d["function_calls"] = [SimpleNamespace(tool_call_id=c) for c in d["function_calls"]]
    frame = cls(**d)
    frame.id, frame.pts, frame.name = id, pts, f"{cls.__name__}#{id}"
    return frame


def show(f):
    """A received frame as the Blood test prints it."""
    dumps = json.dumps
    meta = f"id={f.id} pts={f.pts} " if getattr(f, "shown_id", False) else ""
    match f:
        case F.InputAudioRawFrame():
            return f"{meta}audio {f.sample_rate} {f.num_channels} {b64(f.audio)}"
        case F.InputDTMFFrame():
            return f"{meta}dtmf {f.button.value}"
        case F.OutputTransportMessageUrgentFrame():
            return f"{meta}urgent {dumps(f.message)}"
        case F.InputTransportMessageFrame():
            return f"{meta}message {dumps(f.message)}"
        case F.LLMMessagesAppendFrame():
            return f"{meta}append {f.run_llm} {dumps(f.messages)}"
        case F.TranscriptionFrame():
            return f"{meta}transcription {dumps([f.text, f.user_id, f.timestamp])}"
        case F.TextFrame():
            return f"{meta}text {dumps(f.text)}"
        case F.InterruptionFrame():
            return f"{meta}interruption"
    raise AssertionError(f)


def build(codec, params, seed):
    ids = Ids(seed)
    fake = SimpleNamespace(uuid4=ids.uuid4)
    amazon_connect.uuid = genesys.uuid = fake
    events = []
    if codec == "protobuf":
        s = ProtobufFrameSerializer()
    elif codec == "rtvi":
        s = RTVIClientSerializer()
    elif codec == "genesys":
        s = genesys.GenesysAudioHookSerializer(genesys.GenesysAudioHookSerializer.InputParams(**params))
    else:
        s = amazon_connect.ConnectA2ASerializer(amazon_connect.ConnectA2ASerializer.InputParams(**params))
    if codec in ("genesys", "connect"):
        names = {"genesys": "open close ping paused resumed update error dtmf",
                 "connect": "init_session ready text interruption error"}[codec]
        for name in names.split():
            def handler(_, *args, name=name):
                if name == "text":
                    text, silence = args
                    args = (str(text), silence)
                events.append(" ".join([name, *(json.dumps(a) for a in args)]))
            s.add_event_handler("on_" + name, handler)
    return s, events


async def run(codec, steps, params=None, rate=16000, seed=None):
    """Fill in what each step gives, and write the scenario."""
    params, seed = params or {}, rng.getrandbits(64) if seed is None else seed
    s, events = build(codec, params, seed)
    if rate is not None:
        await s.setup(SimpleNamespace(audio_in_sample_rate=rate))
    CLOCK.mono, CLOCK.unix = 5_000_000_000, 1767225600_000_000_000 + rng.randrange(10**7) * 1_000_000_000 + 400_000
    done = []
    for step in steps:
        if outside_port(codec, step):
            COUNTS["left out"] = COUNTS.get("left out", 0) + 1
            continue
        step = copy.deepcopy(step)
        events.clear()
        CLOCK.mono += step.pop("wait", 1_000_000)
        CLOCK.unix += rng.randrange(1, 5000) * 1_000_000
        step["mono"], step["unix"] = CLOCK.mono, CLOCK.unix
        try:
            if "call" in step:
                result = getattr(s, step["call"])(**step.get("args", {}))
                gives = [] if result is None else ["text " + json.dumps(result)]
            elif "frame" in step:
                gives = ["text " + p if isinstance(p, str) else "binary " + b64(p) for p in await s.serialize(make_frame(step["frame"]))]
            else:
                data = step["text"] if "text" in step else base64.b64decode(step["binary"])
                frames = await s.deserialize(data)
                for f in frames:
                    # Frames made without a wire ID count up from a global; those are not compared.
                    f.shown_id = codec == "protobuf" and wire_id(data) == f.id
                gives = [show(f) for f in frames]
            if gives:
                step["gives"] = gives
        except OverflowError as e:
            step["raises"] = str(e) if "infinity" in str(e) else "date value out of range"
        except Exception as e:
            step["raises"] = "message is not UTF-8" if isinstance(e, UnicodeDecodeError) else str(e)
        for _ in range(4):
            await asyncio.sleep(0)
        if events:
            step["events"] = list(events)
        done.append(step)
    out = {"codec": codec, "params": params, "rate": rate, "seed": str(seed), "steps": done}
    if codec == "genesys":
        out["state"] = [json.dumps(x) for x in (s.session_id, s.conversation_id, s.is_open, s.is_paused, s.participant,
                        s.input_variables, s.output_variables, s._params.channel.value, s._custom_config, s._media_info)]
    if codec == "connect":
        out["state"] = [json.dumps(x) for x in (s.context_id, s.instance_arn, s.contact_arn, s.supported_finish_types, s.interaction_mode,
                        s.is_delegated, s.is_audio_session, s.is_ready, s.contact_context, s.history, s.audio_in_sample_rate, s.audio_out_sample_rate)]
    COUNTS[codec] = COUNTS.get(codec, 0) + len(done)
    OUT.write(json.dumps(out) + "\n")


COUNTS = {}


def outside_port(codec, step):
    """Whether a step is input that pipecat/wire/STATUS.md lists as handled differently."""
    if codec == "protobuf" and "binary" in step:
        try:
            value = json.loads(pb.Frame.FromString(base64.b64decode(step["binary"])).message.data or "null")
            json.dumps(value, ensure_ascii=False).encode()
        except UnicodeEncodeError:
            return True  # A lone surrogate, which a Blood `str` cannot hold.
        except Exception:
            pass
    if codec == "connect" and "text" in step:
        try:
            rate = json.loads(step["text"])["params"]["message"]["parts"][0]["data"]["initSession"]["audioInputConfiguration"]["sampleRateHertz"]
        except Exception:
            return False
        return rate is not None and type(rate) is not int
    return False


def wire_id(data):
    proto = pb.Frame.FromString(data)
    which = proto.WhichOneof("frame")
    return getattr(getattr(proto, which), "id", None) or None


def noise(samples):
    return b64(np.random.default_rng(rng.randrange(1 << 30)).normal(0, 9000, samples).clip(-32768, 32767).astype("<i2").tobytes())


frame = lambda cls, **fields: {"frame": {"class": cls, "id": rng.randrange(1, 1000), **fields}}
audio = lambda n=160, rate=16000, cls="OutputAudioRawFrame", ch=1: frame(cls, audio=noise(n), sample_rate=rate, num_channels=ch)
message = lambda m, cls="OutputTransportMessageFrame": frame(cls, message=m)
recv = lambda m: {"text": m if isinstance(m, str) else json.dumps(m)}

ODD_JSON = [None, True, False, 0, -1, 7, 2.5, 1e22, 1e-7, 1.5e300, 123456789012345678901234567890, "", "x", "caf\u00e9 \U0001f600\u007f\u2028",
            "\x00\x1f\b\f\n\r\t\"\\/", [], [1, [2, {"a": None}]], {}, {"a": {"b": []}}, {"label": "rtvi-ai"}, {"label": ["rtvi-ai"]}]
ODD_TEXT = ["", " ", "nope", "{", "{}x", '{"a": 1,}', "[1, 2]", "null", "42", '"s"', '{"a": 1, "a": 2, "b": 3}', "\ufeff{}", '{"a": -0, "b": -0.0, "c": 1E5, "d": 1e16, "e": 12345678901234567.0, "f": 0.0001, "g": 0.00001, "h": 1e999, "i": -1e999, "j": 1.50}',
            '{"\\u00e9\\ud83d\\ude00": "\\/\\b\\f"}', '{"a": "\t"}', "[01]", "[1.]", "[.5]", "[+1]", "[1e]", "['a']"]
ODD_BYTES = [b"", b"\x00", b"\xff", b"{}", b"\xef\xbb\xbf{}", b'{"a": "\xff"}', b"[", b"\x08\xe1\xff"]


def mutate_json(value, depth=0):
    """`value` with a random piece replaced or dropped."""
    value = copy.deepcopy(value)
    if isinstance(value, dict) and value and rng.random() > 0.12:
        key = rng.choice(list(value))
        if rng.random() < 0.12:
            del value[key]
        else:
            value[key] = mutate_json(value[key], depth + 1)
        return value
    if isinstance(value, list) and value and rng.random() > 0.12:
        i = rng.randrange(len(value))
        value[i] = mutate_json(value[i], depth + 1)
        return value
    return rng.choice([None, True, False, 0, 1, 2.5, "", "x", "5", [], ["external"], ["text", "raw"], [{}], {}, {"text": "t"}])


# ---- protobuf ----

def varint(n):
    out = bytearray()
    while n >= 0x80:
        out.append(n & 0x7F | 0x80)
        n >>= 7
    return bytes(out + bytes([n]))


def random_field(depth=0):
    """A random field: often one of the format's, sometimes unknown or broken."""
    number, kind = rng.choice([1, 1, 2, 3, 3, 4, 5, 6, 7, 16, 2000, 0]), rng.choice([0, 0, 0, 2, 2, 2, 2, 1, 5, 3, 4, 6])
    key = varint(number << 3 | kind)
    if rng.random() < 0.03:
        key = varint(number << 3 | kind | rng.choice([1 << 29, 1 << 31, 1 << 32, 1 << 40]))
    if kind == 0:
        n = rng.choice([0, 1, 127, 128, 16000, 2**32 - 1, 2**32 + 5, 2**63, MASK])
        body = varint(n)
        if rng.random() < 0.1:
            body = bytes(b | 0x80 for b in body) + b"\x80" * rng.randrange(8) + bytes([rng.choice([0, 1, 2, 0x7F])])
        return key + body
    if kind == 1:
        return key + rng.randbytes(8)
    if kind == 5:
        return key + rng.randbytes(4)
    if kind == 2:
        if depth == 0 and rng.random() < 0.85:
            body = b"".join(random_field(1) for _ in range(rng.randrange(6)))
        else:
            body = rng.choice([b"", b"hi", "h\u00e9\U0001f600".encode(), b"\xff\xfe", b"\xed\xa0\x80", b"{}", b'{"a": [1.50, null]}', rng.randbytes(5)])
        return key + varint(len(body) + (rng.randrange(-1, 3) if rng.random() < 0.05 and body else 0)) + body
    if kind == 3:
        return key + b"".join(random_field(depth + 1) for _ in range(rng.randrange(3))) + varint((number if rng.random() < 0.9 else 9) << 3 | 4)
    return key


async def protobuf_cases():
    texts = ["", "hello world", "caf\u00e9 \U0001f600", "x" * 200, "a\x00b"]
    steps = [frame("TextFrame", text=t) for t in texts]
    steps += [frame("TranscriptionFrame", text=t, user_id=u, timestamp="2021-01-01") for t in texts for u in ("", "123")]
    steps += [{"frame": {"class": "TextFrame", "id": i, "text": "t"}} for i in (0, 1, 127, 128, 1 << 32, MASK)]
    for pts in (None, 0, 1, 123456789, MASK):
        steps += [frame("OutputAudioRawFrame", audio=b64(a), sample_rate=16000, num_channels=1, pts=pts) for a in (b"", b"\0\0", b"1234567890", bytes(300))]
    steps += [frame("OutputAudioRawFrame", audio="AAA=", sample_rate=r, num_channels=c) for r, c in ((0, 1), (2**32 - 1, 2), (2**32, 1), (8000, 2**32))]
    steps += [frame("InterruptionFrame"), frame("BotStartedSpeakingFrame"), frame("LLMTextFrame", text="hello"), frame("EndFrame"),
              frame("InputAudioRawFrame", audio="AAA=", sample_rate=8000, num_channels=1), frame("TTSAudioRawFrame", audio="AAA=", sample_rate=8000, num_channels=1)]
    steps += [message(m, c) for m in ODD_JSON for c in ("OutputTransportMessageFrame", "OutputTransportMessageUrgentFrame")]
    await run("protobuf", steps)
    bodies = [b"\x80", b"\x0a\x05x", b"\x00", b"", b"\x0a\x00", b"\x12\x00", b"\x1a\x00", b"\x22\x00", b"\x2a\x00", b"\x0a\x00\x12\x00",
              b"\x0a\x03\x1a\x01a\x0a\x02\x08\x07", b"\x0a\x03\x1a\x01a\x12\x02\x08\x07\x0a\x02\x08\x05"]
    # The same input nested in groups to the limit on depth.
    bodies += [b"\x3b" * n + b"\x3c" * n for n in (1, 98, 99, 100, 101)]
    bodies += [b"\x3b" * n + b"\x3c" * n + b"\x0a\x00" for n in (98, 99, 100, 101)]
    bodies += [b"\x0a" + varint(2 * n) + b"\x3b" * n + b"\x3c" * n for n in (1, 97, 98, 99, 100)]
    for t in ODD_TEXT:
        try:
            bodies.append(pb.Frame(message=pb.MessageFrame(data=t)).SerializeToString())
        except ValueError:
            pass
    await run("protobuf", [{"binary": b64(b)} for b in bodies])
    fuzz = []
    for _ in range(400 * FUZZ):
        data = b"".join(random_field() for _ in range(rng.choice([1, 1, 1, 2, 3])))
        if rng.random() < 0.1 and data:
            i = rng.randrange(len(data))
            data = data[:i] + rng.randbytes(1) + data[i + 1:]
        fuzz.append({"binary": b64(data)})
    await run("protobuf", fuzz)
    # Valid messages, some with one byte changed.
    valid = []
    for _ in range(100 * FUZZ):
        text = "".join(rng.choice("ab \u00e9\U0001f600") for _ in range(rng.randrange(8)))
        id = rng.getrandbits(rng.randrange(1, 64))
        data = rng.choice([
            lambda: pb.Frame(text=pb.TextFrame(id=id, name="n", text=text)),
            lambda: pb.Frame(audio=pb.AudioRawFrame(id=id, name="n", audio=rng.randbytes(6), sample_rate=rng.getrandbits(32), num_channels=2, pts=rng.choice([None, 0, id]))),
            lambda: pb.Frame(transcription=pb.TranscriptionFrame(id=id, name="n", text=text, user_id=text, timestamp="t")),
            lambda: pb.Frame(interruption=pb.InterruptionFrame(id=id, name="n")),
            lambda: pb.Frame(message=pb.MessageFrame(data=json.dumps({"label": "rtvi-ai", "data": rng.choice(ODD_JSON)}))),
        ])().SerializeToString()
        if rng.random() < 0.5 and data:
            i = rng.randrange(len(data))
            data = data[:i] + rng.randbytes(1) + data[i + 1:]
        valid.append({"binary": b64(data)})
    await run("protobuf", valid)


# ---- RTVI client ----

async def rtvi_cases():
    server = [{"label": "rtvi-ai", "type": t, "data": d} for t in ("bot-ready", "bot-llm-text", "metrics") for d in ODD_JSON]
    steps = [recv(m) for m in server + ODD_JSON] + [recv(t) for t in ODD_TEXT] + [{"binary": b64(b)} for b in ODD_BYTES]
    steps += [recv(t.replace("{", '{"label": "rtvi-ai", ', 1)) for t in ODD_TEXT if '"' in t]
    steps += [{"binary": b64(p + b'{"label": "rtvi-ai", "a": 1.0}')} for p in (b"", b"\xef\xbb\xbf", b" \n")]
    await run("rtvi", steps)
    steps = [message(m, c) for m in server[:21] + ODD_JSON for c in ("OutputTransportMessageFrame", "OutputTransportMessageUrgentFrame")]
    steps += [audio(n, r, c, ch) for n in (0, 2, 5, 160) for r in (8000, 24000) for ch in (1, 2) for c in ("OutputAudioRawFrame", "TTSAudioRawFrame")]
    steps += [frame("OutputAudioRawFrame", audio="AQID", sample_rate=8000, num_channels=1), frame("TextFrame", text="hi"), frame("EndFrame"), frame("InterruptionFrame")]
    await run("rtvi", steps)


# ---- Genesys ----

def hook(type, seq=1, **more):
    return {"version": "2", "type": type, "seq": seq, "id": "test-session-123", **more}


def media(channels, **more):
    return [{"type": "audio", "format": "PCMU", "channels": channels, "rate": 8000, **more}]


OPEN = hook("open", parameters={"conversationId": "conv-456", "participant": {"ani": "+1234567890", "dnis": "+0987654321"},
                                "media": media(["external"]), "customConfig": {"k": 1}, "inputVariables": {"customer_id": "c", "language": "es-ES"}})
CONTROL = [
    OPEN, hook("ping", 5, position="PT10.5S"), hook("close", 10, position="PT30.0S", parameters={"reason": "disconnect"}),
    hook("paused", 7, position="PT15.0S", parameters={}), hook("resumed", 8, position="PT15.0S", parameters={"start": "PT15.0S", "discarded": "PT4.2S"}),
    hook("discarded", 9, parameters={"start": "PT1.0S"}), hook("update", 8, parameters={"participant": {"ani": "+1", "name": "John Doe"}}),
    hook("error", 9, parameters={"code": 500, "message": "Internal server error"}), hook("playback_started"), hook("playback_completed"), hook("what"),
    *(hook("dtmf", 6, position="PT12.0S", parameters={"digit": d}) for d in [*"0123456789#*", "A", "", "10", " ", 5, 0, None, [1], True]),
    hook("dtmf", 6, parameters={}), hook("dtmf", 6),
]
POSITIONS = ["PT0S", "PT1.5S", "PT0.0005S", "PT0.0015S", "PT2.0005S", "PT1.2345678S", "PT0.0000005S", "PT0.0000015S", "PT1234567.891S", "PT-1.5S", "PT+2S", "PT 3 S", "PT.5S",
             "PT5.S", "PT.S", "PTS", "PT", "PT.e5S", "PT1e3S", "PT1E-2S", "PT1_000S", "PT1__0S", "PT_1S", "PT1_S", "PT1_.5S", "PTnanS", "PTinfS", "PT-InfinityS", "PT1e999S", "PT1e15S",
             "PT86399999999999S", "PT0x10S", "PT1M2S", "PT1S ", "pt1S", "", "S", 5, None, 1.5, [], {}, True, "PT1.e2S", "PT1e+S", "PT--1S", "PT8.3335S", "PT0.1235S"]


async def genesys_cases():
    pcm = lambda n=160: {"binary": b64(rng.randbytes(n))}
    pong = {"call": "create_pong_response"}
    # Every control message, then what it changed.
    for first in ([], [recv(OPEN)]):
        await run("genesys", first + [s for m in CONTROL for s in (recv(m), pcm(8), audio(16, 8000), pong)], rate=8000)
    await run("genesys", [s for p in POSITIONS for s in (recv(hook("ping", 2, position=p)), pong)])
    await run("genesys", [recv(t) for t in ODD_TEXT + ['"hello"', "[]", "null", "42"]] + [{"binary": b64(b)} for b in ODD_BYTES])
    for params in ({"start_paused": True}, {"supported_languages": ["es-ES", "en-US"], "selected_language": "es-ES"}, {"supported_languages": [], "selected_language": ""},
                   {"media_format": "L16"}, {"channel": "both"}, {"channel": "internal"}, {"audio_in_sample_rate": 16000}, {"ignore_rtvi_messages": False}):
        bare = hook("open", parameters={})
        await run("genesys", [recv(bare), pcm(9), audio(20, 8000), message({"label": "rtvi-ai", "version": 1}), recv(CONTROL[4]), pcm(9), audio(20, 8000)], params, rate=8000)
    for channels in (["external"], ["internal"], ["external", "internal"], ["internal", "external"], [], ["x"], "external", None, {"external": 1}, [["external"]], [None]):
        m = copy.deepcopy(OPEN)
        m["parameters"]["media"] = media(channels)
        await run("genesys", [recv(m), pcm(9), pcm(1), pcm(0)], rate=8000)
    values = [{"intent": "billing", "score": 0.95, "ok": True}, {"action": "finished", "caf\u00e9": None}, {}]
    for v in values:
        await run("genesys", [recv(OPEN), {"call": "set_output_variables", "args": {"variables": v}}, frame("EndFrame"), frame("CancelFrame"), recv(CONTROL[2]), frame("EndFrame"), audio()])
    calls = [("create_opened_response", {"start_paused": True, "supported_languages": ["es"], "selected_language": "es"}), ("create_opened_response", {}),
             ("create_pause_request", {}), ("create_resume_request", {}), ("create_barge_in_event", {}), ("create_closed_response", {}), ("create_closed_response", {"output_variables": values[0]}),
             ("create_disconnect_message", {}), ("create_disconnect_message", {"reason": "error", "action": "finished", "output_variables": values[1], "info": "why"}),
             ("create_disconnect_message", {"info": ""}), ("create_error_message", {"code": 500, "message": "Internal \u00e9", "retryable": True}), ("create_error_message", {"code": -1, "message": ""})]
    await run("genesys", [{"call": c, "args": a} for c, a in calls])
    sends = [message(m, c) for m in [*ODD_JSON, {"version": "2", "x": 1.0}, {"version": None}, {"version": 1, "label": "rtvi-ai"}] for c in ("OutputTransportMessageFrame", "OutputTransportMessageUrgentFrame")]
    sends += [frame("InterruptionFrame"), frame("TextFrame", text="hi"), frame("InputAudioRawFrame", audio="AAA=", sample_rate=8000, num_channels=1)]
    await run("genesys", sends)
    # Audio in both directions, resampled, across pauses and interruptions.
    for rate, out, params in ((16000, 24000, {}), (24000, 16000, {}), (8000, 8000, {}), (48000, 22050, {"audio_in_sample_rate": 16000, "audio_out_sample_rate": 16000})):
        steps = [recv(OPEN)]
        for i in range(6):
            steps += [pcm(160 + rng.randrange(20)), audio(out // 50 + rng.randrange(20), out, rng.choice(["OutputAudioRawFrame", "TTSAudioRawFrame"]))]
            if i == 2:
                steps += [recv(CONTROL[3]), pcm(), audio(100, out), recv(CONTROL[4])]
            if i == 4:
                steps.append(frame("InterruptionFrame"))
        await run("genesys", steps, params, rate)
    await run("genesys", [recv(OPEN), pcm(), audio(100, 24000), audio(100, 8000), audio(100, 0), frame("OutputAudioRawFrame", audio="AAEC", sample_rate=8000, num_channels=1),
                          frame("OutputAudioRawFrame", audio="AAEC", sample_rate=24000, num_channels=1), audio(50, 24000)], rate=None)
    for _ in range(3 * FUZZ):
        steps = [recv(OPEN)]
        for _ in range(25):
            steps += [recv(mutate_json(rng.choice(CONTROL)))]
            if rng.random() < 0.2:
                steps += [rng.choice([pcm(6), audio(5, 8000), frame("InterruptionFrame"), frame("EndFrame")])]
        await run("genesys", steps, rate=8000)


# ---- Amazon Connect ----

EVENT = amazon_connect._EVENT_TYPE


def request(event, data=None, id="1", parts=None, context="ctx-1"):
    return {"jsonrpc": "2.0", "method": "SendMessage", "id": id, "params": {"message": {
        "messageId": "m-1", "contextId": context, "role": "ROLE_USER", "parts": parts or [{"data": data, "mediaType": "application/json"}],
        "metadata": {EVENT: event} if event else {}}}}


def config(rate):
    return {"encoding": "LINEAR_PCM", "sampleRateHertz": rate, "sampleSizeBits": 16, "channelCount": 1}


def init(**fields):
    return request("INIT_SESSION", {"initSession": fields})


VOICE = {"instanceArn": "arn:instance", "contactArn": "arn:contact", "supportedFinishTypes": ["COMPLETE", "ESCALATE"],
         "audioInputConfiguration": config(8000), "audioOutputConfiguration": config(16000), "contactContext": {"channel": "VOICE"}}
CHAT = {"supportedFinishTypes": ["COMPLETE"], "history": [{"messageId": "h", "role": "ROLE_USER", "parts": [{"text": "hi"}]}]}
DELEGATE = {"interactionMode": "DELEGATE"}
READY = request("CHANNEL_STATE", {"channelState": {"state": "READY"}})
SAY = lambda text: request(None, parts=[{"text": text, "mediaType": "text/plain"}])
RAW = lambda data: request(None, parts=[{"raw": data, "mediaType": "audio/lpcm"}])
FRAGMENT = lambda n, total, payload, id="f-1": request("FRAGMENT", {"fragment": {"fragmentId": id, "partNumber": n, "totalParts": total, "payload": payload, "encoding": "base64"}})
fail = lambda **e: message({"connect_a2a_fail": e})
finish = lambda type="COMPLETE", reason="done": message({"connect_a2a_finish": {"type": type, "reason": reason}})
INBOUND = [
    init(**VOICE), init(**CHAT), init(**DELEGATE), init(), READY, request("CHANNEL_STATE", {"channelState": {"state": "WAIT"}}), SAY("my bill"), SAY("<EMPTY_USER_INPUT>"),
    RAW(noise(20)), RAW(""), request(None, parts=[{"raw": "AAAA", "mediaType": "video/x"}]), request(None, parts=[{"raw": "AAAA", "text": "both"}]),
    request("DTMF_INPUT_COMPLETE", {"dtmfInputComplete": {"inputString": "12#*Ax \u00e90", "terminationReason": "END_CHARACTER"}}),
    request("INTERRUPTION", {"interruption": {"type": "DTMF_INPUT", "reason": "keypress"}}), request("ERROR", {"error": {"errorCode": 408, "errorCategory": "TIMEOUT"}}),
    request("OTHER", parts=[{"text": "t"}]), {"jsonrpc": "2.0", "id": "1", "error": {"code": -1, "message": "x"}}, {"jsonrpc": "2.0", "id": "9", "method": "GetTask"},
    {"method": None}, {"id": 0}, {"id": 0, "method": "SendMessage", "params": [1]}, {"id": [1], "method": "SendMessage", "params": {"message": 5}},
    FRAGMENT(0, 1, b64(json.dumps(SAY("in pieces")).encode())), FRAGMENT(0, 2, "e30="), FRAGMENT(1, 2, "AA=="), FRAGMENT(5, 1, "e30="), FRAGMENT(0, 1, "***"), FRAGMENT(0, 0, ""),
]


def tools(id="c1", name="lookup", **result):
    result = {"result": "ok", **result}
    return [frame("FunctionCallInProgressFrame", function_name=name, tool_call_id=id, arguments={"order": 7}),
            frame("FunctionCallResultFrame", function_name=name, tool_call_id=id, arguments={"order": 7}, **result)]


start = lambda: frame("LLMFullResponseStartFrame")
end = lambda: frame("LLMFullResponseEndFrame")
llm = lambda t: frame("LLMTextFrame", text=t)
tts = lambda t: frame("TTSTextFrame", text=t, text_type="t")
stop = lambda: frame("TTSStoppedFrame")
turn = lambda t, **k: frame("LLMContextUserTurnFrame", text=t, timestamp="2026-01-01T00:00:00Z", **k)
started = lambda *ids: frame("FunctionCallsStartedFrame", function_calls=list(ids))
cancel_call = lambda id="c1", run=False: frame("FunctionCallCancelFrame", function_name="lookup", tool_call_id=id, run_llm=run)


async def connect_cases():
    talk = [turn("what \u00e9"), start(), llm("Your bill "), llm(""), llm("went up."), audio(300), tts("Your"), tts("bill"), end(), stop(), tts("late")]
    tooled = [turn("weather"), start(), llm("Checking."), started("c1"), *tools()[:1], end(), audio(20), stop(), tools()[1], start(), llm("Sunny."), end(), audio(20), stop()]
    for session in (VOICE, CHAT, DELEGATE, {}):
        for params in ({}, {"agent_name": "b\u00f6t", "model": "m", "preferred_output_rate": 24000, "max_audio_chunk_bytes": 400}):
            await run("connect", [recv(init(**session)), *talk, recv(READY), *talk, *tooled, *talk[:7], frame("InterruptionFrame"), frame("InterruptionFrame"),
                                  finish("ESCALATE"), finish(), *talk, message({"connect_a2a_raw": "{}"})], params)
    await run("connect", [{"call": "set_trace_context", "args": {"traceparent": "00-550e8400e29b41d4a716446655440000-6ba7b8109dad11d1-01"}}, recv(init(**VOICE)), recv(READY), audio(), *tools(), stop(),
                          {"call": "set_trace_context", "args": {"traceparent": "00-bad"}}, audio(), stop(), {"call": "set_trace_context", "args": {"traceparent": "a--b"}}, audio(), stop(),
                          fail(errorCode=424, errorReason="lookup timed out", errorCategory="DEPENDENCY_FAILURE"), audio(), finish()])
    # Tool results that do and do not run the LLM, cancelled and unknown calls.
    results = [{"result": r} for r in (None, "", "ok", {"a": [1, None, "\u00e9"]}, 5, 1.0, False)] + [{"run_llm": r} for r in (True, False)]
    results += [{"properties": p} for p in ({"run_llm": False}, {"run_llm": True}, {"is_final": False}, {"run_llm": False, "is_final": False})]
    results += [{"error": e} for e in ("", "timed out")] + [{"result": None, "run_llm": True}, {"properties": {"run_llm": True}, "run_llm": False}]
    for r in results:
        await run("connect", [recv(init(**CHAT)), recv(READY), turn("q"), start(), llm("Hm."), started("c1"), tools(**r)[0], end(), tools(**r)[1], start(), llm("So."), end(), llm("x"), end()])
    for ending in ([cancel_call()], [cancel_call(run=True)], [cancel_call("other")], [cancel_call(), start(), llm("Hi."), end()], [cancel_call("c1", True), start(), llm("It timed out."), end()]):
        for before in ([start(), llm("Hm."), started("c1", "c1")], [started("c1")], [started("c1", "c2"), tools("c2")[1]]):
            await run("connect", [recv(init(**CHAT)), recv(READY), turn("q"), *before, tools()[0], end(), *ending])
    # A barge-in while audio still plays, and after.
    for wait in (10_000_000, 19_000_000, 21_000_000, 50_000_000):
        await run("connect", [recv(init(**VOICE)), recv(READY), audio(320), stop(), {**frame("InterruptionFrame"), "wait": wait}, audio(320), {**frame("InterruptionFrame"), "wait": wait}])
    # Eager turns withdrawn before and after they are written.
    turns = [{"frame": {**turn("eager", speculation=True)["frame"], "id": 5}}, {"frame": {"class": "UserTurnResponseCancelFrame", "id": 6}},
             {"frame": {**turn("newer", speculation=True)["frame"], "id": 7}}, {"frame": {**turn("plain")["frame"], "id": 2}}]
    for order in ([0, 1], [1, 0], [1, 2], [1, 3], [1, 0, 2], [0]):
        await run("connect", [recv(init(**CHAT)), recv(READY), *(turns[i] for i in order), llm("a"), end()])
    # Error and finish messages of every shape.
    for m in ({"connect_a2a_fail": {}}, {"connect_a2a_fail": {"errorReason": 5}}, {"connect_a2a_finish": {"type": "NOPE", "reason": ""}}, {"connect_a2a_raw": "raw", "connect_a2a_finish": {}},
              {"x": 1}, "text", None, ["connect_a2a_raw"],
              {"connect_a2a_finish": {}}, {"connect_a2a_finish": {"type": "COMPLETE"}}, {"connect_a2a_finish": {"type": "NOPE"}}):
        await run("connect", [recv(init(**CHAT)), recv(READY), llm("a"), message(m), message(m, "OutputTransportMessageUrgentFrame"), llm("b"), end()])
    # Inbound messages of every shape.
    for params in ({}, {"silence_message": "(still there?)", "preferred_output_rate": 8000}):
        await run("connect", [recv(m) for m in INBOUND + INBOUND[::-1]] + [recv(t) for t in ODD_TEXT] + [{"binary": b64(b)} for b in ODD_BYTES], params)
    await run("connect", [recv(init(**VOICE)), *(recv(RAW(p)) for p in ["A", "AB", "ABC", "ABCD", "ABCDE", "AB==", "ABC=", "A===", "=", "AB=C", "ABC=DEFG", "ABCDE===", "A B\nC*D", "__--", "\u00e9", "AAE="])])
    for p in ["e30", "e30=", "e30==", "e3 0=", "=e30=", "e30=e30=", "e31=", "e30=\n", "ey=J9", "\u00e9", "W10=", "/w=="]:
        await run("connect", [recv(FRAGMENT(0, 1, p))])
    await run("connect", [recv({"id": i, "method": m}) for i, m in enumerate([*ODD_JSON, "GetTask", ["it's", 'a "q"', "it's \"\\"], {"a'": 1.50, "b": [True, None]}])])
    await run("connect", [recv(request("DTMF_INPUT_COMPLETE", {"dtmfInputComplete": {"inputString": v}})) for v in (["1", "#", "12", 3, None, ["4"]], ["1", "#", "12", 3, None], {"5": 1, "x": 2}, 5, None, "")])
    for n, total in ((True, True), (0.0, 1), (0, 1.0), (0, 0.5), (0, "1"), (0, None), (0, -1), (-0.0, 1), (None, 1), ([], 1), ({}, 1), ("0", 1), (0, [])):
        await run("connect", [recv(FRAGMENT(0, 9, "", 1)), recv(FRAGMENT(n, total, "e30=", 1.0)), recv(FRAGMENT(0, 1, "e30=", True)), recv(FRAGMENT(0, 1, 5)), recv(FRAGMENT(0, 1, "e30=", []))])
    whole = b64(json.dumps(SAY("split across frames")).encode())
    halves = [whole[:70], whole[70:120], whole[120:]]
    await run("connect", [recv(FRAGMENT(i, 3, halves[i], id)) for i, id in ((1, "a"), (0, "b"), (0, "a"), (0, "a"), (1, "b"), (2, "b"), (2, "a"))])
    for rate_in, rate_out, preferred in ((8000, 8000, None), (16000, 24000, None), (24000, 16000, 8000), (8000, 44100, None), (8000, 16000, 44100), (8000, "16000", None), (8000, None, None)):
        proposal = {**VOICE, "audioInputConfiguration": config(rate_in), "audioOutputConfiguration": config(rate_out)}
        steps = [recv(init(**VOICE)), recv(READY), recv(RAW(noise(160))), audio(480, 24000), recv(init(**proposal)), recv(READY)]
        steps += [s for _ in range(3) for s in (recv(RAW(noise(161))), audio(481, 24000), audio(100, 16000))]
        await run("connect", steps + [stop()], {"preferred_output_rate": preferred} if preferred else {}, 24000)
    await run("connect", [recv(init(audioInputConfiguration=config(8000))), recv(READY), audio(), stop(), recv(RAW("AAEC")), recv(RAW("AAECAw=="))], rate=None)
    await run("connect", [recv(init(audioInputConfiguration=config(8000), audioOutputConfiguration={"sampleRateHertz": 8000, "x": 1})), recv(READY), audio(100, 24000),
                          frame("OutputAudioRawFrame", audio="AAEC", sample_rate=24000, num_channels=1), audio(100, 24000), stop()])
    for _ in range(3 * FUZZ):
        steps = [recv(init(**VOICE))]
        for _ in range(30):
            steps.append(recv(mutate_json(rng.choice(INBOUND))))
        await run("connect", steps)
    # Random conversations.
    for _ in range(5 * FUZZ):
        steps = [recv(init(**rng.choice([VOICE, CHAT, DELEGATE]))), recv(READY)]
        for _ in range(25):
            c = rng.choice(["c1", "c2"])
            steps.append(rng.choice([
                lambda: audio(rng.choice([4, 9]), 16000), lambda: audio(4, 16000), stop, start, end, lambda: llm(rng.choice(["a", "b ", ""])), lambda: llm("c"), lambda: tts("w"),
                lambda: turn("q", speculation=rng.random() < 0.5), lambda: frame("UserTurnResponseCancelFrame"), lambda: started(c), lambda: tools(c)[0],
                lambda: tools(c, **rng.choice(results))[1], lambda: cancel_call(c, rng.random() < 0.5), lambda: {**frame("InterruptionFrame"), "wait": rng.randrange(400_000)},
                lambda: recv(SAY("text")), lambda: recv(INBOUND[12]), lambda: recv(READY)])())
        steps.append(rng.choice([stop, end, finish, lambda: fail(errorReason="r"), lambda: recv(init(**CHAT))])())
        await run("connect", steps)


async def main():
    logger.remove()
    for cases in (protobuf_cases, rtvi_cases, genesys_cases, connect_cases):
        await cases()


with open(sys.argv[1], "w") as OUT:
    asyncio.run(main())
print(COUNTS, "steps")
