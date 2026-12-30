#!/usr/bin/env python3
"""Run client messages and frames through upstream's RTVI processor and observer, and record what they send.

usage: <python with pipecat installed> tools/oracle/rtvi.py testdata/rtvi [factor] [seed]

Writes `processor.jsonl` (one scripted client session a line) and `observer.jsonl` (one sequence of pushes a line).
`pipecat/rtvi/oracle_tests.blood` replays both. `factor` multiplies the random cases.
"""
import asyncio, base64, copy, json, pathlib, random, sys
from types import SimpleNamespace

from loguru import logger

logger.remove()

import pipecat.frames.frames as F
import pipecat.metrics.metrics as X
import pipecat.processors.frameworks.rtvi.frames as RF
import pipecat.processors.frameworks.rtvi.models as RTVI
import pipecat.processors.frameworks.rtvi.observer as observer_module
import pipecat.processors.frameworks.rtvi.processor as processor_module
from pipecat.bus.serializers.json import JSONMessageSerializer
import pipecat.bus.messages as M
from pipecat.expressive.perception import PerceptionCapabilities, PerceptionSignal, PerceptionTerm
from pipecat.observers.base_observer import FramePushed
from pipecat.pipeline.capabilities import BotCapabilities
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.processors.frameworks.rtvi.observer import RTVIFunctionCallReportLevel as Level
from pipecat.processors.frameworks.rtvi.observer import RTVIObserverParams
from pipecat.processors.frameworks.rtvi.processor import RTVIProcessor
from pipecat.processors.frameworks.rtvi.spec import spec_path
from pipecat.services.google.frames import LLMSearchOrigin, LLMSearchResponseFrame, LLMSearchResult
from pipecat.services.google.rtvi import GoogleRTVIObserver
from pipecat.transports.base_output import BaseOutputTransport
from pipecat.transports.base_transport import TransportParams
from pipecat.utils.asyncio.task_manager import TaskManager

OUT = pathlib.Path(sys.argv[1])
FACTOR = int(sys.argv[2]) if len(sys.argv) > 2 else 1
R = random.Random(int(sys.argv[3]) if len(sys.argv) > 3 else 7)
sys.path.insert(0, str(pathlib.Path(F.__file__).parents[3]))
from tests.frame_processor_helpers import frame_processor_setup  # noqa: E402

processor_module.pipecat_version = lambda: "0.1.0"
EPOCH_MS = 1_767_323_045_000


def dumps(x):
    return json.dumps(x, separators=(",", ":"))


def unlabelled(message):
    """A message without its label, which every one starts with."""
    (key, label), *rest = message.items()
    assert (key, label) == ("label", "rtvi-ai")
    return dict(rest)


# --- the processor ------------------------------------------------------------------------------------------------

def shown(frame, direction):
    """A pushed frame as [class, direction, content]."""
    keep = {
        "OutputTransportMessageUrgentFrame": ["message"],
        "InputAudioRawFrame": ["audio", "sample_rate", "num_channels"],
        "InputDTMFFrame": ["button"],
        "ClientFunctionCallResultFrame": ["tool_call_id", "result"],
        "LLMConfigureOutputFrame": ["skip_tts"],
        "LLMMessagesAppendFrame": ["messages", "run_llm"],
        "UserImageRawFrame": ["text", "image", "size", "format", "append_to_context", "run_llm"],
        "UserFileRawFrame": ["text", "file", "type", "filename", "format", "custom_options", "append_to_context", "run_llm"],
        "RTVISendTextFrame": ["msg_id", "text", "user_id"],
        "RTVIClientMessageFrame": ["msg_id", "type", "data"],
        "RTVIUIEventFrame": ["msg_id", "event", "payload"],
        "RTVIUISnapshotFrame": ["msg_id", "tree"],
        "RTVIUICancelJobGroupFrame": ["msg_id", "job_id", "reason"],
        "ClientDisconnectedFrame": ["client_id"],
        "ErrorFrame": ["error", "fatal"],
        "FatalErrorFrame": ["error", "fatal"],
    }.get(type(frame).__name__, [])
    content = {}
    for k in keep:
        v = getattr(frame, k)
        if isinstance(v, bytes): v = v.hex()
        elif hasattr(v, "model_dump"): v = v.model_dump(exclude_none=True)
        elif k == "size": v = list(v)
        elif k == "button": v = v.value
        if v is not None: content[k] = v
    if "message" in keep: content = unlabelled(content["message"])
    return [type(frame).__name__, "down" if direction == FrameDirection.DOWNSTREAM else "up", content]


def event_shown(name, message=None):
    if message is None: return [name]
    return [name, message.model_dump(exclude_none=True)]


async def run_session(case):
    pushed, events = [], []
    p = RTVIProcessor()

    async def push_frame(frame, direction=FrameDirection.DOWNSTREAM):
        pushed.append(shown(frame, direction))

    async def flush():
        pushed.append(["PipelineFlushFrame", "down", {}])
        return True

    p.push_frame = push_frame
    derived = BotCapabilities(metrics=case.get("metrics", False)).override(BotCapabilities(**case.get("caps", {})))
    worker = SimpleNamespace(capabilities=derived, flush_pipeline=flush)
    await p.setup(frame_processor_setup(TaskManager(), pipeline_worker=worker))

    @p.event_handler("on_bot_started")
    async def started(_): events.append(event_shown("bot-started"))

    @p.event_handler("on_client_ready")
    async def ready(_):
        events.append(event_shown("client-ready"))
        await p.set_bot_ready(case.get("about"))

    @p.event_handler("on_client_message")
    async def message(_, m): events.append(event_shown("client-message", m))

    @p.event_handler("on_ui_message")
    async def ui(_, m): events.append(event_shown(m.type, m))

    out = []

    async def feed(frame, direction=FrameDirection.DOWNSTREAM):
        await p.process_frame(frame, direction)
        if p._message_task: await p._message_queue.join()
        for _ in range(8): await asyncio.sleep(0)
        out.append([list(pushed), list(events)])
        pushed.clear()
        events.clear()

    await feed(F.StartFrame())
    for s in case["steps"]:
        if "m" in s:
            f = F.InputTransportMessageFrame(message=copy.deepcopy(s["m"]))
            if "pid" in s: f.participant_id = s["pid"]
            await feed(f)
        elif "left" in s: await feed(F.ClientDisconnectedFrame(client_id=s["left"]), FrameDirection.UPSTREAM)
        elif "skip" in s: await feed(F.LLMConfigureOutputFrame(skip_tts=s["skip"]))
        elif "error" in s: await feed((F.FatalErrorFrame if s["fatal"] else F.ErrorFrame)(error=s["error"]), FrameDirection.UPSTREAM)
        elif "end" in s: await feed(F.EndFrame())
    state = [p.client_ready, list(p.client_version)]
    await p.cleanup()
    return {**case, "out": out, "state": state}


def msg(type, data=None, id="m1", **more):
    m = {"label": "rtvi-ai", "type": type, "id": id, **more}
    if data is not None: m["data"] = data
    return m


ABOUT = {"library": "test"}
AUDIO = [base64.b64encode(bytes(range(n))).decode() for n in (0, 1, 2, 4, 5, 9)]
VALID = [
    ("client-ready", {"version": "2.5.0", "about": ABOUT}),
    ("client-message", {"t": "weather", "d": {"city": "Lisbon", "x": None}}),
    ("ui-event", {"event": "nav", "payload": {"view": "home"}}),
    ("ui-snapshot", {"tree": {"root": {"ref": "e1", "role": "main", "bounds": {"x": 1, "y": None}, "gone": None,
     "children": [{"ref": "e2", "role": "button", "name": "Save", "state": ["on"], "level": 2}]},
     "captured_at": 42, "selection": {"ref": "e2", "text": "Save", "start_offset": 0, "direction": "forward"}, "viewport": [1.5]}}),
    ("ui-cancel-job-group", {"job_id": "j", "reason": "user"}),
    ("llm-function-call-result", {"function_name": "f", "tool_call_id": "c", "arguments": {}, "result": {"a": [1, None]}}),
    ("send-text", {"content": "Hi é", "options": {"run_immediately": False, "audio_response": True}}),
    ("send-file", {"content": "See", "file": {"format": "image/png", "name": "p", "source": {"type": "bytes", "bytes": "AAEC", "width": 3, "height": 4}},
     "options": {"run_immediately": False, "audio_response": True, "custom_options": {"detail": "low"}}}),
    ("send-file", {"content": "See", "file": {"format": "application/pdf", "source": {"type": "url", "url": "https://x/y.pdf"}}}),
    ("raw-audio", {"base64Audio": "AAEC", "sampleRate": 16000, "numChannels": 1}),
    ("raw-audio-batch", {"base64AudioBatch": ["AAEC", "Aw=="], "sampleRate": 16000, "numChannels": 1}),
    ("dtmf", {"buttons": ["1", "#", "*"]}),
]
POOL = [None, True, False, 0, 1, 2, -1, 1.0, 0.5, 1e5, 1e30, 2**70, "", "x", "1", " 7 ", "+08", "1_0", "1__0", "_1", "1_", "-0", "- 1", "3.00", "3.", "00.0", 9.3e18, 2**63, -(2**63), "\u00a05\n",
        ".0", "3.0_0", "0x1", "true", "OFF", "yes ", "bytes", "url", "id", [], ["a"], [1], ["1", "Z", 3], {}, {"a": None}, {"b": [1.0, "it's"]},
        "a" * 60, ["é" * 40], {"k": "say \"hi\" it's\n" * 4}, "naïve \u2028 \U0001f600"]


def paths(x, at=()):
    yield at
    if isinstance(x, dict):
        for k in x: yield from paths(x[k], at + (k,))
    if isinstance(x, list):
        for i in range(len(x)): yield from paths(x[i], at + (i,))


def mutated(data):
    root = [copy.deepcopy(data)]
    for _ in range(R.choice([1, 1, 1, 2, 3])):
        at = R.choice(list(paths(root))[1:])
        x = root
        for k in at[:-1]: x = x[k]
        what = R.random()
        if what < 0.2 and isinstance(x, dict): del x[at[-1]]
        elif what < 0.3 and isinstance(x[at[-1]], dict): x[at[-1]][R.choice(["extra", "options", "name", "value", "width", "url", "bytes", "rowcount"])] = copy.deepcopy(R.choice(POOL))
        else: x[at[-1]] = copy.deepcopy(R.choice(POOL))
    return root[0]


def session_cases():
    versions = ["2.0.0", "2.3.1", "1.4.0", "1.0.0", "1.2.0", "0.3.0", "not-a-version", "123", "1.2.3.0", "junk", "1.2", "0.9.9", "3.0.0", "", "2.x",
                " 2 .5. 0", "1.02.+3", "-1.0.0", "2_0.0.0", "2.5.", "1.4.0\n", "2..0"]
    for v in versions: yield {"steps": [{"m": msg("client-ready", {"version": v, "about": ABOUT}, id="r")}]}
    for d in (None, {}, {"version": 2}, {"version": "2.5.0"}, {"version": "2.5.0", "about": 3}, {"about": ABOUT}):
        yield {"steps": [{"m": msg("client-ready", d, id="r")}]}
    caps = {"audio_in": True, "audio_out": True, "screen_in": False}
    yield {"metrics": True, "caps": caps, "steps": [{"m": msg("client-ready", {"version": "2.5.0"})}]}
    yield {"metrics": True, "caps": {"metrics": False}, "about": {"library": "mine", "x": None}, "steps": [{"m": msg("client-ready", {"version": "2.5.0"})}]}
    yield {"about": {}, "steps": [{"m": msg("client-ready", {"version": "2.5.0"})}]}
    # Not RTVI, or not quite.
    bad = [["hello"], "hello", 1, None, {}, {"label": "other", "type": "send-text", "id": "1"}, {"label": "rtvi-ai"}, {"label": "rtvi-ai", "type": "x"},
           {"label": "rtvi-ai", "type": 1, "id": 2, "data": [3]}, {"label": "rtvi-ai", "type": "x", "id": "1", "data": "s"}, {"label": ["rtvi-ai"]},
           {"label": "rtvi-ai", "type": "x", "id": "1", "data": None, "more": 1}]
    yield {"steps": [{"m": m} for m in bad]}
    # The examples of each version's document, with what it doesn't know and without what it needs.
    seen = set()
    for path in sorted(spec_path().parent.parent.glob("*/rtvi.asyncapi.json")):
        document = json.loads(path.read_text(encoding="utf-8"))
        messages = document["components"]["messages"]
        for ref in document["operations"]["receiveClientMessages"]["messages"]:
            m = messages[ref["$ref"].rsplit("/", 1)[1]]
            data = m["examples"][0]["payload"].get("data")
            variants = [data, None]
            if isinstance(data, dict): variants += [{**data, "x_unknown": 1}] + [{k: v for k, v in data.items() if k != f} for f in data]
            key = dumps([m["name"], variants])
            if key in seen: continue
            seen.add(key)
            yield {"steps": [{"m": msg(m["name"], v)} for v in variants]}
    for t, d in VALID: yield {"steps": [{"m": msg(t, d)}]}
    for source in ({}, {"type": "bytes"}, {"type": "url", "bytes": "x"}, {"type": "bytes", "url": "u"}, {"bytes": "x", "url": "u"}, {"type": "id", "url": "u"}, 5,
                   {"bytes": "x", "width": "3", "url": "u"}, {"bytes": "data:text/plain;base64,AA=="}, {"bytes": "data:text/plain,AA"}):
        for fmt in ("image/png", "text/plain"):
            yield {"steps": [{"m": msg("send-file", {"content": "c", "file": {"format": fmt, "source": source}})}]}
    texts = AUDIO + ["A", "AA", "AAA", "AAAA=", "AA=A", "=AAA", "A===", "AA==AA==", "AAAAA", "AA=", "AA =", "AAE\n", "not base64!", "é", "AAAA====", "AAAAAAAAA", "-_-_"]
    for t in texts:
        yield {"steps": [{"m": msg("raw-audio", {"base64Audio": t, "sampleRate": 8000, "numChannels": 2})},
                         {"m": msg("raw-audio-batch", {"base64AudioBatch": ["AAEC", t], "sampleRate": "8000", "numChannels": 1.0})},
                         {"m": msg("send-file", {"content": "", "file": {"format": "image/x", "source": {"bytes": t}}, "options": {"run_immediately": False}})}]}
    yield {"steps": [{"m": msg("raw-audio", {"base64Audio": "", "sampleRate": 1, "numChannels": 0})},
                     {"m": msg("raw-audio-batch", {"base64AudioBatch": [], "sampleRate": 1, "numChannels": 0})},
                     {"m": msg("disconnect-bot")}, {"m": msg("disconnect-bot", {"a": 1})}, {"m": msg("nope")}]}
    # Integers and booleans in every spelling.
    for v in POOL:
        yield {"steps": [{"m": msg("ui-snapshot", {"tree": {"root": {"ref": "a", "role": "b"}, "captured_at": v}})},
                         {"m": msg("send-text", {"content": "x", "options": {"audio_response": v, "run_immediately": False}})}]}
    for _ in range(55 * FACTOR):
        yield {"steps": [{"m": msg(t, mutated(d))} for t, d in [R.choice(VALID) for _ in range(3)]]}
    for _ in range(16 * FACTOR):
        steps = []
        for n in range(R.randint(4, 9)):
            what = R.random()
            pid = R.choice([{}, {"pid": "a"}, {"pid": "b"}])
            if what < 0.3: steps.append({"m": msg("client-ready", {"version": R.choice(["2.5.0", "2.1.0", "1.4.0", "9.0.0", "zz"])}, id=f"r{n}"), **pid})
            elif what < 0.45: steps.append({"left": R.choice([None, "a", "b"])})
            elif what < 0.6: steps.append({"skip": R.random() < 0.5})
            elif what < 0.65: steps.append({"error": "boom é", "fatal": R.random() < 0.3})
            elif what < 0.68: steps.append({"end": True})
            elif what < 0.9:
                options = R.choice([None, {}, {"run_immediately": R.random() < 0.5, "audio_response": R.random() < 0.5}])
                steps.append({"m": msg("send-text", {"content": f"t{n}", "options": options}, id=f"t{n}"), **pid})
            else:
                file = {"format": R.choice(["image/png", "a/b"]), "source": R.choice([{"bytes": "AAEC"}, {"url": "u"}])}
                steps.append({"m": msg("send-file", {"content": f"f{n}", "file": file, "options": {"audio_response": R.random() < 0.5}}, id=f"f{n}")})
        yield {"steps": steps, "metrics": R.random() < 0.5}


# --- the observer -------------------------------------------------------------------------------------------------
NOW = [0]
observer_module.time = SimpleNamespace(time=lambda: 1000.0 + NOW[0] / 1e9)


def iso_now():
    import datetime
    ms = EPOCH_MS + NOW[0] // 1_000_000
    return (datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC) + datetime.timedelta(milliseconds=ms)).isoformat(timespec="milliseconds")


observer_module.time_now_iso8601 = iso_now
serializer = JSONMessageSerializer()


async def stars(text, text_type, accumulated_text=None, remaining_text=None):
    if accumulated_text is None: return RTVI.BotOutputTransformResult(text=f"*{text}*")
    return RTVI.BotOutputTransformResult(text=f"*{text}*", accumulated_text=f"*{accumulated_text}", remaining_text=f"{remaining_text}*")


async def mask(text, text_type, accumulated_text=None, remaining_text=None):
    if accumulated_text is None: return RTVI.BotOutputTransformResult(text=f"[{text_type}]")
    return RTVI.BotOutputTransformResult(text=f"[{text_type}]", accumulated_text="", remaining_text="")


async def shout(text, text_type, accumulated_text=None, remaining_text=None):
    return RTVI.BotOutputTransformResult(text=text + "!")


TRANSFORMS = {"stars": stars, "mask": mask, "shout": shout}


def wire(frame):
    """The frame as upstream's bus writes it, without what is empty or the default."""
    m = json.loads(serializer.serialize(M.BusFrameMessage(source="a", frame=frame, direction=FrameDirection.DOWNSTREAM)))
    d = m["__data__"]["frame"]["__data__"]
    for k, v in list(d.items()):
        if v is None or k in ("id", "name", "transport_source") or k == "metadata" or (k == "append_to_context" and v is True) \
           or (k == "interruptible" and v is True) or k == "includes_inter_frame_spaces" or k == "broadcast_sibling_id": del d[k]
    return d


SOURCES = {n: FrameProcessor(name=n) for n in ("STT", "Reader", "LLM", "TTS", "Eval", "End")}
SOURCES["OutputTransport"] = BaseOutputTransport(TransportParams(), name="OutputTransport")


def carried(frame):
    """An RTVI frame as the port carries it."""
    if isinstance(frame, RF.RTVISendTextFrame): p = {"msg_id": frame.msg_id, "text": frame.text, "user_id": frame.user_id, "wall_ms": EPOCH_MS + NOW[0] // 1_000_000}
    elif isinstance(frame, (RF.RTVIFlowNodeEnteredFrame, RF.RTVIUIJobGroupFrame)): p = frame.data.model_dump(exclude_none=True)
    elif isinstance(frame, RF.RTVIServerMessageFrame): p = {"data": frame.data}
    elif isinstance(frame, RF.RTVIServerResponseFrame): p = {"msg_id": frame.client_msg.msg_id, "type": frame.client_msg.type, "data": frame.data, "error": frame.error}
    elif isinstance(frame, RF.RTVIUICommandFrame): p = {"command": frame.command, "payload": frame.payload}
    elif isinstance(frame, RF.RTVIConfigureObserverFrame):
        p = {k: getattr(frame, k) for k in ("function_call_report_level", "vad_user_speaking_enabled", "bot_llm_marker_enabled")}
    elif isinstance(frame, LLMSearchResponseFrame):
        p = {"search_result": frame.search_result, "rendered_content": frame.rendered_content, "origins": [
            {k: v for k, v in {"site_uri": o.site_uri, "site_title": o.site_title, "results": [{"text": r.text, "confidence": r.confidence} for r in o.results]}.items() if v is not None}
            for o in frame.origins]}
    else: return None
    return {k: v for k, v in p.items() if v is not None}


async def run_observer(case, pushes):
    """`pushes` are ("client", ready, version), ("ignore" | "heed", name) or (frame, src, dst, up, first, at)."""
    sent, steps, out = [], [], []
    rtvi = SimpleNamespace(client_version=[0, 0, 0], client_ready=False)

    async def push_transport_message(model, exclude_none=True): sent.append(unlabelled(model.model_dump(exclude_none=exclude_none)))

    rtvi.push_transport_message = push_transport_message
    params = dict(case["params"])
    if "ignored_sources" in params: params["ignored_sources"] = [SOURCES[n] for n in params["ignored_sources"]]
    if "bot_output_transforms" in params: params["bot_output_transforms"] = [(t, TRANSFORMS[n]) for t, n in params["bot_output_transforms"]]
    if "function_call_report_level" in params: params["function_call_report_level"] = {k: Level(v) for k, v in params["function_call_report_level"].items()}
    o = GoogleRTVIObserver(rtvi, params=RTVIObserverParams(**params))
    ids = {}
    for p in pushes:
        if p[0] == "client":
            rtvi.client_ready, rtvi.client_version = p[1], p[2]
            steps.append({"client": [p[1], p[2]]})
        elif p[0] == "ignore":
            o.add_ignored_source(SOURCES[p[1]])
            steps.append({"ignore": p[1]})
        elif p[0] == "heed":
            o.remove_ignored_source(SOURCES[p[1]])
            steps.append({"heed": p[1]})
        else:
            frame, src, dst, up, first, at = p
            NOW[0] = at
            # Ids are renumbered from 1, for a small recording that doesn't change.
            if not hasattr(frame, "real"): frame.real = (frame.id, getattr(frame, "segment_id", None))
            real_id, real_segment = frame.real
            frame.id = ids.setdefault(real_id, len(ids) + 1)
            s = {"src": src, "id": frame.id}
            if dst != "End": s["dst"] = dst
            if up: s["up"] = 1
            if not first: s["again"] = 1
            if at: s["at"] = at
            if frame.broadcast_sibling_id is not None: s["sib"] = 1
            c = carried(frame)
            if isinstance(frame, F.AudioRawFrame): s["k"], s["f"] = type(frame).__name__, {"saw": len(frame.audio) // 2, "step": frame.step}
            elif c is not None: s["rtvi"], s["f"] = type(frame).__name__, c
            else: s["k"], s["f"] = type(frame).__name__, wire(frame)
            # Segments are known by frame ids.
            if real_segment is not None: frame.segment_id = s["f"]["segment_id"] = ids.setdefault(real_segment, len(ids) + 1)
            await o.on_push_frame(FramePushed(source=SOURCES[src], destination=SOURCES[dst], frame=frame,
                                              direction=FrameDirection.UPSTREAM if up else FrameDirection.DOWNSTREAM, timestamp=at, first_push=first))
            steps.append(s)
        out.append(list(sent))
        sent.clear()
    await o.cleanup()
    return {**case, "steps": steps, "out": out}


HARPER = F.TranscriptionSpeaker(label="Harper", number=1)
TYPES = ["sentence", "sentence", "sentence", "word", "token", "backchannel", "expression_sound", "expression_pause", "code"]
SIGNALS = [PerceptionSignal("tone", [("frustrated", 0.86), ("neutral", 1.0)]), PerceptionSignal("speech_rate", value=3.0)]


def aggregated(text, type, spoken=True, speaker=None, skip=None, keep=False):
    f = F.AggregatedTextFrame(text, type, speaker=speaker)
    f.will_be_spoken, f.skip_tts = spoken, skip
    if keep: f.interruptible = False
    return f


def tts(text, type, segment=None, delivery=None, speaker=None, spoken=None):
    f = F.TTSTextFrame(text, type, speaker=speaker, segment_id=segment, delivery=delivery)
    if spoken is not None: f.will_be_spoken = spoken
    return f


def progress(segment, type, done, left, delivery=None, speaker=None):
    return F.AggregatedTextProgressFrame(segment_id=segment, text=done + left, text_type=type, accumulated_text=done, remaining_text=left, delivery=delivery, speaker=speaker, context_id=None)


def random_metrics():
    m = lambda: R.choice([None, "m"])
    usage = X.LLMTokenUsage(prompt_tokens=10, completion_tokens=2, total_tokens=12, reasoning_tokens=R.choice([None, 0, 3]))
    pool = [X.TTFBMetricsData(processor="LLM", model=m(), value=0.4), X.TTFAMetricsData(processor="TTS", ttfa=0.6, ttfb=0.2, leading_silence=0.4),
            X.TTFATMetricsData(processor="LLM", model=m(), ttfat=0.9, ttfb=0.4, thinking_time=0.5), X.ProcessingMetricsData(processor="LLM", value=1.0),
            X.LLMUsageMetricsData(processor="LLM", model=m(), value=usage), X.STTUsageMetricsData(processor="STT", value=X.STTUsage(audio_seconds=1.5)),
            X.TTSUsageMetricsData(processor="TTS", model=m(), value=42), X.TextAggregationMetricsData(processor="TTS", value=0.1)]
    return F.MetricsFrame(data=[R.choice(pool) for _ in range(R.randint(0, 5))])


CONTENTS = ["What?", "", [{"type": "text", "text": "a"}, {"type": "image_url", "image_url": {}}, {"type": "text", "text": "b"}], [], None, 5, {"a": 1}, {"text": 1},
            [{"text": 3}], ["plain"], ["with text"], [["text"]], [7]]


def random_context():
    messages = [R.choice([{"role": "user", "content": R.choice(CONTENTS)}, {"role": "assistant", "content": "ok"}, {"role": "user"}]) for _ in range(R.randint(0, 2))]
    return F.LLMContextFrame(context=LLMContext(messages=messages))


def one_off():
    """A frame that is reported by itself, and who pushes it."""
    name, call = R.choice(["search", "weather"]), f"c{R.randint(1, 3)}"
    args, result = {"q": None, "n": 1.5}, R.choice([{}, [], 0, False, "", None, {"a": [None]}])
    started = [F.FunctionCallFromLLM(function_name=n, tool_call_id=call, arguments=args, context=None) for n in ("search", "weather")[: R.randint(1, 2)]]
    makers = [
        lambda: (F.UserStartedSpeakingFrame(), "STT"), lambda: (F.UserStoppedSpeakingFrame(), "STT"), lambda: (F.VADUserStartedSpeakingFrame(timestamp=1.0), "STT"),
        lambda: (F.VADUserStoppedSpeakingFrame(timestamp=1.0), "STT"), lambda: (F.UserMuteStartedFrame(), "STT"), lambda: (F.UserMuteStoppedFrame(), "STT"),
        lambda: (F.UserBackchannelFrame(text="mm", user_id="u", timestamp="t"), "STT"), lambda: (random_context(), "LLM"),
        lambda: (F.LLMFullResponseStartFrame(), R.choice(["LLM", "Eval"])), lambda: (F.LLMFullResponseEndFrame(), "LLM"),
        lambda: (F.VisionFullResponseStartFrame(), "LLM"), lambda: (F.VisionTextFrame(text="A cat."), "LLM"),
        lambda: (F.LLMMarkerResponseFrame(raw="+ hi", marker=R.choice([None, "+"]), kind=R.choice([None, "complete"]), markers=R.choice([[], ["+"]])), "LLM"),
        lambda: (F.TTSStartedFrame(), "TTS"), lambda: (F.TTSStoppedFrame(), "TTS"), lambda: (random_metrics(), "LLM"),
        lambda: (F.FunctionCallsStartedFrame(function_calls=started), "LLM"),
        lambda: (F.FunctionCallInProgressFrame(function_name=name, tool_call_id=call, arguments=args, client_function=R.random() < 0.3), "LLM"),
        lambda: (F.FunctionCallResultFrame(function_name=name, tool_call_id=call, arguments=args, result=result,
                                           properties=R.choice([None, F.FunctionCallResultProperties(is_final=False), F.FunctionCallResultProperties()])), "LLM"),
        lambda: (F.FunctionCallCancelFrame(function_name=name, tool_call_id=call), "LLM"),
        lambda: (F.ExternalFunctionCallInProgressFrame(function_name=name, tool_call_id=call, arguments=args), "LLM"),
        lambda: (F.ExternalFunctionCallResultFrame(function_name=name, tool_call_id=call, arguments=args, result=result, is_final=R.random() < 0.7), "LLM"),
        lambda: (F.ExternalFunctionCallCancelFrame(function_name=name, tool_call_id=call), "LLM"),
        lambda: (RF.RTVIServerMessageFrame(data=R.choice([{"a": None}, "x", 3, None, [1.0]])), "LLM"),
        lambda: (RF.RTVIFlowNodeEnteredFrame(data=RTVI.FlowNodeEnteredMessageData(node="n", previous_node=R.choice([None, "p"]), metadata=R.choice([None, {}, {"a": None}]))), "LLM"),
        lambda: (RF.RTVIUICommandFrame(command="toast", payload=RTVI.Toast(title="T").model_dump()), "LLM"),
        lambda: (RF.RTVIUIJobGroupFrame(data=R.choice([
            RTVI.UIJobGroupStartedData(job_id="j", workers=R.choice([None, [], ["a"]]), label=R.choice([None, "L"]), at=5), RTVI.UIJobUpdateData(job_id="j", worker_name="w", data={"p": None}),
            RTVI.UIJobCompletedData(job_id="j", worker_name="w", status="done", response=R.choice([None, 1])), RTVI.UIJobGroupCompletedData(job_id="j", at=9)])), "LLM"),
        lambda: (RF.RTVIServerResponseFrame(client_msg=RF.RTVIClientMessageFrame(msg_id="7", type="w"), data=R.choice([None, {"t": 21}]), error=R.choice([None, None, "no"])), "LLM"),
        lambda: (RF.RTVISendTextFrame(msg_id="m", text="typed", user_id=R.choice([None, "u"])), "LLM"),
        lambda: (RF.RTVIConfigureObserverFrame(function_call_report_level=R.choice([None, {"*": Level.FULL}, {"search": Level.DISABLED}]),
                                               vad_user_speaking_enabled=R.choice([None, True, False]), bot_llm_marker_enabled=R.choice([None, True])), "LLM"),
        lambda: (LLMSearchResponseFrame(search_result=R.choice([None, "It is."]), origins=[LLMSearchOrigin(site_uri="u", results=[LLMSearchResult("r", [0.5, 1.0])])]), "LLM"),
    ]
    return R.choice(makers)()


FLAGS = ["bot_output_enabled", "bot_llm_enabled", "bot_llm_marker_enabled", "bot_tts_enabled", "bot_speaking_enabled", "user_llm_enabled", "user_speaking_enabled",
         "vad_user_speaking_enabled", "user_mute_enabled", "user_transcription_enabled", "user_input_enabled", "metrics_enabled", "stt_raw_text_enabled",
         "llm_raw_text_enabled", "tts_raw_text_enabled"]
VERSIONS = [[2, 5, 0], [2, 4, 9], [2, 3, 0], [2, 2, 0], [2, 1, 0], [1, 4, 0], [3, 0, 0], [0, 0, 0]]


def random_params():
    p = {f: R.random() < 0.75 for f in FLAGS if R.random() < 0.4}
    if R.random() < 0.3: p["skip_text_types"] = R.sample(["code", "sentence", "word", "expression_sound"], R.randint(1, 2))
    if R.random() < 0.4: p["bot_output_transforms"] = [[R.choice(["*", "sentence", "code"]), R.choice(list(TRANSFORMS))] for _ in range(R.randint(1, 3))]
    if R.random() < 0.6: p["function_call_report_level"] = {k: R.choice(list(Level)).value for k in R.sample(["*", "search", "weather"], R.randint(1, 3))}
    if R.random() < 0.2: p["ignored_sources"] = ["Eval"]
    return p


def bot_talk():
    """Pushes for some segments of the bot's speech, out of the output transport, with whatever comes between."""
    segments, plan = [], []
    for n in range(R.randint(1, 3)):
        type, speaker = R.choice(TYPES), R.choice([None, None, HARPER])
        text = R.choice([f"Hello there {n}.", "One two.", "  ", "laugh"])
        how, delivery = R.random(), R.choice([None, ["warm"]])
        if how < 0.5:
            f = aggregated(text, type, speaker=speaker, keep=R.random() < 0.1)
            segments.append((f, "OutputTransport"))
            words = text.split()
            for i in range(R.randint(0, len(words))):
                segments.append((progress(f.id, type, " ".join(words[: i + 1]), " ".join(words[i + 1:]), delivery, speaker), "OutputTransport"))
                if R.random() < 0.5: segments.append((tts(words[i], "word", f.id, delivery, speaker, True), "OutputTransport"))
        elif how < 0.7: segments.append((tts(text, type, R.choice([None, 5000 + n]), delivery, speaker, R.choice([None, False])), "OutputTransport"))
        elif how < 0.85: segments.append((aggregated(text, type, spoken=False, skip=True), "OutputTransport"))
        else: segments.append((aggregated(text, type), "TTS"))
    for s in segments:
        plan.append(s)
        x = R.random()
        if x < 0.25: plan.append((F.BotStartedSpeakingFrame(), "OutputTransport"))
        elif x < 0.32: plan.append((F.BotStoppedSpeakingFrame(), "OutputTransport"))
        elif x < 0.42: plan.append((F.InterruptionFrame(), "LLM"))
    if R.random() < 0.7: plan.append((F.BotStartedSpeakingFrame(), "OutputTransport"))
    return plan


def heard():
    """A transcription on its way through the pipeline, past a reader or not."""
    make = R.choice([F.TranscriptionFrame, F.InterimTranscriptionFrame])
    f = make(text="hi é", user_id=R.choice(["", "u"]), timestamp="t", speaker=R.choice([None, HARPER]))
    f.perception = R.choice([None, None, SIGNALS, SIGNALS[:1], []])
    return [(f, "STT", "Reader"), (f, "Reader", R.choice(["LLM", "Reader"])), (f, "LLM", "TTS")]


def observer_cases():
    for _ in range(48 * FACTOR):
        pushes, at, seen = [], 0, set()
        if R.random() < 0.3:
            term = PerceptionCapabilities(signals=[PerceptionTerm("tone", "how")])
            pushes.append((F.PerceptionMetadataFrame(service_name="Reader", perception=term), "Reader", "LLM", False, True, 0))
        for _ in range(R.randint(4, 10)):
            x = R.random()
            at += R.randint(0, 700) * 1_000_000
            if x < 0.12: pushes.append(("client", *R.choice([(True, v) for v in VERSIONS] + [(False, [0, 0, 0])])))
            elif x < 0.16: pushes.append((R.choice(["ignore", "heed"]), R.choice(["Eval", "LLM"])))
            else:
                if x < 0.4: plan = [(f, s, "End") for f, s in bot_talk()]
                elif x < 0.5: plan = heard()
                elif x < 0.6: plan = [(F.LLMTextFrame(text=t), "LLM", "TTS") for t in R.choice([["Hi", " there", ".", " Mr", ".", " X."], ["No end"], ["A. ", "B"]])]
                else:
                    f, s = one_off()
                    plan = [(f, s, "End")] + ([(f, "TTS", "End")] if R.random() < 0.15 else [])
                for f, s, d in plan:
                    up = R.random() < 0.05
                    if R.random() < 0.05: f.broadcast_sibling_id = 1
                    pushes.append((f, s, d, up, f.id not in seen, at))
                    seen.add(f.id)
        yield {"params": random_params()}, pushes
    # Audio levels. The audio is written as what `saw` makes it of.
    for period in (0.15, 0.5, 0):
        pushes, at = [], 1000
        for n in range(12):
            pushes.append((saw(F.InputAudioRawFrame, 500 * n, n % 7), "STT", "End", False, True, at))
            pushes.append((saw(F.TTSAudioRawFrame, 3200, 6 - n % 5), "TTS", "End", False, True, at + 1))
            at += [40_000_000, 90_000_000, 260_000_000][n % 3]
        yield {"params": {"audio_level_period_secs": period, "user_audio_level_enabled": True, "bot_audio_level_enabled": period != 0.5}}, pushes


def saw(kind, samples, step):
    f = kind(audio=b"".join(((i * 37 % 2001 - 1000) * step).to_bytes(2, "little", signed=True) for i in range(samples)), sample_rate=16000, num_channels=1)
    f.step = step
    return f


async def main():
    OUT.mkdir(parents=True, exist_ok=True)
    with open(OUT / "processor.jsonl", "w") as f:
        for case in session_cases(): f.write(dumps(await run_session(case)) + "\n")
    with open(OUT / "observer.jsonl", "w") as f:
        for case, pushes in observer_cases(): f.write(dumps(await run_observer(case, pushes)) + "\n")


if __name__ == "__main__": asyncio.run(main())
