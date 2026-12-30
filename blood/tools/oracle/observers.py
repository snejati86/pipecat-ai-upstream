#!/usr/bin/env python3
"""Run scripted frame sequences through upstream's observers and record what they report.

usage: <python with pipecat installed> tools/oracle/observers.py testdata/observers

Writes `scenarios.json` (observers) and `collector.json` (FrameProcessorMetrics and speech onset).
Time is virtual: every step has a monotonic `at` in nanoseconds, and Unix time is EPOCH + at / 1e9.
OpenTelemetry is replaced by a tracer that keeps spans in memory.
"""
import asyncio, builtins, json, math, random, struct, sys, types

EPOCH = 1_000_000.0
NOW = [0]


def now():
    return EPOCH + NOW[0] / 1e9


# --- a stand-in for OpenTelemetry, installed before pipecat looks for it -------------------------
SPANS = []


class Span:
    def __init__(self, name, context):
        self.name, self.parent, self.attributes = name, context, {}
        self.start, self.end_time = now(), None

    def set_attribute(self, key, value):
        self.attributes[key] = value

    def get_span_context(self):
        return self

    def end(self):
        self.end_time = now()
        SPANS.append(self)


class Tracer:
    def start_span(self, name, context=None):
        return Span(name, context)


def install_tracer():
    names = ["opentelemetry", "opentelemetry.trace", "opentelemetry.context", "opentelemetry.sdk",
             "opentelemetry.sdk.resources", "opentelemetry.sdk.trace", "opentelemetry.sdk.trace.export"]
    mods = {n: types.ModuleType(n) for n in names}
    t = mods["opentelemetry.trace"]
    t.get_tracer = lambda name: Tracer()
    t.Span = t.SpanContext = Span
    t.NonRecordingSpan = lambda context: context
    t.set_span_in_context = lambda span: span
    mods["opentelemetry"].trace = t
    mods["opentelemetry.context"].Context = object
    mods["opentelemetry.sdk.resources"].Resource = object
    mods["opentelemetry.sdk.trace"].TracerProvider = object
    mods["opentelemetry.sdk.trace.export"].BatchSpanProcessor = object
    mods["opentelemetry.sdk.trace.export"].ConsoleSpanExporter = object
    sys.modules.update(mods)


install_tracer()

from loguru import logger

import pipecat.frames.frames as F
import pipecat.metrics.metrics as M
import pipecat.observers.startup_timing_observer as startup_module
import pipecat.observers.turn_tracking_observer as turn_module
from pipecat.audio.dtmf.types import KeypadEntry
from pipecat.audio.utils import detect_speech_onset
from pipecat.observers.base_observer import FrameProcessed, FramePushed, ProcessorSetUp
from pipecat.observers.bot_speech_observer import BotSpeechObserver
from pipecat.observers.error_observer import ErrorObserver
from pipecat.observers.function_call_observer import FunctionCallObserver
from pipecat.observers.loggers.debug_log_observer import DebugLogObserver, FrameEndpoint
from pipecat.observers.loggers.llm_log_observer import LLMLogObserver
from pipecat.observers.loggers.metrics_log_observer import MetricsLogObserver
from pipecat.observers.loggers.transcription_log_observer import TranscriptionLogObserver
from pipecat.observers.service_metrics_observer import ServiceMetricsObserver
from pipecat.observers.speaking_observer import SpeakingObserver
from pipecat.observers.startup_timing_observer import StartupTimingObserver
from pipecat.observers.turn_tracking_observer import TurnTrackingObserver
from pipecat.observers.user_bot_latency_observer import UserBotLatencyObserver
from pipecat.processors.filters.identity_filter import IdentityFilter
from pipecat.processors.frame_processor import FrameDirection
from pipecat.processors.metrics.frame_processor_metrics import FrameProcessorMetrics
from pipecat.services.llm_service import LLMService
from pipecat.services.stt_service import STTService
from pipecat.transports.base_output import BaseOutputTransport
from pipecat.transcriptions.language import Language
from pipecat.transports.base_transport import TransportParams
from pipecat.utils.asyncio.task_manager import TaskManager
from pipecat.utils.errors import ErrorCategory
from pipecat.utils.text.base_text_aggregator import TextType
from pipecat.utils.tracing.tracing_context import TracingContext
from pipecat.utils.tracing.turn_trace_observer import TurnTraceObserver

logger.remove()
startup_module.time = types.SimpleNamespace(monotonic_ns=lambda: NOW[0], time=now)


# --- timers on virtual time ----------------------------------------------------------------------
class Timer:
    def __init__(self, due, callback):
        self.due, self.callback, self.cancelled = due, callback, False

    def cancel(self):
        self.cancelled = True


TIMERS = []


class Loop:
    def call_later(self, delay, callback):
        TIMERS.append(Timer(NOW[0] + round(delay * 1e9), callback))
        return TIMERS[-1]


turn_module.asyncio = types.SimpleNamespace(get_event_loop=Loop, create_task=asyncio.create_task)


async def settle():
    for _ in range(4):
        await asyncio.sleep(0)


async def advance(at):
    """Move to `at`, stopping at each timer due on the way."""
    while True:
        due = [t for t in TIMERS if not t.cancelled and t.due <= at]
        if not due:
            break
        timer = min(due, key=lambda t: t.due)
        TIMERS.remove(timer)
        NOW[0] = max(NOW[0], timer.due)
        timer.callback()
        await settle()
    NOW[0] = at


# --- scripts to frames ---------------------------------------------------------------------------
class STT(STTService):
    async def run_stt(self, audio):
        yield None


PROCESSORS = {}


def processor(name):
    if name not in PROCESSORS:
        if "OutputTransport" in name:
            p = BaseOutputTransport(TransportParams(), name=name)
        elif "LLMService" in name:
            p = LLMService(name=name)
        elif "STTService" in name:
            p = STT(name=name)
        else:
            p = IdentityFilter(name=name)
        PROCESSORS[name] = p
    return PROCESSORS[name]


METRICS = {"ttfb": M.TTFBMetricsData, "ttfa": M.TTFAMetricsData, "ttfat": M.TTFATMetricsData,
           "processing": M.ProcessingMetricsData, "llm": M.LLMUsageMetricsData, "stt": M.STTUsageMetricsData,
           "tts": M.TTSUsageMetricsData, "aggregation": M.TextAggregationMetricsData, "turn": M.TurnMetricsData}


def metric(d):
    d = dict(d)
    kind = d.pop("kind")
    if kind == "llm":
        d["value"] = M.LLMTokenUsage(**d["value"])
    if kind == "stt":
        d["value"] = M.STTUsage(audio_seconds=d["value"])
    return METRICS[kind](**d)


async def frame_of(step, frames):
    if step["id"] in frames:
        return frames[step["id"]]
    cls = getattr(F, step["f"])
    v = dict(step.get("v", {}))
    late = {k: v.pop(k) for k in ("includes_inter_frame_spaces",) if k in v}
    if cls is F.MetricsFrame:
        v["data"] = [metric(d) for d in v["data"]]
    if cls is F.FunctionCallsStartedFrame:
        v["function_calls"] = [F.FunctionCallFromLLM(context=None, **c) for c in v["function_calls"]]
    if v.get("properties") is not None:
        v["properties"] = F.FunctionCallResultProperties(**v["properties"])
    if "audio" in v:
        v["audio"] = b"\0" * v["audio"]
    if v.get("speaker"):
        v["speaker"] = F.TranscriptionSpeaker(**v["speaker"])
    if "exception" in v:
        kind, _, message = v["exception"].partition(": ")
        v["exception"] = getattr(builtins, kind)(message)
    if "category" in v:
        v["category"] = ErrorCategory(v["category"])
    # Fields that services fill with enum members.
    for k, enum in (("text_type", TextType), ("language", Language), ("button", KeypadEntry)):
        if v.get(k) in list(enum):
            v[k] = enum(v[k])
    if "buttons" in v:
        v["buttons"] = [KeypadEntry(b) for b in v["buttons"]]
    if cls is F.LLMServiceMetadataFrame and "kind" in v:
        v["kind"] = F.LLMServiceKind(v["kind"])
    if "processor" in v:
        v["processor"] = processor(v["processor"])
    f = cls(**v)
    for k, x in late.items():
        setattr(f, k, x)
    f.id = step["id"]
    f.name = f"{cls.__name__}#{step['id']}"
    for k, x in step.get("meta", {}).items():
        setattr(f, k, x)
    if isinstance(f, F.ErrorFrame) and f.processor:
        # Raised through upstream's own error path, which rules on whether the processor is still usable.
        async def drop(*_): pass
        pusher = processor(step["src"])
        pusher.push_frame = drop
        await pusher.push_error_frame(f)
    frames[step["id"]] = f
    return f


# --- one observer, and what it reports -----------------------------------------------------------
def dump(record):
    return record.model_dump(mode="json")


def record(observer, event, out, shape):
    @observer.event_handler(event)
    async def handler(_, *args):
        out.append(shape(*args))


def breakdown(b):
    return {"breakdown": dump(b), "lines": b.turn_contribution_lines(),
            "by_cost": b.turn_contribution_lines(by_cost=True), "events": b.chronological_events()}


def build(kind, config, out):
    if kind == "turn":
        o = TurnTrackingObserver(**config)
        record(o, "on_turn_started", out, lambda n: {"kind": "started", "number": n})
        record(o, "on_turn_ended", out,
               lambda n, d, i: {"kind": "ended", "number": n, "duration_secs": d, "was_interrupted": i})
    elif kind == "latency":
        o = UserBotLatencyObserver(time_source=now, **config)
        record(o, "on_latency_measured", out, lambda s: {"measured": s})
        record(o, "on_first_bot_speech_latency", out, lambda s: {"first": s})
        record(o, "on_latency_breakdown", out, breakdown)
    elif kind == "speaking":
        o = SpeakingObserver(time_source=now)
        record(o, "on_speech_event", out, dump)
    elif kind == "function_call":
        o = FunctionCallObserver(time_source=now, **config)
        record(o, "on_function_call_event", out, dump)
    elif kind == "error":
        o = ErrorObserver(time_source=now)
        record(o, "on_error", out, dump)
    elif kind == "service":
        o = ServiceMetricsObserver(time_source=now)
        record(o, "on_service_latency", out, dump)
        record(o, "on_service_usage", out, dump)
    elif kind == "bot_speech":
        o = BotSpeechObserver()
        record(o, "on_bot_text", out, lambda f: {"text": f.text})
        record(o, "on_bot_speech_ended", out, lambda i: {"ended": i})
    elif kind == "startup":
        o = StartupTimingObserver()
        record(o, "on_startup_timing_report", out,
               lambda r: {"startup": {k: v for k, v in dump(r).items() if k != "warmup"}})
        record(o, "on_transport_timing_report", out, lambda r: {"transport": dump(r)})
    elif kind == "debug_log":
        filters = config.get("filters")
        if filters is not None:
            services = {"LLMService": LLMService, "STTService": STTService}
            filters = {getattr(F, f["class"]): (services[f["at"]], FrameEndpoint[f["end"]]) if "at" in f else None
                       for f in filters}
        o = DebugLogObserver(frame_types=filters)
    elif kind == "llm_log":
        o = LLMLogObserver()
    elif kind == "transcription_log":
        o = TranscriptionLogObserver()
    elif kind == "metrics_log":
        include = config.get("include")
        o = MetricsLogObserver(include_metrics={METRICS[k] for k in include} if include else None)
    return o


async def run(scenario):
    NOW[0] = 0
    TIMERS.clear()
    SPANS.clear()
    PROCESSORS.clear()
    out, frames, pushed = [], {}, set()
    kind, config = scenario["observer"], scenario.get("config", {})
    trace = None
    if kind == "trace":
        turns, latency = TurnTrackingObserver(), UserBotLatencyObserver(time_source=now)
        context = TracingContext()
        trace = TurnTraceObserver(turns, latency, tracing_context=context, **config)
        observers = [turns, latency, trace]
    else:
        observers = [build(kind, config, out)]
    sink = logger.add(lambda m: out.append(m.record["message"]), level="DEBUG", filter="pipecat.observers") if kind.endswith("_log") else None
    manager = TaskManager()
    for o in observers:
        await o.setup(manager)
    for step in scenario["steps"]:
        await advance(step["at"])
        op = step.get("op", "push")
        if op == "push":
            f = await frame_of(step, frames)
            first = f.id not in pushed
            pushed.add(f.id)
            data = FramePushed(source=processor(step["src"]), destination=processor(step.get("dst", "destination")),
                               frame=f, direction=FrameDirection.UPSTREAM if step.get("up") else FrameDirection.DOWNSTREAM,
                               timestamp=step["at"], first_push=first)
            for o in observers:
                if first or o.observe_every_push:
                    await o.on_push_frame(data)
        elif op == "process":
            f = await frame_of(step, frames)
            for o in observers:
                await o.on_process_frame(FrameProcessed(processor(step["src"]), f, FrameDirection.DOWNSTREAM, step["at"]))
        elif op == "started":
            for o in observers:
                await o.on_pipeline_started()
        elif op == "set_up":
            for o in observers:
                await o.on_processor_setup(ProcessorSetUp(processor(step["src"]), step["from"], step["to"]))
        elif op == "end":
            trace.end_conversation_tracing()
        await settle()
    if sink is not None:
        logger.remove(sink)
    if trace:
        out = [{"name": s.name, "parent": s.parent.name if s.parent else None, "start_time": s.start,
                "end_time": s.end_time, "attributes": s.attributes} for s in SPANS]
    return {**scenario, "expected": out}


# --- scripts -------------------------------------------------------------------------------------
class Script:
    def __init__(self, name, observer, **config):
        self.data = {"name": name, "observer": observer, "config": config, "steps": []}
        self.at, self.last_id = 0, 0

    def wait(self, seconds):
        self.at += round(seconds * 1e9)
        return self

    def op(self, op, **k):
        self.data["steps"].append({"op": op, "at": self.at, **k})
        return self

    def push(self, f, src="source", id=None, dst=None, up=False, meta=None, **v):
        if id is None:
            self.last_id += 1
            id = self.last_id
        self.last_id = max(self.last_id, id)
        step = {"at": self.at, "f": f, "src": src, "id": id}
        if dst: step["dst"] = dst
        if up: step["up"] = True
        if meta: step["meta"] = meta
        if v: step["v"] = v
        self.data["steps"].append(step)
        return self

    def again(self, src, back=0, dst=None):
        """Push the frame from `back` steps ago once more, from `src`."""
        old = self.data["steps"][-1 - back]
        step = {**old, "at": self.at, "src": src}
        if dst: step["dst"] = dst
        self.data["steps"].append(step)
        return self

    # Shorthands for frames.
    def vad_stop(self, stop_secs=0.2):
        return self.push("VADUserStoppedSpeakingFrame", stop_secs=stop_secs, timestamp=EPOCH + self.at / 1e9)

    def vad_start(self, start_secs=0.2):
        return self.push("VADUserStartedSpeakingFrame", start_secs=start_secs, timestamp=EPOCH + self.at / 1e9)

    def heard(self, text="hello"):
        return self.push("TranscriptionFrame", "STT#0", user_id="u", text=text, timestamp="")

    def ask(self):
        return self.push("LLMFullResponseStartFrame", "LLM#0")

    def metrics(self, *data, src="source"):
        return self.push("MetricsFrame", src, data=list(data))

    def ttfb(self, value, processor="LLM#0", model=None):
        return self.metrics({"kind": "ttfb", "processor": processor, "model": model, "value": value})

    def aggregated(self, value):
        return self.metrics({"kind": "aggregation", "processor": "TTS#0", "value": value})

    def marker(self, complete):
        return self.push("LLMMarkerFrame", marker="●" if complete else "◐", append_to_context_immediately=not complete)

    def said(self, text="Hi."):
        return self.push("LLMTextFrame", "LLM#0", text=text)

    def audio(self):
        return self.push("TTSAudioRawFrame", "TTS#0", audio=0, sample_rate=24000, num_channels=1)

    def call(self, name, id, **k):
        return self.push("FunctionCallInProgressFrame", function_name=name, tool_call_id=id, arguments={}, **k)

    def returned(self, name, id):
        return self.push("FunctionCallResultFrame", function_name=name, tool_call_id=id, arguments={}, result={})

    def spoke(self):
        return self.push("BotStartedSpeakingFrame", "Transport#0")


def cycle(s, filtered=True, holds=0, tools=0, aggregation=0.0):
    """Upstream's `_CycleDriver._cycle`."""
    s.vad_stop(0.2).wait(0.1).heard().wait(0.05)
    for _ in range(holds):
        s.ask().wait(0.3).ttfb(0.3).wait(0.02).marker(False).wait(1.0)
    if tools:
        s.ask().wait(0.3).ttfb(0.3).wait(0.05)
        names = ["get_weather", "get_food"][:tools]
        for i, n in enumerate(names): s.call(n, str(i), cancel_on_interruption=False)
        s.wait(0.2)
        for i, n in enumerate(names): s.returned(n, str(i))
    s.ask().wait(0.3).ttfb(0.3)
    if filtered: s.marker(True).wait(0.03)
    s.said("Hello there.")
    if aggregation: s.wait(aggregation).aggregated(aggregation)
    return s.wait(0.15).audio().wait(0.01).spoke()


def complete_turn(s, marker=True, hold=False, hold_secs=0.06, detect=0.0, aggregation=0.0, buffered=0.0):
    """Upstream's `TestLatencyContributions._complete_turn`."""
    s.vad_stop(0.02).wait(0.02).heard("hi").wait(detect).ask()
    if hold: s.wait(0.01).ttfb(0.01).marker(False).wait(hold_secs).ask()
    s.wait(0.02).ttfb(0.02)
    if marker: s.marker(True).wait(0.02)
    s.wait(buffered).said("Hi!")
    if aggregation: s.wait(aggregation).aggregated(aggregation)
    return s.wait(0.02).audio().spoke()


def latency_scripts():
    L = lambda name, **c: Script(name, "latency", **c)
    yield L("normal latency").vad_stop().spoke()
    yield L("multiple latencies").vad_stop().wait(0.3).spoke().vad_stop().wait(0.7).spoke()
    yield (L("breakdown with metrics").vad_stop().wait(0.5).ttfb(0.08, "DeepgramSTTService#0")
           .metrics({"kind": "ttfb", "processor": "OpenAILLMService#0", "model": "model-b", "value": 0.25},
                    {"kind": "aggregation", "processor": "CartesiaTTSService#0", "value": 0.03})
           .ttfb(0.07, "CartesiaTTSService#0").spoke())
    yield (L("interruption resets accumulators").vad_stop().ttfb(0.245, "OpenAILLMService#0").push("InterruptionFrame")
           .ttfb(0.224, "OpenAILLMService#0").ttfb(0.142, "CartesiaTTSService#0").wait(0.1).spoke())
    yield L("only first text aggregation kept").vad_stop().aggregated(0.03).aggregated(0.08).wait(0.1).spoke()
    yield L("user turn measured").vad_stop().wait(0.2).push("UserStoppedSpeakingFrame").wait(0.1).spoke()
    yield L("no measurement without user stop").spoke()
    yield (L("first bot speech latency").push("ClientConnectedFrame").wait(0.4).ttfb(0.25, "OpenAILLMService#0")
           .ttfb(0.07, "CartesiaTTSService#0").spoke())
    yield L("first bot speech only once").push("ClientConnectedFrame").wait(0.1).spoke().vad_stop().wait(0.1).spoke()
    yield (L("first bot speech skipped when user speaks first").push("ClientConnectedFrame").vad_start().wait(1)
           .vad_stop().wait(0.1).spoke())
    yield L("function call latency").vad_stop().call("get_weather", "a").wait(0.2).returned("get_weather", "a").spoke()
    yield (L("function call reset on interruption").vad_stop().call("w", "1").returned("w", "1")
           .push("InterruptionFrame").spoke())
    for k in ({}, {"hold": True}, {"marker": False}, {"detect": 0.002}, {"aggregation": 0.05}, {"hold": True, "aggregation": 0.03},
              {"hold": True, "hold_secs": 10.0}, {"detect": 0.4, "aggregation": 0.25}, {"detect": 0.05, "aggregation": 0.05}):
        yield complete_turn(L(f"complete turn {k}"), **k)
        yield complete_turn(L(f"zero threshold {k}", min_contribution_secs=0), **k)
        yield complete_turn(L(f"high threshold {k}", min_contribution_secs=0.1), **k)
    yield complete_turn(complete_turn(L("a missing marker once markers are in use")).wait(1), marker=False, buffered=0.05)
    for filtered in (True, False):
        for holds in (0, 1, 2) if filtered else (0,):
            for tools in (0, 1, 2):
                for aggregation in (0.0, 0.06):
                    yield cycle(L(f"cycle filtered={filtered} holds={holds} tools={tools} aggregation={aggregation}"),
                                filtered, holds, tools, aggregation)
    yield (L("tool turn").vad_stop(0.02).heard("weather?").ask().wait(0.02).ttfb(0.02).wait(0.02).call("get_weather", "1")
           .wait(0.03).returned("get_weather", "1").ask().wait(0.02).ttfb(0.02).said().wait(0.02).audio().spoke())
    yield (L("timed out call").vad_stop(0.02).heard("weather?").ask().wait(0.02).ttfb(0.02).call("get_weather", "1").wait(10)
           .push("FunctionCallCancelFrame", function_name="get_weather", tool_call_id="1", run_llm=True)
           .ask().wait(0.02).ttfb(0.02).said().wait(0.02).audio().spoke())
    yield (L("concurrent handlers").vad_stop(0.02).heard().ask().wait(0.02).ttfb(0.02).call("get_weather", "1")
           .call("get_restaurant", "2").wait(0.03).returned("get_restaurant", "2").wait(0.05).returned("get_weather", "1")
           .ask().wait(0.02).ttfb(0.02).said().wait(0.02).audio().spoke())
    s = L("held twice").vad_stop(0.02).wait(0.02).heard()
    for _ in range(2): s.ask().wait(0.02).ttfb(0.02).marker(False).wait(5)
    yield s.ask().wait(0.02).ttfb(0.02).marker(True).wait(0.02).said().wait(0.02).audio().spoke()
    yield (L("second complete marker ignored").vad_stop(0.02).ask().wait(0.02).ttfb(0.02).marker(True).wait(0.05)
           .marker(True).wait(0.02).said().wait(0.02).audio().spoke())
    greet = lambda s: s.wait(0.2).ask().wait(0.3).ttfb(0.3).said().wait(0.1).audio().wait(0.02).spoke()
    yield greet(L("greeting, started after connecting").push("ClientConnectedFrame").wait(0.4).op("started"))
    yield greet(L("greeting, connected after starting").op("started").wait(2).push("ClientConnectedFrame"))
    yield greet(L("greeting, start never reported").push("ClientConnectedFrame"))
    yield L("metrics outside a cycle").ttfb(0.5).spoke()
    s = L("upstream frames ignored")
    yield s.push("VADUserStoppedSpeakingFrame", "STT#0", up=True, stop_secs=0.02, timestamp=EPOCH).spoke()
    yield (L("interruption discards the cycle").vad_stop(0.02).heard("wait").ask().wait(0.3).push("InterruptionFrame")
           .vad_stop(0.02).heard("go").ask().wait(0.02).ttfb(0.02).said().wait(0.02).audio().spoke())
    yield cycle(cycle(L("one cycle does not reach the next"), holds=1).wait(1))
    yield (L("transcript pieces and repeated pushes").vad_stop().wait(0.1).heard("a").again("x").wait(0.1).heard("b").again("x")
           .wait(0.1).ask().again("x").heard("late").wait(0.2).ttfb(0.2).again("x").said().wait(0.1).again("x").audio().spoke().again("x"))
    yield (L("frame first pushed before the cycle").said().audio().vad_stop().wait(0.1).again("x", back=2).again("x", back=2)
           .wait(0.1).spoke())
    yield L("slow metric is capped").vad_stop().ask().wait(0.1).ttfb(0.5).said().wait(0.2).audio().spoke()


def random_latency(rng, n):
    s = Script(f"random latency {n}", "latency", min_contribution_secs=rng.choice([0.005, 0.005, 0, 0.1]))
    calls = 0
    if rng.random() < 0.4: s.push("ClientConnectedFrame")
    if rng.random() < 0.4: s.wait(0.3).op("started")
    for _ in range(rng.randint(10, 60)):
        s.wait(rng.choice([0, 0, 0.0003, 0.002, 0.007, 0.03, 0.12, 0.9]))
        k = rng.randrange(17)
        if k <= 1: s.vad_stop(rng.choice([0.0, 0.2, 0.05]))
        elif k == 2: s.vad_start() if rng.random() < 0.3 else s.push("UserStoppedSpeakingFrame")
        elif k <= 4: s.heard()
        elif k <= 6: s.ask()
        elif k == 7: s.ttfb(rng.choice([0.0, 0.001, 0.02, 0.2, 0.7]), rng.choice(["LLM#0", "LLM#0", "TTS#0"]))
        elif k == 8: s.aggregated(rng.choice([0.0, 0.01, 0.09]))
        elif k == 9: s.marker(rng.random() < 0.5)
        elif k <= 11: s.said()
        elif k == 12: s.audio()
        elif k == 13: calls += 1; s.call(f"f{calls}", str(rng.randint(1, 3)))
        elif k == 14: s.returned("f", str(rng.randint(1, 3)))
        elif k == 15 and rng.random() < 0.3: s.push("InterruptionFrame")
        elif k == 16: s.spoke()
    return s.spoke()


SPEECH = ["UserStartedSpeakingFrame", "UserStoppedSpeakingFrame", "BotStartedSpeakingFrame", "BotStoppedSpeakingFrame"]


def turn_scripts(kind="turn", **config):
    T = lambda name: Script(name, kind, **config)
    def speech(s, words):
        for w in words.split():
            if w == "start": s.push("StartFrame")
            elif w == "end": s.push("EndFrame")
            elif w == "cancel": s.push("CancelFrame")
            elif w in ("U", "u", "B", "b"): s.push(SPEECH["UuBb".index(w)])
            elif w == "again": s.again("elsewhere")
            else: s.wait(float(w))
        return s
    yield speech(T("normal conversation"), "start U 1 u B 2 b 0.05 U u B 1 b 4 end")
    yield speech(T("user speaks twice before bot"), "start U u U u B b U u B b 4 end")
    yield speech(T("user interrupts bot"), "start U u B 1 U 4 end")
    yield speech(T("bot starts and stops repeatedly"), "start U u B b 1 B b 2.4 B b 4 end")
    yield speech(T("cancel flushes the turn"), "start U u B 1 cancel")
    yield speech(T("end with no active turn"), "start U u B 1 b 3 end")
    yield speech(T("bot stop after an interruption"), "start B 1 U 0.1 b 5 u B 1 b 9 U end")
    yield speech(T("timeout exactly on the next event"), "start B b 2.5 U end")
    yield speech(T("repeated pushes"), "start again 1 U again 1 B again 1 U again b again end again")
    yield speech(T("no start frame"), "1 B 1 b 3 U 1 end")


def random_turns(rng, n, kind="turn", **config):
    s = Script(f"random turns {n}", kind, **config)
    s.push("StartFrame")
    for _ in range(rng.randint(5, 40)):
        s.wait(rng.choice([0, 0.1, 1.0, 1.4, 2.5, 3.0]))
        if rng.random() < 0.1: s.again("elsewhere")
        elif rng.random() < 0.03: s.push(rng.choice(["EndFrame", "CancelFrame", "StartFrame"]))
        elif kind == "trace" and rng.random() < 0.3: s.vad_stop()
        else: s.push(rng.choice(SPEECH))
    return s


def broadcast(s, f, **v):
    a, b = s.last_id + 1, s.last_id + 2
    s.push(f, id=a, meta={"broadcast_sibling_id": b}, **v)
    return s.push(f, id=b, up=True, meta={"broadcast_sibling_id": a}, **v)


def speaking_scripts(rng):
    S = lambda name: Script(name, "speaking")
    yield S("speech is timed to speech").vad_start(0.2).wait(2.5).vad_stop(0.8)
    yield S("a closing moment names its stretch").push("BotStartedSpeakingFrame").wait(6.3).push("BotStoppedSpeakingFrame")
    yield (S("microphone and strategy").vad_start(0.0).push("UserStartedSpeakingFrame").wait(1).vad_stop(0.0).wait(0.3)
           .push("UserStoppedSpeakingFrame"))
    yield S("interruption").push("InterruptionFrame").push("TextFrame", text="hello").push("BotStoppedSpeakingFrame")
    yield broadcast(S("broadcast interruption"), "InterruptionFrame")
    for n in range(12):
        s = S(f"random speaking {n}")
        for _ in range(40):
            s.wait(rng.choice([0, 0.05, 0.4, 3]))
            k = rng.randrange(9)
            if k == 0: s.vad_start(0.2)
            elif k == 1: s.vad_stop(0.8)
            elif k == 2: broadcast(s, "InterruptionFrame")
            elif k == 3: broadcast(s, rng.choice(SPEECH))
            elif k == 4: s.push(rng.choice(SPEECH)).again("elsewhere")
            else: s.push(rng.choice(SPEECH))
        yield s


def function_scripts(rng):
    S = lambda name, **c: Script(name, "function_call", **c)
    args = {"city": "SF", "days": [1, 2.5, None]}
    for n in range(24):
        s = S(f"random calls {n}", include_arguments=n % 3 != 1, include_results=n % 2 == 1)
        for _ in range(25):
            s.wait(rng.choice([0, 0.1, 1.4]))
            ids = [str(rng.randint(1, 4)) for _ in range(rng.randint(1, 3))]
            k = rng.randrange(6)
            if k == 0:
                s.push("FunctionCallsStartedFrame", function_calls=[
                    {"function_name": f"f{i}", "tool_call_id": i, "arguments": args} for i in ids])
            elif k == 1:
                broadcast(s, "FunctionCallInProgressFrame", function_name=f"f{ids[0]}", tool_call_id=ids[0], arguments=args,
                          cancel_on_interruption=rng.random() < 0.5, group_id=rng.choice([None, "g1"]))
            elif k == 2:
                s.push("FunctionCallInProgressFrame", function_name=f"f{ids[0]}", tool_call_id=ids[0], arguments={}).again("x")
            elif k <= 4:
                s.push("FunctionCallResultFrame", function_name=f"f{ids[0]}", tool_call_id=ids[0], arguments=args,
                       result=rng.choice([{"temperature": 12}, "still looking"]),
                       error=rng.choice([None, None, "", "RuntimeError: the API is down"]),
                       properties=rng.choice([None, {"is_final": False}, {"is_final": True}]))
            else:
                s.push("FunctionCallCancelFrame", function_name=f"f{ids[0]}", tool_call_id=ids[0], run_llm=rng.random() < 0.5)
        yield s


def error_scripts():
    S = lambda name: Script(name, "error")
    E = lambda s, src, f="ErrorFrame", **v: s.push(f, src, up=True, **v)
    yield E(E(S("each error is its own event"), "tts", error="first", processor="tts").wait(1), "tts", error="second", processor="tts")
    yield E(S("attributed to its pusher"), "llm", error="failed").push("TextFrame", text="hello")
    s = S("reported once, where raised")
    yield E(s, "stt", error="no", processor="stt", category="connectivity", exception="ConnectionError: no route").again("mic")
    s = S("permanent failures cost usability")
    for i, c in enumerate(ErrorCategory):
        E(s.wait(0.5), f"p{i}", error=c.value, processor=f"p{i}", category=c.value)
    E(s, "p1", error="again", processor="p1", category="server")
    yield E(s, "p2", "FatalErrorFrame", error="fatal")


ALL_METRICS = [
    {"kind": "ttfb", "processor": "OpenAILLMService#0", "model": "model-a", "value": 0.757},
    {"kind": "processing", "processor": "LLM#0", "value": 1.11},
    {"kind": "aggregation", "processor": "TTS#0", "value": 0.226},
    {"kind": "tts", "processor": "CartesiaTTSService#0", "value": 87},
    {"kind": "llm", "processor": "OpenAILLMService#0", "model": "model-a", "value": {
        "prompt_tokens": 298, "completion_tokens": 58, "total_tokens": 356, "cache_read_input_tokens": 128, "reasoning_tokens": 12}},
    {"kind": "llm", "processor": "LLM#0", "value": {
        "prompt_tokens": 10, "completion_tokens": 1, "total_tokens": 11, "cache_creation_input_tokens": 0}},
    # Kinds the kernel's MetricsValue lacks; the tests hand these over directly.
    {"kind": "ttfa", "processor": "CartesiaTTSService#0", "ttfa": 0.31, "ttfb": 0.13, "leading_silence": 0.18},
    {"kind": "ttfat", "processor": "LLM#0", "ttfat": 1.4, "ttfb": 0.4, "thinking_time": 1.0},
    {"kind": "stt", "processor": "DeepgramSTTService#0", "value": 42.24},
    {"kind": "turn", "processor": "SmartTurn#0", "model": "", "is_complete": True, "probability": 0.91375, "e2e_processing_time_ms": 18.25},
    {"kind": "turn", "processor": "SmartTurn#0", "is_complete": False, "probability": 0.05, "e2e_processing_time_ms": 0.0},
    {"kind": "llm", "processor": "Realtime#0", "value": {
        "prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3, "input_audio_tokens": 4, "output_audio_tokens": 5,
        "cache_read_input_audio_tokens": 6}},
]


def metrics_scripts(kind):
    s = Script("every metric", kind)
    for m in ALL_METRICS: s.wait(0.5).metrics(m)
    yield s.again("elsewhere").push("TextFrame", text="hello")
    yield Script("several metrics in one frame", kind).wait(0.123456).metrics(*ALL_METRICS[:5])


def bot_speech_scripts(rng):
    S = lambda name: Script(name, "bot_speech")
    W = lambda s, text, pts=1, kind="word", keep=False, **k: s.push(
        "TTSTextFrame", "TTS#0", text=text, text_type=kind, meta={"pts": pts, "interruptible": not keep}, **k)
    out = "OutputTransport#0"
    yield W(W(W(S("words and the end of speech"), "Hello"), "there.").push("BotStoppedSpeakingFrame"), "Again")
    yield W(S("a word once"), "Hello").again(out)
    yield W(S("upstream frames"), "Hello", up=True).push("BotStoppedSpeakingFrame", up=True)
    yield W(W(W(W(W(S("not words"), "Hello"), "laugh", kind="expression_sound"), "400", kind="expression_pause"), " \u2003\n"), "there.")
    yield S("no text reported").push("BotStoppedSpeakingFrame").push("InterruptionFrame")
    yield W(S("ends once on an interruption"), "Hello").push("InterruptionFrame").again("x").push("BotStoppedSpeakingFrame")
    yield W(W(W(W(S("cut-off reply"), "Hello").push("InterruptionFrame"), "there."), "Still on.", keep=True)
            .push("TTSStartedFrame"), "Next.")
    yield W(S("untimed text"), "A whole sentence.", None).push("BotStartedSpeakingFrame", out).again(out, back=1)
    yield W(S("untimed text with no audio"), "A whole sentence.", None).again("x").again(out)
    yield W(W(S("timed word beats the bot"), "Hello").again(out).push("BotStartedSpeakingFrame", out), "there.")
    for n in range(20):
        s = S(f"random bot speech {n}")
        for _ in range(30):
            k = rng.randrange(10)
            if k <= 3: W(s, rng.choice(["a", "b", " "]), rng.choice([None, 0, 5]), rng.choice(["word", "sentence", "expression_sound"]), rng.random() < 0.2)
            elif k <= 5 and s.data["steps"]: s.again(rng.choice([out, "x"]), back=rng.randrange(min(3, len(s.data["steps"]))))
            elif k == 6: s.push("InterruptionFrame")
            elif k == 7: s.push("TTSStartedFrame")
            elif k == 8: s.push("BotStartedSpeakingFrame", out)
            elif k == 9: s.push("BotStoppedSpeakingFrame", out)
        yield s


def startup_scripts():
    S = lambda name: Script(name, "startup")
    def walk(s, names, each):
        id = s.last_id + 1
        for n in names:
            s.data["steps"].append({"op": "process", "at": s.at, "f": "StartFrame", "src": n, "id": id})
            s.wait(each).push("StartFrame", n, id=id)
        return s
    s = S("phases split where setup ends").wait(0.5)
    for n in "abc": s.op("set_up", src=n, **{"from": 0, "to": 500_000_000})
    yield walk(s, "abc", 0.1).wait(0.1).op("started").wait(1).op("started")
    s = S("setup counts, unknown setup does not").wait(0.3).op("set_up", src="a", **{"from": 100_000_000, "to": 250_000_000})
    yield walk(walk(s, "ab", 0.05), "a", 0.2).op("started")
    yield S("no timings, no report").wait(1).op("started")
    yield S("client only").wait(0.25).push("ClientConnectedFrame").again("x").wait(1).push("ClientConnectedFrame")
    yield (S("bot then client").wait(0.25).push("BotConnectedFrame").again("x").wait(1).push("BotConnectedFrame")
           .wait(0.5).push("ClientConnectedFrame"))
    yield S("setup finishing after the start frame").op("set_up", src="z", **{"from": 0, "to": 9_000_000_000}).wait(1)
    s = S("setup outlasting the total").op("set_up", src="z", **{"from": 0, "to": 9_000_000_000})
    yield walk(s, "z", 0.1).op("started")


def log_scripts():
    D = lambda name, **c: Script(name, "debug_log", **c)
    speaker = {"label": "A", "number": 2}
    def everything(s):
        s.push("TextFrame", "a#0", text="it's \"quoted\"\n\t\\ é ◐ \u200b\x07")
        s.wait(0.125).push("LLMTextFrame", "OpenAILLMService#0", text="it's")
        s.wait(1.005).push("TTSAudioRawFrame", "TTS#0", audio=480, sample_rate=24000, num_channels=1, context_id="c")
        s.push("TranscriptionFrame", "DeepgramSTTService#0", text="hi", user_id="u", timestamp="t", result={"a": [1, 2.0, 1e-07, True, None, "x'y"]},
               finalized=True, speaker=speaker)
        s.push("InterimTranscriptionFrame", "DeepgramSTTService#0", text="h", user_id="", timestamp="t")
        s.push("TranscriptionFrame", "Other#0", text="not from an STT service", user_id="u", timestamp="t")
        s.push("VADUserStoppedSpeakingFrame", stop_secs=0.2, timestamp=1e16)
        s.push("InterruptionFrame", up=True, meta={"broadcast_sibling_id": 99, "pts": 5, "transport_source": "mic"})
        s.push("ErrorFrame", "x", up=True, error="bad", category="rate_limit", processor="x")
        s.push("LLMMessagesAppendFrame", messages=[{"role": "user", "content": "a"}] * 2)
        s.push("LLMMessagesAppendFrame", messages=[{"role": "user", "content": "a"}] * 4, run_llm=True)
        s.push("FunctionCallsStartedFrame", function_calls=[{"function_name": "f", "tool_call_id": "1", "arguments": {"a": 1}}])
        broadcast(s, "FunctionCallInProgressFrame", function_name="f", tool_call_id="1", arguments={"a": 1.0})
        s.data["steps"][-1]["src"] = s.data["steps"][-2]["src"] = "OpenAILLMService#0"
        s.push("FunctionCallResultFrame", "OpenAILLMService#0", function_name="f", tool_call_id="1", arguments={}, result="ok", properties={"is_final": True})
        s.push("FunctionCallResultFrame", dst="OpenAILLMService#0", function_name="f", tool_call_id="1", arguments={}, result={"k": "v"})
        s.push("LLMFullResponseStartFrame", "OpenAILLMService#0").push("LLMFullResponseEndFrame", "OpenAILLMService#0")
        s.metrics(ALL_METRICS[0], ALL_METRICS[3], ALL_METRICS[4])
        return s.push("EndFrame", reason="done")
    yield everything(D("debug log of everything"))
    yield everything(D("debug log filtered", filters=[
        {"class": "InterruptionFrame"}, {"class": "TranscriptionFrame", "at": "STTService", "end": "SOURCE"},
        {"class": "FunctionCallResultFrame", "at": "LLMService", "end": "DESTINATION"}]))
    yield everything(D("debug log filtered by base class", filters=[{"class": "TextFrame"}]))
    yield everything(Script("llm log", "llm_log"))
    yield everything(Script("transcription log", "transcription_log"))
    s = Script("metrics log, some kinds", "metrics_log", include=["llm", "ttfb"])
    yield s.metrics(*ALL_METRICS[:6])
    yield from metrics_scripts("metrics_log")


def trace_scripts(rng):
    config = {"conversation_id": "conv", "additional_span_attributes": {"deployment.id": "abc-123", "tier": 2}}
    for s in turn_scripts("trace", **config):
        yield s.wait(0.5).op("end")
    s = Script("latency on the turn span", "trace", **config)
    yield s.push("StartFrame").push("UserStartedSpeakingFrame").wait(1).vad_stop().wait(0.8).spoke().wait(1).op("end").op("end")
    for n in range(8):
        yield random_turns(rng, n, "trace", **config).op("end")


# --- the metrics collector -----------------------------------------------------------------------
def pcm(segments, rate, channels):
    """Square waves and silence, in whole samples so that the test can rebuild them."""
    out = []
    for samples, amplitude, offset in segments:
        half = max(rate // 440, 1)
        for i in range(samples):
            v = offset + (amplitude if (i // half) % 2 == 0 else -amplitude)
            out += [v] * channels
    return struct.pack(f"<{len(out)}h", *out)


def shape(frame):
    if frame is None:
        return None
    (d,) = frame.data
    kind = next(k for k, c in METRICS.items() if type(d) is c)
    return {"kind": kind, **d.model_dump(mode="json")}


async def collector_cases(rng):
    onsets = []
    for rate in (8000, 16000, 22050, 24000, 44100):
        for channels in (1, 2):
            ms = lambda n: rate * n // 1000
            for segments in ([[ms(500), 0, 0], [ms(300), 5000, 0]], [[ms(200), 5000, 0]], [[ms(300), 0, 0]], [], [[ms(5), 5000, 0]],
                             [[ms(200), 0, 0], [1, 2370, 0], [ms(200), 0, 0]], [[ms(200), 0, 0], [ms(10), 8000, 0], [ms(200), 0, 0]],
                             [[ms(100), 0, 0], [1, 2370, 0], [ms(150), 0, 0], [ms(300), 4000, 0]],
                             [[ms(300), 0, 4000]], [[ms(100), 0, 900], [ms(200), 340, 900]], [[ms(200), 320, 0]],
                             [[ms(30), 100, 0], [ms(33), 700, 0], [ms(20), 0, 0], [ms(90), 700, 0]]):
                audio = pcm(segments, rate, channels)
                onsets.append({"rate": rate, "channels": channels, "segments": segments,
                               "onset": detect_speech_onset(audio, rate, channels)})
    runs = []
    for n in range(40):
        m = FrameProcessorMetrics()
        m.set_core_metrics_data(M.MetricsData(processor="Svc#0", model=rng.choice([None, "m"])))
        steps, t = [], 100.0
        for _ in range(40):
            t += rng.choice([0.0, 0.1, 0.25, 2.0])
            op = rng.choice(["start_ttfb", "stop_ttfb", "stop_ttfb", "stop_ttfat", "ttfa", "ttfa", "start_processing", "stop_processing",
                             "cancel_ttfb", "tts_usage", "stale_ttfb"])
            step = {"op": op, "at": t}
            result = None
            if op == "start_ttfb":
                step["only"] = rng.random() < 0.05
                await m.start_ttfb_metrics(start_time=t, report_only_initial_ttfb=step["only"])
            elif op == "stop_ttfb": result = await m.stop_ttfb_metrics(end_time=t)
            elif op == "stale_ttfb":
                step["at"] = t - 5
                result = await m.stop_ttfb_metrics(end_time=t - 5)
            elif op == "stop_ttfat": result = await m.stop_ttfat_metrics(end_time=t)
            elif op == "ttfa":
                step["segments"] = [[rng.choice([160, 1600, 8000, 20000]), rng.choice([0, 0, 3000]), 0] for _ in range(2)]
                result = await m.process_ttfa_metrics(audio=pcm(step["segments"], 16000, 1), sample_rate=16000, num_channels=1)
            elif op == "start_processing": await m.start_processing_metrics(start_time=t)
            elif op == "stop_processing": result = await m.stop_processing_metrics(end_time=t)
            elif op == "cancel_ttfb": await m.cancel_ttfb_metrics()
            elif op == "tts_usage":
                step["text"] = rng.choice(["", "hello", "héllo ◐"])
                result = await m.start_tts_usage_metrics(step["text"])
            steps.append({**step, "want": shape(result)})
        runs.append({"model": m._core_metrics_data.model, "steps": steps})
    return {"onsets": onsets, "runs": runs}


async def main(out):
    rng = random.Random(20260)
    scripts = [
        *latency_scripts(), *(random_latency(rng, n) for n in range(120)),
        *turn_scripts(), *(random_turns(rng, n, turn_end_timeout_secs=rng.choice([2.5, 0.2, 1.0])) for n in range(40)),
        *speaking_scripts(rng), *function_scripts(rng), *error_scripts(), *metrics_scripts("service"),
        *bot_speech_scripts(rng), *startup_scripts(), *log_scripts(), *trace_scripts(rng),
    ]
    done = [await run(s.data) for s in scripts]
    with open(f"{out}/scenarios.json", "w") as f:
        f.write("[\n" + ",\n".join(json.dumps(s, ensure_ascii=False, separators=(",", ":")) for s in done) + "\n]\n")
    cases = await collector_cases(rng)
    with open(f"{out}/collector.json", "w") as f:
        json.dump(cases, f, separators=(",", ":"))
        f.write("\n")
    print(len(done), "scenarios,", sum(len(s["expected"]) for s in done), "reports,", len(cases["onsets"]), "onsets,",
          len(cases["runs"]), "collector runs", file=sys.stderr)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
