"""Record the spans upstream makes, for pipecat/tracing/oracle_tests.blood.

Run with upstream Pipecat, opentelemetry-sdk, opentelemetry-exporter-otlp-proto-common, opentelemetry-exporter-otlp-proto-http
and botocore installed:

    python tools/oracle/tracing.py

Services are upstream's base classes with their real decorators and nothing behind them, in virtual time. A case is the
frames a service pushed (and the context it was asked to answer), each with its time, and the spans that came of it.
Nothing leaves the machine: requests to S3 are answered before they are sent.
"""

import asyncio
import copy
import datetime
import json
import os
import random
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import botocore.auth
import botocore.session
import opentelemetry.sdk.trace as sdk_trace
import turns_lib
from botocore.awsrequest import AWSResponse
from botocore.config import Config
from google.protobuf.json_format import MessageToDict
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.common.trace_encoder import encode_spans
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.util.re import parse_env_headers

import pipecat.frames.frames as F
from pipecat.adapters.llm.schemas.function_schema import FunctionSchema
from pipecat.adapters.llm.schemas.tools_schema import ToolsSchema
from pipecat.clocks.system_clock import SystemClock
from pipecat.metrics.metrics import LLMTokenUsage, LLMUsageMetricsData, STTUsage, STTUsageMetricsData, TTFBMetricsData
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor, FrameProcessorSetup
from pipecat.services.llm_service import LLMService
from pipecat.services.settings import LLMSettings, STTSettings, TTSSettings
from pipecat.services.stt_service import STTService
from pipecat.services.tts_service import TTSService
from pipecat.transcriptions.language import Language
from pipecat.utils.asyncio.task_manager import TaskManager
from pipecat.utils.env import InvalidEnvVarValueError, env_truthy
from pipecat.utils.log_config import _llm_context_log_mode_from_env
from pipecat.utils.tracing.service_attributes import _get_provider_name_from_service_name
from pipecat.utils.tracing.service_decorators import (
    traced_gemini_live,
    traced_llm,
    traced_openai_realtime,
    traced_realtime_llm,
    traced_stt,
    traced_tts,
)
from pipecat.utils.tracing.tracing_context import TracingContext

OUT = Path(__file__).resolve().parents[2] / "testdata" / "tracing"
DOWN, UP = FrameDirection.DOWNSTREAM, FrameDirection.UPSTREAM

EXPORTER = InMemorySpanExporter()
PROVIDER = TracerProvider(resource=Resource({"service.name": "svc"}))
PROVIDER.add_span_processor(SimpleSpanProcessor(EXPORTER))
trace.set_tracer_provider(PROVIDER)
sdk_trace.time_ns = time.time_ns = lambda: int(time.time() * 1e9)

# The spans that stand for turns, by id.
PARENTS: dict[int, str] = {}


def parent(name: str):
    span = trace.get_tracer("pipecat.turn").start_span(name)
    PARENTS[span.get_span_context().span_id] = name
    return span.get_span_context()


def spans() -> list[dict]:
    out = []
    for s in EXPORTER.get_finished_spans():
        out.append({
            "name": s.name,
            "scope": s.instrumentation_scope.name,
            "parent": PARENTS[s.parent.span_id] if s.parent else None,
            "start": s.start_time,
            "end": s.end_time,
            "attributes": {k: str(v) if isinstance(v, str) else v for k, v in s.attributes.items()},
            "error": s.status.description,
        })
    EXPORTER.clear()
    return out


def describe(frame) -> dict | None:
    """A frame as oracle_tests.blood reads it, or None for one that no span depends on."""
    name = type(frame).__name__.removesuffix("Frame")
    d: dict = {"k": name}
    match frame:
        case F.VADUserStartedSpeakingFrame():
            d |= {"timestamp": frame.timestamp, "secs": frame.start_secs}
        case F.VADUserStoppedSpeakingFrame():
            d |= {"timestamp": frame.timestamp, "secs": frame.stop_secs}
        case F.TranscriptionFrame():
            d |= {"text": frame.text, "final": frame.finalized, "user": frame.user_id, "language": str(frame.language) if frame.language else None}
        case F.MetricsFrame():
            data = []
            for m in frame.data:
                if isinstance(m, TTFBMetricsData):
                    data.append({"p": m.processor, "ttfb": m.value})
                elif isinstance(m, STTUsageMetricsData):
                    data.append({"p": m.processor, "audio": m.value.audio_seconds})
                elif isinstance(m, LLMUsageMetricsData):
                    data.append({"p": m.processor, "usage": m.value.model_dump()})
            if not data:
                return None
            d["data"] = data
        case F.LLMTextFrame() | F.TTSTextFrame() | F.AggregatedTextFrame():
            d |= {"text": frame.text, "spaced": frame.includes_inter_frame_spaces}
            if isinstance(frame, F.AggregatedTextFrame) and frame.context_id:
                d |= {"context": frame.context_id, "type": str(frame.text_type), "skip": bool(frame.skip_tts)}
        case F.TTSStartedFrame() | F.TTSStoppedFrame():
            d["context"] = frame.context_id
        case F.FunctionCallInProgressFrame():
            d |= {"name": frame.function_name, "id": frame.tool_call_id, "arguments": frame.arguments}
        case F.FunctionCallResultFrame():
            d |= {"id": frame.tool_call_id, "result": frame.result, "error": frame.error}
            if frame.properties:
                d["final"] = frame.properties.is_final
        case F.ErrorFrame():
            d |= {"error": frame.error, "exception": f"{type(frame.exception).__name__}: {frame.exception}" if frame.exception else None}
        case F.FunctionCallCancelFrame():
            d["id"] = frame.tool_call_id
        case (
            F.InterruptionFrame() | F.UserStoppedSpeakingFrame() | F.UserStartedSpeakingFrame() | F.TranscriptionFinalizedFrame()
            | F.LLMFullResponseStartFrame() | F.LLMFullResponseEndFrame() | F.TTSAudioRawFrame() | F.ProposedUserStartedSpeakingFrame()
            | F.EndFrame() | F.CancelFrame()
        ):
            pass
        case _:
            return None
    return d


class Recorder:
    """What the service under test pushes, and what is done to it from outside."""

    def __init__(self, loop):
        self.loop = loop
        self.events: list[dict] = []
        self.service = None
        # The decorators end a measurement of the service themselves, which a frame observer computes.
        self.muted = False

    def add(self, d: dict | None, direction=DOWN):
        if d is None or self.muted and d["k"] == "Metrics":
            return
        if d["k"] == "TTSAudioRaw" and self.events and self.events[-1]["k"] == "TTSAudioRaw":
            return
        d["t"] = round(self.loop.time() * 1e9)
        if direction == UP:
            d["up"] = True
        self.events.append(d)


RECORDER: Recorder | None = None
real_push = FrameProcessor.push_frame


async def recorded_push(self, frame, direction=DOWN):
    if RECORDER and RECORDER.service is self:
        caller = sys._getframe(1)
        names = set()
        while caller:
            names.add(caller.f_code.co_name)
            caller = caller.f_back
        RECORDER.muted = "handle_post_push" in names
        RECORDER.add(describe(frame), direction)
    await real_push(self, frame, direction)


FrameProcessor.push_frame = recorded_push


async def prepare(service, loop, **start):
    """Set a service up as a worker with tracing would, and start it."""
    manager = TaskManager()
    clock = SystemClock()
    clock.start()
    context = TracingContext()
    start = {"audio_in_sample_rate": 16000, "audio_out_sample_rate": 16000, "enable_metrics": True, "enable_usage_metrics": True} | start
    await service.setup(FrameProcessorSetup(**start, enable_tracing=True, clock=clock, task_manager=manager, pipeline_worker=None, tracing_context=context))
    context.set_conversation_context(parent("conversation"), "c")
    context.set_turn_context(parent("turn"))
    await service.process_frame(F.StartFrame(enable_tracing=True, **start), DOWN)
    await turns_lib.settle()
    RECORDER.service = service
    RECORDER.events = []
    return start


def settings_of(service) -> dict:
    plain = (str, int, float, bool, list, type(None))
    return {k: str(v) if isinstance(v, str) else v for k, v in service._settings.given_fields().items() if isinstance(v, plain) and k != "extensions"}


def run_case(body) -> dict:
    """Run `body(loop)`, which gives what to add to the case, and collect its frames and spans."""
    global RECORDER

    async def main(loop):
        global RECORDER
        RECORDER = Recorder(loop)
        extra = await body(loop)
        case = {**extra, "events": RECORDER.events, "until": round(loop.time() * 1e9), "spans": spans()}
        RECORDER = None
        for task in asyncio.all_tasks():
            if task is not asyncio.current_task():
                task.cancel()
        await asyncio.sleep(0)
        return case

    return turns_lib.run_virtual(main)


# Speech to text


class AcmeSTTService(STTService):
    def can_generate_metrics(self):
        return True

    @traced_stt
    async def run_stt(self, audio):
        yield None


def stt_case(seed: int) -> dict:
    rng = random.Random(seed)

    async def body(loop):
        service = AcmeSTTService(
            sample_rate=16000,
            settings=STTSettings(model=rng.choice(["nova", None]), language=rng.choice([Language.EN_US, None]), extra={"punctuate": True, "keywords": ["a"], "boost": 1.5}),
        )
        start = await prepare(service, loop, enable_metrics=rng.random() < 0.85, report_only_initial_ttfb=rng.random() < 0.15)
        # Upstream forgets the timer of a first stop when a second follows it, which VAD does not do.
        speaking = False
        words = ["", "hello", "hello there", "hello there you", "bye", "again now"]
        for _ in range(rng.randint(4, 16)):
            await asyncio.sleep(rng.choice([0, 0.05, 0.3, 0.7, 1.9, 2.5]))
            now = time.time()
            vad = "stop" if speaking else "start"
            match rng.choice([vad, vad, vad, "text", "text", "text", "final", "confirm", "late", "usage", "turn", "interrupt"]):
                case "start":
                    speaking = True
                    await service.process_frame(F.VADUserStartedSpeakingFrame(start_secs=0.2, timestamp=now), DOWN)
                case "stop":
                    speaking = False
                    await service.process_frame(F.VADUserStoppedSpeakingFrame(stop_secs=rng.choice([0.2, 0.2, 0.0]), timestamp=now), DOWN)
                case "text":
                    await service.push_frame(F.TranscriptionFrame(rng.choice(words), rng.choice(["", "user"]), "", rng.choice([Language.DE, None])))
                case "final":
                    await service.push_frame(F.TranscriptionFrame(rng.choice(words), "user", "", finalized=True))
                case "confirm":
                    service.request_finalize()
                    service.confirm_finalize()
                    await service.push_frame(F.TranscriptionFrame(rng.choice(words), "user", ""))
                case "late":
                    service.request_finalize()
                    service.confirm_finalize()
                    await service._push_transcription_finalized()
                case "usage":
                    await service.start_stt_usage_metrics(STTUsage(audio_seconds=rng.choice([0.5, 1.25])))
                case "turn":
                    await service.process_frame(F.UserStoppedSpeakingFrame(), DOWN)
                case "interrupt":
                    await service.process_frame(F.InterruptionFrame(), DOWN)
        await asyncio.sleep(3)
        return {"name": service.name, "class": "AcmeSTTService", "settings": settings_of(service), "metrics": start["enable_metrics"], "initial": start["report_only_initial_ttfb"]}

    return run_case(body)


# Language models

TOOLS = ToolsSchema(standard_tools=[FunctionSchema("weather", "Get the weather", {"city": {"type": "string"}}, ["city"])])


class MistralLLMService(LLMService):
    """Only the class name is Mistral's, which has a provider name of its own."""

    def can_generate_metrics(self):
        return True

    async def process_frame(self, frame, direction):
        await super().process_frame(frame, direction)
        if not isinstance(frame, F.LLMContextFrame):
            await self.push_frame(frame, direction)
            return
        try:
            await self.push_frame(F.LLMFullResponseStartFrame())
            await self._process_context(frame.context)
        except ValueError as e:
            await self.push_error(error_msg=f"Error during completion: {e}", exception=e)
        finally:
            await self.push_frame(F.LLMFullResponseEndFrame())

    @traced_llm
    async def _process_context(self, context):
        await self.start_ttfb_metrics()
        for step in self.script:
            match step:
                case float():
                    await asyncio.sleep(step)
                case str():
                    await self.stop_ttfb_metrics()
                    await self.push_frame(F.LLMTextFrame(step))
                case LLMTokenUsage():
                    await self.start_llm_usage_metrics(step)
                case Exception():
                    raise step


def llm_case(seed: int) -> dict:
    rng = random.Random(1000 + seed)

    async def body(loop):
        settings = LLMSettings(
            model=rng.choice(["mistral-large", "é"]), system_instruction=rng.choice([None, "", "Be kind."]), temperature=rng.choice([None, 0.5, 1.0, 1]),
            max_tokens=rng.choice([None, 100]), top_p=None, top_k=None, frequency_penalty=None, presence_penalty=None, seed=rng.choice([-1, 7]),
            filter_incomplete_user_turns=False, user_turn_completion_config=None, extra={"tier": "gold", "stops": ["x"]},
        )
        service = MistralLLMService(settings=settings)
        start = await prepare(service, loop, enable_metrics=rng.random() < 0.8, report_only_initial_ttfb=rng.random() < 0.2)
        for _ in range(rng.randint(1, 4)):
            messages = [{"role": "user", "content": rng.choice(["hi", "ça va?", [{"type": "text", "text": "look"}]])}]
            first = rng.choice([None, "You are a bot.", [{"type": "text", "text": "One."}, {"type": "image"}, {"type": "text", "text": "Two."}]])
            if first:
                messages.insert(0, {"role": "system", "content": first})
            tools = TOOLS if rng.random() < 0.5 else None
            context = LLMContext(copy.deepcopy(messages), *([tools] if tools else []))
            usage = LLMTokenUsage(prompt_tokens=10, completion_tokens=5, total_tokens=15, cache_read_input_tokens=rng.choice([None, 0, 4]), reasoning_tokens=rng.choice([None, 3]), output_audio_tokens=rng.choice([None, 2]))
            service.script = rng.choice([
                [0.2, "Hello ", "there.", 0.1, usage],
                [0.2, usage, 0.5],
                [0.3, "Partial", ValueError("boom: no")],
                [0.4, "Long ", 5.0, "never"],
                [2.0, "never"],
                [],
            ])
            RECORDER.add({"k": "LLMContext", "messages": messages, "tools": bool(tools)})
            task = asyncio.create_task(service.process_frame(F.LLMContextFrame(context), DOWN))
            await asyncio.sleep(1.0)
            if not task.done():
                # As FrameProcessor does: the frame in progress is cancelled, then the interruption is handled.
                RECORDER.add({"k": "ProcessInterruption"})
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                await service.process_frame(F.InterruptionFrame(), DOWN)
        return {"name": service.name, "class": "MistralLLMService", "settings": settings_of(service), "metrics": start["enable_metrics"], "initial": start["report_only_initial_ttfb"]}

    return run_case(body)


# Text to speech


class AcmeTTSService(TTSService):
    def can_generate_metrics(self):
        return True

    @traced_tts
    async def run_tts(self, text, context_id):
        """The provider takes 0.2 s for the first audio and speaks a second for every text."""

        async def answer():
            await asyncio.sleep(0.2)
            await self.append_to_audio_context(context_id, F.TTSAudioRawFrame(bytes([0, 1]) * 1600, 16000, 1))
            await asyncio.sleep(0.1)

        self.create_task(answer(), "answer")
        await self.start_tts_usage_metrics(text)
        yield None


def tts_case(seed: int) -> dict:
    rng = random.Random(2000 + seed)

    async def body(loop):
        service = AcmeTTSService(
            sample_rate=16000, push_start_frame=True, push_stop_frames=True, stop_frame_timeout_s=0.5,
            settings=TTSSettings(model=rng.choice(["sonic", None]), voice=rng.choice(["ann", None]), language=Language.EN, extra={"speed": 1.5}),
        )
        start = await prepare(service, loop)
        for _ in range(rng.randint(1, 3)):
            await service.process_frame(F.LLMFullResponseStartFrame(), DOWN)
            for piece in rng.choice([["Hello there. ", "How are you?"], ["One."], ["Hé là. Oui! ", "Non? "], []]):
                await service.process_frame(F.LLMTextFrame(piece), DOWN)
            await service.process_frame(F.LLMFullResponseEndFrame(), DOWN)
            if rng.random() < 0.3:
                await asyncio.sleep(0.25)
                RECORDER.add({"k": "ProcessInterruption"})
                await service.process_frame(F.InterruptionFrame(), DOWN)
            await asyncio.sleep(3)
        return {"name": service.name, "class": "AcmeTTSService", "settings": settings_of(service), "metrics": True, "initial": start.get("report_only_initial_ttfb", False)}

    return run_case(body)


# Realtime


@traced_realtime_llm
class GrokRealtimeLLMService(FrameProcessor):
    _model_name = "grok-voice"
    _tracing_enabled = True

    async def setup(self, setup):
        await super().setup(setup)
        self._tracing_context = setup.tracing_context

    async def start_llm_usage_metrics(self, tokens):
        # What FrameProcessor does when usage metrics are on.
        await self.push_frame(F.MetricsFrame(data=[LLMUsageMetricsData(processor=self.name, value=tokens)]))


REALTIME = [
    "start", "start", "end", "end", "interrupt", "vad_stop", "vad_stop", "vad_start", "user_stop", "user_start", "proposed", "text", "text",
    "tts_text", "audio", "ttfb", "other_ttfb", "usage", "usage", "heard", "heard", "call", "result", "result", "partial", "cancel_call", "turn", "no_turn", "close",
]


def realtime_case(seed: int) -> dict:
    rng = random.Random(3000 + seed)

    async def body(loop):
        service = GrokRealtimeLLMService()
        await prepare(service, loop)
        # Its frames come out of nowhere here, so pushing must not need a neighbour.
        calls = 0
        push = service.push_frame
        for _ in range(rng.randint(6, 30)):
            await asyncio.sleep(rng.choice([0, 0, 0.1, 0.4, 0.4, 2.1]))
            now = time.time()
            call = str(rng.randint(1, max(calls, 1)))
            match rng.choice(REALTIME):
                case "start":
                    await push(F.LLMFullResponseStartFrame())
                case "end":
                    await push(F.LLMFullResponseEndFrame())
                case "interrupt":
                    await push(F.InterruptionFrame())
                case "vad_stop":
                    await push(F.VADUserStoppedSpeakingFrame(stop_secs=0.2, timestamp=now))
                case "vad_start":
                    await push(F.VADUserStartedSpeakingFrame(start_secs=0.2, timestamp=now))
                case "user_stop":
                    await push(F.UserStoppedSpeakingFrame())
                case "user_start":
                    await push(F.UserStartedSpeakingFrame())
                case "proposed":
                    await push(F.ProposedUserStartedSpeakingFrame())
                case "text":
                    await push(F.LLMTextFrame(rng.choice(["Hi ", "there.", ""])))
                case "tts_text":
                    frame = F.TTSTextFrame(rng.choice(["Well", "now.", " "]), rng.choice([F.TextType.WORD, F.TextType.SENTENCE]))
                    frame.includes_inter_frame_spaces = rng.random() < 0.3
                    await push(frame)
                case "audio":
                    await push(F.TTSAudioRawFrame(b"\0\0", 16000, 1))
                case "ttfb":
                    await push(F.MetricsFrame(data=[TTFBMetricsData(processor=service.name, value=rng.choice([0.25, 0.5]))]))
                case "other_ttfb":
                    await push(F.MetricsFrame(data=[TTFBMetricsData(processor="other", value=9.0)]))
                case "usage":
                    a, b = rng.randint(1, 20), rng.randint(1, 20)
                    await service.start_llm_usage_metrics(LLMTokenUsage(prompt_tokens=a, completion_tokens=b, total_tokens=a + b, cache_read_input_tokens=rng.choice([None, 2]), input_audio_tokens=rng.choice([None, 0, 6])))
                case "heard":
                    await push(F.TranscriptionFrame(rng.choice(["What time ", "is it?", ""]), "", ""), UP)
                case "call":
                    calls += 1
                    arguments = rng.choice([{"city": "Köln"}, {}, {"n": [1, 2.5, None]}, {"city": "x"}, {"a": {}}, {"long": "é" * 334}])
                    await push(F.FunctionCallInProgressFrame("weather", str(calls), arguments))
                case "result":
                    await push(F.FunctionCallResultFrame("weather", call, {}, rng.choice(["sunny", {"ok": True, "n": 1.0}, None]), error=rng.choice([None, "bad city"])))
                case "partial":
                    await push(F.FunctionCallResultFrame("weather", call, {}, "soon", properties=F.FunctionCallResultProperties(is_final=False)))
                case "cancel_call":
                    await push(F.FunctionCallCancelFrame("weather", call))
                case "turn":
                    name = f"turn{rng.randint(1, 9)}"
                    service._tracing_context.set_turn_context(parent(name))
                    RECORDER.add({"k": "Turn", "turn": name})
                case "no_turn":
                    service._tracing_context.set_turn_context(None)
                    RECORDER.add({"k": "Turn", "turn": None})
                case "close":
                    if rng.random() < 0.3:
                        await push(rng.choice([F.EndFrame, F.CancelFrame])())
        await asyncio.sleep(3)
        await push(F.EndFrame())
        return {"name": service.name, "class": "GrokRealtimeLLMService", "settings": {"model": "grok-voice"}, "metrics": True, "initial": False}

    return run_case(body)


# llm_setup


class Setup:
    _tracing_enabled = True

    def __init__(self, **fields):
        self.__dict__.update(fields)
        self._tracing_context = TracingContext()
        self._tracing_context.set_conversation_context(parent("conversation"), "c")


class GeminiLiveLLMService(Setup):
    @traced_gemini_live(operation="llm_setup")
    async def ready(self):
        pass


class OpenAIRealtimeLLMService(Setup):
    @traced_openai_realtime(operation="llm_setup")
    async def created(self):
        pass


def setup_cases() -> dict:
    from pipecat.services.google.gemini_live.llm import GeminiLiveLLMSettings, GeminiModalities, GeminiVADParams
    from pipecat.services.openai.realtime import events
    from google.genai.types import StartSensitivity

    long = "é" * 600
    gemini = GeminiLiveLLMSettings(
        model="models/gemini-live", voice="Puck", language=Language.EN_US, modalities=GeminiModalities.AUDIO, temperature=0.5,
        vad=GeminiVADParams(disabled=False, start_sensitivity=StartSensitivity.START_SENSITIVITY_HIGH), system_instruction=long,
    )
    out = {}

    async def run(name, service, method):
        service.settings = getattr(service, "_settings", None)
        await getattr(service, method)()
        out[name] = {"spans": spans()}

    asyncio.run(run("gemini", GeminiLiveLLMService(_settings=gemini, _voice_id="Puck", _language_code="en-US", _tools=TOOLS), "ready"))
    out["gemini"]["settings"] = {
        k: ({"disabled": v.disabled, "start_sensitivity": v.start_sensitivity.value} if k == "vad" else str(v) if isinstance(v, str) else v)
        for k, v in gemini.given_fields().items() if k == "vad" or isinstance(v, (str, int, float, bool))
    }
    for name, properties in {
        "openai": events.SessionProperties(
            model="gpt-realtime", instructions=long, tools=[{"type": "function", "name": "weather", "parameters": {}}], max_output_tokens=100,
        ),
        "openai_bare": events.SessionProperties(instructions="hi"),
    }.items():
        asyncio.run(run(name, OpenAIRealtimeLLMService(_model_name="gpt-realtime", _session_properties=properties), "created"))
        out[name]["session"] = json.loads(json.dumps(properties.model_dump(), default=str))
    # Azure's Voice Live and older sessions keep turn detection at the top.
    old = {"instructions": "hi", "turn_detection": {"type": "server_vad", "threshold": 0.5, "nested": {}}, "tools": [{"function": {"name": "f"}}, {"name": "g"}], "temperature": 0.8}

    class Old:
        def model_dump(self):
            return old

    asyncio.run(run("openai_old", OpenAIRealtimeLLMService(_model_name="gpt-realtime", _session_properties=Old()), "created"))
    out["openai_old"]["session"] = old
    return out


# The rest


def otlp() -> dict:
    """Spans with every kind of attribute, and upstream's encoding of them. MessageToDict has ids in base64."""
    tracer, turn = trace.get_tracer("pipecat"), trace.get_tracer("pipecat.turn")
    root = turn.start_span("conversation", start_time=1_700_000_000_000_000_000)
    child = tracer.start_span("stt", context=trace.set_span_in_context(root), start_time=1_700_000_000_500_000_000)
    child.set_attributes({"text": "é\"\n", "int": -5, "big": 2**53 + 1, "float": 0.1, "whole": 1.0, "yes": True, "no": False, "empty": ""})
    failed = tracer.start_span("llm", context=trace.set_span_in_context(root), start_time=1_700_000_001_000_000_000)
    failed.add_event("exception", {"exception.message": "boom"}, timestamp=1_700_000_001_250_000_000)
    failed.set_status(trace.Status(trace.StatusCode.ERROR, "boom"))
    child.end(1_700_000_002_000_000_000)
    failed.end(1_700_000_002_500_000_000)
    root.end(1_700_000_003_000_000_000)
    finished = EXPORTER.get_finished_spans()
    EXPORTER.clear()
    encoded = MessageToDict(encode_spans(finished))
    for scope in encoded["resourceSpans"][0]["scopeSpans"]:
        for s in scope["spans"]:
            import base64

            for key in ("traceId", "spanId", "parentSpanId"):
                if key in s:
                    s[key] = base64.b64decode(s[key]).hex()
            s["kind"] = trace.SpanKind.INTERNAL.value + 1
            if s["status"]:
                s["status"]["code"] = 2
    return encoded


def env_headers() -> list:
    texts = ["", "api-key=abc", "Authorization=Basic%20Zm9v,X-Two=2", " a = b , c=d=e,,", "bad", "a=1,a=2", "=x"]
    return [[t, sorted(parse_env_headers(t, liberal=True).items())] for t in texts]


def s3() -> list:
    fixed = datetime.datetime(2026, 1, 31, 9, 30, 5, tzinfo=datetime.timezone.utc)
    botocore.auth.get_current_datetime = lambda *a, **k: fixed
    cases = []
    for bucket, region, endpoint, token in [
        ("recs", "us-east-1", None, None), ("recs", "eu-west-1", None, "tok/en=="), ("my.recs", "eu-west-1", None, None), ("Recs_x", "us-east-1", None, None),
        ("recs", "cn-north-1", None, None), ("recs", "eu-west-1", "https://s3.example.test", "tok"), ("recs", "eu-west-1", "http://127.0.0.1:9000", None),
        ("recs", "auto", "https://acct.example.test/base/", None),
    ]:
        client = botocore.session.get_session().create_client(
            "s3", region_name=region, endpoint_url=endpoint, aws_access_key_id="id", aws_secret_access_key="secret", aws_session_token=token,
            config=Config(request_checksum_calculation="when_required", response_checksum_validation="when_required"),
        )
        sent = []

        class Raw:
            def stream(self, *a, **k):
                yield b"<X><UploadId>u</UploadId></X>"

        def answer(request, **kwargs):
            body = request.body
            body = body if isinstance(body, bytes) else body.read() if body else b""
            keep = ("content-type", "x-amz-content-sha256", "x-amz-date", "x-amz-security-token", "authorization")
            headers = {k.lower(): v.decode() if isinstance(v, bytes) else v for k, v in request.headers.items()}
            sent.append([request.method, request.url, {k: headers[k] for k in keep if k in headers}, body.decode()])
            return AWSResponse(request.url, 200, {"ETag": '"e"'}, Raw())

        client.meta.events.register("before-send", answer)
        key = "calls/a b/é~x.wav"
        client.create_multipart_upload(Bucket=bucket, Key=key, ContentType="audio/wav")
        client.upload_part(Bucket=bucket, Key=key, UploadId="u/+=", PartNumber=2, Body=b"abc")
        parts = [{"PartNumber": 1, "ETag": '"e&<1>"'}, {"PartNumber": 2, "ETag": '"f"'}]
        client.complete_multipart_upload(Bucket=bucket, Key=key, UploadId="u/+=", MultipartUpload={"Parts": parts})
        client.put_object(Bucket=bucket, Key=key, ContentType="audio/wav", Body=b"abc")
        client.abort_multipart_upload(Bucket=bucket, Key=key, UploadId="u/+=")
        cases.append({"bucket": bucket, "region": region, "endpoint": endpoint, "token": token, "requests": sent})
    return cases


def env() -> dict:
    values = [None, "", "1", " TRUE ", "yes", "y", "On", "0", "false", "No", "n", "OFF", "maybe", "it's", "2", " "]
    truthy, modes = [], []
    for v in values + ["full", "Full ", "off", "none"]:
        for name, out, read in (("PIPECAT_X", truthy, lambda: env_truthy("PIPECAT_X", True)), ("PIPECAT_LOG_LLM_CONTEXT", modes, lambda: _llm_context_log_mode_from_env().value)):
            os.environ.pop(name, None)
            if v is not None:
                os.environ[name] = v
            try:
                out.append([v, read(), None])
            except InvalidEnvVarValueError as e:
                out.append([v, None, str(e)])
            os.environ.pop(name, None)
    return {"truthy": truthy, "modes": modes}


def write(name: str, value):
    OUT.mkdir(parents=True, exist_ok=True)
    text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    (OUT / f"{name}.json").write_text(text + "\n")
    print(name, len(text))


if __name__ == "__main__":
    names = [
        "AWSBedrockLLMService", "AWSNovaSonicLLMService", "AzureLLMService", "AzureRealtimeLLMService", "AzureVoiceLiveLLMService", "GoogleLLMService",
        "GoogleVertexLLMService", "GeminiLiveLLMService", "GeminiLiveVertexLLMService", "OpenAIRealtimeLLMService", "GrokLLMService", "GrokRealtimeLLMService",
        "InworldRealtimeLLMService", "MistralLLMService", "UltravoxRealtimeLLMService", "OpenAILLMService", "AnthropicLLMService", "GroqLLMService", "Custom", "LLMService",
    ]
    write("parts", {
        "providers": [[n, _get_provider_name_from_service_name(n)] for n in names], "setup": setup_cases(), "otlp": otlp(), "headers": env_headers(),
        "s3": s3(), "env": env(),
    })
    write("stt", [stt_case(i) for i in range(60)])
    write("llm", [llm_case(i) for i in range(25)])
    write("tts", [tts_case(i) for i in range(20)])
    write("realtime", [realtime_case(i) for i in range(75)])
