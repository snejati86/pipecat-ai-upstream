#!/usr/bin/env python3
"""Records what upstream's JSONMessageSerializer writes for every bus message and every frame.

Usage: python tools/oracle/workers_wire.py > testdata/workers/wire.jsonl
(a Python with upstream pipecat installed). `pipecat/workers/serializer_tests.blood` reads every line and writes it
again: the bytes must not change. Each class appears with its defaults and with every field that Blood can hold set.
"""

import dataclasses
import re
import sys
import warnings
from pathlib import Path

from loguru import logger

sys.path.append(str(Path(__file__).resolve().parent.parent))

logger.remove()
warnings.simplefilter("ignore")

import pipecat.bus.messages as M
import pipecat.bus.ui.messages as U
import pipecat.frames.frames as F
import pipecat.metrics.metrics as X
from external_frames import EXTERNAL
from pipecat.adapters.llm.schemas.function_schema import FunctionSchema
from external_frames import EXTERNAL
from pipecat.adapters.llm.schemas.tools_schema import AdapterType, ToolsSchema
from pipecat.audio.dtmf.types import KeypadEntry
from pipecat.audio.vad.vad_analyzer import VADParams
from pipecat.bus.serializers.json import JSONMessageSerializer
from pipecat.expressive.perception import PerceptionCapabilities, PerceptionSignal, PerceptionTerm
from pipecat.pipeline.job_context import JobStatus
from pipecat.processors.aggregators.llm_context import LLMContext, LLMSpecificMessage
from pipecat.processors.frame_processor import FrameDirection
from pipecat.processors.frameworks.rtvi import frames as rtvi
from pipecat.processors.frameworks.rtvi import models
from pipecat.processors.frameworks.rtvi.observer import RTVIFunctionCallReportLevel
from pipecat.registry.types import WorkerRegistryEntry
from pipecat.services.google.frames import LLMSearchOrigin, LLMSearchResult
from pipecat.transcriptions.language import Language
from pipecat.turns.user_turn_strategies import EagerUserTurnStrategies, ExternalUserTurnStrategies
from pipecat.utils.errors import ErrorCategory
from pipecat.utils.text.base_text_aggregator import TextType

serializer = JSONMessageSerializer()
MESSY = 'say "h\u00e9llo"\n\t\\ \U0001f600 \x7f\x01/'
DICT = {"n": 1, "f": 1.5, "whole": 2.0, "s": MESSY, "l": [1, None, True, {"k": []}], "e": {}}
MESSAGES = [
    {"role": "user", "content": MESSY},
    LLMSpecificMessage(llm="google", message={"parts": [{"text": "x"}]}),
    {"role": "assistant", "tool_calls": [{"id": "c1", "function": {"name": "f", "arguments": "{}"}}]},
]
TOOLS = ToolsSchema(
    standard_tools=[
        FunctionSchema("weather", "Get it", {"city": {"type": "string"}}, ["city"]),
        FunctionSchema("now", "", {}, []),
    ],
    custom_tools={AdapterType.GEMINI: [{"google_search": {}}], AdapterType.OPENAI: [DICT]},
)
METRICS = [
    X.TTFBMetricsData(processor="p", value=1.0),
    X.TTFBMetricsData(processor="p", model="m", value=0.123),
    X.ProcessingMetricsData(processor="p", value=0.5),
    X.TextAggregationMetricsData(processor="p", value=2.25),
    X.TTSUsageMetricsData(processor="p", model="m", value=12),
    X.LLMUsageMetricsData(
        processor="p", model="m", value=X.LLMTokenUsage(prompt_tokens=1, completion_tokens=2, total_tokens=3)
    ),
    X.LLMUsageMetricsData(
        processor="p",
        value=X.LLMTokenUsage(
            prompt_tokens=1, completion_tokens=2, total_tokens=3, cache_read_input_tokens=0,
            cache_creation_input_tokens=5, reasoning_tokens=6,
            input_audio_tokens=7, output_audio_tokens=0, cache_read_input_audio_tokens=8,
        ),
    ),
    X.STTUsageMetricsData(processor="p", model="m", value=X.STTUsage(audio_seconds=1.5)),
    X.TTFAMetricsData(processor="p", ttfa=0.5, ttfb=0.25, leading_silence=0.25),
    X.TTFATMetricsData(processor="p", model="m", ttfat=0.75, ttfb=0.5, thinking_time=0.25),
    X.TurnMetricsData(processor="p", is_complete=True, probability=0.75, e2e_processing_time_ms=12.0),
]
# What to put in fields whose type alone does not say.
SPECIAL = {
    "size": (640, 480),
    "text_type": TextType.SENTENCE,
    "speaker": F.TranscriptionSpeaker("A", 2),
    "language": Language.ES_MX,
    "context": LLMContext(messages=MESSAGES, tools=TOOLS, tool_choice="auto"),
    "messages": [{"role": "user", "content": "hi"}],
    "message": {"type": "x", "value": [1.0]},
    "tools": TOOLS,
    "tool_choice": "required",
    "properties": F.FunctionCallResultProperties(run_llm=False, is_final=False),
    "button": KeypadEntry.POUND,
    "buttons": [KeypadEntry.ONE, KeypadEntry.STAR],
    "category": ErrorCategory.RATE_LIMIT,
    "data": METRICS,
    "vad_params": VADParams(confidence=1.0, start_secs=0.25),
    "params": VADParams(stop_secs=0.8),
    "type": "url",
    "kind": F.LLMServiceKind.AUDIO_INPUT,
    "perception": [
        PerceptionSignal("tone", [("frustrated", 0.86), ("neutral", 1.0)]), PerceptionSignal("speech_rate", value=3.0),
    ],
    "result": DICT, "arguments": DICT, "settings": DICT, "custom_options": DICT, "signature": "sig",
    "reason": "because",
    "user_turn_strategies": ExternalUserTurnStrategies(enable_interruptions=False),
}
SKIP = {
    "id", "name", "metadata", "num_frames", "processor", "service", "exception", "tracing_context", "request",
    "transform", "result_callback", "event", "realtime_patch", "turn_params", "config",
    "delta", "expression",
}


def client_message():
    frame = rtvi.RTVIClientMessageFrame("m1", "ask", DICT)
    frame.id = 0
    frame.name = "RTVIClientMessageFrame#0"
    return frame


# The same for one class alone.
SPECIAL_IN = {
    ("RTVIClientMessageFrame", "type"): "ask", ("RTVIClientMessageFrame", "data"): DICT,
    ("RTVIServerMessageFrame", "data"): DICT, ("RTVIServerResponseFrame", "data"): DICT,
    ("RTVIFlowNodeEnteredFrame", "data"): models.FlowNodeEnteredMessageData(
        node="n", previous_node=None, function="f", metadata=DICT, function_metadata=None, parent="p"),
    ("RTVIUIJobGroupFrame", "data"): models.UIJobGroupStartedData(
        kind="group_started", job_id="j", workers=["w"], label=None, cancellable=False, at=17),
    ("RTVIConfigureObserverFrame", "function_call_report_level"): {
        "*": RTVIFunctionCallReportLevel.NONE, "f": RTVIFunctionCallReportLevel.FULL},
    ("RTVIUICommandFrame", "payload"): DICT, ("RTVIUIEventFrame", "payload"): DICT,
    ("RTVIUIEventFrame", "event"): "click", ("RTVIUISnapshotFrame", "tree"): DICT,
    ("LLMSearchResponseFrame", "origins"): [
        LLMSearchOrigin("https://a", "A", [LLMSearchResult("x", [0.5, 1.0])]), LLMSearchOrigin()],
    ("FunctionActionFrame", "action"): DICT, ("FunctionActionFrame", "function"): print,
}


def filled(cls, f):
    n, t = f.name, str(f.type)
    if n == "client_msg":
        return client_message()
    if (cls.__name__, n) in SPECIAL_IN:
        return SPECIAL_IN[cls.__name__, n]
    if n == "function_calls":
        if cls.__name__.startswith("External"):
            return [F.ExternalFunctionCall("f", "c1")]
        return [F.FunctionCallFromLLM("f", "c1", DICT, None)]
    if n == "images":
        image = F.OutputImageRawFrame(image=b"\x01\x02", size=(1, 2), format="RGB")
        image.id = 0
        image.name = "OutputImageRawFrame#0"
        return [image]
    if n == "perception" and "Capabilities" in t:
        return PerceptionCapabilities([PerceptionTerm("tone", "How", ["calm"]), PerceptionTerm("speech_rate")])
    if n == "kind" and cls is not F.LLMServiceMetadataFrame:
        return "short"
    if n == "text_type" and cls.__name__ == "AggregatedTextFrame":
        return "code"
    if n in SPECIAL and not (n == "message" and "str" in t):
        return SPECIAL[n]
    if "bytes" in t:
        return bytes(range(8))
    if "list[str]" in t:
        return ["a", "b"]
    if "str" in t:
        return f"{n} {MESSY}" if n == "text" else f"a {n}"
    if "bool" in t:
        return True
    if "float" in t:
        return 3.0
    if "int" in t:
        return 2 if n == "num_channels" else 7
    raise TypeError(f"{cls.__name__}.{n}: {t}")


def required(f):
    return f.init and f.default is dataclasses.MISSING and f.default_factory is dataclasses.MISSING


count = 0


def build(cls, full):
    """An instance with defaults, or with everything set."""
    global count
    kwargs, later = {}, {}
    for f in dataclasses.fields(cls):
        if f.name in SKIP and f.name in ("id", "name", "metadata", "num_frames"):
            continue
        if f.name == "transform":
            kwargs[f.name] = list
            continue
        if f.name in SKIP and (cls.__name__, f.name) not in SPECIAL_IN:
            if required(f):
                kwargs[f.name] = None
            continue
        needs_button = f.name == "buttons" and "DTMF" in cls.__name__
        if full or required(f) or needs_button:
            v = filled(cls, f)
            if v is None and not required(f):
                continue
            (kwargs if f.init else later)[f.name] = v
    obj = cls(**kwargs)
    for k, v in later.items():
        setattr(obj, k, v)
    count += 1
    obj.id = count
    obj.name = f"{cls.__name__}#{count}"
    return obj


def emit(message):
    sys.stdout.write(serializer.serialize(message).decode() + "\n")


frames = [
    c for c in vars(F).values()
    if isinstance(c, type) and issubclass(c, F.Frame) and c.__module__ == F.__name__
] + EXTERNAL
text = open("pipecat/frames.blood").read()
frames = [c for c in frames if re.search(rf"pub struct {c.__name__} ", text)]
for cls in frames:
    for full in (False, True):
        frame = build(cls, full)
        if full:
            frame.metadata = {"m": MESSY}
        emit(
            M.BusFrameMessage(
                source="a", target="b" if full else None, frame=frame,
                direction=FrameDirection.UPSTREAM if full else FrameDirection.DOWNSTREAM,
                bridge="voice" if full else None,
            )
        )

def frame_message(frame):
    global count
    count += 1
    frame.id = count
    frame.name = f"{type(frame).__name__}#{count}"
    emit(M.BusFrameMessage(source="a", frame=frame, direction=FrameDirection.DOWNSTREAM))


# Every member of the enumerations, and values that need care.
for language in Language:
    frame_message(F.TranscriptionFrame("x", "u", "t", language))
for key in KeypadEntry:
    frame_message(F.OutputDTMFFrame(buttons=[key]))
for category in ErrorCategory:
    frame_message(F.ErrorFrame("x", category=category))
for kind in F.LLMServiceKind:
    frame_message(F.LLMServiceMetadataFrame(service_name="s", kind=kind))
for text_type in TextType:
    frame_message(F.AggregatedTextFrame("x", text_type))
frame_message(F.LLMContextFrame(LLMContext()))
frame_message(F.LLMSetToolsFrame(tools=ToolsSchema(standard_tools=[])))
frame_message(F.STTMetadataFrame("s", 0.5, user_turn_strategies=EagerUserTurnStrategies()))

for data in (
    models.UIJobUpdateData(kind="job_update", job_id="j", worker_name="w", data=DICT, at=1),
    models.UIJobCompletedData(kind="job_completed", job_id="j", worker_name="w", status="failed", response=None, at=2),
    models.UIJobGroupCompletedData(kind="group_completed", job_id="j", at=3),
):
    frame_message(rtvi.RTVIUIJobGroupFrame(data=data))

ENTRY = [WorkerRegistryEntry("w", None, True, False, 12.0), WorkerRegistryEntry("v", "w", False, True, None)]
VALUES = {
    "workers": ENTRY, "status": JobStatus.FAILED, "payload": DICT, "response": DICT, "update": DICT, "data": DICT,
    "args": {"metadata": DICT}, "direction": FrameDirection.UPSTREAM, "at": 1700000000123, "started_at": 1.5,
    "cancellable": False, "append_to_context": False, "flush_id": 9,
}
for module in (M, U):
    for cls in list(vars(module).values()):
        if not (isinstance(cls, type) and issubclass(cls, M.BusMessage) and cls.__module__ == module.__name__):
            continue
        if cls.__name__ in ("BusMessage", "BusFrameMessage", "BusUIDataMessage", "BusLocalMessage",
                            "BusAddWorkerMessage", "BusWorkerLocalErrorMessage"):
            continue
        for full in (False, True):
            kwargs = {}
            for f in dataclasses.fields(cls):
                if not f.init or f.name in ("source", "target"):
                    continue
                if not full and not required(f):
                    continue
                v = VALUES.get(f.name, True if "bool" in str(f.type) else f"a {f.name}")
                if module is U and f.name == "workers":
                    v = ["w", "v"]
                if module is U and f.name == "status":
                    v = "completed"
                kwargs[f.name] = v
            emit(cls(source="a \u00e9", target="b" if full else None, **kwargs))
for status in JobStatus:
    emit(M.BusJobResponseMessage(source="a", job_id="j", status=status))
