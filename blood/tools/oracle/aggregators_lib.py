"""Runs scripted frames through upstream's paired context aggregators in virtual time and logs what they do.

A log is lines of
  case|{config}          a new conversation
  >ms|where|[frames]     frames given at once to the user half (`head`), to the assistant half from below (`tail`), or
                         pushed by the service between them (`down`, `up`)
  <ms|who way|text       what the user (u) or assistant (a) half pushed down (d) or up (u), or reported (e)
  =[messages]            the context at the end
A half passing on what the other half made is left out: it races with the system frames that follow.
Frames are [class, fields] with fields as on upstream's JSON bus. Logged ones leave out empty and false fields, and
hold `count:crc32` for a context. `interruptible` is there only if it is false.
"""

import asyncio
import dataclasses
import json
import os
import zlib

from turns_controller import ScriptedAnalyzer, make_start, make_stop
from turns_lib import WALL_BASE, settle

import pipecat.frames.frames as f
import pipecat.processors.aggregators.llm_response_universal as universal
from pipecat.adapters.llm.schemas.function_schema import FunctionSchema
from pipecat.adapters.llm.schemas.tools_schema import ToolsSchema
from pipecat.audio.turn.smart_turn import local_smart_turn_v3
from pipecat.audio.vad.vad_analyzer import VADAnalyzer, VADState
from pipecat.bus.serializers.json import JSONMessageSerializer
from pipecat.clocks.system_clock import SystemClock
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.frame_processor import (
    FrameDirection,
    FrameProcessor,
    FrameProcessorSetup,
)
from pipecat.turns import user_mute as um
from pipecat.turns.empty_user_turn import EmptyUserTurnConfig
from pipecat.turns.user_turn_strategies import (
    EagerUserTurnStrategies,
    ExternalUserTurnStrategies,
    MergeMode,
    StrategyMode,
    UserTurnStrategies,
    UserTurnStrategiesParams,
)
from pipecat.utils.asyncio.task_manager import TaskManager, TaskManagerParams

DOWN, UP = FrameDirection.DOWNSTREAM, FrameDirection.UPSTREAM
CODEC = JSONMessageSerializer()
FULL = "FULL" in os.environ
SKIPPED = {
    "id", "name", "pts", "broadcast_sibling_id", "transport_source", "transport_destination", "metadata",
    "context_updated", "request_id", "turn_params", "context_frame_id", "delta",
}


async def inline(fn, *args, **kwargs):
    return fn(*args, **kwargs)


asyncio.to_thread = inline
# The default analyzer runs its model outside of virtual time.
local_smart_turn_v3.LocalSmartTurnAnalyzerV3 = ScriptedAnalyzer


def dumps(value):
    return json.dumps(value, separators=(",", ":"))


@dataclasses.dataclass
class DeferredFunctionCallResultFrame(f.SystemFrame):
    """Stands for calling a request's `result_callback`, which the port does with a frame."""

    tool_call_id: str = ""


def tool(name):
    return FunctionSchema(name=name, description=f"Does {name}", properties={}, required=[])


def last_request_result(seen, fails):
    """The answer to the summary request last seen, or one that nobody asked for."""
    if not seen:
        return f.LLMContextSummaryResultFrame(
            request_id="none", summary="" if fails else "They talked.", last_summarized_index=0,
            error="no" if fails else None,
        )
    r, count = seen[-1]
    last = count - 1 - r.min_messages_to_keep
    return f.LLMContextSummaryResultFrame(
        request_id=r.request_id, summary="" if fails else "They talked.", last_summarized_index=-1 if fails else last,
        error="no" if fails else None,
    )


def frame_of(spec, assistant=None, requests=(), service=None):
    """Build a frame from its [class, fields]. Classes in lower case stand for what the bus can't carry."""
    name, given = spec
    given = dict(given)
    if name == "transform":
        way, arg = given["way"], given.get("arg")
        fn = {
            "keep": lambda m: m,
            "keep_last": lambda m: m[-arg:] if arg else [],
            "drop_role": lambda m: [x for x in m if not isinstance(x, dict) or x.get("role") != arg],
            "replace": lambda m: arg,
        }[way]
        return f.LLMMessagesTransformFrame(transform=fn, run_llm=given.get("run_llm"))
    if name == "summary":
        return last_request_result(requests, given["fails"])
    if name == "verdict":
        return f.UserTurnCompletionFrame(kind=given["kind"], context_frame_id=service.asked)
    if name == "tools":
        return f.LLMSetToolsFrame(tools=ToolsSchema(standard_tools=[tool(t) for t in given["names"]]))
    if name in ("metadata", "stt"):
        strategies = {
            None: None,
            "external": ExternalUserTurnStrategies(),
            "quiet": ExternalUserTurnStrategies(enable_interruptions=False),
            "eager": EagerUserTurnStrategies(),
        }[given.get("strategies")]
        if name == "stt":
            return f.STTMetadataFrame(service_name="stt", ttfs_p99_latency=0.35, user_turn_strategies=strategies)
        return f.LLMServiceMetadataFrame(
            service_name="llm", kind=f.LLMServiceKind(given["kind"]), user_turn_strategies=strategies
        )
    if name == "pause":
        cls = f.FrameProcessorPauseUrgentFrame if given["on"] else f.FrameProcessorResumeUrgentFrame
        return cls(processor=assistant)
    if name == "image":
        frame = f.UserImageRawFrame(
            image=b"abc", size=(2, 1), format="image/png", user_id="u", text=given.get("text"),
            append_to_context=given.get("append"), run_llm=given.get("run_llm"),
        )
        if "call" in given:
            async def fetched(_):
                await assistant.push_frame(DeferredFunctionCallResultFrame(given["call"]), UP)

            frame.request = f.UserImageRequestFrame(user_id="u", tool_call_id=given["call"], result_callback=fetched)
        return frame
    cls = getattr(f, name)
    fields = {k: CODEC._deserialize_value(v) for k, v in given.items()}
    late = {k: fields.pop(k) for k in list(fields) if not cls.__dataclass_fields__[k].init}
    if name == "FunctionCallsStartedFrame":
        fields["function_calls"] = [
            f.FunctionCallFromLLM(function_name=n, tool_call_id=i, arguments={}, context=None)
            for n, i in fields["function_calls"]
        ]
    frame = cls(**fields)
    for k, v in late.items():
        setattr(frame, k, v)
    return frame


def compact(value):
    if isinstance(value, dict):
        if value.get("__type__", "").endswith(".LLMContext"):
            data = value["__data__"]
            return data if FULL else f"{len(data['messages'])}:{zlib.crc32(dumps(data).encode()):08x}"
        return {k: compact(v) for k, v in value.items()}
    if isinstance(value, list):
        return [compact(v) for v in value]
    if isinstance(value, float):
        return round(value, 6)  # The virtual clock adds up floats.
    return value


def show(frame):
    if isinstance(frame, f.StartFrame):
        return "StartFrame {}"
    data = CODEC._serialize_value(frame)["__data__"]
    skip = SKIPPED | ({"timestamp"} if type(frame).__name__.startswith("VAD") else set())
    out = {k: compact(v) for k, v in data.items() if k not in skip and v is not False and v not in (None, "", [], {})}
    out.pop("interruptible", None)
    if not frame.interruptible:
        out["interruptible"] = False
    return f"{type(frame).__name__} {dumps(out)}"


class Ears(VADAnalyzer):
    """Hears speech in audio that starts with a byte other than 0."""

    def __init__(self):
        super().__init__(sample_rate=16000)

    def num_frames_required(self):
        return 1

    def voice_confidence(self, buffer):
        return 1.0

    async def analyze_audio(self, buffer):
        return VADState.SPEAKING if buffer[0] else VADState.QUIET


class End(FrameProcessor):
    async def queue_frame(self, frame, direction=DOWN, callback=None):
        pass


class Service(FrameProcessor):
    """Forwards everything but contexts, as an LLM service does."""

    # The context frame that started the last inference.
    asked = None

    async def process_frame(self, frame, direction):
        await super().process_frame(frame, direction)
        if isinstance(frame, f.LLMContextFrame):
            self.asked = frame.id
        else:
            await self.push_frame(frame, direction)


MUTES = {
    "always": um.AlwaysUserMuteStrategy,
    "first": um.FirstSpeechUserMuteStrategy,
    "call": um.FunctionCallUserMuteStrategy,
    "until": um.MuteUntilFirstBotCompleteUserMuteStrategy,
}


def make_pair(config, context):
    strategies = None
    if config.get("start"):
        strategies = UserTurnStrategies(
            start=[make_start(s) for s in config["start"].split(",")],
            stop=[make_stop(s, None) for s in config["stop"].split(",")],
        )
    empty = config.get("empty")
    start_mode, stop_mode = config.get("modes", "first,all").split(",")
    extends = config.get("extends", "")
    user_params = universal.LLMUserAggregatorParams(
        user_turn_strategies=strategies,
        user_turn_strategies_params=UserTurnStrategiesParams(
            start_mode=StrategyMode(start_mode), stop_mode=StrategyMode(stop_mode),
            start_merge_mode=MergeMode.EXTEND if "start" in extends else MergeMode.REPLACE,
            stop_merge_mode=MergeMode.EXTEND if "stop" in extends else MergeMode.REPLACE,
        ),
        vad_analyzer=Ears() if config.get("vad") else None,
        audio_idle_timeout=config.get("audio_idle", 1.0),
        user_mute_strategies=[MUTES[m]() for m in config.get("mutes", [])],
        user_turn_stop_timeout=config.get("stop_timeout", 5.0),
        user_idle_timeout=config.get("idle", 0),
        user_waiting_timeout=config.get("waiting", 0),
        user_idle_on_client_connected=config.get("connect", False),
        empty_user_turn=EmptyUserTurnConfig(**empty) if empty is not None else None,
    )
    assistant_params = universal.LLMAssistantAggregatorParams()
    if "summarize_at" in config:
        assistant_params.enable_auto_context_summarization = True
        assistant_params.auto_context_summarization_config = universal.LLMAutoContextSummarizationConfig(
            max_unsummarized_messages=config["summarize_at"]
        )
    return universal.LLMContextAggregatorPair(
        context, user_params=user_params, assistant_params=assistant_params,
        add_tool_change_messages=config.get("announce"), realtime_service_mode=config.get("realtime"),
    )


def signals(message):
    return CODEC._serialize_value(getattr(message, "perception", None))


async def run_case(loop, config, steps, tail_s=30):
    """Play `steps`, each (ms, where, [frame specs]), and return the log."""
    lines = []
    ms = lambda: round(loop.now * 1000)
    universal.time_now_iso8601 = lambda: iso(loop)
    context = LLMContext(messages=[dict(m) for m in config.get("messages", [])])
    user, assistant = make_pair(config, context)
    service = Service()
    chain = [End(), user, service, assistant, End()]
    manager = TaskManager()
    manager.setup(TaskManagerParams(loop=loop))
    for a, b in zip(chain, chain[1:]):
        a.link(b)
    for p in chain:
        await p.setup(FrameProcessorSetup(
            clock=SystemClock(), task_manager=manager, pipeline_worker=None,
            enable_expressive_conversation=config.get("expressive", False),
        ))

    by, requests = {}, []

    def watch(p, who):
        push = p.push_frame
        if who == "a":
            outer = p.push_frame

            async def push(frame, direction=DOWN):
                if isinstance(frame, f.LLMContextSummaryRequestFrame):
                    requests.append((frame, len(frame.context.messages)))
                await outer(frame, direction)

        async def push_frame(frame, direction=DOWN):
            if by.setdefault(frame.id, who) not in (who, "script"):
                return await push(frame, direction)
            lines.append(f"<{ms()}|{who} {'d' if direction == DOWN else 'u'}|{show(frame)}")
            await push(frame, direction)

        p.push_frame = push_frame
        for event in list(p._event_handlers):
            name = event.removeprefix("on_")
            if name.startswith(("before_", "after_", "error")) or "frame" in name:
                continue

            async def handler(_, *args, name=name):
                shown = []
                for a in args:
                    if a is None or type(a).__name__.endswith("Strategy"):
                        shown.append(type(a).__name__ if a else None)
                    elif dataclasses.is_dataclass(a):
                        shown.append({
                            k: CODEC._serialize_value(v) for k, v in vars(a).items() if v not in (None, "", [], False)
                        })
                    else:
                        shown.append(type(a).__name__)
                lines.append(f"<{ms()}|{who} e|{name} {dumps(shown)}")

            p._event_handlers[event].is_sync = True
            p.add_event_handler(event, handler)

    watch(user, "u")
    watch(assistant, "a")

    async def rest():
        for _ in range(8):
            await settle()

    start = f.StartFrame()
    by[start.id] = "script"
    await user.queue_frame(start, DOWN)
    await rest()
    for at, where, specs in steps:
        await asyncio.sleep(at / 1000 - loop.now)
        await rest()
        lines.append(f">{at}|{where}|{dumps(specs)}")
        for spec in specs:
            frame = frame_of(spec, assistant, requests, service)
            by[frame.id] = "script"
            if where == "head":
                await user.queue_frame(frame, DOWN)
            elif where == "tail":
                await assistant.queue_frame(frame, UP)
            else:
                await service.push_frame(frame, DOWN if where == "down" else UP)
        await rest()
    if steps[-1][2][-1][0] != "CancelFrame":
        await asyncio.sleep(tail_s)
        await rest()
    lines.append("=" + dumps(CODEC._serialize_value(context)["__data__"]["messages"]))
    for p in chain:
        await p.cleanup()
    return ["case|" + dumps(config)] + lines


def iso(loop):
    from datetime import datetime, timezone

    return datetime.fromtimestamp(WALL_BASE + round(loop.now * 1000) / 1000, timezone.utc).isoformat(timespec="milliseconds")


__all__ = ["ScriptedAnalyzer", "run_case"]
