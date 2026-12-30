"""Drives an upstream realtime LLM service against a fake server on a virtual clock.

Used by `openai_realtime.py`, `openai_live.py` and `realtime_xai.py`. The service sits between two processors that record what it pushes,
and `websocket_connect` of its module is a fake connection that records what it sends. A step is one of:

    ["server", event]           an event from the provider; "#3" stands for the third id the client made,
                                and "audio:480" for that many bytes of silence
    ["frame", name, fields]     a frame from upstream of the service, or from downstream with a third `"up"`
    ["context", direction]      an `LLMContextFrame` with the conversation's context
    ["say", message]            someone writes a message to the context
    ["written", message, ids]   the user aggregator writes a message and tells the service which items it is
    ["apply"]                   the aggregators make the edits that wait there
    ["result", id, value, how]  a pending function call reports a `final` or `partial` result
    ["wait", ms]
    ["attach"]                  the user aggregator hands over the context
    ["reset"]
    ["close", code, reason]     the server ends the connection
"""

import asyncio
import base64
import copy
import datetime
import json
import sys
import time
import uuid
from types import SimpleNamespace
from unittest.mock import patch

from loguru import logger

logger.remove()


def complain(message):
    """A crash inside upstream would otherwise only look like silence."""
    if message.record["exception"] or "xception" in message:
        print(message, file=sys.stderr)


logger.add(complain, level="WARNING")

from pipecat.clocks.system_clock import SystemClock
from pipecat.frames import frames as F
from pipecat.audio.vad.vad_analyzer import VADParams
from pipecat.adapters.llm.schemas.function_schema import FunctionSchema
from pipecat.adapters.llm.schemas.tools_schema import ToolsSchema
from pipecat.processors.aggregators import async_tool_messages
from pipecat.processors.aggregators.llm_context import LLMContext, NOT_GIVEN
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor, FrameProcessorSetup
from pipecat.services.llm_service import FunctionCallResultProperties
from pipecat.utils.asyncio.task_manager import TaskManager
from websockets.exceptions import ConnectionClosedError, ConnectionClosedOK
from websockets.frames import OK_CLOSE_CODES, Close

EPOCH = 1_700_000_000.0


class VirtualLoop(asyncio.SelectorEventLoop):
    """Time passes only when `pass_time` says so."""

    now = 0.0

    def time(self):
        return self.now


async def settle():
    for _ in range(150):
        await asyncio.sleep(0)


async def pass_time(secs):
    loop = asyncio.get_running_loop()
    until = loop.now + secs
    while True:
        due = [h._when for h in loop._scheduled if not h._cancelled and h._when <= until]
        if not due:
            break
        loop.now = max(loop.now, min(due))
        await settle()
    loop.now = until
    await settle()


class Connection:
    def __init__(self, server, url, headers):
        self.server = server
        self.queue = asyncio.Queue()
        self.ended = None
        server.log.append(["connect", url, sorted(headers.items())])

    async def send(self, text):
        if self.ended:
            raise self.ended
        self.server.sent(json.loads(text))

    async def close(self):
        if not self.ended:
            self.server.log.append(["close"])
        self.queue.put_nowait(None)

    def __aiter__(self):
        return self

    async def __anext__(self):
        message = await self.queue.get()
        if message is None:
            raise StopAsyncIteration
        if isinstance(message, Exception):
            raise message
        return message


class Server:
    def __init__(self, refuse=None):
        self.log = []
        self.ids = {}
        self.connections = []
        self.refuse = refuse

    async def connect(self, uri, additional_headers):
        if self.refuse:
            raise Exception(self.refuse)
        self.connections.append(Connection(self, uri, additional_headers))
        return self.connections[-1]

    def sent(self, event):
        if not str(event.get("event_id")).startswith("rci_"):
            event.pop("event_id", None)
        self.log.append(self.rename(event))

    def rename(self, v):
        """Ids the client made become "#1", "#2" and so on, and pictures and audio their sizes."""
        if isinstance(v, dict):
            return {k: self.rename(x) for k, x in v.items()}
        if isinstance(v, list):
            return [self.rename(x) for x in v]
        if isinstance(v, str) and v.startswith("client-"):
            return self.ids.setdefault(v, f"#{len(self.ids) + 1}")
        if isinstance(v, str) and v.startswith("AAAA"):
            return f"audio:{len(base64.b64decode(v))}"
        if isinstance(v, str) and v.startswith("data:image/jpeg;base64,"):
            return "a picture"
        if isinstance(v, str):
            return v.replace(async_tool_messages.ASYNC_TOOL_INSTRUCTIONS, "<async tools>")
        return v

    def real(self, v):
        if isinstance(v, dict):
            return {k: self.real(x) for k, x in v.items()}
        if isinstance(v, str) and v.startswith("audio:"):
            return base64.b64encode(bytes(int(v[6:]))).decode()
        if isinstance(v, str) and v.startswith("#"):
            return next((k for k, n in self.ids.items() if n == v), v)
        return v

    def receive(self, event):
        self.connections[-1].queue.put_nowait(json.dumps({"event_id": "e", **self.real(event)}))

    def end(self, code, reason):
        c = self.connections[-1]
        close = Close(code, reason)
        c.ended = (ConnectionClosedOK if code in OK_CLOSE_CODES else ConnectionClosedError)(close, close, True)
        c.queue.put_nowait(None if code in (1000, 1001) else c.ended)


class Neighbour(FrameProcessor):
    def __init__(self, world, way):
        super().__init__()
        self.world = world
        self.way = way

    async def queue_frame(self, frame, direction=FrameDirection.DOWNSTREAM, callback=None):
        self.world.pushed(frame, self.way)


def tool(name):
    return FunctionSchema(name=name, description=f"The {name}.", properties={"q": {"type": "string"}}, required=[])


def schema(names):
    return ToolsSchema(standard_tools=[tool(n) for n in names]) if names else NOT_GIVEN


def rounded(x):
    return round(x, 3)


class World:
    """A service between two recording neighbours, and the context they keep."""

    def __init__(self, module):
        self.module = module
        self.log = []
        self.context = LLMContext()
        self.edits = []
        self.pending = {}
        self.server = None

    def describe(self, f):
        """What `openai_realtime/oracle_tests.blood` writes for the same frame."""
        name = type(f).__name__
        item = getattr(f, "llm_provider_item_id", None)
        if isinstance(f, F.TTSTextFrame):
            return [name, f.text, str(f.text_type), f.includes_inter_frame_spaces, f.append_to_context, item]
        if isinstance(f, (F.TranscriptionFrame, F.InterimTranscriptionFrame)):
            return [name, f.text, item, f.timestamp[11:23], f.result is not None]
        if isinstance(f, F.LLMTextFrame):
            return [name, f.text, f.append_to_context, item, f.skip_tts]
        if isinstance(f, (F.LLMFullResponseStartFrame, F.LLMFullResponseEndFrame)):
            return [name, f.skip_tts]
        if isinstance(f, (F.TTSAudioRawFrame, F.SpeechOutputAudioRawFrame)):
            return [name, len(f.audio), f.sample_rate]
        if isinstance(f, F.ErrorFrame):
            return [name, f.error]
        if isinstance(f, F.MetricsFrame):
            return [name] + [self.describe_metric(d) for d in f.data]
        if isinstance(f, F.InputDTMFFrame):
            return [name, f.button.value]
        if isinstance(f, F.FunctionCallInProgressFrame):
            return [name, f.function_name, f.tool_call_id, f.arguments, f.cancel_on_interruption]
        if isinstance(f, F.FunctionCallResultFrame):
            p = f.properties
            return [name, f.tool_call_id, f.result, p.is_final if p else True, p.run_llm if p else None]
        if isinstance(f, F.FunctionCallCancelFrame):
            return [name, f.tool_call_id, f.run_llm]
        if isinstance(f, F.LLMServiceMetadataFrame):
            s = f.user_turn_strategies
            return [name, str(f.kind), None if s is None else s.enable_interruptions]
        if isinstance(f, (F.LLMMessagesAppendFrame, F.LLMMessagesUpdateFrame, F.LLMMessagesTransformFrame)):
            p = f.realtime_patch
            if p is None:
                return [name, f.interruptible, None]
            return [name, f.interruptible, [p.removals, [[i.after, i.messages] for i in p.insertions], p.appends]]
        return [name]

    def describe_metric(self, d):
        value = getattr(d, "value", None)
        if hasattr(value, "prompt_tokens"):
            return {k: v for k, v in value.model_dump().items() if v is not None}
        return [type(d).__name__, rounded(value), d.model]

    def pushed(self, frame, way):
        self.log.append([way, *copy.deepcopy(self.describe(frame))])
        if getattr(frame, "realtime_patch", None) is not None:
            self.edits.append(frame.realtime_patch)
        if way != "down":
            return
        # The assistant aggregator, as far as the context goes.
        c = self.context
        if isinstance(frame, F.FunctionCallInProgressFrame):
            call = {"id": frame.tool_call_id, "function": {"name": frame.function_name, "arguments": json.dumps(frame.arguments, ensure_ascii=False)}, "type": "function"}
            c.add_message({"role": "assistant", "tool_calls": [call]})
            if frame.cancel_on_interruption:
                c.add_message({"role": "tool", "content": "IN_PROGRESS", "tool_call_id": frame.tool_call_id})
            else:
                c.add_message(async_tool_messages.build_started_message(frame.tool_call_id))
        elif isinstance(frame, (F.FunctionCallResultFrame, F.FunctionCallCancelFrame)) and self.placeholder(frame.tool_call_id) is None:
            pass  # An edit removed the call.
        elif isinstance(frame, F.FunctionCallResultFrame):
            result = json.dumps(frame.result, ensure_ascii=False) if frame.result is not None else "COMPLETED"
            p = frame.properties
            if p and not p.is_final and frame.result is None:
                pass
            elif p and not p.is_final:
                c.add_message(async_tool_messages.build_intermediate_result_message(frame.tool_call_id, result))
            elif self.moved_on(frame.tool_call_id):
                c.add_message(async_tool_messages.build_final_result_message(frame.tool_call_id, result))
            else:
                self.settle_call(frame.tool_call_id, result)
        elif isinstance(frame, F.FunctionCallCancelFrame):
            if self.placeholder(frame.tool_call_id) == "IN_PROGRESS":
                self.settle_call(frame.tool_call_id, "CANCELLED")
            else:
                c.add_message(async_tool_messages.build_cancelled_message(frame.tool_call_id))

    def settle_call(self, call_id, text):
        for m in self.context.get_messages():
            if m.get("tool_call_id") == call_id:
                m["content"] = text

    def placeholder(self, call_id):
        return next((m["content"] for m in self.context.get_messages() if m.get("tool_call_id") == call_id), None)

    def moved_on(self, call_id):
        text = self.placeholder(call_id)
        if text is None or text == "IN_PROGRESS":
            return False
        seen = False
        for m in self.context.get_messages():
            if not seen:
                seen = m.get("tool_call_id") == call_id
                continue
            if m["role"] in ("tool", "assistant"):
                continue
            p = async_tool_messages.parse_message(m)
            if p is not None and p.tool_call_id != call_id:
                continue
            return True
        return False

    async def handler(self, params):
        """`quick` answers at once. Other functions wait for `result` steps."""
        if params.function_name == "quick":
            return await params.result_callback({"ok": params.arguments.get("q")})
        if params.function_name == "nothing":
            return await params.result_callback(None)
        queue = self.pending[params.tool_call_id] = asyncio.Queue()
        while True:
            value, how = await queue.get()
            if how == "final":
                self.pending.pop(params.tool_call_id, None)
                return await params.result_callback(value)
            await params.result_callback(value, properties=FunctionCallResultProperties(is_final=False))

    def register(self, svc):
        svc.register_function("quick", self.handler)
        svc.register_function("nothing", self.handler)
        svc.register_function("slow", self.handler)
        svc.register_function("later", self.handler, cancel_on_interruption=False)
        svc.register_function("brief", self.handler, timeout_secs=2.0)

    def build_frame(self, name, x):
        if name == "InputAudioRawFrame":
            return F.InputAudioRawFrame(audio=bytes(x["bytes"]), sample_rate=x.get("sample_rate", 24000), num_channels=1)
        if name == "InputImageRawFrame":
            return F.InputImageRawFrame(image=bytes(12), size=(2, 2), format="RGB")
        if name == "SpeechControlParamsFrame":
            return F.SpeechControlParamsFrame(vad_params=VADParams(start_secs=x["start_secs"]))
        if name == "LLMSetToolsFrame":
            self.context.set_tools(schema(x["tools"]))
            return F.LLMSetToolsFrame(tools=schema(x["tools"]))
        if name == "LLMUpdateSettingsFrame":
            return F.LLMUpdateSettingsFrame(delta=self.delta(x["delta"]))
        if name == "LLMMessagesTransformFrame":
            n = x["keep_last"]
            return F.LLMMessagesTransformFrame(transform=lambda m: m[len(m) - n:] if len(m) > n else m, run_llm=x["run_llm"])
        if name == "TTSMetadataFrame":
            return F.TTSMetadataFrame(service_name="tts", speakers=x["speakers"])
        if name == "ServiceSwitcherRequestMetadataFrame":
            return F.ServiceSwitcherRequestMetadataFrame(service=self.svc)
        return getattr(F, name)(**copy.deepcopy(x))

    async def run(self, make, script, refuse=None, setup=None):
        """Play a script. Returns, for the setup and then for each step, what the service sent and pushed."""
        self.server = Server(refuse)
        self.server.log = self.log
        counter = iter(range(1, 10**9))

        class Id:
            def __init__(self):
                self.hex = f"client-{next(counter)}"

            def __str__(self):
                return self.hex

        loop = asyncio.get_running_loop()
        with (
            patch(f"{self.module}.websocket_connect", self.server.connect),
            patch("uuid.uuid4", Id),
            patch("time.time", lambda: EPOCH + loop.now),
            patch("pipecat.utils.time.datetime", FakeDatetime),
        ):
            svc = make()
            self.svc = svc
            self.register(svc)
            svc._prev, svc._next = Neighbour(self, "up"), Neighbour(self, "down")
            manager = TaskManager()
            clock = SystemClock()
            clock.start()
            params = {"enable_metrics": True, "enable_usage_metrics": True, **(setup or {})}
            await svc.setup(FrameProcessorSetup(clock=clock, task_manager=manager, pipeline_worker=SimpleNamespace(app_resources=None, worker_runner=None, bus=None), **params))
            await settle()
            await svc.queue_frame(F.StartFrame(), FrameDirection.DOWNSTREAM)
            await settle()
            out = [self.take()]
            for step in script:
                await self.play(svc, step)
                await settle()
                out.append(self.take())
            await svc.cleanup()
            for t in asyncio.all_tasks():
                if t is not asyncio.current_task():
                    t.cancel()
            await settle()
        return out

    def take(self):
        # Sent events and pushed frames, each in order.
        out = [[x for x in self.log if isinstance(x, dict) or x[0] in ("connect", "close")], [x for x in self.log if isinstance(x, list) and x[0] in ("up", "down")]]
        backend = [x for x in self.log if isinstance(x, list) and x[0] == "backend"]
        if backend:
            out.append(backend)
        self.log.clear()
        return json.loads(json.dumps(out))

    async def play(self, svc, step):
        kind = step[0]
        if kind == "server":
            self.server.receive(step[1])
        elif kind == "frame":
            way = FrameDirection.UPSTREAM if step[3:] == ["up"] else FrameDirection.DOWNSTREAM
            await svc.queue_frame(self.build_frame(step[1], step[2]), way)
        elif kind == "context":
            way = FrameDirection.UPSTREAM if step[1] == "up" else FrameDirection.DOWNSTREAM
            await svc.queue_frame(F.LLMContextFrame(context=self.context), way)
        elif kind == "attach":
            await svc.queue_frame(F.LLMContextRealtimeAttachFrame(context=self.context), FrameDirection.DOWNSTREAM)
        elif kind == "say":
            self.context.add_message(copy.deepcopy(step[1]))
        elif kind == "written":
            message = copy.deepcopy(step[1])
            self.context.add_message(message)
            await svc.queue_frame(F.LLMContextRealtimeMessageWrittenFrame(message=message, provider_item_ids=step[2]), FrameDirection.DOWNSTREAM)
        elif kind == "apply":
            for p in self.edits:
                self.context.apply_realtime_patch(p)
            self.edits = []
        elif kind == "result":
            if step[1] in self.pending:
                self.pending[step[1]].put_nowait((step[2], step[3]))
        elif kind == "wait":
            await pass_time(step[1] / 1000)
        elif kind == "reset":
            await svc.reset_conversation()
        elif kind == "close":
            self.server.end(step[1], step[2])


class FakeDatetime:
    """The `datetime` module on the virtual clock, as far as `time_now_iso8601` uses it."""

    UTC = datetime.UTC

    class datetime:
        @staticmethod
        def now(tz):
            return datetime.datetime.fromtimestamp(EPOCH + asyncio.get_running_loop().now, tz)


def play(world, make, script, **kwargs):
    loop = VirtualLoop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(world.run(make, script, **kwargs))
    finally:
        loop.close()
