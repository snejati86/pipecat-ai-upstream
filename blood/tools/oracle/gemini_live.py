"""Record upstream Gemini Live behaviour for the `pipecat.gemini_live` tests.

    python -I tools/oracle/gemini_live.py testdata/gemini_live [group ...]

Needs upstream Pipecat with its `google` extra (google-genai 3.7.0 when this was recorded). One file a group:

setups.json      constructor settings and a context in; the URL, headers and first message of the connection out
scripts.json     step scripts for the LLM service: frames pushed and messages sent after each step
fuzz.json        the same, for generated scripts
stt.json         step scripts for the speech-to-text service
contexts.json    contexts and tools as the Gemini Live adapter converts them
tables.json      language maps, model capabilities and MIME types
files.json       File API requests, responses and errors

The services run unchanged against a WebSocket and HTTP server in this process, so the JSON is the SDK's own.
Nothing leaves the machine. Sleeps are real but shortened: a step's `secs` is what upstream's constants say, `real`
what it took here.
"""

import asyncio
import base64
import http
import json
import mimetypes
import os
import random
import re
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

import websockets
from google.auth.credentials import AnonymousCredentials
from google.genai import live as sdk_live
from google.genai.types import HttpOptions
from loguru import logger

import pipecat.services.google.gemini_live.llm as live
import pipecat.services.google.gemini_live.stt as live_stt
import pipecat.services.google.gemini_live.vertex.llm as live_vertex
from pipecat.adapters.llm.schemas.function_schema import FunctionSchema
from pipecat.adapters.llm.schemas.tools_schema import AdapterType, ToolsSchema
from pipecat.adapters.llm.services.gemini_live_adapter import GeminiLiveLLMAdapter
from pipecat.audio.vad.vad_analyzer import VADParams
from pipecat.clocks.system_clock import SystemClock
from pipecat.frames import frames as F
from pipecat.processors.aggregators import async_tool_messages
from pipecat.processors.aggregators.async_tool_messages import ASYNC_TOOL_INSTRUCTIONS
from pipecat.processors.aggregators.llm_context import LLMContext, LLMSpecificMessage
from pipecat.processors.aggregators.llm_response_universal import LLMAssistantAggregator
from pipecat.processors.frame_processor import FrameDirection, FrameProcessorSetup
from pipecat.services.google.gemini_live.file_api import GeminiFileAPI
from pipecat.services.google.gemini_live.llm import GeminiLiveLLMService
from pipecat.services.google.gemini_live.stt import GeminiSTTService
from pipecat.services.google.gemini_live.vertex.llm import GeminiLiveVertexLLMService
from pipecat.services.google.stt import language_to_google_stt_language
from pipecat.transcriptions.language import Language
from pipecat.utils.async_tool_cancellation import ASYNC_TOOL_CANCELLATION_INSTRUCTIONS
from pipecat.utils.asyncio.task_manager import TaskManager

# The server is local, whatever proxy the environment names.
os.environ["NO_PROXY"] = os.environ["no_proxy"] = "127.0.0.1"

DOWN, UP = FrameDirection.DOWNSTREAM, FrameDirection.UPSTREAM

# What a step's `secs` stands for, shortened.
REAL = {0.5: 0.6, 1.0: 1.05, 10.0: 2.1, 30.0: 0.9}
live.CONNECTION_ESTABLISHED_THRESHOLD = 2.0
live_stt.CONNECTION_ESTABLISHED_THRESHOLD = 2.0
GeminiLiveLLMService._END_FRAME_DEFERRAL_TIMEOUT_SECS = 0.8
GeminiLiveLLMService._DEFERRED_TURN_COMPLETE_TIMEOUT_SECS = 0.8

# The SDK connects with TLS whatever the base URL says. The server here has none.
sdk_connect = sdk_live.ws_connect
sdk_live.ws_connect = lambda uri, additional_headers, **_: sdk_connect(
    uri.replace("wss://", "ws://"), additional_headers=additional_headers, max_size=None
)

UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


class Server:
    """The provider: one per script."""

    def __init__(self, auto_ready=True):
        self.auto_ready = auto_ready
        self.connections = []
        self.refusals = []
        self.heard = []

    async def __aenter__(self):
        async def refuse(connection, request):
            if self.refusals:
                status = self.refusals.pop(0)
                self.connections.append(None)
                return connection.respond(http.HTTPStatus(status), "no")

        self.server = await websockets.serve(
            self.serve, "127.0.0.1", 0, process_request=refuse, max_size=None, compression=None
        )
        self.port = self.server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *exc):
        self.server.close(close_connections=True)
        await self.server.wait_closed()

    async def serve(self, ws):
        index = len(self.connections)
        self.connections.append(ws)
        try:
            async for message in ws:
                message = json.loads(message)
                self.heard.append([index, scrub(message)])
                if "setup" in message and self.auto_ready:
                    await self.say(index, {"setupComplete": {}})
        except websockets.ConnectionClosed:
            pass

    async def say(self, index, message, binary=False):
        data = json.dumps(message)
        await self.connections[index].send(data.encode() if binary else data)

    def last(self):
        return max(i for i, c in enumerate(self.connections) if c is not None)


def scrub(value):
    """Leave out what an implementation may choose, JPEG bytes and generated ids, and shorten a long constant."""
    if isinstance(value, dict):
        if value.get("mime_type", value.get("mimeType")) == "image/jpeg" and "data" in value:
            return {**value, "data": "<jpeg>"} if value["data"].startswith("_9j_") else value
        return {k: scrub(v) for k, v in value.items()}
    if isinstance(value, list):
        return [scrub(v) for v in value]
    if isinstance(value, str):
        return UUID.sub("<id>", value).replace(ASYNC_TOOL_INSTRUCTIONS, "<async tools>").replace(
            ASYNC_TOOL_CANCELLATION_INSTRUCTIONS, "<async cancellation>"
        )
    return value


# ---------------------------------------------------------------- frames


def brief(heard):
    """A message sent, with only what changes between setups: setups.json has them whole."""
    index, message = heard
    if "setup" in message:
        kept = ("model", "sessionResumption", "systemInstruction")
        message = {"setup": {k: message["setup"][k] for k in kept if k in message["setup"]}}
    return [index, message]


def describe_messages(messages):
    return [
        {"llm": m.llm, "message": m.message} if isinstance(m, LLMSpecificMessage) else m
        for m in messages
    ]


def describe(frame):
    name = type(frame).__name__
    out = {"frame": name}

    def add(*fields):
        for field in fields:
            out[field] = getattr(frame, field)

    if name == "LLMTextFrame":
        add("text", "append_to_context", "includes_inter_frame_spaces", "skip_tts")
    elif name == "TTSTextFrame":
        add("text", "append_to_context", "includes_inter_frame_spaces")
        out["text_type"] = str(getattr(frame.aggregated_by, "value", frame.aggregated_by))
    elif name == "LLMThoughtTextFrame":
        add("text")
    elif name in ("LLMFullResponseStartFrame", "LLMFullResponseEndFrame"):
        add("skip_tts")
    elif name in ("TextFrame", "InputTextRawFrame"):
        add("text")
    elif name in ("TranscriptionFrame", "InterimTranscriptionFrame"):
        add("text", "user_id")
        out["language"] = str(frame.language) if frame.language else None
        if name == "TranscriptionFrame":
            add("finalized")
    elif name == "TTSAudioRawFrame":
        out["bytes"] = len(frame.audio)
        add("sample_rate", "num_channels")
    elif name == "ErrorFrame":
        add("error")
        out["category"] = frame.category.name
    elif name == "MetricsFrame":
        out["data"] = []
        for d in frame.data:
            item = {"type": type(d).__name__, "processor": d.processor, "model": d.model}
            if type(d).__name__ == "LLMUsageMetricsData":
                item["usage"] = present(d.value.model_dump())
            out["data"].append(item)
    elif name == "FunctionCallsStartedFrame":
        out["calls"] = [
            {"name": c.function_name, "id": c.tool_call_id, "arguments": c.arguments}
            for c in frame.function_calls
        ]
    elif name == "FunctionCallInProgressFrame":
        add("function_name", "tool_call_id", "arguments", "cancel_on_interruption")
    elif name == "FunctionCallResultFrame":
        add("function_name", "tool_call_id", "result")
    elif name == "FunctionCallCancelFrame":
        add("function_name", "tool_call_id", "run_llm")
    elif name == "LLMServiceMetadataFrame":
        out["kind"] = frame.kind.value
    elif name == "LLMSearchResponseFrame":
        add("search_result", "rendered_content")
        out["origins"] = [
            {
                "site_uri": o.site_uri,
                "site_title": o.site_title,
                "results": [{"text": r.text, "confidence": r.confidence} for r in o.results],
            }
            for o in frame.origins
        ]
    elif name in ("LLMMessagesAppendFrame", "LLMMessagesUpdateFrame", "LLMMessagesTransformFrame"):
        add("interruptible")
        p = frame.realtime_patch
        out["patch"] = p and {
            "removals": describe_messages(p.removals),
            "insertions": [
                {
                    "after": None if i.after is None else describe_messages([i.after])[0],
                    "messages": describe_messages(i.messages),
                }
                for i in p.insertions
            ],
            "appends": describe_messages(p.appends),
        }
    return scrub(present(out))


def present(out):
    """Fields with a value."""
    return {k: present(v) if isinstance(v, dict) and k != "result" else v for k, v in out.items() if v is not None}


class Recorder:
    """Stands in for a neighbour: queues nothing, writes down what arrives."""

    def __init__(self, into):
        self.into = into
        self.patches = []
        self.calls = None

    async def queue_frame(self, frame, direction=DOWN, callback=None):
        if getattr(frame, "realtime_patch", None):
            self.patches.append(frame.realtime_patch)
        if self.calls:
            await self.calls.hear(frame)
        self.into.append(describe(frame))


class CallsWriter:
    """Writes function calls in the service's context as upstream's assistant aggregator does, and nothing else."""

    def __init__(self, service):
        self.sync = service._context_sync
        self.aggregator = None

    async def hear(self, frame):
        kinds = (F.FunctionCallsStartedFrame, F.FunctionCallInProgressFrame, F.FunctionCallResultFrame, F.FunctionCallCancelFrame)
        context = self.sync.recorded_context
        if context is None or not isinstance(frame, kinds):
            return
        if self.aggregator is None:
            self.aggregator = LLMAssistantAggregator(context)
            self.aggregator.push_frame = self.aggregator.broadcast_frame = self.nothing
            self.aggregator._push_context_when_its_turn = self.nothing
        a = self.aggregator
        a._context = context
        if isinstance(frame, F.FunctionCallsStartedFrame):
            await a._handle_function_calls_started(frame)
        elif isinstance(frame, F.FunctionCallInProgressFrame):
            await a._handle_function_call_in_progress(frame)
        elif isinstance(frame, F.FunctionCallResultFrame):
            await a._handle_function_call_result(frame)
        else:
            await a._handle_function_call_cancel(frame)

    async def nothing(self, *args, **kwargs):
        pass


def make_tools(specs, custom=None):
    if not specs and not custom:
        return None
    return ToolsSchema(
        standard_tools=[
            FunctionSchema(
                t["name"], t.get("description", ""), t.get("properties", {}), t.get("required", [])
            )
            for t in specs or []
        ],
        custom_tools={AdapterType.GEMINI: custom} if custom else None,
    )


def make_messages(specs):
    return [
        LLMSpecificMessage(llm=m["llm"], message=m["message"]) if "llm" in m else m for m in specs
    ]


def make_context(spec):
    tools = make_tools(spec.get("tools"), spec.get("custom_tools"))
    kwargs = {"tools": tools} if tools else {}
    return LLMContext(messages=make_messages(spec.get("messages", [])), **kwargs)


TRANSFORMS = {
    "keep": lambda n: lambda messages: messages,
    "keep_last": lambda n: lambda messages: messages[len(messages) - n :],
}


def make_frame(step):
    kind = step["frame"]
    if kind == "context":
        return F.LLMContextFrame(make_context(step["context"]))
    if kind == "attach":
        return F.LLMContextRealtimeAttachFrame(context=make_context(step["context"]))
    if kind == "text":
        return F.InputTextRawFrame(text=step["text"])
    if kind == "other_text":
        return F.TextFrame(step["text"])
    if kind == "transcription":
        return F.TranscriptionFrame(step["text"], "", "")
    if kind == "audio":
        rate = step.get("rate", 16000)
        data = bytes([step.get("value", 1)]) * step["bytes"]
        return F.InputAudioRawFrame(audio=data, sample_rate=rate, num_channels=1)
    if kind == "image":
        return F.InputImageRawFrame(image=b"\x40\x80\xc0" * 64, size=(8, 8), format="RGB")
    if kind == "interruption":
        return F.InterruptionFrame()
    if kind == "end":
        return F.EndFrame()
    if kind == "cancel":
        return F.CancelFrame()
    if kind == "user_started":
        return F.UserStartedSpeakingFrame()
    if kind == "user_stopped":
        return F.UserStoppedSpeakingFrame()
    if kind == "bot_started":
        return F.BotStartedSpeakingFrame()
    if kind == "vad_started":
        return F.VADUserStartedSpeakingFrame(start_secs=0.2)
    if kind == "vad_stopped":
        return F.VADUserStoppedSpeakingFrame(stop_secs=0.2)
    if kind == "speech_control":
        return F.SpeechControlParamsFrame(vad_params=VADParams(start_secs=step["start_secs"]))
    if kind == "append":
        return F.LLMMessagesAppendFrame(make_messages(step["messages"]), run_llm=step.get("run_llm"))
    if kind == "update":
        return F.LLMMessagesUpdateFrame(make_messages(step["messages"]), run_llm=step.get("run_llm"))
    if kind == "transform":
        return F.LLMMessagesTransformFrame(
            TRANSFORMS[step["transform"]](step.get("n", 0)), run_llm=step.get("run_llm")
        )
    if kind == "set_tools":
        return F.LLMSetToolsFrame(tools=make_tools(step["tools"]))
    if kind == "configure":
        return F.LLMConfigureOutputFrame(skip_tts=step["skip_tts"])
    if kind == "settings":
        return F.LLMUpdateSettingsFrame(
            delta=GeminiLiveLLMService.Settings.from_mapping(step["delta"])
        )
    if kind == "stt_settings":
        return F.STTUpdateSettingsFrame(delta=stt_settings(step["delta"]))
    if kind == "cancel_calls":
        return F.LLMCancelFunctionCallsFrame(tool_call_ids=step["ids"])
    raise ValueError(kind)


# ---------------------------------------------------------------- services

TYPED = {
    "modalities": live.GeminiModalities,
    "media_resolution": live.GeminiMediaResolution,
    "vad": lambda v: v and live.GeminiVADParams(**v),
    "context_window_compression": lambda v: live.ContextWindowCompressionParams(**v),
}


def llm_settings(values, cls=GeminiLiveLLMService):
    values = {k: TYPED[k](v) if k in TYPED else v for k, v in values.items()}
    if "language_enum" in values:
        values["language"] = Language(values.pop("language_enum"))
    return cls.Settings(**values)


def build_llm(port, script):
    options = dict(script.get("options", {}))
    tools = make_tools(options.pop("tools", None), options.pop("custom_tools", None))
    kwargs = dict(
        settings=llm_settings(
            script.get("settings", {}),
            GeminiLiveVertexLLMService if script.get("vertex") else GeminiLiveLLMService,
        ),
        http_options=HttpOptions(base_url=f"http://127.0.0.1:{port}"),
        name="live",
        tools=tools,
        **options,
    )
    if script.get("vertex"):
        credentials = AnonymousCredentials()
        credentials.token = "tok"
        live_vertex._vertex_credentials = lambda *_: credentials
        return GeminiLiveVertexLLMService(location="us-central1", project_id="proj", **kwargs)
    return GeminiLiveLLMService(api_key="key", **kwargs)


def stt_settings(values):
    values = dict(values)
    if values.get("languages"):
        values["languages"] = [Language(v) for v in values["languages"]]
    if values.get("language"):
        values["language"] = Language(values["language"])
    return GeminiSTTService.Settings(**values)


def build_stt(port, script):
    return GeminiSTTService(
        api_key="key",
        http_options=HttpOptions(base_url=f"http://127.0.0.1:{port}"),
        settings=stt_settings(script.get("settings", {})),
        name="stt",
        **script.get("options", {}),
    )


# ---------------------------------------------------------------- scripts


async def settle(server, down, up):
    """Wait until nothing has happened for a moment."""
    quiet, last = 0, None
    while quiet < 4:
        await asyncio.sleep(0.005)
        now = (len(server.heard), len(server.connections), len(down), len(up))
        quiet = quiet + 1 if now == last else 0
        last = now


# Warnings that repeat an error frame, that come from other parts than this one, or that asyncio's tasks cause.
ELSEWHERE = re.compile(
    "exception \\(| error: |is not emitting turn frames|ignoring attempt to cancel|currently advertised tool set"
    "|timed out after .* seconds|FunctionCallResultFrame tool_call_id|LLMAssistantAggregator#|Use cancel_on_interruption=True"
)


def clean_warning(text):
    """The warning with the real length of a shortened wait and without frame numbers, or None."""
    return None if ELSEWHERE.search(text) else re.sub(r"Frame#\d+", "Frame", text).replace("0.8s", "30.0s")


async def run_script(script, build):
    async with Server(script.get("auto_ready", True)) as server:
        server.refusals = list(script.get("refusals", []))
        warnings = []
        sink = logger.add(lambda m: warnings.append(m.record["message"]), level="WARNING")
        service = build(server.port, script)
        down, up = [], []
        service._next, service._prev = Recorder(down), Recorder(up)
        waiting = {}
        shared = None

        async def handler(params):
            while True:
                future = asyncio.get_running_loop().create_future()
                waiting[params.tool_call_id] = future
                action = await future
                properties = None
                if "is_final" in action or "run_llm" in action:
                    properties = F.FunctionCallResultProperties(
                        run_llm=action.get("run_llm"), is_final=action.get("is_final", True)
                    )
                await params.result_callback(action["result"], properties=properties)
                if action.get("is_final", True):
                    return

        for f in script.get("functions", []):
            service.register_function(
                f["name"],
                handler,
                cancel_on_interruption=f.get("cancel_on_interruption", True),
                timeout_secs=f.get("timeout_secs"),
                cancellable_by_llm=False,
            )
        record = []

        def take(step):
            entry = {"step": step, "down": list(down), "up": list(up), "sent": [brief(m) if build is build_llm else m for m in server.heard]}
            entry["connections"] = len(server.connections)
            record.append({k: v for k, v in entry.items() if v != []})
            for taken in (down, up, server.heard):
                taken.clear()

        metrics = script.get("metrics", False)
        await service.setup(
            FrameProcessorSetup(
                clock=SystemClock(),
                task_manager=TaskManager(),
                pipeline_worker=SimpleNamespace(app_resources=None, worker_runner=None),
                enable_metrics=metrics,
                enable_usage_metrics=metrics,
            )
        )
        if build is not build_stt:
            service._next.calls = CallsWriter(service)
        await settle(server, down, up)
        await service.queue_frame(F.StartFrame())
        await settle(server, down, up)
        take({"op": "start"})
        for step in script["steps"]:
            op = step["op"]
            if step.get("frame") == "aggregated":
                # What the aggregators push: the first context, changed by the patches that came by so far.
                patches = service._next.patches
                for patch in patches[: step["patches"]]:
                    shared.apply_realtime_patch(patch)
                del patches[: step["patches"]]
                context = {**script_context, "messages": describe_messages(shared.get_messages())}
                step = send("context", context=context, dir="up")
                await service.queue_frame(F.LLMContextFrame(shared), UP)
            elif step.get("frame") == "context" and shared is None:
                script_context = step["context"]
                shared = make_context(script_context)
                await service.queue_frame(F.LLMContextFrame(shared), UP if step.get("dir") == "up" else DOWN)
            elif op == "send":
                await service.queue_frame(make_frame(step), UP if step.get("dir") == "up" else DOWN)
            elif op == "say":
                await server.say(server.last(), step["message"], step.get("binary", False))
            elif op == "drop":
                server.refusals = list(step.get("refusals", []))
                ws = server.connections[server.last()]
                if step.get("abort"):
                    ws.transport.abort()
                else:
                    await ws.close(step["code"], step["reason"])
            elif op == "finish":
                waiting.pop(step["id"]).set_result(step)
            elif op == "sleep":
                await asyncio.sleep(REAL[step["secs"]])
            await settle(server, down, up)
            take(step)
        await service.cleanup()
        await settle(server, down, up)
        logger.remove(sink)
        kept = {k: v for k, v in script.items() if k != "steps"}
        return {**kept, "record": record, "warnings": [w for w in map(clean_warning, warnings) if w]}


def send(kind, **kw):
    return {"op": "send", "frame": kind, **kw}


def aggregated(patches=100):
    """The context as the aggregators have it once they applied that many more patches."""
    return send("aggregated", patches=patches)


def say(**kw):
    return {"op": "say", "message": kw}


def content(**kw):
    return say(serverContent=kw)


def heard(text, **kw):
    return content(inputTranscription={"text": text}, **kw)


def spoke(text, **kw):
    return content(outputTranscription={"text": text}, **kw)


def audio(n=24, mime="audio/pcm;rate=24000", **kw):
    data = base64.b64encode(b"\1\0" * n).decode()
    return content(modelTurn={"parts": [{"inlineData": {"data": data, "mimeType": mime}}]}, **kw)


def written(text, **kw):
    return content(modelTurn={"parts": [{"text": text, **kw}]})


def done(usage=None, **kw):
    message = {"serverContent": {"turnComplete": True, **kw}}
    if usage:
        message["usageMetadata"] = usage
    return {"op": "say", "message": message}


def call(*calls):
    return say(toolCall={"functionCalls": [dict(c) for c in calls]})


def handle(h="h1", resumable=True):
    return say(sessionResumptionUpdate={"newHandle": h, "resumable": resumable})


def drop(code=1011, reason="Internal error encountered.", **kw):
    return {"op": "drop", "code": code, "reason": reason, **kw}


def sleep(secs):
    return {"op": "sleep", "secs": secs}


def finish(id, result, **kw):
    return {"op": "finish", "id": id, "result": result, **kw}


def user(text):
    return {"role": "user", "content": text}


def bot(text):
    return {"role": "assistant", "content": text}


HI = {"messages": [user("Hi")]}
CHAT = {"messages": [user("Hi"), bot("Hello!")]}
WEATHER = {
    "name": "weather",
    "description": "Get the weather",
    "properties": {"city": {"type": "string"}},
    "required": ["city"],
}
SEARCH = {"name": "search", "description": "Search", "properties": {}, "required": []}
OLD, LIVE1, G38, THINK = (
    "models/gemini-2.5-flash-native-audio-preview-12-2025",
    "models/gemini-live-1",
    "models/gemini-3.8-live",
    "models/gemini-3.8-live-extended-thinking",
)
USAGE = {
    "promptTokenCount": 100,
    "cachedContentTokenCount": 20,
    "responseTokenCount": 50,
    "toolUsePromptTokenCount": 7,
    "thoughtsTokenCount": 5,
    "totalTokenCount": 157,
    "promptTokensDetails": [
        {"modality": "TEXT", "tokenCount": 60},
        {"modality": "AUDIO", "tokenCount": 40},
    ],
    "cacheTokensDetails": [{"modality": "AUDIO", "tokenCount": 11}],
    "responseTokensDetails": [{"modality": "AUDIO", "tokenCount": 50}],
}
GROUNDING = {
    "searchEntryPoint": {"renderedContent": "<b>x</b>"},
    "groundingChunks": [
        {"web": {"uri": "https://a.example", "title": "a"}},
        {"web": {"uri": "https://b.example", "title": "b"}},
        {"retrievedContext": {"uri": "gs://c"}},
    ],
    "groundingSupports": [
        {
            "segment": {"startIndex": 0, "endIndex": 5, "text": "Rain."},
            "groundingChunkIndices": [0, 1, 2, 9],
            "confidenceScores": [0.9, 0.5],
        },
        {"segment": {"text": "Sun."}, "groundingChunkIndices": [1]},
        {"groundingChunkIndices": [1]},
    ],
}


def llm_scripts():
    s = []

    def add(name, steps, **kw):
        s.append({"name": name, "steps": steps, **kw})

    for model in (OLD, LIVE1, G38, THINK):
        short = model.split("/")[1][:20]
        add(
            f"greeting {short}",
            [
                send("context", context=HI),
                audio(),
                spoke("Hello"),
                spoke(" there."),
                done(USAGE),
                heard(" What time"),
                heard(" is it?"),
                audio(),
                spoke("Noon."),
                done(),
            ],
            settings={"model": model},
            metrics=True,
        )
        for infer in (True, False):
            add(
                f"seed {short} infer={infer}",
                [
                    send("context", context=CHAT),
                    send("audio", bytes=320),
                    send("user_started"),
                    send("user_stopped"),
                    send("user_started"),
                    send("user_stopped"),
                ],
                settings={"model": model},
                options={"inference_on_context_initialization": infer},
            )
        add(
            f"reseed after a drop {short}",
            [
                send("context", context=CHAT),
                drop(),
                send("audio", bytes=320),
                send("user_stopped"),
            ],
            settings={"model": model},
        )
        add(
            f"tools {short}",
            [
                send("context", context={**HI, "tools": [WEATHER, SEARCH]}),
                call({"id": "c1", "name": "weather", "args": {"city": "Oslo"}}),
                finish("c1", {"temp": 3}),
                call({"id": "c2", "name": "search"}, {"name": "weather", "args": {"city": "X"}}),
                finish("c2", "half", is_final=False),
                finish("c2", None),
                call({"id": "c3", "name": "search", "args": {}}),
                finish("c3", [1, 2], run_llm=False),
                call({"id": "c4", "name": "missing", "args": {}}),
                call({"id": "c5", "name": "weather"}, {"id": "c6", "name": "search"}),
                send("interruption"),
                call({"id": "c7", "name": "weather"}, {"id": "c8", "name": "search"}),
                send("cancel_calls", ids=["c7", "c8"]),
            ],
            settings={"model": model},
            functions=[
                {"name": "weather"},
                {"name": "search", "cancel_on_interruption": False},
            ],
        )
    add("context before the session is ready", [
        send("context", context=HI), send("audio", bytes=64), {"op": "say", "message": {"setupComplete": {}}},
        send("audio", bytes=64),
    ], auto_ready=False)
    add("a session that says something else first", [
        {"op": "say", "message": {"serverContent": {"outputTranscription": {"text": "lost"}}}},
        send("context", context=HI),
    ], auto_ready=False)
    add("no context yet", [
        send("audio", bytes=64), send("text", text="hey"), send("image"), send("user_started"), send("user_stopped"),
        send("transcription", text="x"), send("other_text", text="y"), send("bot_started"),
        send("append", messages=[user("early")]), spoke("Hm."), done(),
    ])
    add("inputs", [
        send("context", context=HI), send("audio", bytes=64), send("audio", bytes=4, value=255, rate=8000),
        send("text", text="typed"), send("image"), send("image"), sleep(1.0), send("image"),
        send("user_started"), send("user_stopped"), send("transcription", text="x"), send("bot_started"),
        send("set_tools", tools=[WEATHER]), send("speech_control", start_secs=0.3),
    ], metrics=True)
    add("paused inputs", [send("context", context=HI), send("audio", bytes=64), send("image")],
        options={"start_audio_paused": True, "start_video_paused": True})
    add("local turns", [
        send("context", context=HI), send("audio", bytes=12000, value=1), send("audio", bytes=12000, value=2),
        send("user_started"), send("audio", bytes=64, value=3), send("user_stopped"), send("audio", bytes=64, value=4),
        send("speech_control", start_secs=0.0), send("audio", bytes=6000, value=5), send("user_started"),
        send("user_stopped"), send("user_started"), send("user_stopped"),
    ], settings={"vad": {"disabled": True}})
    add("local turns with a pinned preroll", [
        send("context", context=HI), send("audio", bytes=1000, value=1), send("speech_control", start_secs=0.4),
        send("audio", bytes=1000, value=2), send("user_started"), send("user_stopped"),
    ], settings={"vad": {"disabled": True}, "model": OLD},
        options={"user_audio_preroll_secs": 0.02, "inference_on_context_initialization": False})
    add("typed text completes the seed", [
        send("context", context=HI), send("text", text="go"), send("user_stopped"),
    ], settings={"model": OLD}, options={"inference_on_context_initialization": False})
    add("no messages", [send("context", context={}), send("audio", bytes=64)])
    add("no messages but an instruction", [send("context", context={}), send("audio", bytes=64)],
        options={"system_instruction": "Be brief."})
    add("no messages and no inference", [send("context", context={}), send("audio", bytes=64)],
        options={"system_instruction": "Be brief.", "inference_on_context_initialization": False})
    add("instruction in the context", [
        send("context", context={"messages": [{"role": "system", "content": "Sys"}, user("Hi")]}), done(),
    ])
    add("instruction in both", [
        send("context", context={"messages": [{"role": "system", "content": "Sys"}, user("Hi")]}),
    ], options={"system_instruction": "Own"})
    add("only an instruction in the context", [
        send("context", context={"messages": [{"role": "system", "content": "Sys"}]}),
    ])
    add("tools at init and in the context", [send("context", context={**HI, "tools": [WEATHER]})],
        options={"tools": [SEARCH]})
    add("tools at init only", [send("context", context=HI)], options={"tools": [SEARCH]})
    add("barge in", [
        send("context", context=HI), audio(), spoke("Well,"), content(interrupted=True), send("interruption"),
        done(), audio(), send("interruption"), heard("Stop."), audio(), done(),
    ], metrics=True)
    add("text replies", [
        send("context", context=HI), written("One "), written("two"), done(USAGE), written("three"),
        send("interruption"), done(), written("hm", thought=True), done(),
    ], settings={"modalities": "TEXT"}, metrics=True)
    add("thoughts before speech", [
        send("context", context=HI), written("think", thought=True), audio(), spoke("Yes."), done(),
    ], settings={"model": THINK})
    add("odd model turns", [
        send("context", context=HI), content(modelTurn={}), content(modelTurn={"parts": []}),
        content(modelTurn={"parts": [{"text": ""}]}), audio(mime="audio/pcm"), audio(mime="audio/wav"),
        audio(n=0), audio(mime="audio/pcm;rate=16000"), done(),
        content(modelTurn={"parts": [{"text": "a"}, {"text": "b"}]}), done(), content(), say(goAway={"timeLeft": "9s"}),
        say(usageMetadata=USAGE), content(inputTranscription={}), content(outputTranscription={"text": ""}),
        say(toolCall={}), say(toolCallCancellation={"ids": ["c1"]}),
    ], metrics=True)
    add("everything at once", [
        send("context", context=HI),
        {"op": "say", "binary": True, "message": {
            "usageMetadata": USAGE, "sessionResumptionUpdate": {"newHandle": "h9", "resumable": True},
            "serverContent": {
                "modelTurn": {"parts": [{"inlineData": {"data": "AQABAA==", "mimeType": "audio/pcm;rate=24000"}}]},
                "inputTranscription": {"text": "Hi. How are"}, "outputTranscription": {"text": "Fine."},
                "turnComplete": True}}},
        sleep(0.5), drop(),
    ], metrics=True)
    add("user transcripts", [
        send("context", context=HI), heard(" One two."), heard(" Three."), heard("  four"), heard(" five"),
        sleep(0.5), sleep(0.5), heard("Mr. Smith went. Then"), heard(" left! Ok"), heard("?"), heard("Wait..."),
        heard(" no"), sleep(0.5), heard(" "), sleep(0.5), heard("你好。"),
    ])
    add("search", [
        send("context", context=HI), spoke("Rain."), spoke(" Sun.", groundingMetadata=GROUNDING), done(),
        content(groundingMetadata={"groundingChunks": []}), content(groundingMetadata=GROUNDING),
        spoke("Again."), content(groundingMetadata={"searchEntryPoint": {"renderedContent": "z"}}), done(),
    ])
    add("search in text", [
        send("context", context=HI),
        content(modelTurn={"parts": [{"text": "Rain."}]}, groundingMetadata=GROUNDING), done(),
    ], settings={"modalities": "TEXT"})
    add("held turns", [
        send("context", context=HI), spoke("A"), done(interactionStatus="IN_PROGRESS"), spoke("B"),
        content(interactionStatus="IDLE"), spoke("C"), done(interactionStatus="IDLE"), spoke("D"),
        done(interactionStatus="IN_PROGRESS"), done(), content(interactionStatus="IDLE"),
        spoke("E"), done(interactionStatus="IN_PROGRESS"), send("interruption"), content(interactionStatus="IDLE"),
        spoke("F"), done(interactionStatus="IN_PROGRESS"), sleep(30.0),
        spoke("G"), done(interactionStatus="REQUIRES_ACTION"), spoke("H"), done(interactionStatus="SOMETHING"),
        spoke("I"), done(interactionStatus="IN_PROGRESS"), content(interactionStatus="IDLE", interrupted=True),
    ], settings={"model": THINK})
    add("an idle status with a tool call", [
        send("context", context={**HI, "tools": [SEARCH]}), spoke("A"), done(interactionStatus="IN_PROGRESS"),
        {"op": "say", "message": {"serverContent": {"interactionStatus": "IDLE"},
            "toolCall": {"functionCalls": [{"id": "c1", "name": "search"}]}}},
        finish("c1", "ok"),
    ], settings={"model": THINK}, functions=[{"name": "search"}])
    add("end while speaking", [send("context", context=HI), audio(), send("end"), spoke("bye"), done()])
    add("end while speaking, and nothing more", [send("context", context=HI), audio(), send("end"), sleep(30.0)])
    add("end while speaking, then interrupted", [send("context", context=HI), audio(), send("end"), send("interruption")])
    add("end while speaking, then dropped", [send("context", context=HI), audio(), send("end"), drop()])
    add("end while a turn is held", [
        send("context", context=HI), audio(), done(interactionStatus="IN_PROGRESS"), send("end"),
        content(interactionStatus="IDLE"),
    ], settings={"model": THINK})
    add("end at rest", [send("context", context=HI), send("end")])
    add("cancel while speaking", [send("context", context=HI), audio(), send("cancel")])
    add("resumed", [
        send("context", context=HI), handle("h1"), handle("h2", False), handle(""), drop(), send("audio", bytes=64),
        audio(), done(),
    ], metrics=True)
    add("dropped mid reply", [send("context", context=HI), handle(), audio(), spoke("Well"), drop(1006, "", abort=True), spoke("x"), done()])
    add("dropped mid text reply", [send("context", context=HI), written("Well"), drop(1007, "bad")], settings={"modalities": "TEXT"})
    add("dropped while a turn is held", [
        send("context", context=HI), audio(), done(interactionStatus="IN_PROGRESS"), drop(), content(interactionStatus="IDLE"),
    ], settings={"model": THINK})
    add("dropped with a call running", [
        send("context", context={**HI, "tools": [WEATHER]}), handle(),
        call({"id": "c1", "name": "weather", "args": {}}), drop(), finish("c1", 1),
    ], functions=[{"name": "weather"}])
    add("dropped before a context", [drop(), drop()])
    add("three failures", [send("context", context=HI), drop(), drop(), drop(), send("audio", bytes=64), send("context", context=HI, dir="up")])
    add("a good session forgives", [
        send("context", context=HI), drop(), drop(), sleep(10.0), spoke("Hi."), drop(), spoke("Hi."), drop(), drop(),
    ])
    add("refused", [send("context", context=HI)], refusals=[403, 503, 401])
    add("refused, then let in", [send("context", context=HI), audio()], refusals=[503])
    add("dropped, then refused", [send("context", context=HI), drop(refusals=[500, 500])])
    add("closed before it is ready", [
        send("context", context=HI), drop(1008, "API key not valid."), {"op": "say", "message": {"setupComplete": {}}},
    ], auto_ready=False)
    add("appends", [
        send("context", context=HI), done(), send("append", messages=[user("a"), bot("b"), {"role": "developer", "content": "c"}]),
        send("append", messages=[user("d")], run_llm=True), aggregated(),
        aggregated(),
        send("append", messages=[user("e")]), send("context", context=HI), send("append", messages=[{"role": "user", "content": ""}]),
        send("append", messages=[{"role": "user", "content": [{"type": "text", "text": "x"}, {"type": "text", "text": "y"}]}]),
        send("interruption"), aggregated(), send("append", messages=[]),
    ])
    add("appends on 2.5", [
        send("context", context=HI), send("append", messages=[user("d")], run_llm=True), aggregated(),
    ], settings={"model": OLD})
    add("updates and transforms", [
        send("context", context={"messages": [user("1"), bot("2"), user("3")]}),
        send("update", messages=[user("1"), bot("2"), user("3"), user("4")]),
        send("transform", transform="keep_last", n=1), send("transform", transform="keep"),
        send("update", messages=[user("new")]), aggregated(),
        send("update", messages=[{"role": "system", "content": "S"}, user("new")]),
        send("update", messages=[{"role": "system", "content": "S"}, user("0"), user("new")]),
        send("update", messages=[]), send("update", messages=[user("again")], run_llm=True),
    ])
    add("updates before a context", [
        send("update", messages=[user("x")]), send("attach", context=CHAT), send("update", messages=[user("Hi"), user("x")]),
        send("append", messages=[user("y")]), send("context", context=CHAT), send("audio", bytes=64),
    ])
    add("changes before the session is ready", [
        send("context", context=CHAT), send("append", messages=[user("more")]), send("update", messages=[user("only")]),
        {"op": "say", "message": {"setupComplete": {}}},
    ], auto_ready=False)
    add("edited, then dropped", [
        send("context", context=CHAT), send("append", messages=[user("more")]), drop(), drop(),
    ])
    add("settings while running", [
        send("context", context=HI), send("settings", delta={"temperature": 0.5, "voice": "Puck"}), send("configure", skip_tts=True),
        drop(), written("x"), spoke("y"), done(),
    ])
    add("async tools on a model without them", [
        send("context", context={"messages": [user("Hi"), async_tool_messages.build_started_message("c1")]}),
        send("context", context={"messages": [async_tool_messages.build_started_message("c1")]}),
    ], settings={"model": "models/gemini-3.1-flash-live-preview"})
    add("a call that takes too long", [
        send("context", context={**HI, "tools": [WEATHER]}), call({"id": "c1", "name": "weather", "args": {}}), sleep(0.5),
        call({"id": "c2", "name": "search", "args": {}}), sleep(0.5),
    ], functions=[{"name": "weather", "timeout_secs": 0.4}, {"name": "search", "timeout_secs": 0.4, "cancel_on_interruption": False}],
        settings={"model": OLD})
    add("vertex tools", [
        send("context", context={**HI, "tools": [WEATHER, SEARCH]}),
        call({"name": "weather", "args": {"city": "Oslo"}}), send("interruption"),
        call({"id": "c1", "name": "search", "args": {}}), finish("c1", "half", is_final=False), finish("c1", {"a": 1}),
    ], vertex=True, functions=[{"name": "weather"}, {"name": "search", "cancel_on_interruption": False}])
    return s


def fuzz_scripts(count):
    """Scripts drawn from the same steps, for the order of things nobody thought of."""
    out = []
    for seed in range(count):
        r = random.Random(seed)
        model = r.choice([OLD, LIVE1, G38, THINK])
        ids = iter(range(1, 100))
        running, connected, steps = [], True, []
        failures = 0
        text = lambda: r.choice(["Yes.", " and", " then", "Ok!", " Mr.", " no?", "so"])
        steps.append(send("context", context={**r.choice([HI, CHAT]), "tools": [WEATHER, SEARCH]}))
        for _ in range(r.randint(8, 16)):
            kind = r.choice(
                ["say"] * 6 + ["send"] * 5 + ["call", "finish", "finish", "drop", "held", "sleep"]
            )
            if kind == "say":
                steps.append(r.choice([
                    audio(24), spoke(text()), heard(text()), done(), done(USAGE), written("t", thought=True),
                    content(interrupted=True), handle(), spoke(text(), turnComplete=True),
                    heard(text(), outputTranscription={"text": "w"}),
                ]))
            elif kind == "held":
                steps.append(r.choice([done(interactionStatus="IN_PROGRESS"), content(interactionStatus="IDLE"),
                                       done(interactionStatus="IDLE")]))
            elif kind == "send":
                steps.append(r.choice([
                    send("audio", bytes=64), send("text", text="t"), send("user_started"), send("user_stopped"),
                    send("interruption"), send("append", messages=[user(f"m{next(ids)}")], run_llm=True),
                    aggregated(r.choice([0, 1, 100])), send("configure", skip_tts=r.random() < 0.5),
                    send("update", messages=[user(f"u{next(ids)}")]),
                ]))
                if steps[-1]["frame"] == "interruption":
                    running = [i for i in running if i[1] == "search"]
            elif kind == "call":
                name = r.choice(["weather", "search"])
                id = f"c{next(ids)}"
                running.append((id, name))
                steps.append(call({"id": id, "name": name, "args": {"city": "x"}}))
            elif kind == "finish" and running:
                id, name = running[r.randrange(len(running))]
                last = name == "weather" or r.random() < 0.6
                if last:
                    running.remove((id, name))
                extra = {} if last else {"is_final": False}
                if r.random() < 0.3:
                    extra["run_llm"] = r.random() < 0.5
                steps.append(finish(id, r.choice(["ok", {"a": 1}, None]), **extra))
            elif kind == "drop" and failures < 2:
                failures += 1
                steps.append(drop())
            elif kind == "sleep":
                steps.append(sleep(0.5))
        if r.random() < 0.5:
            steps.append(send(r.choice(["end", "cancel"])))
        out.append({
            "name": f"fuzz {seed}", "steps": steps, "metrics": r.random() < 0.5,
            "settings": {"model": model, "vad": {"disabled": True} if r.random() < 0.4 else None},
            "functions": [{"name": "weather"}, {"name": "search", "cancel_on_interruption": False}],
        })
    return out


# ---------------------------------------------------------------- speech to text


def stt_scripts():
    s = []

    def add(name, steps, **kw):
        s.append({"name": name, "steps": steps, **kw})

    def interim(text, **kw):
        return content(interimInputTranscription={"text": text, **kw})

    def final(text, **kw):
        return content(inputTranscription={"text": text, **kw})

    add("an utterance", [
        send("audio", bytes=64), send("vad_started"), interim("he", languageCode="en-US"), interim("hello"),
        send("vad_stopped"), final("Hello.", languageCode="en-US"), send("audio", bytes=64), final("", languageCode="en"),
        final("Hola.", languageCode="es-XX"), content(turnComplete=True), say(setupComplete={}), say(goAway={}),
        content(interimInputTranscription={"text": "a"}, inputTranscription={"text": "b"}), send("end"),
    ], metrics=True)
    for name, settings in {
        "hints": {"languages": ["es-ES", "en"], "language_auto": True},
        "one language": {"language": "fr"},
        "no detection": {"language_auto": False},
        "detection": {"language_auto": True},
        "adapted": {"adaptation_phrases": ["oatmilk"], "mode": "SMART", "custom_vocabulary": ["x", "y"], "model": "other"},
    }.items():
        add(name, [send("audio", bytes=2)], settings=settings, options={"sample_rate": 8000})
    add("dropped", [drop(), send("audio", bytes=64), drop(1006, "", abort=True), drop(), send("audio", bytes=64)])
    add("dropped with a transcript owed", [send("vad_started"), interim("he"), drop(1008, "no"), send("vad_stopped"), final("x")])
    add("a good session forgives", [drop(), drop(), sleep(10.0), final("x"), drop(), send("audio", bytes=2)])
    add("refused at the start of a retry", [drop(refusals=[503]), send("audio", bytes=2)])
    add("refused until it gives up", [drop(refusals=[503, 403]), send("audio", bytes=2)])
    add("settings", [
        send("audio", bytes=2), send("stt_settings", delta={"language": "de"}), send("audio", bytes=2),
        send("stt_settings", delta={"language": "de"}), send("stt_settings", delta={"mode": "SMART"}),
    ])
    add("cancelled", [send("audio", bytes=2), send("cancel")])
    return s


# ---------------------------------------------------------------- setups


def setups():
    cases = []

    def add(name, settings=None, context=None, vertex=False, **options):
        cases.append({"name": name, "settings": settings or {}, "context": context, "vertex": vertex, "options": options})

    models = [OLD, LIVE1, G38, THINK, "gemini-3.1-flash-live-preview", "google/gemini-3.8-live", "gemini-4-live", "tunedModels/x"]
    tools = {**HI, "tools": [WEATHER, SEARCH]}
    for vertex in (False, True):
        for model in models:
            add(f"model {model}", {"model": model}, tools, vertex)
        add("defaults", vertex=vertex)
        add("sampling", {
            "temperature": 0.3, "top_p": 0.9, "top_k": 40, "seed": 7, "frequency_penalty": 0.1, "presence_penalty": 0.2,
            "max_tokens": 100, "voice": "Puck", "language": "de-DE", "modalities": "TEXT",
            "media_resolution": "MEDIA_RESOLUTION_LOW", "extra": {"ignored": 1},
        }, vertex=vertex)
        add("language enum", {"language_enum": "es"}, vertex=vertex)
        add("whole numbers", {"temperature": 1, "top_p": 1.0}, vertex=vertex)
        add("features", {
            "context_window_compression": {"enabled": True, "trigger_tokens": 1000}, "thinking": {"thinking_budget": 5, "include_thoughts": True},
            "enable_affective_dialog": True, "proactivity": {"proactive_audio": True},
            "vad": {"disabled": False, "start_sensitivity": "START_SENSITIVITY_HIGH", "end_sensitivity": "END_SENSITIVITY_LOW",
                    "prefix_padding_ms": 0, "silence_duration_ms": 300},
            "turn_coverage": "TURN_INCLUDES_ALL_INPUT",
        }, vertex=vertex)
        add("compression without a trigger", {"context_window_compression": {"enabled": True}}, vertex=vertex)
        add("compression off", {"context_window_compression": {"enabled": False, "trigger_tokens": 5}}, vertex=vertex)
        add("coverage alone", {"turn_coverage": "TURN_INCLUDES_ONLY_ACTIVITY"}, vertex=vertex)
        add("vad with nothing set", {"vad": {}}, vertex=vertex)
        add("thinking level", {"model": THINK, "thinking": {"thinking_level": "HIGH"}}, vertex=vertex)
        add("thinking without a level", {"model": THINK, "thinking": {"include_thoughts": True}}, vertex=vertex)
        add("instruction", {}, HI, vertex, system_instruction="Be brief.")
        add("native tools", {}, {**tools, "custom_tools": [{"google_search": {}}, {"code_execution": {}}]}, vertex)
        add("init tools", {}, None, vertex, tools=[SEARCH], custom_tools=[{"google_search": {}}])
        add("init tools with a context", {}, HI, vertex, tools=[SEARCH])
        add("schemas", {}, {**HI, "tools": [ODD_TOOL, WEATHER]}, vertex)
    return cases


ODD_TOOL = {
    "name": "odd",
    "description": "Odd",
    "properties": {
        "a": {"type": ["string", "null"], "x-hint": 1},
        "b": {"type": "integer", "enum": [1, 2]},
        "c": {"type": "string", "enum": ["x", "y"], "description": "pick"},
        "d": {"type": "object", "properties": {"x-kept": {"type": "string"}, "additionalProperties": {"type": "number"}},
              "additionalProperties": False, "required": ["x-kept"]},
        "e": {"type": "array", "items": {"anyOf": [{"type": "string"}, {"type": ["integer", "number"]}]}, "minItems": 1},
        "f": {"type": "string", "default": None, "format": "date"},
    },
    "required": ["a"],
}


async def run_setup(case):
    out = []
    async with Server() as server:
        service = build_llm(server.port, case)
        for f, wait in {"weather": True, "search": False}.items():
            service.register_function(f, None, cancel_on_interruption=wait, cancellable_by_llm=False)
        down, up = [], []
        service._next, service._prev = Recorder(down), Recorder(up)
        await service.setup(
            FrameProcessorSetup(
                clock=SystemClock(), task_manager=TaskManager(),
                pipeline_worker=SimpleNamespace(app_resources=None, worker_runner=None),
            )
        )
        await settle(server, down, up)
        if case["context"] is not None:
            await service.queue_frame(F.StartFrame())
            await service.queue_frame(F.LLMContextFrame(make_context(case["context"])))
            await settle(server, down, up)
        for ws in server.connections:
            headers = ws.request.headers
            out.append({
                "path": ws.request.path,
                "headers": {k: headers.get(k) for k in ("x-goog-api-key", "authorization", "content-type", "x-goog-user-project")},
                "client": headers.get("x-goog-api-client"),
            })
        messages = [m for _, m in server.heard if "setup" in m]
        await service.cleanup()
        return {**case, "connections": [{**o, "setup": m["setup"]} for o, m in zip(out, messages)], "errors": [f for f in up if f["frame"] == "ErrorFrame"]}


# ---------------------------------------------------------------- contexts


def tool_calls(*calls):
    return {"role": "assistant", "tool_calls": [
        {"id": i, "type": "function", "function": {"name": n, "arguments": a}} for i, n, a in calls]}


PIXEL = base64.b64encode(b"\x89PNG....").decode()


def contexts():
    part = lambda *parts: {"role": "user", "content": list(parts)}
    text = {"type": "text", "text": "look"}
    image = lambda url: {"type": "image_url", "image_url": {"url": url}}
    file = lambda kind, **kw: {"type": kind, "file": kw}
    system = {"role": "system", "content": "Sys"}
    cases = [
        [],
        [system],
        [system, user("Hi")],
        [system, bot("Hi")],
        [{"role": "developer", "content": "Dev"}],
        [{"role": "developer", "content": "Dev"}, user("Hi"), {"role": "system", "content": "later"}],
        [{"role": "system", "content": [{"type": "text", "text": "a"}, {"type": "text", "text": "b"}]}, user("Hi")],
        [system, part(text, image(f"data:image/png;base64,{PIXEL}"))],
        [part(image(f"data:image/png;base64,{PIXEL}"), text)],
        [part(image("https://x.example/a.jpg"))],
        [part(image("https://x.example/a.PNG?x=1"))],
        [part(image("https://x.example/no-extension"))],
        [part({"type": "input_audio", "input_audio": {"data": "AAEC", "format": "wav"}})],
        [part(file("file_base64", mime_type="application/pdf", file_data=f"data:application/pdf;base64,{PIXEL}"))],
        [part(file("file_url", mime_type="application/pdf", url="https://generativelanguage.googleapis.com/v1beta/files/abc"))],
        [part({"type": "file_data", "file_data": {"mime_type": "video/mp4", "file_uri": "gs://b/v.mp4"}})],
        [part({"type": "file_data", "file_data": {"file_uri": "gs://b/v.mp4"}})],
        [part({"type": "unknown"}, text)],
        [part({"type": "unknown"})],
        [user(""), user("x")],
        [user("")],
        [user("q"), tool_calls(("c1", "weather", '{"city": "Oslo"}')), {"role": "tool", "tool_call_id": "c1", "content": '{"t": 3}'}, bot("3")],
        [tool_calls(("c1", "a", "{}"), ("c2", "b", '{"x": 1}')), {"role": "tool", "tool_call_id": "c2", "content": "COMPLETED"}],
        [{"role": "tool", "tool_call_id": "zz", "content": "1"}],
        [system, {"role": "tool", "content": "1"}],
        [user("x"), async_tool_messages.build_started_message("c1"), async_tool_messages.build_final_result_message("c1", '"ok"')],
        [user("x"), {"role": "assistant", "content": [{"type": "text", "text": "y"}, {"type": "text", "text": "z"}]}],
        [user("x"), {"llm": "openai", "message": {"role": "user", "content": "no"}}],
    ]
    return [{"messages": c, "system_instruction": i} for c in cases for i in (None, "Own")]


async def run_context(case):
    adapter = GeminiLiveLLMAdapter()
    context = LLMContext(messages=make_messages(case["messages"]))
    try:
        params = await adapter.get_llm_invocation_params(context, system_instruction=case["system_instruction"])
    except Exception as e:
        return {**case, "error": str(e)}
    async def sent():
        out = []
        ws = SimpleNamespace(send=lambda m: out.append(json.loads(m)) or asyncio.sleep(0))
        client = SimpleNamespace(vertexai=False)
        session = sdk_live.AsyncSession(api_client=client, websocket=ws)
        await session.send_client_content(turns=params["messages"], turn_complete=True)
        return out[0]["client_content"].get("turns")

    turns = await sent() if params["messages"] else []
    return {**case, "system": params["system_instruction"], "turns": turns}


# ---------------------------------------------------------------- tables


def tables():
    codes = [language.value for language in Language]
    models = [
        "models/gemini-live-1", "gemini-live-1", "gemini-live-2.5-flash", "gemini-live-2.5-flash-native-audio", "models/gemini-2.5-flash-native-audio",
        "gemini-2.0-flash-live-001", "models/gemini-2.0-flash-live-001", "gemini-3-live", "models/gemini-3.1-flash-live-preview", "google/gemini-3.8-live", "gemini-3.8-live",
        "models/gemini-3.8-live-extended-thinking", "gemini-2.5-flash-exp-native-audio-thinking-dialog", "gemini-4-live", "gemini-4-live-thinking",
        "gemini-3.8", "gemini-3.10-live-thinking", "xgemini-2.5-flash", "projects/p/models/gemini-2.5-flash", "gemini-2.5flash", "gemini-x", "", "gemini-live-2", "gemini-2.", "a/gemini-3.8/b-thinking",
        "gemini-x/gemini-2.5-a",
    ]
    found = []
    for model in models:
        for vertex in (False, True):
            service = build_llm(1, {"settings": {"model": model}, "vertex": vertex})
            found.append({
                "model": model, "vertex": vertex, "gemini_3": service._uses_gemini_3_protocol, "status": service._expects_interaction_status,
                "non_blocking": service._supports_non_blocking_tools, "default_non_blocking": service._tools_default_to_non_blocking,
                "blocking": service._supports_blocking_tools,
            })
    types = mimetypes.MimeTypes()
    names = ["a.jpg", "a.JPEG", "a.png", "a.pdf", "a.txt", "b/c.mp4", "a.wav", "a.mp3", "a.webp", "a.tar.gz", "a.tgz", "a", "a.", ".pdf", "a.unknown", "a.gz",
             "a.svgz", "a.html", "a.md", "a.csv", "a.json", "https://x.example/p.gif?q=1", "https://x.example/p.gif#z", "a b.HTM", "data:text/plain,hi", "x.y/z", "a.Z"]
    return {
        "codes": codes, "live": [live.language_to_gemini_language(Language(c)) for c in codes],
        "stt": [language_to_google_stt_language(Language(c)) for c in codes], "models": found,
        "types_map": dict(sorted(types.types_map[1].items())), "names": [[n, *types.guess_type(n)] for n in names],
    }


# ---------------------------------------------------------------- files


async def files():
    """The File API against an HTTP server that records requests and answers from a list."""
    from aiohttp import web

    seen, answers = [], []

    async def answer(request):
        body = await request.read()
        seen.append({
            "method": request.method, "path": request.path_qs,
            "headers": {k: request.headers.get(k) for k in (
                "Content-Type", "Content-Length", "X-Goog-Upload-Protocol", "X-Goog-Upload-Command", "X-Goog-Upload-Offset",
                "X-Goog-Upload-Header-Content-Length", "X-Goog-Upload-Header-Content-Type") if k in request.headers},
            "body": base64.b64encode(body).decode(),
        })
        status, headers, text = answers.pop(0)
        headers = {k: v.replace("BASE", base) for k, v in headers.items()}
        return web.Response(status=status, headers=headers, text=text, content_type="application/json")

    app = web.Application()
    app.router.add_route("*", "/{tail:.*}", answer)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    base = f"http://127.0.0.1:{runner.addresses[0][1]}"
    api = GeminiFileAPI("k y&", f"{base}/v1beta/files")
    api.upload_base_url = f"{base}/upload/v1beta/files"
    link = {"X-Goog-Upload-URL": "BASE/session/1"}
    info = '{"file": {"name": "files/abc", "uri": "u"}}'
    cases = [
        ("upload", {"name": "doc.pdf", "data": "hello", "display_name": "Doc"}, [(200, link, ""), (200, {}, info)]),
        ("upload", {"name": "blob.zzz", "data": ""}, [(200, link, ""), (200, {}, info)]),
        ("upload", {"name": "doc.txt", "data": "x"}, [(403, {}, "denied")]),
        ("upload", {"name": "doc.txt", "data": "x"}, [(200, {}, "")]),
        ("upload", {"name": "doc.txt", "data": "x"}, [(200, link, ""), (500, {}, "oops")]),
        ("get", {"name": "files/abc"}, [(200, {}, '{"name": "files/abc"}')]),
        ("get", {"name": "abc"}, [(404, {}, "gone")]),
        ("list", {}, [(200, {}, '{"files": []}')]),
        ("list", {"page_size": 3, "page_token": "t/1 2"}, [(200, {}, '{"files": [], "nextPageToken": "z"}')]),
        ("list", {}, [(500, {}, "")]),
        ("delete", {"name": "https://h/v1beta/files/abc"}, [(200, {}, "{}")]),
        ("delete", {"name": "abc"}, [(403, {}, "")]),
    ]
    out = []
    with tempfile.TemporaryDirectory() as folder:
        for op, args, answered in cases:
            answers[:] = answered
            seen.clear()
            case = {"op": op, "args": args, "answers": [[s, h, t] for s, h, t in answered]}
            try:
                if op == "upload":
                    path = Path(folder) / args["name"]
                    path.write_text(args["data"])
                    result = await api.upload_file(str(path), args.get("display_name"))
                else:
                    result = await getattr(api, {"get": "get_file", "list": "list_files", "delete": "delete_file"}[op])(**args)
                case["result"] = result
            except Exception as e:
                case["error"] = str(e)
            out.append({**case, "requests": json.loads(json.dumps(seen))})
    await runner.cleanup()
    return out


async def main():
    out = Path(sys.argv[1])
    if not os.environ.get("ORACLE_LOG"):
        logger.remove()
    groups = {
        "setups": lambda: all_of(run_setup, setups()),
        "scripts": lambda: all_of(lambda s: run_script(s, build_llm), llm_scripts()),
        "fuzz": lambda: all_of(lambda s: run_script(s, build_llm), fuzz_scripts(28)),
        "stt": lambda: all_of(lambda s: run_script(s, build_stt), stt_scripts()),
        "contexts": lambda: all_of(run_context, contexts()),
        "tables": lambda: asyncio.sleep(0, tables()),
        "files": files,
    }
    for name in sys.argv[2:] or groups:
        data = await groups[name]()
        rows = data if isinstance(data, list) else [data]
        text = ",\n".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) for r in rows)
        (out / f"{name}.json").write_text(f"[\n{text}\n]\n" if isinstance(data, list) else f"{text}\n")
        print(name, len(rows), (out / f"{name}.json").stat().st_size)


async def all_of(run, cases):
    return [await run(c) for c in cases]


if __name__ == "__main__":
    asyncio.run(main())
