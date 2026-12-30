"""Record upstream LLM service behaviour for the `pipecat.llm` tests.

    python -I tools/oracle/llm.py testdata/llm [number of generated scripts]

Three files are written, each a JSON list:

requests.json  settings and context in, the HTTP request the OpenAI client was about to send out
streams.json   hand-written step scripts and the frames upstream pushed after each step
fuzz.json      the same, for generated scripts

A script drives a real `OpenAILLMService` whose HTTP transport is a fake the script controls, so
request building, the SDK's retries, SSE decoding and the function call runner are all upstream's.
Tool handlers wait for the script to finish them. Sleeps are real but short.
"""

import asyncio
import base64
import json
import random
import sys
from types import SimpleNamespace
from unittest.mock import patch

import httpx2
from loguru import logger
from openai import DefaultAsyncHttpxClient

import pipecat.services.openai.base_llm as base_llm
from pipecat.adapters.llm.schemas.function_schema import FunctionSchema
from pipecat.adapters.llm.schemas.tools_schema import ToolsSchema
from pipecat.clocks.system_clock import SystemClock
from pipecat.frames.frames import (
    CancelFrame,
    ClientFunctionCallResultFrame,
    EndFrame,
    FunctionCallResultProperties,
    InterruptionFrame,
    LLMCancelFunctionCallsFrame,
    LLMConfigureOutputFrame,
    LLMContextFrame,
    LLMContextSummaryRequestFrame,
    LLMUpdateSettingsFrame,
    StartFrame,
    TextFrame,
    TTSMetadataFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
    UserTurnResponseCancelFrame,
)
from pipecat.processors.aggregators.llm_context import LLMContext, LLMSpecificMessage
from pipecat.processors.frame_processor import FrameDirection, FrameProcessorSetup
from pipecat.services.openai.llm import OpenAILLMService
from pipecat.utils.asyncio.task_manager import TaskManager

DOWN, UP = FrameDirection.DOWNSTREAM, FrameDirection.UPSTREAM


# ---------------------------------------------------------------- transport


class Body(httpx2.AsyncByteStream):
    def __init__(self):
        self.queue = asyncio.Queue()

    async def __aiter__(self):
        while True:
            item = await self.queue.get()
            if item is None:
                return
            if isinstance(item, Exception):
                raise item
            yield item


class Exchange:
    """One request upstream sent, and the response the script gives it."""

    def __init__(self, request):
        self.request = request
        self.response = asyncio.get_running_loop().create_future()
        self.body = Body()


class Transport(httpx2.AsyncBaseTransport):
    def __init__(self):
        self.exchanges = []

    async def handle_async_request(self, request):
        await request.aread()
        exchange = Exchange(request)
        self.exchanges.append(exchange)
        answer = await exchange.response
        if isinstance(answer, Exception):
            raise answer
        return answer


def build_service(transport, settings, **kwargs):
    def client(**options):
        return DefaultAsyncHttpxClient(**options, transport=transport)

    with patch.object(base_llm, "DefaultAsyncHttpxClient", client):
        llm = OpenAILLMService(
            api_key=kwargs.pop("api_key", "sk-test"),
            settings=OpenAILLMService.Settings.from_mapping(settings),
            name="llm",
            **kwargs,
        )
    # Otherwise the first request waits for a thread to look the platform up.
    llm._client._platform = "Linux"
    return llm


# ---------------------------------------------------------------- frames


def describe(frame):
    name = type(frame).__name__
    out = {"frame": name}

    def add(*fields):
        for field in fields:
            out[field] = getattr(frame, field)

    if name == "LLMTextFrame":
        add("text", "skip_tts")
    elif name in ("LLMFullResponseStartFrame", "LLMFullResponseEndFrame"):
        add("skip_tts")
    elif name in ("TextFrame", "LLMThoughtTextFrame"):
        add("text")
    elif name == "LLMMessagesAppendFrame":
        out["messages"] = [{"llm": m.llm, "message": m.message} for m in frame.messages]
    elif name == "ErrorFrame":
        add("error")
        out["category"] = frame.category.name
    elif name == "MetricsFrame":
        out["data"] = []
        for d in frame.data:
            item = {"type": type(d).__name__, "processor": d.processor, "model": d.model}
            if type(d).__name__ == "LLMUsageMetricsData":
                item["usage"] = {
                    k: v
                    for k, v in d.value.model_dump().items()
                    if not k.endswith("audio_tokens")
                }
            out["data"].append(item)
    elif name == "FunctionCallsStartedFrame":
        out["calls"] = [
            {"name": c.function_name, "id": c.tool_call_id, "arguments": c.arguments}
            for c in frame.function_calls
        ]
        out["grouped"] = frame.group_id is not None
    elif name == "FunctionCallInProgressFrame":
        add("function_name", "tool_call_id", "arguments", "cancel_on_interruption", "client_function")
        out["grouped"] = frame.group_id is not None
    elif name == "FunctionCallResultFrame":
        add("function_name", "tool_call_id", "arguments", "result", "run_llm", "error")
        p = frame.properties
        out["properties"] = None if p is None else {"run_llm": p.run_llm, "is_final": p.is_final}
    elif name == "FunctionCallCancelFrame":
        add("function_name", "tool_call_id", "run_llm")
    elif name in ("BackgroundWorkStartedFrame", "BackgroundWorkFinishedFrame"):
        add("work_id")
    elif name == "LLMServiceMetadataFrame":
        out["kind"] = frame.kind.value
    elif name == "LLMContextSummaryResultFrame":
        add("request_id", "summary", "last_summarized_index", "error")
    return out


class Recorder:
    """Stands in for a neighbour: queues nothing, writes down what arrives."""

    def __init__(self, into):
        self.into = into

    async def queue_frame(self, frame, direction=DOWN, callback=None):
        self.into.append(describe(frame))


def make_context(spec):
    tools = spec.get("tools")
    kwargs = {}
    if tools:
        kwargs["tools"] = ToolsSchema(
            standard_tools=[
                FunctionSchema(t["name"], t["description"], t["properties"], t["required"])
                for t in tools
            ]
        )
    if spec.get("tool_choice") is not None:
        kwargs["tool_choice"] = spec["tool_choice"]
    messages = [
        LLMSpecificMessage(llm=m["llm"], message=m["message"]) if "llm" in m else m
        for m in spec.get("messages", [])
    ]
    return LLMContext(messages=messages, **kwargs)


# ---------------------------------------------------------------- scripts


def make_frame(step):
    kind = step["frame"]
    if kind == "context":
        frame = LLMContextFrame(make_context(step.get("context", HELLO)))
        frame.speculation = step.get("speculation", False)
        return frame
    if kind == "text":
        return TextFrame(step["text"])
    if kind == "interruption":
        return InterruptionFrame()
    if kind == "end":
        return EndFrame()
    if kind == "cancel":
        return CancelFrame()
    if kind == "configure":
        return LLMConfigureOutputFrame(skip_tts=step["skip_tts"])
    if kind == "settings":
        return LLMUpdateSettingsFrame(
            delta=OpenAILLMService.Settings.from_mapping(step["delta"])
        )
    if kind == "cancel_calls":
        return LLMCancelFunctionCallsFrame(tool_call_ids=step["ids"])
    if kind == "client_result":
        return ClientFunctionCallResultFrame(tool_call_id=step["id"], result=step["result"])
    if kind == "user_started":
        return UserStartedSpeakingFrame()
    if kind == "user_stopped":
        return UserStoppedSpeakingFrame()
    if kind == "response_cancel":
        return UserTurnResponseCancelFrame()
    if kind == "speakers":
        return TTSMetadataFrame(service_name="tts", speakers=step["speakers"])
    if kind == "summary":
        return LLMContextSummaryRequestFrame(
            request_id="r1",
            context=make_context(step["context"]),
            min_messages_to_keep=step["keep"],
            target_context_tokens=step["tokens"],
            summarization_prompt="Summarize.",
            summarization_timeout=step.get("timeout"),
        )
    raise ValueError(kind)


HELLO = {"messages": [{"role": "user", "content": "Hi"}]}


async def settle():
    for _ in range(3):
        await asyncio.sleep(0.003)


async def run_script(script):
    transport = Transport()
    options = dict(script.get("options", {}))
    llm = build_service(transport, dict(script.get("settings", {})), **options)
    down, up = [], []
    llm._next, llm._prev = Recorder(down), Recorder(up)

    waiting = {}

    async def handler(params):
        future = asyncio.get_running_loop().create_future()
        waiting[params.tool_call_id] = future
        while True:
            action = await future
            if action["op"] == "raise":
                raise RuntimeError(action["message"])
            if action["op"] == "detach":
                waiting[params.tool_call_id] = params.result_callback
                return
            properties = None
            if "is_final" in action or "run_llm" in action:
                properties = FunctionCallResultProperties(
                    run_llm=action.get("run_llm"), is_final=action.get("is_final", True)
                )
            final = action.get("is_final", True)
            if not final:
                future = asyncio.get_running_loop().create_future()
                waiting[params.tool_call_id] = future
            await params.result_callback(action["result"], properties=properties)
            if final:
                return

    for f in script.get("functions", []):
        common = {
            "cancel_on_interruption": f.get("cancel_on_interruption"),
            "timeout_secs": f.get("timeout_secs"),
        }
        if f.get("client"):
            llm.register_client_function(f["name"], run_llm=f.get("run_llm"), **common)
        else:
            llm.register_function(
                f["name"], handler, cancellable_by_llm=f.get("cancellable_by_llm"), **common
            )

    await llm.setup(
        FrameProcessorSetup(
            clock=SystemClock(),
            task_manager=TaskManager(),
            pipeline_worker=SimpleNamespace(app_resources=None, worker_runner=None),
            enable_metrics=script.get("metrics", False),
            enable_usage_metrics=script.get("metrics", False),
        )
    )
    await llm.queue_frame(StartFrame())
    await settle()
    record = []

    def take(step):
        record.append(
            {
                "step": step,
                "down": list(down),
                "up": list(up),
                "requests": len(transport.exchanges),
                "usable": llm.is_usable,
            }
        )
        down.clear()
        up.clear()

    take({"op": "start"})
    for step in script["steps"]:
        op = step["op"]
        if op == "send":
            await llm.queue_frame(make_frame(step), UP if step.get("dir") == "up" else DOWN)
        elif op == "head":
            x = transport.exchanges[step["request"]]
            x.response.set_result(
                httpx2.Response(
                    step.get("status", 200),
                    headers=step.get("headers", {"content-type": "text/event-stream"}),
                    stream=x.body,
                    # On HTTP/1.1 the SDK also waits for the end of the body after `[DONE]`.
                    extensions={"http_version": b"HTTP/2"},
                )
            )
        elif op == "chunk":
            data = base64.b64decode(step["b64"]) if "b64" in step else step["data"].encode()
            transport.exchanges[step["request"]].body.queue.put_nowait(data)
        elif op == "close":
            transport.exchanges[step["request"]].body.queue.put_nowait(None)
        elif op == "fail":
            error = {
                "connect": httpx2.ConnectError("refused"),
                "read": httpx2.ReadError("reset"),
                "timeout": httpx2.ReadTimeout("slow"),
            }[step["error"]]
            x = transport.exchanges[step["request"]]
            if x.response.done():
                x.body.queue.put_nowait(error)
            else:
                x.response.set_result(error)
        elif op in ("finish", "raise", "detach"):
            target = waiting.get(step["id"])
            if callable(target):
                await target(step["result"])
            elif target is not None and not target.done():
                target.set_result(step)
        elif op == "unregister":
            llm.unregister_function(step["name"])
        elif op == "sleep":
            await asyncio.sleep(step["secs"] + 0.02)
        await settle()
        take(step)
    out = dict(script)
    del out["steps"]
    out["record"] = record
    out["bodies"] = [json.loads(x.request.content) for x in transport.exchanges]
    for x in transport.exchanges:
        if not x.response.done():
            x.response.cancel()
    await llm.cleanup()
    return out


# ---------------------------------------------------------------- stream content


def delta(content=None, tools=None, **extra):
    choice = {"index": 0, "delta": {}, "finish_reason": extra.pop("finish", None)}
    if content is not None:
        choice["delta"]["content"] = content
    if tools is not None:
        choice["delta"]["tool_calls"] = tools
    choice["delta"].update(extra)
    return {
        "id": "c1",
        "object": "chat.completion.chunk",
        "created": 1,
        "model": "gpt-4.1-2025-04-14",
        "choices": [choice],
        "usage": None,
    }


def usage_chunk(prompt=20, completion=7, details=True):
    usage = {
        "prompt_tokens": prompt,
        "completion_tokens": completion,
        "total_tokens": prompt + completion,
    }
    if details:
        usage["prompt_tokens_details"] = {"cached_tokens": 4, "audio_tokens": 0}
        usage["completion_tokens_details"] = {"reasoning_tokens": 3}
    return {**delta(), "choices": [], "usage": usage}


def sse(*payloads, done=False, newline="\n"):
    lines = [f"data: {json.dumps(p, ensure_ascii=False)}{newline}{newline}" for p in payloads]
    if done:
        lines.append(f"data: [DONE]{newline}{newline}")
    return "".join(lines)


def call_deltas(calls):
    """The chunks of a response that calls tools, arguments in pieces."""
    out = []
    for i, (name, tool_id, arguments) in enumerate(calls):
        out.append(
            delta(
                tools=[
                    {
                        "index": i,
                        "id": tool_id,
                        "type": "function",
                        "function": {"name": name, "arguments": ""},
                    }
                ]
            )
        )
        half = len(arguments) // 2
        for part in (arguments[:half], arguments[half:]):
            out.append(delta(tools=[{"index": i, "function": {"arguments": part}}]))
    return out


def respond(request, *payloads, usage=True):
    """Answer a request in full."""
    tail = [usage_chunk()] if usage else []
    return [
        {"op": "head", "request": request},
        {"op": "chunk", "request": request, "data": sse(*payloads, *tail, done=True)},
        {"op": "close", "request": request},
    ]


def send(frame, **fields):
    return {"op": "send", "frame": frame, **fields}


def calls_response(*calls, request=0):
    return [send("context"), *respond(request, *call_deltas(calls), usage=False)]


W, T, S = ("get_weather", "call_1", '{"city": "Paris"}'), ("get_time", "call_2", "{}"), ("slow", "call_3", '{"n": 1}')
WEATHER = {"name": "get_weather"}
TIME = {"name": "get_time"}
SLOW = {"name": "slow", "cancel_on_interruption": False}


def scripts():
    text = "Héllo wörld 👋 你好"
    raw = sse(delta(role="assistant", content=""), delta(text), usage_chunk(), done=True).encode()
    split = [
        {"op": "chunk", "request": 0, "b64": base64.b64encode(raw[i : i + 7]).decode()}
        for i in range(0, len(raw), 7)
    ]
    yield "text reply with metrics", {
        "metrics": True,
        "steps": [
            send("context"),
            {"op": "head", "request": 0},
            {"op": "chunk", "request": 0, "data": ": ping\n\n"},
            {"op": "chunk", "request": 0, "data": sse(delta(role="assistant", content=""))},
            {"op": "chunk", "request": 0, "data": sse(delta("Hello"), delta(" there"))},
            {"op": "chunk", "request": 0, "data": sse(delta(finish="stop"), usage_chunk())},
            {"op": "chunk", "request": 0, "data": "data: [DONE]\n\n"},
            {"op": "close", "request": 0},
        ],
    }
    yield "chunks split every seven bytes", {
        "steps": [send("context"), {"op": "head", "request": 0}, *split, {"op": "close", "request": 0}]
    }
    yield "carriage return line endings", {
        "steps": [
            send("context"),
            {"op": "head", "request": 0},
            {"op": "chunk", "request": 0, "data": sse(delta("a"), delta("b"), done=True, newline="\r\n")},
            {"op": "close", "request": 0},
        ]
    }
    yield "stream ends without a done marker", {
        "metrics": True,
        "steps": [
            send("context"),
            {"op": "head", "request": 0},
            {"op": "chunk", "request": 0, "data": sse(delta("a"), usage_chunk(details=False)) + "data: {\"x\""},
            {"op": "close", "request": 0},
        ],
    }
    yield "usage snapshots on every chunk", {
        "metrics": True,
        "steps": [
            send("context"),
            *respond(0, {**delta("a"), "usage": usage_chunk(20, 1)["usage"]}, usage_chunk(20, 5)),
        ],
    }
    yield "queued frames wait for the response", {
        "steps": [
            send("context"),
            send("text", text="after"),
            send("user_started"),
            *respond(0, delta("a")),
        ]
    }
    yield "interrupted mid stream", {
        "metrics": True,
        "steps": [
            send("context"),
            send("text", text="dropped"),
            {"op": "head", "request": 0},
            {"op": "chunk", "request": 0, "data": sse({**delta("a"), "usage": usage_chunk()["usage"]})},
            send("interruption"),
            {"op": "chunk", "request": 0, "data": sse(delta("late"))},
            send("context"),
            *respond(1, delta("b")),
        ],
    }
    yield "interrupted before the response head", {
        "metrics": True,
        "steps": [send("context"), send("interruption"), send("context"), *respond(1, delta("b"))],
    }
    yield "cancelled mid stream", {
        "steps": [
            send("context"),
            {"op": "head", "request": 0},
            {"op": "chunk", "request": 0, "data": sse(delta("a"))},
            send("cancel"),
        ]
    }
    yield "end waits for the response", {
        "steps": [send("context"), send("end"), *respond(0, delta("a"))]
    }
    for status, body in [
        (400, {"error": {"message": "It's \"bad\"", "type": "invalid_request_error", "param": None, "code": None}}),
        (400, {"error": {"message": "filtered", "code": "content_filter"}}),
        (401, {"error": {"message": "Incorrect API key", "code": "invalid_api_key"}}),
        (402, {"detail": [1, 2.5, True, "x\ny"]}),
        (403, "forbidden"),
        (404, ""),
        (413, {"error": "too large"}),
        (422, [1]),
        (418, {"a": {}}),
    ]:
        data = body if isinstance(body, str) else json.dumps(body)
        yield f"status {status} {data[:30]}", {
            "metrics": True,
            "steps": [
                send("context"),
                {"op": "head", "request": 0, "status": status, "headers": {}},
                {"op": "chunk", "request": 0, "data": data},
                {"op": "close", "request": 0},
                send("settings", delta={"temperature": 0.5}),
            ],
        }
    picture = {
        "messages": [
            {"role": "user", "content": [{"type": "image_url", "image_url": {"url": "https://x.test/a.png"}}]}
        ]
    }
    yield "bad request with a file blames the application", {
        "steps": [
            send("context", context=picture),
            {"op": "head", "request": 0, "status": 400, "headers": {}},
            {"op": "chunk", "request": 0, "data": '{"error": {"message": "bad image"}}'},
            {"op": "close", "request": 0},
        ]
    }
    yield "unsupported file type", {
        "steps": [
            send(
                "context",
                context={
                    "messages": [
                        {
                            "role": "user",
                            "content": [
                                {
                                    "type": "file_base64",
                                    "file": {
                                        "file_data": "data:text/csv;base64,YQ==",
                                        "filename": "a.csv",
                                        "mime_type": "text/csv",
                                    },
                                }
                            ],
                        }
                    ]
                },
            )
        ]
    }
    yield "server errors are retried twice then reported", {
        "steps": [
            send("context"),
            {"op": "head", "request": 0, "status": 500, "headers": {}},
            {"op": "sleep", "secs": 0.55},
            {"op": "head", "request": 1, "status": 503, "headers": {}},
            {"op": "sleep", "secs": 1.05},
            {"op": "head", "request": 2, "status": 500, "headers": {}},
            {"op": "chunk", "request": 2, "data": "oops"},
            {"op": "close", "request": 2},
        ]
    }
    yield "rate limit honours retry-after", {
        "steps": [
            send("context"),
            {"op": "head", "request": 0, "status": 429, "headers": {"retry-after-ms": "100"}},
            {"op": "sleep", "secs": 0.05},
            {"op": "sleep", "secs": 0.1},
            *respond(1, delta("ok")),
        ]
    }
    yield "a long retry-after is not waited for", {
        "steps": [
            send("context"),
            {"op": "head", "request": 0, "status": 429, "headers": {"retry-after": "121"}},
            {"op": "chunk", "request": 0, "data": "{}"},
            {"op": "close", "request": 0},
        ]
    }
    yield "the server can forbid a retry", {
        "steps": [
            send("context"),
            {"op": "head", "request": 0, "status": 500, "headers": {"x-should-retry": "false"}},
            {"op": "close", "request": 0},
        ]
    }
    yield "the server can ask for a retry", {
        "steps": [
            send("context"),
            {"op": "head", "request": 0, "status": 400, "headers": {"x-should-retry": "true", "retry-after-ms": "10"}},
            {"op": "sleep", "secs": 0.02},
            *respond(1, delta("ok")),
        ]
    }
    yield "refused connections are retried then reported", {
        "steps": [
            send("context"),
            {"op": "fail", "request": 0, "error": "connect"},
            {"op": "sleep", "secs": 0.55},
            {"op": "fail", "request": 1, "error": "connect"},
            {"op": "sleep", "secs": 1.05},
            {"op": "fail", "request": 2, "error": "connect"},
        ]
    }
    yield "connection lost mid stream", {
        "metrics": True,
        "steps": [
            send("context"),
            {"op": "head", "request": 0},
            {"op": "chunk", "request": 0, "data": sse({**delta("a"), "usage": usage_chunk()["usage"]})},
            {"op": "fail", "request": 0, "error": "read"},
        ],
    }
    yield "a silent server is retried then reported", {
        "steps": [
            send("context"),
            {"op": "fail", "request": 0, "error": "timeout"},
            {"op": "sleep", "secs": 0.55},
            {"op": "fail", "request": 1, "error": "timeout"},
            {"op": "sleep", "secs": 1.05},
            {"op": "fail", "request": 2, "error": "timeout"},
        ]
    }
    yield "the stream goes silent", {
        "steps": [
            send("context"),
            {"op": "head", "request": 0},
            {"op": "chunk", "request": 0, "data": sse(delta("a"))},
            {"op": "fail", "request": 0, "error": "timeout"},
        ]
    }
    yield "error event in the stream", {
        "steps": [
            send("context"),
            {"op": "head", "request": 0},
            {"op": "chunk", "request": 0, "data": sse(delta("a"), {"error": {"message": "overloaded", "code": 1}})},
        ]
    }
    yield "error event without a message", {
        "steps": [
            send("context"),
            {"op": "head", "request": 0},
            {"op": "chunk", "request": 0, "data": sse({"error": "x"})},
        ]
    }
    yield "retry on timeout reissues once without a limit", {
        "options": {"retry_on_timeout": True, "retry_timeout_secs": 0.1},
        "steps": [
            send("context"),
            {"op": "sleep", "secs": 0.05},
            {"op": "sleep", "secs": 0.05},
            {"op": "sleep", "secs": 0.15},
            *respond(1, delta("ok")),
        ],
    }
    yield "retry on timeout stops at the response head", {
        "options": {"retry_on_timeout": True, "retry_timeout_secs": 0.1},
        "steps": [
            send("context"),
            {"op": "head", "request": 0},
            {"op": "sleep", "secs": 0.15},
            {"op": "chunk", "request": 0, "data": sse(delta("ok"), done=True)},
            {"op": "close", "request": 0},
        ],
    }
    yield "no retry on timeout by default", {
        "steps": [send("context"), {"op": "sleep", "secs": 0.2}, *respond(0, delta("ok"))]
    }

    yield "skip tts applies to response frames", {
        "steps": [send("configure", skip_tts=True), send("context"), *respond(0, delta("a"))]
    }
    yield "settings change the next request", {
        "settings": {"model": "gpt-4o", "temperature": 0.1, "seed": 3, "service_tier": "flex"},
        "steps": [
            send("settings", delta={"model": "gpt-4.1-mini", "seed": None, "system_instruction": "Be brief."}),
            send("context"),
            *respond(0, delta("a")),
        ],
    }
    yield "speakers are taught", {
        "settings": {"system_instruction": "Base."},
        "steps": [
            send("speakers", speakers=["Ann", "Bob"]),
            send("context"),
            *respond(0, delta("a")),
            send("speakers", speakers=["Ann"], dir="up"),
            send("context"),
            *respond(1, delta("b")),
        ],
    }

    # Function calls.
    yield "one call and its result", {
        "metrics": True,
        "functions": [WEATHER],
        "steps": [*calls_response(W), {"op": "finish", "id": "call_1", "result": {"temp": 21}}],
    }
    yield "text before a call", {
        "functions": [WEATHER],
        "steps": [
            send("context"),
            *respond(0, delta("Let me look."), *call_deltas([W])),
            {"op": "finish", "id": "call_1", "result": "ok", "run_llm": False},
        ],
    }
    yield "parallel calls", {
        "functions": [WEATHER, TIME, SLOW],
        "steps": [
            *calls_response(W, T, S),
            {"op": "finish", "id": "call_2", "result": 1},
            {"op": "finish", "id": "call_1", "result": None},
            {"op": "finish", "id": "call_3", "result": "half", "is_final": False},
            {"op": "finish", "id": "call_3", "result": "all"},
        ],
    }
    yield "sequential calls", {
        "options": {"run_in_parallel": False},
        "functions": [WEATHER, TIME, SLOW],
        "steps": [
            *calls_response(W, T, S),
            {"op": "finish", "id": "call_1", "result": 1},
            {"op": "finish", "id": "call_2", "result": 2},
            {"op": "finish", "id": "call_3", "result": 3},
        ],
    }
    yield "ungrouped calls", {
        "options": {"group_parallel_tools": False},
        "functions": [WEATHER, TIME],
        "steps": calls_response(W, T),
    }
    yield "missing function", {
        "functions": [WEATHER],
        "steps": [*calls_response(W, T), {"op": "finish", "id": "call_1", "result": 1}],
    }
    yield "catch-all handler", {
        "functions": [{"name": None}],
        "steps": [*calls_response(W), {"op": "finish", "id": "call_1", "result": 1}],
    }
    yield "handler fails", {
        "functions": [WEATHER],
        "steps": [*calls_response(W), {"op": "raise", "id": "call_1", "message": "boom"}],
    }
    yield "handler returns and reports later", {
        "functions": [{**WEATHER, "timeout_secs": 0.1}],
        "steps": [
            *calls_response(W),
            {"op": "detach", "id": "call_1"},
            {"op": "sleep", "secs": 0.15},
            send("interruption"),
            {"op": "finish", "id": "call_1", "result": "late"},
            {"op": "finish", "id": "call_1", "result": "twice"},
        ],
    }
    yield "intermediate result on a synchronous call is refused", {
        "functions": [WEATHER],
        "steps": [
            *calls_response(W),
            {"op": "finish", "id": "call_1", "result": "half", "is_final": False},
            {"op": "finish", "id": "call_1", "result": "all"},
        ],
    }
    yield "bad arguments drop the call", {
        "functions": [WEATHER],
        "steps": calls_response(("get_weather", "call_1", '{"city": ')),
    }
    yield "interruption cancels only calls that allow it", {
        "functions": [WEATHER, TIME, SLOW],
        "steps": [
            *calls_response(W, S, T),
            send("interruption"),
            {"op": "finish", "id": "call_1", "result": "late"},
            {"op": "finish", "id": "call_3", "result": "kept"},
        ],
    }
    yield "interruption in a sequential run starts the next call", {
        "options": {"run_in_parallel": False},
        "functions": [WEATHER, TIME],
        "steps": [*calls_response(W, T), send("interruption"), {"op": "finish", "id": "call_2", "result": 2}],
    }
    yield "timeouts", {
        "options": {"function_call_timeout_secs": 0.2},
        "functions": [{**WEATHER, "timeout_secs": 0.1}, TIME, {**SLOW, "timeout_secs": 0.3}],
        "steps": [
            *calls_response(W, T, S),
            {"op": "finish", "id": "call_3", "result": "half", "is_final": False},
            {"op": "sleep", "secs": 0.1},
            {"op": "sleep", "secs": 0.08},
            {"op": "sleep", "secs": 0.1},
            {"op": "finish", "id": "call_3", "result": "late"},
        ],
    }
    yield "sequential timeout starts the next call", {
        "options": {"run_in_parallel": False, "function_call_timeout_secs": 0.1},
        "functions": [WEATHER, TIME],
        "steps": [*calls_response(W, T), {"op": "sleep", "secs": 0.1}, {"op": "finish", "id": "call_2", "result": 2}],
    }
    yield "calls cancelled by frame", {
        "functions": [WEATHER, SLOW],
        "steps": [*calls_response(W, S), send("cancel_calls", ids=["call_3", "nope"], dir="up"), {"op": "finish", "id": "call_1", "result": 1}],
    }
    yield "client functions", {
        "functions": [
            {"name": "get_weather", "client": True},
            {"name": "get_time", "client": True, "run_llm": False, "timeout_secs": 0.1},
            SLOW,
        ],
        "steps": [
            *calls_response(W, T, S),
            send("client_result", id="call_3", result="refused", dir="up"),
            send("client_result", id="call_1", result={"a": 1}, dir="up"),
            send("client_result", id="call_1", result="again"),
            send("client_result", id="call_2", result=None),
        ],
    }
    yield "client function times out", {
        "functions": [{"name": "get_weather", "client": True, "timeout_secs": 0.05}],
        "steps": [*calls_response(W), {"op": "sleep", "secs": 0.05}, send("client_result", id="call_1", result=1)],
    }
    yield "unregistered while queued", {
        "options": {"run_in_parallel": False},
        "functions": [WEATHER, TIME],
        "steps": [
            *calls_response(W, T),
            {"op": "unregister", "name": "get_time"},
            {"op": "finish", "id": "call_1", "result": 1},
        ],
    }
    yield "end stops the sequential runner", {
        "options": {"run_in_parallel": False},
        "functions": [WEATHER, TIME],
        "steps": [*calls_response(W, T), send("end"), {"op": "finish", "id": "call_1", "result": 1}],
    }
    cancellable = {**SLOW, "cancellable_by_llm": True}
    S2 = ("slow", "call_4", '{"n": 2}')
    yield "the model cancels its only running call", {
        "functions": [cancellable],
        "settings": {"system_instruction": "Base."},
        "steps": [*calls_response(S), *calls_response(("cancel_slow", "call_9", "{}"), request=1)],
    }
    yield "the model has to say which call to cancel", {
        "functions": [cancellable],
        "steps": [
            *calls_response(S, S2),
            *calls_response(("cancel_slow", "call_9", "{}"), request=1),
            *calls_response(("cancel_slow", "call_10", '{"tool_call_id": "zz"}'), request=2),
            *calls_response(("cancel_slow", "call_11", '{"tool_call_id": "call_4"}'), request=3),
            {"op": "finish", "id": "call_3", "result": 1},
            *calls_response(("cancel_slow", "call_12", "{}"), request=4),
        ],
    }
    yield "a non-contiguous tool index", {
        "functions": [WEATHER],
        "steps": [
            send("context"),
            *respond(
                0,
                delta(tools=[{"index": 1, "id": "call_1", "function": {"name": "get_weather", "arguments": "{}"}}]),
            ),
        ],
    }

    # Speculation.
    yield "speculative reply is held until the turn ends", {
        "steps": [
            send("context", speculation=True),
            *respond(0, delta("a")),
            send("text", text="later"),
            send("user_stopped"),
            send("text", text="now"),
        ]
    }
    yield "speculative reply is withdrawn", {
        "steps": [
            send("context", speculation=True),
            {"op": "head", "request": 0},
            {"op": "chunk", "request": 0, "data": sse(delta("a"))},
            send("text", text="queued"),
            send("response_cancel"),
            send("user_stopped"),
            send("context"),
            *respond(1, delta("b")),
        ]
    }
    yield "a speculative tool call withdraws the speculation", {
        "functions": [WEATHER],
        "steps": [send("context", speculation=True), *respond(0, *call_deltas([W]))],
    }
    yield "a confirmed speculation runs its tool call", {
        "functions": [WEATHER],
        "steps": [
            send("context", speculation=True),
            {"op": "head", "request": 0},
            send("user_stopped"),
            {"op": "chunk", "request": 0, "data": sse(*call_deltas([W]), done=True)},
            {"op": "close", "request": 0},
        ],
    }

    # Summaries.
    talk = {
        "messages": [
            {"role": "system", "content": "S"},
            {"role": "user", "content": "one"},
            {"role": "assistant", "content": [{"type": "text", "text": "two"}, {"type": "text", "text": "three"}]},
            {"role": "assistant", "content": None, "tool_calls": [{"id": "x", "type": "function", "function": {"name": "f", "arguments": "{}"}}]},
            {"role": "tool", "tool_call_id": "x", "content": "done"},
            {"role": "user", "content": "last"},
        ]
    }
    reply = {"id": "x", "object": "chat.completion", "created": 1, "model": "m", "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": "  A summary. "}}]}
    empty = json.loads(json.dumps(reply))
    empty["choices"][0]["message"]["content"] = None

    def answer(body, status=200):
        return [
            {"op": "head", "request": 0, "status": status, "headers": {"content-type": "application/json"}},
            {"op": "chunk", "request": 0, "data": json.dumps(body)},
            {"op": "close", "request": 0},
        ]

    yield "summary", {"steps": [send("summary", context=talk, keep=1, tokens=500), *answer(reply)]}
    yield "summary keeps an unresolved call", {
        "steps": [send("summary", context=talk, keep=2, tokens=500), *answer(reply)]
    }
    yield "summary is empty", {"steps": [send("summary", context=talk, keep=1, tokens=500), *answer(empty)]}
    yield "summary of nothing", {"steps": [send("summary", context=talk, keep=6, tokens=500)]}
    yield "summary fails", {
        "steps": [send("summary", context=talk, keep=1, tokens=500), *answer({"error": {"message": "no"}}, 400)]
    }
    yield "summary times out", {
        "steps": [send("summary", context=talk, keep=1, tokens=500, timeout=0.1), {"op": "sleep", "secs": 0.1}, send("context"), *respond(1, delta("a"))]
    }


def fuzz_script(rng):
    """A random conversation of tool calls, results, interruptions and cancellations."""
    names = ["f0", "f1", "f2"]
    functions = []
    for name in names:
        if rng.random() < 0.85:
            functions.append(
                {
                    "name": name,
                    "cancel_on_interruption": rng.random() < 0.5,
                    "client": rng.random() < 0.25,
                }
            )
    if rng.random() < 0.15:
        functions.append({"name": None})
    options = {
        "run_in_parallel": rng.random() < 0.6,
        "group_parallel_tools": rng.random() < 0.7,
    }
    steps = []
    request = 0
    ids = []
    streaming = False
    client_ids = {f["name"] for f in functions if f.get("client")}
    name_of = {}
    for _ in range(rng.randint(8, 24)):
        roll = rng.random()
        if roll < 0.3:
            if streaming:
                continue
            payloads = [delta(rng.choice(["a", "é", "😀 "])) for _ in range(rng.randint(0, 2))]
            calls = []
            for _ in range(rng.randint(0, 3)):
                name = rng.choice(names + ["ghost"])
                tool_id = f"c{len(ids)}"
                ids.append(tool_id)
                name_of[tool_id] = name
                calls.append((name, tool_id, json.dumps({"n": len(ids)})))
            chunks = [*payloads, *call_deltas(calls), usage_chunk(details=False)]
            slim = [{k: v for k, v in c.items() if k in ("choices", "usage") and v} for c in chunks]
            body = sse(*slim, done=True).encode()
            steps.append(send("context", speculation=rng.random() < 0.15))
            steps.append({"op": "head", "request": request})
            at = 0
            stop = rng.random() < 0.15
            while at < len(body):
                n = rng.randint(1, len(body))
                piece = body[at : at + n]
                at += n
                if stop and at >= len(body):
                    streaming = True
                    break
                steps.append(
                    {"op": "chunk", "request": request, "b64": base64.b64encode(piece).decode()}
                )
            if not streaming:
                steps.append({"op": "close", "request": request})
            request += 1
        elif roll < 0.6 and ids:
            tool_id = rng.choice(ids)
            if name_of[tool_id] in client_ids:
                steps.append(send("client_result", id=tool_id, result=rng.randint(0, 9)))
            elif rng.random() < 0.15:
                steps.append({"op": "raise", "id": tool_id, "message": "boom"})
            else:
                step = {"op": "finish", "id": tool_id, "result": rng.randint(0, 9)}
                if rng.random() < 0.3:
                    step["is_final"] = rng.random() < 0.5
                if rng.random() < 0.3:
                    step["run_llm"] = rng.random() < 0.5
                steps.append(step)
        elif roll < 0.72:
            steps.append(send("interruption"))
            streaming = False
        elif roll < 0.8 and ids:
            steps.append(send("cancel_calls", ids=rng.sample(ids, min(2, len(ids)))))
        elif roll < 0.9:
            steps.append(send("text", text=str(len(steps))))
        else:
            steps.append(send(rng.choice(["user_started", "user_stopped", "response_cancel"])))
    return {"functions": functions, "options": options, "metrics": rng.random() < 0.5, "steps": steps}


# ---------------------------------------------------------------- requests


def request_cases():
    tools = [
        {
            "name": "get_weather",
            "description": "Weather",
            "properties": {"city": {"type": "string", "enum": ["a", "b"]}},
            "required": ["city"],
        }
    ]
    file_item = lambda mime, data: {
        "type": "file_base64",
        "file": {"file_data": data, "filename": "f", "mime_type": mime},
    }
    yield "defaults", {}, HELLO, {}
    yield "every setting", {
        "model": "gpt-4o",
        "system_instruction": "Be brief.",
        "temperature": 0.7,
        "top_p": 1,
        "top_k": 40,
        "max_tokens": 100,
        "max_completion_tokens": 200,
        "frequency_penalty": -0.5,
        "presence_penalty": 1.5,
        "seed": 42,
    }, HELLO, {"service_tier": "priority"}
    yield "null settings are sent as null", {"temperature": None, "seed": None}, HELLO, {}
    yield "extra", {
        "temperature": 0.2,
        "reasoning_effort": "low",
        "extra_body": {"top_k": 5, "temperature": 0.9},
        "extra_headers": {"X-Test": "1"},
    }, HELLO, {}
    yield "tools", {}, {**HELLO, "tools": tools, "tool_choice": "auto"}, {}
    yield "tool choice object", {}, {
        **HELLO,
        "tools": tools,
        "tool_choice": {"type": "function", "function": {"name": "get_weather"}},
    }, {}
    yield "roles and media", {"system_instruction": "Sys"}, {
        "messages": [
            {"role": "system", "content": "old"},
            {"role": "developer", "content": "dev"},
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "look"},
                    file_item("image/png", "data:image/png;base64,AA=="),
                    file_item("application/pdf", "data:application/pdf;base64,AA=="),
                    {"type": "input_audio", "input_audio": {"data": "AA", "format": "wav"}},
                ],
            },
            {"llm": "openai", "message": {"role": "user", "content": "mine"}},
            {"llm": "google", "message": {"role": "user", "content": "theirs"}},
        ]
    }, {}
    yield "developer role unsupported", {}, {
        "messages": [{"role": "developer", "content": "dev", "name": "x"}, {"role": "user", "content": "u"}]
    }, {"developer_role": False}
    yield "client options", {}, HELLO, {
        "base_url": "https://example.test/api/v2/",
        "organization": "org",
        "project": "proj",
        "default_headers": {"X-A": "b"},
    }
    yield "empty context", {}, {"messages": []}, {}


INFERENCE = [
    {},
    {"max_tokens": 50},
    {"system_instruction": "Other."},
    {"response_schema": {"type": "object", "properties": {}, "required": [], "additionalProperties": False}},
]


async def record_request(settings, context, options, inference=None):
    transport = Transport()
    options = dict(options)
    developer = options.pop("developer_role", True)
    llm = build_service(transport, settings, **options)
    llm.supports_developer_role = developer
    if inference is None:
        coroutine = llm.get_chat_completions(make_context(context))
    else:
        coroutine = llm.run_inference(make_context(context), **inference)
    task = asyncio.create_task(coroutine)
    while not transport.exchanges and not task.done():
        await asyncio.sleep(0.001)
    if task.done():
        task.result()
    task.cancel()
    request = transport.exchanges[0].request
    keep = ("authorization", "content-type", "openai-organization", "openai-project", "x-a", "x-test")
    return {
        "method": request.method,
        "url": str(request.url),
        "headers": {k: v for k, v in request.headers.items() if k in keep},
        "body": json.loads(request.content),
    }


async def main(out, seeds=60):
    logger.remove()
    requests = []
    for name, settings, context, options in request_cases():
        for inference in [None, *INFERENCE] if name in ("defaults", "every setting") else [None]:
            requests.append(
                {
                    "name": name,
                    "settings": settings,
                    "context": context,
                    "options": options,
                    "inference": inference,
                    "request": await record_request(settings, context, options, inference),
                }
            )
    streams = []
    for name, script in scripts():
        streams.append({"name": name, **await run_script(script)})
    fuzz = []
    for seed in range(seeds):
        result = await run_script(fuzz_script(random.Random(seed)))
        del result["bodies"]
        fuzz.append({"name": f"seed {seed}", **result})
    for name, cases in [("requests", requests), ("streams", streams), ("fuzz", fuzz)]:
        with open(f"{out}/{name}.json", "w") as f:
            f.write("[\n" + ",\n".join(json.dumps(c, ensure_ascii=False, separators=(",", ":")) for c in cases) + "\n]\n")
        print(name, len(cases))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], *map(int, sys.argv[2:])))
