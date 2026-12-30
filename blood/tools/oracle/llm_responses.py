"""Record what upstream's Responses API services do for the `pipecat.llm_providers` tests.

    python -I tools/oracle/llm_responses.py testdata/llm_providers

responses_requests.json  service, options, settings and context in, the HTTP request upstream was about to send out
responses_streams.json   HTTP step scripts and the frames upstream pushed after each step, as `llm.py` records them
responses_socket.json    the same for the WebSocket service, with the connections it opened and the messages it sent

Nothing leaves the process: the HTTP transport is the fake of `llm.py`, and the WebSocket one of this file.
"""

import asyncio
import contextvars
import importlib.util
import json
import random
import sys
import warnings
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from loguru import logger
from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosedError, ConnectionClosedOK, InvalidStatus
from websockets.frames import Close
from websockets.http11 import Response
from websockets.protocol import State

spec = importlib.util.spec_from_file_location("providers_oracle", Path(__file__).with_name("llm_providers.py"))
providers = importlib.util.module_from_spec(spec)
spec.loader.exec_module(providers)
base = providers.base

import pipecat.services.openai.responses.llm as responses  # noqa: E402
import pipecat.services.websocket_service as websocket_service  # noqa: E402
from pipecat.adapters.schemas.tools_schema import AdapterType, ToolsSchema  # noqa: E402
from pipecat.clocks.system_clock import SystemClock  # noqa: E402
from pipecat.frames.frames import StartFrame  # noqa: E402
from pipecat.processors.frame_processor import FrameProcessorSetup  # noqa: E402
from pipecat.services.perplexity.llm import PerplexityAgentHttpLLMService  # noqa: E402
from pipecat.utils.asyncio.task_manager import TaskManager  # noqa: E402

SERVICES = {
    "Http": responses.OpenAIResponsesHttpLLMService,
    "Socket": responses.OpenAIResponsesLLMService,
    "Agent": PerplexityAgentHttpLLMService,
}


def build(service, transport, options, settings, **kwargs):
    cls = SERVICES[service]

    def client(**own):
        return base.DefaultAsyncHttpxClient(**own, transport=transport)

    settings = dict(settings)
    if settings.get("reasoning") is not None:
        settings["reasoning"] = responses.OpenAIResponsesReasoningConfig(**settings["reasoning"])
    with patch.object(responses, "DefaultAsyncHttpxClient", client):
        llm = cls(api_key="sk-test", settings=cls.Settings.from_mapping(settings), **options, **kwargs)
    llm._client._platform = "Linux"
    return llm


def make_context(spec):
    context = base.make_context(spec)
    if "custom_tools" in spec:
        standard = context.tools.standard_tools if spec.get("tools") else []
        context.set_tools(ToolsSchema(standard_tools=standard, custom_tools={AdapterType.OPENAI: spec["custom_tools"]}))
    return context


TOOLS, CALL, RESULT = providers.TOOLS, providers.CALL, providers.RESULT
REASONING = {"type": "reasoning", "id": "rs1", "summary": [{"type": "summary_text", "text": "Hm"}], "encrypted_content": "xyz"}
CONTEXTS = {
    "hello": {"messages": [{"role": "user", "content": "Hi"}]},
    "empty": {"messages": []},
    "roles": {
        "messages": [
            {"role": "system", "content": "One"},
            {"role": "developer", "content": [{"type": "text", "text": "Two"}]},
            {"role": "user", "content": "Hi"},
            {"role": "assistant", "content": "Yes"},
            {"role": "assistant", "content": [{"type": "text", "text": "Well"}, {"type": "output_text", "text": "raw"}]},
            {"role": "narrator", "content": "Aside"},
            {"role": "user"},
            {"role": "user", "content": None},
        ]
    },
    "tools": {
        "messages": [
            {"role": "user", "content": "Weather?"}, {**CALL, "content": "Let me see"}, RESULT,
            {"role": "tool", "tool_call_id": "c2", "content": {"a": [1, True, None, "x'y"]}}, {"role": "tool", "content": None},
            {"role": "assistant", "tool_calls": [{}, {"id": "c3", "function": {"name": "f"}}]}, {"role": "assistant", "tool_calls": [], "content": "x"},
        ],
        "tools": TOOLS, "tool_choice": "auto",
    },
    "custom": {"messages": [{"role": "user", "content": "Hi"}], "tools": TOOLS, "custom_tools": [{"type": "web_search"}, {"type": "file_search", "x": 1}]},
    "only_custom": {"messages": [{"role": "user", "content": "Hi"}], "custom_tools": [{"type": "code_interpreter"}]},
    "parts": {
        "messages": [
            {"role": "user", "content": [
                {"type": "text", "text": "See"}, {"type": "text"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,AA=="}},
                {"type": "image_url", "image_url": {"url": "https://x.test/a.png", "detail": "low"}}, {"type": "image_url"},
                {"type": "file_base64", "file": {"mime_type": "image/png", "file_data": "data:image/png;base64,AA==", "filename": "a.png"}},
                {"type": "file_base64", "file": {"mime_type": "application/pdf", "file_data": "data:application/pdf;base64,AA==", "filename": "a.pdf"}},
                {"type": "file_url", "file": {"mime_type": "image/png", "url": "data:image/png;base64,AA=="}},
                {"type": "file_url", "file": {"mime_type": "text/plain", "url": "data:text/plain;base64,AA=="}},
                {"type": "file_url", "file": {"mime_type": "text/plain", "url": "data:text/plain;base64,AA==", "filename": "n.txt"}},
                {"type": "input_audio", "input_audio": {"data": "AA==", "format": "wav"}},
            ]}
        ]
    },
    "no_file": {"messages": [{"role": "user", "content": [{"type": "file_base64"}]}]},
    "no_name": {"messages": [{"role": "user", "content": [{"type": "file_base64", "file": {"mime_type": "text/plain", "file_data": "x"}}]}]},
    "specific": {
        "messages": [
            {"role": "user", "content": "Hi"}, {"llm": "openai_responses", "message": REASONING},
            {"llm": "openai_responses", "message": {"type": "reasoning", "encrypted_content": ""}},
            {"llm": "openai_responses", "message": {"type": "item_reference", "id": "x"}}, {"llm": "openai", "message": {"role": "user", "content": "no"}},
            {"role": "assistant", "content": "Yes"},
        ]
    },
}
FULL = {**providers.FULL, "reasoning": {"effort": "low", "summary": "auto", "mode": None}}
EXTRA = {
    "extra_headers": {"X-Extra": "1"}, "extra_query": {"q": "a b"}, "extra_body": {"own": 1, "store": True},
    "metadata": {"a": "b"}, "parallel_tool_calls": False, "max_output_tokens": 7,
}
MODELS = [
    "gpt-4.1", "gpt-5", "gpt-5-chat-latest", "gpt-5.1", "GPT-5.4-2026-03-05", "gpt-5.4-2026-3-05", "gpt-5.2-pro", "gpt-6-astra", "gpt-6.1-sol-healthcare",
    "gpt-6.3-astra-2026-11-01", "gpt-5.6-luna", "o3", "2026-03-05", "-2026-03-05",
]


def request_cases():
    for service in ("Http", "Agent"):
        for name in CONTEXTS:
            yield service, {}, {}, name, None
            yield service, {}, {"system_instruction": "Be brief."}, name, None
        shared = {"base_url": "https://own.test/v1", "organization": "org", "project": "proj", "service_tier": "flex", "default_headers": {"X-Own": "1"}}
        yield service, shared, FULL, "tools", None
        yield service, {}, EXTRA, "hello", None
        yield service, {}, FULL, "hello", providers.INFERENCE
        yield service, {}, {}, "roles", {"max_tokens": 20}
        yield service, {}, {"model": "gpt-4-turbo"}, "roles", providers.INFERENCE
        yield service, {}, {"reasoning": {}}, "hello", None
        yield service, {}, {"reasoning": {"effort": None}, "model": "gpt-5.1"}, "hello", None
        yield service, {}, {"reasoning": {"effort": "high"}, "model": "gpt-5.1"}, "hello", None
        yield service, {}, {"temperature": None, "top_p": True, "max_completion_tokens": None}, "hello", None
        yield service, {}, {"use_provider_thinking_default": True, "model": "gpt-5.1"}, "hello", None
        yield service, {}, {"model": None, **({"preset": "low"} if service == "Agent" else {})}, "hello", None
        for model in MODELS:
            yield service, {}, {"model": model}, "hello", None
    for settings in (
        {"preset": "high"}, {"preset": "high", "model": None}, {"preset": "high", "reasoning": {"effort": "low"}}, {"preset": ""}, {"web_search": False}, {"web_search": False, "preset": "low"},
        {"max_steps": 3, "language_preference": "es"}, {"max_steps": 0, "language_preference": ""}, {"extra_body": {"preset": "x", "a": 1}},
        {"extra_body": {"a": 1, "max_steps": 9}, "max_steps": 2}, {"use_provider_thinking_default": True},
        {"use_provider_thinking_default": True, "preset": "low"}, {"model": "", "preset": "low"},
    ):
        yield "Agent", {}, settings, "custom", None
        yield "Agent", {}, settings, "hello", {"max_tokens": 5}


async def record_requests():
    out = []
    for service, options, settings, context, inference in request_cases():
        transport = base.Transport()
        errors = []
        llm = build(service, transport, options, settings)

        async def note(error_msg, **kwargs):
            errors.append(error_msg)

        llm.push_error = note

        async def ignore(*args, **kwargs):
            pass

        llm.push_frame = ignore
        own = make_context(CONTEXTS[context])

        async def run():
            if inference is None:
                try:
                    await llm._process_context(own)
                except Exception as e:
                    errors.append(f"Error during inference: {e}")
            else:
                await llm.run_inference(own, **inference)

        task = asyncio.create_task(run())
        while not transport.exchanges and not task.done():
            await asyncio.sleep(0.001)
        case = {"service": service, "options": options, "settings": settings, "context": context, "inference": inference}
        if transport.exchanges:
            r = transport.exchanges[0].request
            case["request"] = {
                "url": str(r.url),
                "headers": {k: v for k, v in r.headers.items() if k in providers.HEADERS},
                "body": json.loads(r.content),
            }
        else:
            case["error"] = errors[0] if errors else str(task.exception())
        out.append(case)
        task.cancel()
        try:
            await task
        except BaseException:
            pass
    return out


# ---------------------------------------------------------------- events


def text(delta):
    return {"type": "response.output_text.delta", "item_id": "m1", "output_index": 0, "content_index": 0, "delta": delta, "logprobs": [], "sequence_number": 1}


def thought(delta):
    return {"type": "response.reasoning_summary_text.delta", "item_id": "rs1", "output_index": 0, "summary_index": 0, "delta": delta, "sequence_number": 1}


def item(kind, value, index=0):
    return {"type": f"response.output_item.{kind}", "output_index": index, "item": value, "sequence_number": 1}


def call(id="fc1", name="get_weather", call_id="c1", arguments=""):
    return {"type": "function_call", "id": id, "name": name, "call_id": call_id, "arguments": arguments, "status": "completed"}


def arguments_done(arguments, id="fc1"):
    return {"type": "response.function_call_arguments.done", "item_id": id, "output_index": 0, "arguments": arguments, "name": "x", "sequence_number": 1}


def whole_call(id="fc1", name="get_weather", call_id="c1", arguments='{"city": "Oslo"}', index=0):
    return [
        item("added", call(id, name, call_id), index),
        {"type": "response.function_call_arguments.delta", "item_id": id, "output_index": index, "delta": arguments, "sequence_number": 1},
        arguments_done(arguments, id), item("done", call(id, name, call_id, arguments), index),
    ]


def message(content, kind="output_text"):
    return {"type": "message", "id": "m1", "role": "assistant", "status": "completed", "content": [{"type": kind, "text": content, "annotations": []}]}


USAGE = {
    "input_tokens": 20, "output_tokens": 7, "total_tokens": 27, "input_tokens_details": {"cached_tokens": 4, "cache_write_tokens": 2},
    "output_tokens_details": {"reasoning_tokens": 3},
}


def response(kind="completed", id="r1", usage=USAGE, output=(), **extra):
    return {"type": f"response.{kind}", "sequence_number": 9, "response": {
        "id": id, "object": "response", "created_at": 1, "model": "gpt-4.1-2025-04-14", "output": list(output), "usage": usage, "status": kind, **extra}}


CREATED = response("created", usage=None)
FAILED = response("failed", error={"code": "server_error", "message": "Broke"})
CONTEXT = base.send("context")
HEAD = {"op": "head", "request": 0}


def chunk(*events, request=0):
    return {"op": "chunk", "request": request, "data": base.sse(*[slim(e) for e in events])}


def slim(event):
    """An event without what no service reads."""
    out = {k: v for k, v in event.items() if k not in ("sequence_number", "logprobs", "content_index", "summary_index")}
    if "response" in out:
        out["response"] = {k: v for k, v in out["response"].items() if k not in ("object", "created_at", "status")}
    return out


CLOSE = {"op": "close", "request": 0}


def http_scripts():
    done_text = response(output=[message("Hi")])
    scripts = {
        "text": [chunk(CREATED), chunk(text("Hi")), chunk(text(" there")), chunk(text("")), chunk(done_text), CLOSE],
        "done marker": [chunk(text("Hi")), chunk(done_text), {"op": "chunk", "request": 0, "data": "data: [DONE]\n\n"}],
        "text after completion": [chunk(text("Hi"), done_text), chunk(text(" more")), CLOSE],
        "never completed": [chunk(text("Hi")), CLOSE],
        "nothing at all": [CLOSE],
        "blank text": [chunk(text(" \n")), chunk(response()), CLOSE],
        "refusal": [chunk({"type": "response.refusal.delta", "delta": "No"}), chunk(response(output=[message("No", "refusal")])), CLOSE],
        "thought": [
            chunk(CREATED), chunk(item("added", {"type": "reasoning", "id": "rs1", "summary": []})), chunk(thought("Let")), chunk(thought(" me")),
            chunk(item("done", REASONING)), chunk(text("Hi")), chunk(done_text), CLOSE],
        "two thoughts": [
            chunk(thought("a")), chunk(item("done", {**REASONING, "encrypted_content": None})), chunk(thought("b")),
            chunk(item("done", {"type": "reasoning", "id": "rs2", "summary": [], "encrypted_content": "e"})), chunk(response()), CLOSE],
        "silent reasoning": [chunk(item("done", REASONING)), chunk(text("Hi")), chunk(done_text), CLOSE],
        "one call": [chunk(*whole_call()), chunk(response(output=[call(arguments="{}")])), CLOSE],
        "two calls": [chunk(*whole_call()), chunk(*whole_call("fc2", "get_time", "c2", "")), chunk(response()), CLOSE],
        "call and text": [chunk(text("Wait")), chunk(*whole_call()), chunk(response()), CLOSE],
        "call never announced": [chunk(*whole_call()[1:]), chunk(response()), CLOSE],
        "call announced twice": [chunk(whole_call()[0]), chunk(*whole_call(name="get_time")), chunk(response()), CLOSE],
        "call renamed at the end": [chunk(whole_call()[0]), chunk(item("done", call(name="get_time", call_id="c9", arguments="{}"))), chunk(response()), CLOSE],
        "call with broken arguments": [chunk(*whole_call(arguments='{"city')), chunk(response()), CLOSE],
        "failed": [chunk(text("Hi")), chunk(FAILED), CLOSE],
        "failed without a cause": [chunk(response("failed", usage=None, error=None))],
        "failed with an empty cause": [chunk(response("failed", error={"code": "x", "message": ""}, incomplete_details={"reason": "max_output_tokens"}))],
        "incomplete": [chunk(text("Hi")), chunk(response("incomplete", incomplete_details={"reason": "max_output_tokens"}))],
        "incomplete without a reason": [chunk(response("incomplete", incomplete_details=None, error={"code": "x", "message": "Why"}))],
        "error event": [chunk(text("Hi")), chunk({"type": "error", "code": "x", "message": "Overloaded", "param": None, "sequence_number": 1})],
        "error object": [chunk(text("Hi")), chunk({"error": {"message": "Gone"}})],
        "error object without a message": [chunk({"error": {"code": 1}})],
        "failure drops the unfinished call": [chunk(whole_call()[0]), chunk(FAILED)],
        "failure keeps the finished call": [chunk(*whole_call()), chunk(whole_call("fc2", "get_time", "c2")[0]), chunk(FAILED)],
        "usage in part": [chunk(text("Hi")), chunk(response(usage={"input_tokens": 5, "input_tokens_details": {}, "output_tokens_details": None})), CLOSE],
        "interrupted": [chunk(text("Hi")), base.send("interruption"), CONTEXT, {**HEAD, "request": 1}, chunk(text("Yo"), request=1), chunk(done_text, request=1), {**CLOSE, "request": 1}],
        "interrupted in a thought": [chunk(thought("a")), base.send("interruption")],
        "interrupted in a call": [chunk(*whole_call()), base.send("interruption")],
        "read error": [chunk(text("Hi")), {"op": "fail", "request": 0, "error": "read"}],
        "timeout while streaming": [chunk(text("Hi")), {"op": "fail", "request": 0, "error": "timeout"}],
        "unknown events": [chunk({"type": "response.in_progress", "response": {}}, {"type": "response.new.thing"}), chunk(text("Hi")), CLOSE],
    }
    for name, steps in scripts.items():
        yield "Http", name, [CONTEXT, HEAD, *steps], {}, {}
    for status, code in ((400, "x"), (400, "content_filter"), (401, "x"), (403, "x"), (404, "x"), (429, "insufficient_quota")):
        head = {"op": "head", "request": 0, "status": status, "headers": {"content-type": "application/json", "x-should-retry": "false"}}
        body = {"op": "chunk", "request": 0, "data": json.dumps({"error": {"message": "No", "code": code}})}
        yield "Http", f"refused {status} {code}", [CONTEXT, head, body, CLOSE], {}, {}
        yield "Http", f"refused file {status} {code}", [base.send("context", context=CONTEXTS["parts"]), head, body, CLOSE], {}, {}
    yield "Http", "asks again when nothing comes", [
        CONTEXT, {"op": "sleep", "secs": 0.1}, {**HEAD, "request": 1}, {"op": "sleep", "secs": 0.1}, chunk(text("Hi"), request=1), chunk(done_text, request=1), {**CLOSE, "request": 1},
    ], {}, {"retry_on_timeout": True, "retry_timeout_secs": 0.1}
    yield "Http", "no answer to a broken context", [base.send("context", context=CONTEXTS["no_file"])], {}, {}
    # Perplexity announces the searches it runs itself as calls.
    search = [item("added", call("s1", "search_web", "s1"), 0), arguments_done("{}", "s1"), item("done", {"type": "search_results", "id": "s1", "results": []}, 0)]
    agent = {
        "search": [chunk(*search[:2]), chunk(search[2]), chunk(text("Hi [1]")), chunk(response())],
        "call": [chunk(*whole_call()), chunk(response())],
        "call among searches": [chunk(search[0], whole_call(index=1)[0]), chunk(*whole_call(index=1)[1:]), chunk(search[2]), chunk(response())],
        "call left hanging": [chunk(whole_call()[0]), chunk(response())],
        "place used twice": [chunk(search[0], whole_call()[0]), chunk(whole_call()[3]), chunk(whole_call()[3]), chunk(response())],
        "other items": [chunk(item("added", {"type": "search_results", "id": "x", "results": []})), chunk(text("Hi")), chunk(response())],
        "cache creation": [chunk(text("Hi")), chunk(response(usage={**USAGE, "input_tokens_details": {"cache_creation_input_tokens": 9}}))],
        "no cache creation": [chunk(text("Hi")), chunk(response(usage={**USAGE, "input_tokens_details": {"cache_creation_input_tokens": 0, "cache_write_tokens": 4}}))],
    }
    for name, steps in agent.items():
        yield "Agent", f"agent {name}", [CONTEXT, HEAD, *steps, CLOSE], {}, {}
    yield "Agent", "agent loses its model", [
        base.send("settings", delta={"model": None}), base.send("settings", delta={"preset": "low"}), CONTEXT], {}, {}


async def record_streams():
    out = []
    for service, name, steps, settings, options in http_scripts():
        script = {
            "name": name, "service": service, "options": options, "settings": settings, "metrics": True,
            "functions": [{"name": "get_weather"}, {"name": "get_time"}], "steps": steps,
        }

        def build_service(transport, settings, **kwargs):
            return build(service, transport, kwargs, settings, name="llm")

        with patch.object(base, "build_service", build_service), patch.object(base, "OpenAILLMService", SERVICES[service]):
            case = await base.run_script(script)
        del case["bodies"]
        out.append(case)
    return out


# ---------------------------------------------------------------- WebSocket


class Socket:
    """A connection attempt, and the connection once a script opens it."""

    def __init__(self, network, uri, headers):
        self.network, self.uri, self.headers = network, uri, headers
        self.opened = asyncio.get_running_loop().create_future()
        self.state = State.CONNECTING
        self.incoming = asyncio.Queue()

    async def send(self, text):
        self.network.sent.append([self.network.sockets.index(self), json.loads(text)])

    async def recv(self):
        value = await self.incoming.get()
        if isinstance(value, Exception):
            raise value
        return value

    async def ping(self):
        return None

    async def close(self):
        self.state = State.CLOSED


class Network:
    def __init__(self):
        self.sockets, self.sent = [], []

    async def connect(self, uri, additional_headers=None, **kwargs):
        s = Socket(self, uri, additional_headers)
        self.sockets.append(s)
        try:
            await s.opened
        except BaseException:
            s.state = State.CLOSED
            raise
        s.state = State.OPEN
        return s


# The network of the script that runs. Several can, each in a task of its own.
CURRENT = contextvars.ContextVar("network")


async def connect(uri, **kwargs):
    return await CURRENT.get().connect(uri, **kwargs)


async def run_socket(script):
    network = Network()
    CURRENT.set(network)
    options = dict(script["options"])
    llm = build("Socket", base.Transport(), options, script["settings"], name="llm")
    down, up = [], []
    llm._next, llm._prev = base.Recorder(down), base.Recorder(up)

    async def handler(params):
        await params.result_callback("done")

    for name in ("get_weather", "get_time"):
        llm.register_function(name, handler)

    async def start():
        await llm.setup(FrameProcessorSetup(
            clock=SystemClock(), task_manager=TaskManager(), pipeline_worker=SimpleNamespace(app_resources=None, worker_runner=None),
            enable_metrics=True, enable_usage_metrics=True))
        await llm.queue_frame(StartFrame())

    starting = asyncio.create_task(start())
    await base.settle()
    record = []

    def take(step):
        record.append({
            "step": step, "down": list(down), "up": list(up), "sent": list(network.sent), "connects": len(network.sockets),
            "open": [i for i, s in enumerate(network.sockets) if s.state is State.OPEN], "usable": llm.is_usable,
        })
        down.clear()
        up.clear()
        network.sent.clear()

    take({"op": "setup"})
    steps = script["steps"]
    for step in steps(network) if callable(steps) else steps:
        op = step["op"]
        s = network.sockets[step["socket"]] if "socket" in step else None
        if op == "send":
            await llm.queue_frame(base.make_frame(step), base.DOWN)
        elif op == "open":
            s.opened.set_result(None)
        elif op == "refuse":
            headers = Headers()
            for k, v in step.get("headers", {}).items():
                headers[k] = v
            s.opened.set_exception(InvalidStatus(Response(step["status"], "No", headers)))
        elif op == "unreachable":
            s.opened.set_exception(ConnectionRefusedError("refused"))
        elif op == "receive":
            for event in step["events"]:
                s.incoming.put_nowait(json.dumps(event))
        elif op == "closed":
            s.state = State.CLOSED
            if step["code"] == 1006:
                error = ConnectionClosedError(None, None)
            else:
                close = Close(step["code"], step["reason"])
                error = (ConnectionClosedOK if step["code"] == 1000 else ConnectionClosedError)(close, close, True)
            s.incoming.put_nowait(error)
        elif op == "sleep":
            await asyncio.sleep(step["secs"] + 0.02)
        await base.settle()
        take(step)
    out = {k: v for k, v in script.items() if k != "steps"}
    out["address"] = [network.sockets[0].uri, network.sockets[0].headers]
    out["record"] = record
    for s in network.sockets:
        if not s.opened.done():
            s.opened.cancel()
    starting.cancel()
    await llm.cleanup()
    return out


def on(lane, *events, socket=0):
    """Events of the response on `lane`, or of the whole connection."""
    return {"op": "receive", "socket": socket, "events": [slim(e) if lane is None else {**slim(e), "stream_id": f"lane-{lane}"} for e in events]}


def opened(socket=0):
    return {"op": "open", "socket": socket}


def closed(socket=0, code=1006, reason=""):
    return {"op": "closed", "socket": socket, "code": code, "reason": reason}


def sleep(secs):
    return {"op": "sleep", "secs": secs}


def ask(*messages, **spec):
    return base.send("context", context={"messages": list(messages), **spec})


def user(content):
    return {"role": "user", "content": content}


def bot(content):
    return {"role": "assistant", "content": content}


def answer(content, id="r1", **extra):
    return [text(content), response(id=id, output=[message(content)], **extra)]


NOT_FOUND = {"type": "error", "error": {"code": "previous_response_not_found", "message": "No such response"}}
LIMIT = {"type": "error", "error": {"code": "websocket_connection_limit_reached", "message": "60 minutes"}}
OVERLOADED = {"type": "error", "error": {"code": "server_error", "message": "Overloaded"}}


def socket_scripts():
    hi, hello = user("Hi"), bot("Hello")
    first = [opened(), ask(hi), on(0, CREATED, *answer("Hello"))]
    more = user("More")
    timeout = {"retry_on_timeout": True, "retry_timeout_secs": 0.2}
    scripts = {
        "text": [*first, base.send("end")],
        "continues": [*first, ask(hi, hello, more), on(1, *answer("Ok", "r2")), ask(hi, hello, more, bot("Ok"), more), on(0, *answer("Yes", "r3"))],
        "continues from parts": [*first, ask(hi, {"role": "assistant", "content": [{"type": "text", "text": "Hello"}]}, more)],
        "changed history": [*first, ask(user("Hey"), hello, more)],
        "changed answer": [*first, ask(hi, bot("Hallo"), more)],
        "same context": [*first, ask(hi)],
        "answer missing": [*first, ask(hi, more)],
        "nothing new": [*first, ask(hi, hello)],
        "response without an id": [opened(), ask(hi), on(0, text("Hello"), response(id="", output=[message("Hello")])), ask(hi, hello, more)],
        "continues after a call": [
            opened(), ask(hi, tools=TOOLS), on(0, *whole_call(), response(output=[call(arguments='{"city": "Oslo"}')])),
            ask(hi, CALL, RESULT, tools=TOOLS), on(1, *answer("Cold", "r2"))],
        "another call id": [
            opened(), ask(hi, tools=TOOLS), on(0, *whole_call(), response(output=[call(call_id="c7", arguments="{}")])), ask(hi, CALL, RESULT, tools=TOOLS)],
        "continues after reasoning": [
            opened(), ask(hi), on(0, thought("Hm"), item("done", REASONING), text("Hello"), response(output=[REASONING, message("Hello")])),
            ask(hi, {"llm": "openai_responses", "message": REASONING}, hello, more)],
        "unknown output": [opened(), ask(hi), on(0, text("Hello"), response(output=[{"type": "web_search_call"}, message("Hello")])), ask(hi, hello, hello, more)],
        "empty response": [opened(), ask(hi), on(0, response()), ask(hi), on(1, text(" "), response(id=None))],
        "failed": [opened(), ask(hi), on(0, text("He"), FAILED), ask(hi, hello)],
        "failed for another reason": [opened(), ask(hi), on(0, response("failed", error=None, incomplete_details={"reason": "content_filter"}))],
        "incomplete": [opened(), ask(hi), on(0, response("incomplete", incomplete_details={"reason": "max_output_tokens"}))],
        "incomplete without a reason": [opened(), ask(hi), on(0, response("incomplete", usage=None))],
        "failure runs announced calls": [opened(), ask(hi, tools=TOOLS), on(0, whole_call()[0], FAILED)],
        "error": [*first, ask(hi, hello, more), on(1, OVERLOADED), ask(hi, hello, more), on(1, *answer("Ok", "r2"))],
        "error without a lane": [opened(), ask(hi), on(None, {"type": "error", "error": {}})],
        "previous response not found": [*first, ask(hi, hello, more), on(1, NOT_FOUND), on(1, *answer("Ok", "r2")), ask(hi, hello, more, bot("Ok"), more)],
        "not found twice": [*first, ask(hi, hello, more), on(1, NOT_FOUND), on(1, NOT_FOUND), ask(hi), on(0, *answer("Ok", "r2"))],
        "connection limit": [*first, ask(hi, hello, more), on(1, LIMIT), opened(1), on(1, *answer("Ok", "r2"), socket=1), ask(hi, hello, more, bot("Ok"), more)],
        "connection limit after output": [opened(), ask(hi), on(0, thought("Hm"), text("He"), whole_call()[0]), on(None, LIMIT), opened(1), on(0, *answer("Hello"), socket=1)],
        "connection limit twice": [opened(), ask(hi), on(0, LIMIT), opened(1), on(0, LIMIT, socket=1), ask(hi), on(0, *answer("Hello"), socket=1)],
        "dropped": [*first, ask(hi, hello, more), on(1, text("O")), closed(), opened(1), on(1, *answer("Ok", "r2"), socket=1), ask(hi, hello, more, bot("Ok"), more)],
        "dropped with a code": [opened(), ask(hi), closed(code=1011, reason="oops"), opened(1), closed(1, 1000, "bye"), opened(2), ask(hi)],
        "dropped while idle": [*first, closed(), ask(hi, hello, more), opened(1), on(1, NOT_FOUND, socket=1), on(1, *answer("Ok", "r2"), socket=1)],
        "dropped for good": [
            opened(), ask(hi), closed(), {"op": "refuse", "socket": 1, "status": 401}, ask(hi), base.send("settings", delta={"model": "gpt-5.1"}), ask(hi), opened(2),
            on(0, *answer("Hello"), socket=2)],
        "dropped and unreachable": [
            opened(), ask(hi), closed(code=1011, reason="oops"), {"op": "unreachable", "socket": 1}, sleep(0.5), {"op": "refuse", "socket": 2, "status": 503}, sleep(1.0),
            {"op": "refuse", "socket": 3, "status": 503, "headers": {"retry-after": "3"}}, sleep(2.0), sleep(1.0), opened(4), on(0, *answer("Hello"), socket=4)],
        "never comes back": [
            opened(), ask(hi), closed(), {"op": "unreachable", "socket": 1}, sleep(0.5), {"op": "unreachable", "socket": 2}, sleep(1.0), {"op": "unreachable", "socket": 3},
            sleep(2.0), {"op": "unreachable", "socket": 4}, sleep(4.0), {"op": "unreachable", "socket": 5}, ask(hi)],
        "no connection at first": [{"op": "refuse", "socket": 0, "status": 500}, ask(hi), opened(1), on(0, *answer("Hello"), socket=1)],
        "refused at first": [{"op": "refuse", "socket": 0, "status": 403}, ask(hi)],
        "unreachable at first": [{"op": "unreachable", "socket": 0}, ask(hi), opened(1), on(0, *answer("Hello"), socket=1)],
        "interrupted": [
            opened(), ask(hi), on(0, text("He")), base.send("interruption"), ask(hi), on(0, text("llo")), on(1, text("Yo")), on(0, response(id="r0")), on(1, *answer("!", "r1")),
            ask(hi), on(0, *answer("Again", "r2"))],
        "interrupted lane stays busy": [opened(), ask(hi), base.send("interruption"), ask(hi), base.send("interruption"), ask(hi), on(1, OVERLOADED), on(2, *answer("Ok")), ask(hi)],
        "interrupted while reconnecting": [opened(), ask(hi), closed(), base.send("interruption"), ask(hi), opened(2), on(0, *answer("Ok"), socket=2)],
        "every lane taken": [opened(), *[s for _ in range(16) for s in (ask(hi), base.send("interruption"))], ask(hi), opened(1), on(0, *answer("Ok"), socket=1)],
        "messages while idle": [
            opened(), ask(hi), on(0, text("He")), base.send("interruption"), on(0, text("llo"), response(id="r0")), ask(hi), on(1, *answer("Ok")), ask(hi)],
        "connection limit while idle": [*first, on(None, LIMIT), ask(hi, hello, more), opened(1), on(1, *answer("Ok", "r2"), socket=1)],
        "other lanes and events": [opened(), ask(hi), on(7, text("no"), response()), on("x", response()), on(0, {"type": "response.new"}, {"no": "type"}), on(0, *answer("Hello"))],
        "cancelled": [opened(), ask(hi), on(0, text("He")), base.send("cancel")],
        "ended without output": [opened(), ask(hi), on(0, response(usage=None)), base.send("end")],
        "broken context": [opened(), base.send("context", context=CONTEXTS["no_file"]), ask(hi)],
    }
    for name, steps in scripts.items():
        yield {"name": name, "options": {}, "settings": {}, "steps": steps}
    timed = {
        "nothing comes": [*first, ask(hi, hello, more), sleep(0.2), opened(1), sleep(0.3), on(1, *answer("Ok", "r2"), socket=1)],
        "only created comes": [opened(), ask(hi), on(0, CREATED), sleep(0.2), opened(1), on(0, *answer("Hello"), socket=1)],
        "output comes in time": [opened(), ask(hi), on(0, {"type": "response.in_progress"}), sleep(0.3), on(0, *answer("Hello"))],
        "another lane is no output": [opened(), ask(hi), base.send("interruption"), ask(hi), on(0, text("x")), sleep(0.2), opened(1), on(1, *answer("Hello"), socket=1)],
        "nothing comes and no connection": [opened(), ask(hi), sleep(0.2), {"op": "refuse", "socket": 1, "status": 401}, ask(hi)],
        "nothing comes, then a drop": [opened(), ask(hi), sleep(0.2), opened(1), closed(1), opened(2), ask(hi), on(0, *answer("Hello"), socket=2)],
    }
    for name, steps in timed.items():
        yield {"name": name, "options": timeout, "settings": {}, "steps": steps}
    yield {"name": "settings and extras", "options": {"service_tier": "flex", "ws_url": "wss://own.test/r"}, "settings": {**FULL, **EXTRA, "model": "gpt-5.1"}, "steps": [
        opened(), base.send("context", context=CONTEXTS["tools"])]}


def random_steps(seed):
    """A script made up as it runs, from what is possible at each point."""
    rng = random.Random(seed)

    def steps(network):
        history, asked, n = [user("Hi")], 0, 0
        for _ in range(rng.randint(8, 30)):
            last = len(network.sockets) - 1
            state = network.sockets[last].state
            if state is State.CONNECTING:
                kind = rng.choice(["open", "open", "open", "refuse", "unreachable", "interruption"])
                if kind == "interruption" and not asked:
                    kind = "open"
                if kind == "open":
                    yield opened(last)
                elif kind == "refuse":
                    yield {"op": "refuse", "socket": last, "status": rng.choice([401, 429, 500, 503])}
                elif kind == "unreachable":
                    yield {"op": "unreachable", "socket": last}
                else:
                    asked = 0
                    yield base.send("interruption")
                continue
            kind = rng.choice(["ask", "ask", "text", "text", "answer", "answer", "answer", "interruption", "end", "drop", "sleep", "sleep", "idle"])
            lane = rng.choice([None, *range(4)])
            if kind == "ask":
                if rng.random() < 0.15:
                    history = [user(f"New {n}")]
                asked += 1
                yield ask(*history)
            elif kind == "text":
                yield on(lane, rng.choice([CREATED, text("a"), thought("b"), item("done", REASONING), {"type": "response.in_progress"}]), socket=last)
            elif kind == "answer":
                n += 1
                history = [*history, bot(f"A{n}"), user(f"Q{n}")]
                yield on(lane, *answer(f"A{n}", f"r{n}"), socket=last)
            elif kind == "end":
                yield on(lane, rng.choice([NOT_FOUND, NOT_FOUND, LIMIT, OVERLOADED, FAILED, response("incomplete")]), socket=last)
            elif kind == "interruption":
                yield base.send("interruption")
            elif kind == "drop":
                if state is State.OPEN:
                    yield closed(last, *rng.choice([(1006, ""), (1000, "bye"), (1011, "oops")]))
            elif kind == "sleep":
                yield sleep(rng.choice([0.6, 1.2, 4.2]))

    return steps


async def main():
    out = Path(sys.argv[1])
    if len(sys.argv) > 2:
        # Made-up scripts, to look for differences the written ones miss: a seed and how many.
        first, count = int(sys.argv[2]), int(sys.argv[3])
        value = await asyncio.gather(*[run_socket({
            "name": f"seed {seed}", "options": {"retry_on_timeout": True, "retry_timeout_secs": 0.3} if seed % 2 else {}, "settings": {},
            "steps": random_steps(seed)}) for seed in range(first, first + count)])
        providers.write(out / "responses_random.json", value)
        return
    out.mkdir(parents=True, exist_ok=True)
    cases = {
        "responses_requests": {"contexts": CONTEXTS, "cases": await record_requests()},
        "responses_streams": await record_streams(),
        "responses_socket": [await run_socket(s) for s in socket_scripts()],
    }
    for name, value in cases.items():
        providers.write(out / f"{name}.json", value)
        print(name, len(value.get("cases", value) if isinstance(value, dict) else value))


if __name__ == "__main__":
    providers.forbid_network()
    logger.remove()
    warnings.simplefilter("ignore")
    with patch.object(websocket_service, "websocket_connect", connect), patch.object(random, "uniform", lambda a, b: a):
        asyncio.run(main())
