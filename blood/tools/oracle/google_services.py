"""Record how upstream's Google LLM and image services behave, for the `pipecat.google` tests.

    python -I tools/oracle/google_services.py testdata/google [number of generated scripts]

Needs google-genai (3.7.0, upstream's locked version), pillow and google-auth besides upstream itself. The real
SDK clients talk to a server in this process that a script controls, so request building, retries, SSE decoding,
continuation and error texts are all upstream's. Nothing leaves the machine. Files written:

requests.json  settings and context in, the HTTP request out
scripts.json   step scripts and the frames upstream pushed after each step
fuzz.json      the same, for generated scripts
models.json    what upstream derives from model names, URLs and text
images.json    what the image service pushes for an answer
"""

import asyncio
import base64
import dataclasses
import importlib.util
import io
import json
import os
import pathlib
import random
import re
import sys
from http import HTTPStatus
from types import SimpleNamespace
from unittest.mock import patch

for name in list(os.environ):
    if name.lower().endswith("_proxy") or name.startswith("GOOGLE_"):
        del os.environ[name]

import google.genai._api_client as api_client
import google.genai._gaos.utils.retries as gaos_retries
from google.genai import types
from google.oauth2.credentials import Credentials
from loguru import logger
from PIL import Image

import pipecat.adapters.llm.services.gemini_adapter as gemini_adapter
import pipecat.services.google.utils as google_utils
from pipecat.adapters.llm.schemas.tools_schema import AdapterType, ToolsSchema
from pipecat.clocks.system_clock import SystemClock
from pipecat.frames.frames import LLMUpdateSettingsFrame, StartFrame, TextFrame
from pipecat.processors.aggregators.llm_context import LLMContext, LLMSpecificMessage
from pipecat.processors.frame_processor import FrameProcessorSetup
from pipecat.services.google.image import GoogleImageGenService
from pipecat.services.google.interactions.llm import GoogleInteractionsLLMService
from pipecat.services.google.interactions.vertex.llm import GoogleInteractionsVertexLLMService
from pipecat.services.google.llm import GoogleLLMService
from pipecat.services.google.vertex.llm import GoogleVertexLLMService
from pipecat.utils.asyncio.task_manager import TaskManager

spec = importlib.util.spec_from_file_location("llm", pathlib.Path(__file__).with_name("llm.py"))
h = importlib.util.module_from_spec(spec)
spec.loader.exec_module(h)

SERVICES = {
    "gemini": GoogleLLMService,
    "vertex": GoogleVertexLLMService,
    "interactions": GoogleInteractionsLLMService,
    "interactions_vertex": GoogleInteractionsVertexLLMService,
}

# The SDKs wait a random time before they try again. Take the start of the one range and the end of the other.
api_client.random = SimpleNamespace(randint=lambda low, high: low, uniform=lambda low, high: low, random=lambda: 0.0)
gaos_retries.random = SimpleNamespace(uniform=lambda low, high: high if high <= 1 else low, random=lambda: 0.0)


# ---------------------------------------------------------------- server


class Exchange:
    """One request a client sent, and the connection to answer it on."""

    def __init__(self, method, path, headers, body, writer):
        self.method, self.path, self.headers, self.body = method, path, headers, body
        self.writer = writer
        self.over = asyncio.get_running_loop().create_future()

    def write(self, data):
        if not self.writer.is_closing():
            self.writer.write(data)

    def head(self, status, headers):
        lines = [f"HTTP/1.1 {status} {HTTPStatus(status).phrase}", "transfer-encoding: chunked"]
        lines += [f"{k}: {v}" for k, v in headers.items()]
        self.write(("\r\n".join(lines) + "\r\n\r\n").encode())

    def chunk(self, data):
        self.write(f"{len(data):x}\r\n".encode() + data + b"\r\n")

    def close(self):
        self.write(b"0\r\n\r\n")
        self.finish(True)

    def abort(self):
        self.writer.close()
        self.finish(False)

    def finish(self, reusable):
        if not self.over.done():
            self.over.set_result(reusable)


class Server:
    def __init__(self):
        self.exchanges = []

    async def __aenter__(self):
        self.server = await asyncio.start_server(self.serve, "127.0.0.1", 0)
        self.url = "http://127.0.0.1:%d" % self.server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *_):
        for x in self.exchanges:
            if not x.over.done():
                x.abort()
        self.server.close()

    async def serve(self, reader, writer):
        try:
            while True:
                first = (await reader.readuntil(b"\r\n")).decode().split(" ")
                headers = {}
                while (line := await reader.readuntil(b"\r\n")) != b"\r\n":
                    name, _, value = line.decode().strip().partition(": ")
                    headers[name.lower()] = value
                body = await reader.readexactly(int(headers.get("content-length", 0)))
                x = Exchange(first[0], first[1], headers, body, writer)
                self.exchanges.append(x)
                if not await x.over:
                    return
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()


# ---------------------------------------------------------------- services


def build(kind, url, settings, options):
    cls = SERVICES[kind]
    options = dict(options)
    token = options.pop("quota_project", None)
    if kind.endswith("vertex"):
        options.setdefault("project_id", "proj")
    else:
        options["api_key"] = "key-1"
    if url:
        options["http_options"] = {"base_url": url}
    credentials = Credentials("token-1", quota_project_id=token)
    with (
        patch.object(google_utils, "_vertex_credentials", lambda *_: credentials),
        patch("pipecat.services.google.vertex.llm._vertex_credentials", lambda *_: credentials),
        patch(
            "pipecat.services.google.interactions.vertex.llm._vertex_credentials",
            lambda *_: credentials,
        ),
    ):
        return cls(settings=cls.Settings.from_mapping(settings), name="llm", **options)


def message_of(m):
    """A context message, with the bytes that JSON holds as base64 turned back into bytes."""
    if "llm" not in m:
        return m
    own = m["message"]
    if isinstance(own, dict) and own.get("type") == "thought_signature":
        own = dict(own)
        if not own.pop("text_signature", False):
            own["signature"] = base64.b64decode(own["signature"])
        inline = own["bookmark"].get("inline_data")
        if inline:
            own["bookmark"] = {
                "inline_data": types.Blob(
                    mime_type=inline["mime_type"], data=base64.b64decode(inline["data"])
                )
            }
    elif isinstance(own, dict) and "parts" in own:
        own = types.Content(**own)
    return LLMSpecificMessage(llm=m["llm"], message=own)


def make_context(spec):
    plain = {k: v for k, v in spec.items() if k not in ("messages", "custom_tools")}
    context = h.make_context(plain)
    if spec.get("custom_tools"):
        standard = context.tools.standard_tools if isinstance(context.tools, ToolsSchema) else []
        context.set_tools(
            ToolsSchema(
                standard_tools=standard, custom_tools={AdapterType.GEMINI: spec["custom_tools"]}
            )
        )
    context.set_messages([message_of(m) for m in spec.get("messages", [])])
    return context


UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[0-9a-f]{4}-[0-9a-f]{12}")


def plain(value):
    """A value as JSON: bytes in base64, and a generated id under one name."""
    if isinstance(value, bytes):
        return base64.b64encode(value).decode()
    if isinstance(value, str):
        return "generated" if UUID.fullmatch(value) else value
    if isinstance(value, dict):
        return {k: plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    if isinstance(value, types.Blob):
        return {"mime_type": value.mime_type, "data": plain(value.data)}
    if isinstance(value, LLMSpecificMessage):
        return {"llm": value.llm, "message": plain(value.message)}
    if dataclasses.is_dataclass(value):
        return plain(dataclasses.asdict(value))
    return value


describe_common = h.describe


def describe(frame):
    out = describe_common(frame)
    name = out["frame"]
    fields = {
        "LLMThoughtTextFrame": ["text"],
        "LLMMessagesAppendFrame": ["messages", "run_llm"],
        "LLMSearchResponseFrame": ["search_result", "rendered_content", "origins"],
        "AssistantImageRawFrame": ["image", "size", "format", "original_data", "original_mime_type"],
        "URLImageRawFrame": ["url", "image", "size", "format"],
    }
    for field in fields.get(name, []):
        out[field] = getattr(frame, field)
    if name == "ErrorFrame":
        # Sockets, and the name of the server's port.
        out["error"] = re.sub(r"127\.0\.0\.1[:, ']+\d+", "host", out["error"])
    return plain(out)


h.describe = describe


async def settle():
    for _ in range(5):
        await asyncio.sleep(0.004)


# ---------------------------------------------------------------- requests

HEADERS = (
    "content-type",
    "accept",
    "authorization",
    "x-goog-api-key",
    "x-goog-user-project",
    "x-goog-api-client",
    "api-revision",
)


async def record_request(case):
    inference = case.get("inference")
    async with Server() as server:
        llm = build(case["service"], server.url, case["settings"], case["options"])
        real = build(case["service"], None, case["settings"], case["options"])
        base = str(real._client._api_client._http_options.base_url).rstrip("/")
        context = make_context(case["context"])
        if inference is None:
            await setup(llm, False)
            down, up = [], []
            llm._next, llm._prev = h.Recorder(down), h.Recorder(up)
            task = asyncio.create_task(llm._process_context(context))
        else:
            task = asyncio.create_task(llm.run_inference(context, **inference))
        for _ in range(2000):
            if server.exchanges or task.done():
                break
            await asyncio.sleep(0.001)
        if not server.exchanges:
            if inference is None:
                return {"error": [f["error"] for f in up if f["frame"] == "ErrorFrame"]}
            return {"error": [str(task.exception())]}
        x = server.exchanges[0]
        out = {
            "method": x.method,
            "url": base + x.path,
            "headers": {k: v for k, v in x.headers.items() if k in HEADERS},
            "body": json.loads(x.body),
        }
        if inference is not None and "answer" in case:
            answer = json.dumps(case["answer"]).encode()
            x.head(200, {"content-type": "application/json"})
            x.chunk(answer)
            x.close()
            out["text"] = await task
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await llm._close_client()
        await real._close_client()
        return out


async def setup(llm, metrics):
    await llm.setup(
        FrameProcessorSetup(
            clock=SystemClock(),
            task_manager=TaskManager(),
            pipeline_worker=SimpleNamespace(app_resources=None, worker_runner=None),
            enable_metrics=metrics,
            enable_usage_metrics=metrics,
        )
    )


def b64(data):
    return base64.b64encode(data).decode()


def png(mode="RGB", size=(2, 1), color=(10, 20, 30)):
    out = io.BytesIO()
    Image.new(mode, size, color).save(out, "PNG")
    return out.getvalue()


def user(text):
    return {"role": "user", "content": text}


def bot(text):
    return {"role": "assistant", "content": text}


def call(id, name="lookup", arguments='{"q": 1}'):
    return {"role": "assistant", "tool_calls": [{"id": id, "type": "function", "function": {"name": name, "arguments": arguments}}]}


def result(id, content='{"ok": true}'):
    return {"role": "tool", "tool_call_id": id, "content": content}


def signed(bookmark, signature=b"sig", **extra):
    message = {"type": "thought_signature", "signature": b64(signature) if isinstance(signature, bytes) else signature, "bookmark": bookmark, **extra}
    return {"llm": "google", "message": message}


PNG = png()
TOOL = {
    "name": "lookup",
    "description": "Look something up.",
    "properties": {
        "q": {"type": "integer", "description": "What", "minimum": 1},
        "kind": {"type": ["string", "null"], "enum": ["a", "b"]},
        "size": {"type": "number", "enum": [1, 2]},
        "where": {
            "type": "object",
            "additionalProperties": False,
            "x-note": "n",
            "properties": {"x-city": {"type": "string"}, "tags": {"type": "array", "items": {"type": "string"}}},
            "required": ["x-city"],
        },
    },
    "required": ["q"],
}

HELLO = {"messages": [user("Hi")]}

CONTEXTS = {
    "hello": HELLO,
    "conversation": {"messages": [{"role": "system", "content": "Be brief."}, user("Hi"), bot("Hello."), {"role": "developer", "content": "Smile."}, user("Bye")]},
    "system parts": {"messages": [{"role": "system", "content": [{"type": "text", "text": "One."}, {"type": "text", "text": "Two."}]}, user("Hi")]},
    "only system": {"messages": [{"role": "system", "content": "Be brief."}]},
    "ends with the model": {"messages": [user("Hi"), bot("Hel")]},
    "empty": {"messages": []},
    "empty text": {"messages": [user(""), user("Hi")]},
    "null content": {"messages": [user("Hi"), {"role": "assistant", "content": None, "tool_calls": []}, user("Yo")]},
    "tools": {"messages": [user("Hi")], "tools": [TOOL, {"name": "none", "description": "No parameters.", "properties": {}, "required": []}]},
    "custom tools": {"messages": [user("Hi")], "tools": [TOOL], "custom_tools": [{"google_search": {}}, {"code_execution": {}}]},
    "only custom tools": {"messages": [user("Hi")], "custom_tools": [{"google_search": {}}, {"url_context": {}}]},
    "unsigned calls": {"messages": [{"role": "system", "content": "Sys"}, user("Hi"), call("c1"), result("c1"), call("c2", "other"), result("c2", "plain text")]},
    "calls without text": {"messages": [{"role": "system", "content": "Sys"}, call("c1"), result("c1")]},
    "results of every kind": {
        "messages": [user("Hi"), call("c1"), result("c1", "COMPLETED"), call("c2"), result("c2", "[1, 2]"), call("c3"), result("c3", "null"), call("c4"), result("c4", '"text"'), result("lost", "7"), user("ok")]
    },
    "signed call": {"messages": [user("Hi"), signed({"function_call": "c1"}), call("c1"), result("c1"), signed({"text": "Done."}, b"\xff\x00sig2"), bot("Done."), user("More")]},
    "parallel signed calls": {
        "messages": [user("Hi"), signed({"function_call": "c1"}), call("c1"), result("c1", "IN_PROGRESS"), call("c2", "other"), user("Wait"), result("c2"), signed({"function_call": "c3"}, b"s3"), call("c3"), result("c3"), user("ok")]
    },
    "signed text cut short": {"messages": [user("Hi"), signed({"text": "One two  three four"}), bot("One two\nthree"), user("ok"), signed({"text": "Five"}, b"s2"), bot("Five six"), user("ok")]},
    "signature without a match": {"messages": [user("Hi"), signed({"text": "Something else"}), signed({"function_call": "zz"}), bot("Hello"), call("c1"), result("c1")]},
    "signed calls after text": {"messages": [user("Hi"), signed({"function_call": "c1"}), bot("Let me look."), call("c1"), result("c1"), user("ok")]},
    "signed image": {
        "messages": [
            user("Draw"),
            signed({"inline_data": {"mime_type": "image/png", "data": b64(PNG)}}),
            {"role": "assistant", "content": [{"type": "image_url", "image_url": {"url": "data:image/png;base64," + b64(PNG)}}]},
            user("Nice"),
        ]
    },
    "media": {
        "messages": [
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "Look"},
                    {"type": "image_url", "image_url": {"url": "data:image/png;base64," + b64(PNG)}},
                    {"type": "image_url", "image_url": {"url": "https://example.com/cat.jpg"}},
                    {"type": "input_audio", "input_audio": {"data": b64(b"RIFFdata"), "format": "wav"}},
                    {"type": "file_base64", "file": {"mime_type": "application/pdf", "filename": "a.pdf", "file_data": "data:application/pdf;base64," + b64(b"%PDF")}},
                    {"type": "file_data", "file_data": {"mime_type": "video/mp4", "file_uri": "https://example.com/v.mp4"}},
                ],
            }
        ]
    },
    "file urls": {
        "messages": [
            {"role": "user", "content": [{"type": "text", "text": "Read"}, {"type": "file_url", "file": {"url": "https://generativelanguage.googleapis.com/v1beta/files/abc", "mime_type": "application/pdf"}}]},
            {"role": "user", "content": [{"type": "file_url", "file": {"url": "data:text/plain;base64," + b64(b"hello"), "mime_type": "text/plain"}}]},
        ]
    },
    "other provider": {"messages": [user("Hi"), {"llm": "openai", "message": {"role": "user", "content": "no"}}, user("Yo")]},
}

NATIVE = {
    "gemini": {"messages": [user("Hi"), {"llm": "google", "message": {"role": "model", "parts": [{"text": "Native"}]}}, user("Yo")]},
    "interactions": {"messages": [user("Hi"), {"llm": "google", "message": {"type": "model_output", "content": [{"type": "text", "text": "Native"}]}}, {"llm": "google", "message": {"role": "x"}}, user("Yo")]},
}

SETTINGS = {
    "every setting": {
        "system_instruction": "You are kind.",
        "temperature": 0.5,
        "top_p": 0.9,
        "top_k": 40,
        "max_tokens": 100,
        "seed": 7,
        "safety_settings": [{"category": "HARM_CATEGORY_HATE_SPEECH", "threshold": "BLOCK_LOW_AND_ABOVE"}],
        "thinking": {"thinking_level": "low", "include_thoughts": True},
    },
    "budget": {"model": "gemini-2.5-flash-lite", "thinking": {"thinking_budget": 100, "include_thoughts": False}},
    "null maximum": {"max_tokens": None},
    "empty thinking": {"thinking": {}},
    "provider thinking": {"use_provider_thinking_default": True},
    "unlisted model": {"model": "gemini-9-xenon"},
    "resource name": {"model": "models/gemini-3.6-flash"},
    "publisher name": {"model": "publishers/google/models/gemini-3.6-flash"},
    "tuned model": {"model": "tunedModels/mine"},
    "prefill model": {"model": "gemini-3-flash-preview"},
}

SERVICE_TOOLS = {"tools": [{"google_search": {}}], "tool_config": {"function_calling_config": {"mode": "ANY", "allowed_function_names": ["lookup"]}}}

SCHEMA = {"type": "object", "properties": {"a": {"type": ["string", "null"]}}, "required": ["a"], "additionalProperties": False}


def request_cases():
    out = []

    def add(name, service, context=HELLO, settings=None, options=None, **more):
        out.append({"name": f"{service}: {name}", "service": service, "settings": settings or {}, "context": context, "options": options or {}, **more})

    for service in ("gemini", "interactions"):
        for name, context in CONTEXTS.items():
            add(name, service, context)
        add("native message", service, NATIVE[service])
        for name, settings in SETTINGS.items():
            add(name, service, CONTEXTS["ends with the model"] if name == "prefill model" else HELLO, settings)
        add("both prompts", service, CONTEXTS["conversation"], {"system_instruction": "Own."})
        add("prompt and calls", service, CONTEXTS["calls without text"], {"system_instruction": "Own."})
        add("service tools", service, HELLO, None, SERVICE_TOOLS)
        add("context tools win", service, CONTEXTS["tools"], None, SERVICE_TOOLS)
        for name, message in {
            "corrupt data url": {"type": "file_base64", "file": {"mime_type": "application/pdf", "filename": "a", "file_data": "data:application/pdf;base64,abc"}},
            "no comma": {"type": "file_base64", "file": {"mime_type": "application/pdf", "filename": "a", "file_data": "nothing"}},
            "missing type": {"text": "x"},
            "missing url": {"type": "image_url"},
        }.items():
            add(name, service, {"messages": [{"role": "user", "content": [message]}]})
        add("arguments that are not JSON", service, {"messages": [user("Hi"), call("c1", arguments="{oops"), user("ok")]})
        add("empty arguments", service, {"messages": [user("Hi"), call("c1", arguments=""), user("ok")]})
    # Names the settings class does not know end up in its `extra`.
    own = {"stop_sequences": ["X"], "response_modalities": ["TEXT"], "thinking_config": {"thinking_budget": 3, "include_thoughts": True}, "cached_content": "cachedContents/1", "candidate_count": 1, "response_logprobs": True, "media_resolution": "MEDIA_RESOLUTION_LOW", "tool_config": {"function_calling_config": {"mode": "NONE"}}}
    add("extra", "gemini", HELLO, {"temperature": 0.1, "presence_penalty": 0.2, **own})
    add("extra", "vertex", HELLO, {**own, "labels": {"a": "b"}})
    add("extra", "interactions", HELLO, {"temperature": 0.3, "generation_config": {"thinking_level": "high", "stop_sequences": ["X"]}, "service_tier": "flex"})
    add("odd penalties", "interactions", HELLO, {"top_k": 3, "frequency_penalty": 0.1, "presence_penalty": 0.1})
    add("safety method", "interactions", HELLO, {"safety_settings": [{"category": "HARM_CATEGORY_HARASSMENT", "threshold": "BLOCK_ONLY_HIGH", "method": "SEVERITY"}]})
    add("tool mode only", "interactions", HELLO, None, {"tool_config": {"function_calling_config": {"mode": "NONE"}}})
    add("own tool config", "interactions", HELLO, None, {"tool_config": {"allowed_tools": {"mode": "any"}}, "tools": [{"function_declarations": [{"name": "f", "description": "d"}]}, {"type": "x"}]})
    for service in ("vertex", "interactions_vertex"):
        add("defaults", service, CONTEXTS["conversation"])
        add("region", service, HELLO, None, {"location": "us-central1", "quota_project": "billing"})
        add("multi-region", service, HELLO, None, {"location": "eu"})
        add("tools", service, CONTEXTS["custom tools"], {"safety_settings": [{"category": "HARM_CATEGORY_HARASSMENT", "threshold": "BLOCK_ONLY_HIGH", "method": "SEVERITY"}]})
        add("bucket", service, {"messages": [{"role": "user", "content": [{"type": "file_url", "file": {"url": "gs://b/a.pdf", "mime_type": "application/pdf"}}]}]})
        add("signed call", service, CONTEXTS["signed call"])
        add("publisher name", service, HELLO, SETTINGS["publisher name"])
        add("other publisher", service, HELLO, {"model": "meta/llama"})
    part = {"text": "Hel"}
    answers = {
        "gemini": [
            {"candidates": [{"content": {"role": "model", "parts": [{"text": "hmm", "thought": True}, part, {"text": "lo"}]}, "finishReason": "STOP"}]},
            {"candidates": [{"finishReason": "SAFETY"}]},
            {},
        ],
        "interactions": [
            {"id": "i", "status": "completed", "steps": [{"type": "thought", "summary": [{"type": "text", "text": "hm"}]}, {"type": "model_output", "content": [{"type": "text", "text": "Hel"}, {"type": "text", "text": "lo"}]}]},
            {"id": "i", "status": "incomplete", "steps": []},
        ],
    }
    for service, bodies in answers.items():
        for i, answer in enumerate(bodies):
            add(f"inference {i}", service, CONTEXTS["conversation"], SETTINGS["every setting"], None, inference={}, answer=answer)
        full = {"max_tokens": 5, "system_instruction": "Only JSON.", "response_schema": SCHEMA}
        add("inference with options", service, CONTEXTS["tools"], None, SERVICE_TOOLS, inference=full)
        add("inference on an old model", service, HELLO, {"model": "gemini-2.0-flash"}, inference=full)
    add("inference", "vertex", HELLO, inference=full)
    add("inference", "interactions_vertex", HELLO, inference=full)
    return out


# ---------------------------------------------------------------- scripts


async def run_script(script):
    async with Server() as server:
        kind = script["service"]
        llm = build(kind, server.url, script.get("settings", {}), script.get("options", {}))
        down, up = [], []
        llm._next, llm._prev = h.Recorder(down), h.Recorder(up)
        waiting = {}

        async def handler(params):
            future = asyncio.get_running_loop().create_future()
            waiting[plain(params.tool_call_id)] = future
            await params.result_callback(await future)

        for name in script.get("functions", []):
            llm.register_function(name, handler)
        await setup(llm, script.get("metrics", False))
        await llm.queue_frame(StartFrame())
        await settle()
        record = []

        def take(step):
            entry = {"step": step, "down": list(down), "up": list(up), "requests": len(server.exchanges), "usable": llm.is_usable}
            # What usually holds is left out, and the tests take it so.
            usual = {"down": [], "up": [], "usable": True}
            record.append({k: v for k, v in entry.items() if k not in usual or v != usual[k]})
            down.clear()
            up.clear()

        take({"op": "start"})
        steps = script["steps"]
        for step in steps(server) if callable(steps) else steps:
            op = step["op"]
            if op == "send":
                if step["frame"] == "context":
                    frame = h.LLMContextFrame(make_context(step.get("context", HELLO)))
                elif step["frame"] == "settings":
                    frame = LLMUpdateSettingsFrame(delta=SERVICES[kind].Settings.from_mapping(step["delta"]))
                else:
                    frame = h.make_frame(step)
                await llm.queue_frame(frame)
            elif op == "finish":
                waiting[step["id"]].set_result(step["result"])
            elif op == "sleep":
                await asyncio.sleep(step["secs"] + 0.02)
            elif step["request"] < len(server.exchanges):
                x = server.exchanges[step["request"]]
                if op == "head":
                    x.head(step.get("status", 200), step.get("headers", {"content-type": "text/event-stream"}))
                elif op == "chunk":
                    x.chunk(base64.b64decode(step["b64"]) if "b64" in step else step["data"].encode())
                elif op == "close":
                    x.close()
                elif op == "fail":
                    x.abort()
            await settle()
            take(step)
        out = {k: v for k, v in script.items() if k != "steps"}
        out["record"] = record
        out["bodies"] = [json.loads(x.body) for x in server.exchanges]
        await llm.cleanup()
        return out


def event(*payloads, newline="\n"):
    return "".join(f"data: {json.dumps(p, ensure_ascii=False)}{newline}{newline}" for p in payloads)


def named(*payloads):
    return "".join(f"event: {p['event_type']}\ndata: {json.dumps(p, ensure_ascii=False)}\n\n" for p in payloads)


def candidate(*parts, finish=None, usage=None, **more):
    c = {"content": {"role": "model", "parts": list(parts)}, "index": 0, **more}
    if finish:
        c["finishReason"] = finish
    out = {"candidates": [c], "modelVersion": "gemini-3.6-flash", "responseId": "r"}
    if usage:
        out["usageMetadata"] = usage
    return out


USAGE = {"promptTokenCount": 40, "candidatesTokenCount": 10, "totalTokenCount": 170, "thoughtsTokenCount": 120, "toolUsePromptTokenCount": 5, "cachedContentTokenCount": 8}
START = {"op": "send", "frame": "context"}
JSON = {"content-type": "application/json; charset=UTF-8"}


def respond(*data, request=0, close=True):
    steps = [{"op": "head", "request": request}] + [{"op": "chunk", "request": request, "data": d} for d in data]
    return steps + ([{"op": "close", "request": request}] if close else [])


def refuse(status, body, request=0, headers=JSON):
    text = body if isinstance(body, str) else json.dumps(body)
    return [{"op": "head", "request": request, "status": status, "headers": headers}, {"op": "chunk", "request": request, "data": text}, {"op": "close", "request": request}]


def google_error(code, status, message="No."):
    return {"error": {"code": code, "message": message, "status": status}}


FILE_CONTEXT = {"messages": [{"role": "user", "content": [{"type": "image_url", "image_url": {"url": "data:image/png;base64," + b64(PNG)}}]}]}
OLD_FILE = {"messages": FILE_CONTEXT["messages"] + [bot("Nice."), user("More")]}
TOKEN, TOKEN2 = b64(b"token-1"), b64(b"token-2")
GROUNDING = {
    "searchEntryPoint": {"renderedContent": "<b>x</b>"},
    "groundingChunks": [{"web": {"uri": "https://a", "title": "A"}}, {"web": {"uri": "https://b"}}, {}],
    "groundingSupports": [
        {"segment": {"text": "one", "startIndex": 0, "endIndex": 3}, "groundingChunkIndices": [0, 1], "confidenceScores": [0.5, 0.25]},
        {"groundingChunkIndices": [0]},
        {"segment": {"text": "lost"}},
    ],
}


def gemini_scripts():
    hello = candidate({"text": "Hello"})
    end = candidate({"text": " there."}, finish="STOP", usage=USAGE)
    m = {"metrics": True}
    yield "text and usage", m, [START, *respond(event(hello), event(end))]
    yield "one event in many chunks", m, [START, *respond("da", "ta: ", json.dumps(hello), "\r", "\n\r\n" + event(end, newline="\r"))]
    yield "an unterminated event", {}, [START, *respond("data: " + json.dumps(hello))]
    yield "events of several lines", {}, [START, *respond("data: " + json.dumps(hello, indent=1).replace("\n", "\ndata: ") + "\n\n")]
    yield "a comment and no space", {}, [START, *respond(": hi\n\n" + event(hello) + "data:" + json.dumps(end) + "\n\n" + event(end))]
    yield "an accented letter cut in two", {}, [START, {"op": "head", "request": 0}, *[{"op": "chunk", "request": 0, "b64": b64(p)} for p in event(candidate({"text": "é!"})).encode().partition(b"\xa9")[::1] if p], {"op": "close", "request": 0}]
    yield "bytes that are not UTF-8", {}, [START, {"op": "head", "request": 0}, {"op": "chunk", "request": 0, "b64": b64(event(candidate({"text": "a@b"})).encode().replace(b"@", b"\xff"))}, {"op": "close", "request": 0}]
    yield "usage in several chunks", m, [START, *respond(event({"usageMetadata": {"promptTokenCount": 9}}), event(candidate({"text": "a"}, usage={"promptTokenCount": 10, "candidatesTokenCount": 1})), event({"usageMetadata": {"promptTokenCount": 11, "candidatesTokenCount": 2}}))]
    yield "no usage at all", m, [START, *respond(event(hello))]
    yield "nothing at all", m, [START, *respond()]
    yield "thoughts", m, [START, *respond(event(candidate({"text": "Hmm", "thought": True})), event(candidate({"text": "Yes", "thoughtSignature": b64(b"s1")})), event(candidate({"text": "", "thoughtSignature": b64(b"s2")}, finish="STOP")))]
    yield "a signature on nothing", {}, [START, *respond(event(candidate({"thoughtSignature": b64(b"s1")})), event(candidate({"text": "", "thought": True, "thoughtSignature": b64(b"s3")})))]
    calls = [{"functionCall": {"id": "c1", "name": "lookup", "args": {"q": 1}}, "thoughtSignature": b64(b"s1")}, {"functionCall": {"name": "other"}}]
    yield "calls", {"metrics": True, "functions": ["lookup", "other"]}, [
        START, *respond(event(candidate(*calls)), event(candidate({"text": ""}, finish="STOP", usage=USAGE))),
        {"op": "finish", "id": "c1", "result": {"a": 1}}, {"op": "finish", "id": "generated", "result": "ok"},
    ]
    yield "a call nobody handles", m, [START, *respond(event(candidate({"text": "Let me see."}, {"functionCall": {"id": "c1", "name": "nope", "args": {}}})))]
    yield "a signed call without an id", {"functions": ["lookup"]}, [START, *respond(event(candidate({"functionCall": {"name": "lookup"}, "thoughtSignature": b64(b"s")})))]
    yield "an image", m, [START, *respond(event(candidate({"inlineData": {"mimeType": "image/png", "data": b64(PNG)}, "thoughtSignature": b64(b"s")})))]
    yield "an image with transparency", {}, [START, *respond(event(candidate({"inlineData": {"mimeType": "image/png", "data": b64(png("RGBA", (1, 2), (1, 2, 3, 4)))}})))]
    yield "a grey image", {}, [START, *respond(event(candidate({"inlineData": {"mimeType": "image/png", "data": b64(png("L", (2, 2), 9))}})))]
    yield "a search", m, [START, *respond(event(candidate({"text": "one two"})), event(candidate({"text": "!"}, finish="STOP", usage=USAGE, groundingMetadata=GROUNDING)))]
    yield "a search without sources", {}, [START, *respond(event(candidate({"text": "x"}, groundingMetadata={"webSearchQueries": ["q"]})), event(candidate({"text": "y"}, groundingMetadata={"groundingChunks": [{"web": {"uri": "u"}}]})))]
    yield "a search, then an interruption", m, [START, *respond(event(candidate({"text": "x"}, groundingMetadata=GROUNDING, usage=USAGE)), close=False), {"op": "send", "frame": "interruption"}]
    yield "a search, then an error", m, [START, *respond(event(candidate({"text": "x"}, groundingMetadata=GROUNDING)), event(google_error(500, "INTERNAL")))]
    yield "two candidates", {}, [START, *respond(event({"candidates": [{"content": {"parts": [{"text": "a"}]}}, {"content": {"parts": [{"text": "b"}]}}]}))]
    yield "withheld", m, [START, *respond(event({"candidates": [{"finishReason": "SAFETY", "index": 0}], "usageMetadata": {"promptTokenCount": 3}}))]
    yield "blocked prompt", m, [START, *respond(event({"promptFeedback": {"blockReason": "SAFETY"}, "usageMetadata": {"promptTokenCount": 3}}))]
    yield "code execution parts", {}, [START, *respond(event(candidate({"executableCode": {"language": "PYTHON", "code": "1"}}, {"codeExecutionResult": {"outcome": "OUTCOME_OK", "output": "1"}}, {"text": "1"})))]
    yield "an error in the stream", m, [START, *respond(event(hello), event(google_error(503, "UNAVAILABLE", "Busy")), event(end), close=False)]
    yield "an error as raw JSON", {}, [START, *respond(json.dumps(google_error(429, "RESOURCE_EXHAUSTED", "Braces } in\ttext"), indent=2) + "\n")]
    yield "raw JSON without an end", {}, [START, *respond('{"error": {"code": 400}')]
    yield "an event that is not JSON", {}, [START, *respond(event(hello) + "data: {oops\n\n")]
    yield "a lost connection", {}, [START, *respond(event(hello), close=False), {"op": "fail", "request": 0}]
    yield "a connection lost before the head", m, [START, {"op": "fail", "request": 0}, {"op": "sleep", "secs": 1.0}, *respond(event(hello), request=1)]
    yield "a connection lost twice", {}, [START, {"op": "fail", "request": 0}, {"op": "sleep", "secs": 1.0}, {"op": "fail", "request": 1}]
    yield "an interrupted response", m, [START, *respond(event(candidate({"text": "x"}, usage=USAGE)), close=False), {"op": "send", "frame": "interruption"}, {"op": "send", "frame": "text", "text": "after"}]
    yield "a queued context", {}, [START, START, *respond(event(hello)), *respond(event(end), request=1)]
    for status, code in [(400, "INVALID_ARGUMENT"), (401, "UNAUTHENTICATED"), (403, "PERMISSION_DENIED"), (404, "NOT_FOUND"), (429, "RESOURCE_EXHAUSTED"), (500, "INTERNAL"), (503, "UNAVAILABLE"), (204, "ODD")]:
        yield f"status {status}", m, [START, *refuse(status, google_error(status, code, "It's \"no\"\n"))] if status != 204 else [START, *refuse(201, google_error(201, code))]
    yield "an error in a list", {}, [START, *refuse(400, [google_error(400, "FAILED_PRECONDITION", "é")])]
    yield "an error that is not JSON", {}, [START, *refuse(502, "<html>", headers={"content-type": "text/html"})]
    yield "a repaired service", {}, [START, *refuse(401, google_error(401, "UNAUTHENTICATED")), START, {"op": "send", "frame": "settings", "delta": {"model": "gemini-3.8-flash"}}, START]
    for name, context in [("new", FILE_CONTEXT), ("old", OLD_FILE)]:
        for code in ("INVALID_ARGUMENT", "FAILED_PRECONDITION"):
            yield f"{name} file, {code}", {}, [{**START, "context": context}, *refuse(400, google_error(400, code))]
    yield "a file too large", {}, [{**START, "context": FILE_CONTEXT}, *refuse(413, google_error(413, "INVALID_ARGUMENT"))]
    yield "a file, then an error in the stream", {}, [{**START, "context": FILE_CONTEXT}, *respond(event(google_error(400, "INVALID_ARGUMENT")))]
    yield "a context that cannot be converted", m, [{**START, "context": {"messages": [{"role": "user", "content": [{"type": "file_base64", "file": {"file_data": "x", "mime_type": "a/b", "filename": "n"}}]}]}}]
    yield "new settings", {}, [{"op": "send", "frame": "settings", "delta": {"temperature": 0.2, "thinking": {"thinking_level": "high"}, "safety_settings": [{"category": "HARM_CATEGORY_HARASSMENT", "threshold": "BLOCK_NONE"}]}}, START, *respond(event(hello))]
    slow = {"stream_idle_timeout_secs": 0.3, "retry_timeout_secs": 0.15}
    pause = {"op": "sleep", "secs": 0.2}
    yield "silence from the start", {"metrics": True, "options": slow}, [START, pause, pause]
    yield "silence after the head", {"options": slow}, [START, {"op": "head", "request": 0}, pause, pause]
    yield "silence after an event", {"metrics": True, "options": slow}, [START, *respond(event(hello), close=False), pause, pause]
    yield "slow but steady", {"options": slow}, [START, {"op": "head", "request": 0}, pause, *respond(event(hello), close=False)[1:], pause, {"op": "chunk", "request": 0, "data": event(end)}, {"op": "close", "request": 0}]
    yield "half an event does not count", {"options": slow}, [START, {"op": "head", "request": 0}, pause, {"op": "chunk", "request": 0, "data": "data: "}, pause]
    retry = {**slow, "retry_on_timeout": True}
    yield "asked again", {"metrics": True, "options": retry}, [START, pause, *respond(event(hello), request=1)]
    yield "asked again after the head", {"options": retry}, [START, {"op": "head", "request": 0}, pause, pause, *respond(event(hello), request=1)]
    yield "asked again in vain", {"options": retry}, [START, pause, pause, pause]
    yield "no second try after an event", {"options": retry}, [START, *respond(event(hello), close=False), pause, pause]
    yield "patient", {"options": {"stream_idle_timeout_secs": None, "retry_on_timeout": True, "retry_timeout_secs": 0.15}}, [START, pause, pause, pause, *respond(event(hello), request=1)]
    part = lambda text, token=None, finish=None, usage=None: candidate({"text": text}, finish=finish, usage=usage, **({"continuationToken": token} if token else {}))
    yield "a continued response", m, [START, *respond(event(part("a", TOKEN, "CONTINUATION", USAGE))), *respond(event(part("b", TOKEN2, "CONTINUATION", {"promptTokenCount": 1, "candidatesTokenCount": 2}))
        , request=1), *respond(event(part("c", None, "STOP", {"promptTokenCount": 3})), request=2)]
    yield "a continuation without progress", {}, [START, *respond(event(part("a", TOKEN, "CONTINUATION"))), *respond(event(part("b", TOKEN, "CONTINUATION")), request=1)]
    yield "a checkpoint, then a lost connection", {}, [START, *respond(event(part("a", TOKEN)), close=False), {"op": "fail", "request": 0}, *respond(event(part("b", None, "STOP")), request=1)]
    yield "a checkpoint, then an early end", {}, [START, *respond(event(part("a", TOKEN))), *respond(request=1), *respond(request=2), *respond(request=3), *respond(request=4)]
    yield "a checkpoint, then a refusal", {}, [START, *respond(event(part("a", TOKEN))), *refuse(400, google_error(400, "INVALID_ARGUMENT"), request=1)]
    yield "a checkpoint, then an error, then nothing", {}, [START, *respond(event(part("a", TOKEN)), event(google_error(500, "INTERNAL"))), *respond(request=1), *respond(request=2), *respond(request=3)]
    yield "a token with a normal end", {}, [START, *respond(event(part("a", TOKEN, "STOP")))]


def step_start(index, **step):
    return {"event_type": "step.start", "index": index, "step": step}


def step_delta(index, **delta):
    return {"event_type": "step.delta", "index": index, "delta": delta}


def step_stop(index):
    return {"event_type": "step.stop", "index": index}


def completed(status="completed", usage=None, **more):
    interaction = {"id": "i1", "model": "gemini-3.6-flash", "status": status, "object": "interaction", "created": "2026-01-01T00:00:00Z", "updated": "2026-01-01T00:00:00Z", **more}
    if usage:
        interaction["usage"] = usage
    return {"event_type": "interaction.completed", "interaction": interaction}


CREATED = {"event_type": "interaction.created", "interaction": {"id": "i1", "model": "gemini-3.6-flash", "status": "in_progress"}}
TOTALS = {"total_input_tokens": 40, "total_output_tokens": 10, "total_thought_tokens": 20, "total_cached_tokens": 8, "total_tool_use_tokens": 5, "total_tokens": 75}


def said(text, index=0):
    return [step_start(index, type="model_output"), step_delta(index, type="text", text=text), step_stop(index)]


def interactions_scripts():
    m = {"metrics": True}
    yield "text and usage", m, [START, *respond(named(CREATED), named(*said("Hello")), named(completed(usage=TOTALS)) + "event: done\ndata: [DONE]\n\n")]
    yield "events cut anywhere", {}, [START, *respond("eve", "nt: x\r", "\nda", "ta: " + json.dumps(said("Hé")[1]), "\n", "\r\n", named(completed()))]
    yield "an unterminated event", {}, [START, *respond(named(*said("Hello")), "data: " + json.dumps(completed(usage=TOTALS)))]
    yield "a byte order mark", {}, [START, *respond("\ufeff" + event(*said("Hello"), completed()))]
    yield "bytes that are not UTF-8", {}, [START, {"op": "head", "request": 0}, {"op": "chunk", "request": 0, "b64": b64(named(said("a@")[1]).encode().replace(b"@", b"\xff"))}, {"op": "close", "request": 0}]
    yield "an event that is not JSON", {}, [START, *respond(named(*said("Hello"))+ "data: {oops\n\n" + named(completed()))]
    yield "unknown events", {}, [START, *respond(event({"event_type": "x.y", "a": 1}, step_delta(0, type="odd", a=1), *said("Hi"), completed()))]
    yield "no usage at all", m, [START, *respond(named(*said("Hello"), completed()))]
    yield "no events", m, [START, *respond()]
    yield "a response without a word", {}, [START, *respond(named(step_start(0, type="thought"), step_stop(0), completed()))]
    yield "an incomplete response", {}, [START, *respond(named(completed("incomplete", TOTALS)))]
    yield "thoughts", m, [START, *respond(named(step_start(0, type="thought"), step_delta(0, type="thought_summary", content={"type": "text", "text": "Hmm"}), step_delta(0, type="thought_signature", signature=b64(b"s1")), step_stop(0), *said("Yes", 1), completed()))]
    yield "a signature that is not base64", {}, [START, *respond(named(step_delta(0, type="thought_signature", signature="n!t"), *said("Yes", 1), completed()))]
    signature = step_delta(0, type="thought_signature", signature=b64(b"s1"))
    calls = [
        step_start(1, type="function_call", id="c1", name="lookup", arguments={}),
        step_delta(1, type="arguments_delta", arguments='{"q": '), step_delta(1, type="arguments_delta", arguments="1}"), step_stop(1),
        step_start(2, type="function_call", id="c2", name="other", arguments={"a": 2}), step_stop(2),
        step_start(3, type="function_call", id="c3", name="other", arguments={"b": 2}), step_delta(3, type="arguments_delta", arguments="{oops"), step_stop(3),
    ]
    yield "calls", {"metrics": True, "functions": ["lookup", "other"]}, [START, *respond(named(step_start(0, type="thought"), signature, step_stop(0), *calls, completed("requires_action", TOTALS))), {"op": "finish", "id": "c1", "result": 1}, {"op": "finish", "id": "c2", "result": "x"}, {"op": "finish", "id": "c3", "result": None}]
    yield "a call that never stops", {"functions": ["lookup"]}, [START, *respond(named(*calls[:2], completed("requires_action")))]
    yield "a signed empty text", {}, [START, *respond(named(signature, step_start(1, type="model_output"), step_stop(1), *said("Yes", 2), completed()))]
    yield "an error in the stream", m, [START, *respond(named(*said("Hel"), {"event_type": "error", "error": {"code": "x", "message": "Busy"}}, *said("lo", 1), completed()))]
    yield "an error without words", {}, [START, *respond(named({"event_type": "error", "error": {}}))]
    yield "a lost connection", {}, [START, *respond(named(*said("Hello")), close=False), {"op": "fail", "request": 0}]
    yield "a connection lost before the head", m, [START, {"op": "fail", "request": 0}, {"op": "sleep", "secs": 0.55}, *respond(named(*said("Hello"), completed()), request=1)]
    yield "an interrupted response", m, [START, *respond(named(*said("Hello")), close=False), {"op": "send", "frame": "interruption"}]
    yield "a queued context", {}, [START, START, *respond(named(*said("a"), completed())), *respond(named(*said("b"), completed()), request=1)]
    for status in (400, 401, 403, 404, 413, 422):
        yield f"status {status}", m, [START, *refuse(status, google_error(status, "X", "It's \"no\""))]
    yield "an error that is not JSON", {}, [START, *refuse(404, "<html>", headers={"content-type": "text/html"})]
    yield "an empty error", {}, [START, *refuse(400, "{}")]
    yield "busy", {}, [START, *refuse(503, google_error(503, "UNAVAILABLE")), {"op": "sleep", "secs": 0.55}, *refuse(429, google_error(429, "X"), 1, {**JSON, "retry-after-ms": "250"}), {"op": "sleep", "secs": 0.25}, *refuse(408, google_error(408, "X"), 2, {**JSON, "retry-after": "0.3"}), {"op": "sleep", "secs": 0.3}, *refuse(409, google_error(409, "X"), 3, {**JSON, "retry-after-ms": "200"}), {"op": "sleep", "secs": 0.2}, *refuse(500, google_error(500, "X"), 4)]
    yield "a new file", {}, [{**START, "context": FILE_CONTEXT}, *refuse(400, google_error(400, "X"))]
    yield "an old file", {}, [{**START, "context": OLD_FILE}, *refuse(400, google_error(400, "X"))]
    yield "a file too large", {}, [{**START, "context": FILE_CONTEXT}, *refuse(413, google_error(413, "X"))]
    yield "a context that cannot be converted", m, [{**START, "context": {"messages": [user("Hi"), call("c1", arguments="{")]}}]
    slow = {"stream_idle_timeout_secs": 0.3, "retry_timeout_secs": 0.15}
    pause = {"op": "sleep", "secs": 0.2}
    yield "silence before the head", {"options": slow}, [START, pause, pause, *respond(named(*said("Hello"), completed()))]
    yield "silence after the head", {"metrics": True, "options": slow}, [START, {"op": "head", "request": 0}, pause, pause]
    yield "silence after an event", {"options": slow}, [START, *respond(named(*said("Hello")), close=False), pause, pause]
    retry = {**slow, "retry_on_timeout": True}
    yield "asked again", {"options": retry}, [START, pause, {"op": "head", "request": 0}, pause, pause, *respond(named(*said("Hello"), completed()), request=1)]
    yield "asked again in vain", {"options": retry}, [START, {"op": "head", "request": 0}, pause, {"op": "head", "request": 1}, pause, pause]
    more = lambda token, usage=None: completed("requires_continuation", usage, continuation_token=token)
    checkpoint = lambda token: {"event_type": "interaction.status_update", "interaction_id": "i1", "status": "in_progress", "continuation_token": token}
    yield "a continued response", m, [START, *respond(named(*said("a"), more("t1", TOTALS))), *respond(named(*said("b"), more("t2", TOTALS)), request=1), *respond(named(*said("c"), completed(usage=TOTALS)), request=2)]
    yield "a continuation without progress", {}, [START, *respond(named(*said("a"), more("t1"))), *respond(named(*said("b"), more("t1")), request=1)]
    yield "a checkpoint, then a lost connection", {}, [START, *respond(named(CREATED, *said("a"), checkpoint("t1")), close=False), {"op": "fail", "request": 0}, *respond(named(*said("b"), completed()), request=1)]
    yield "text after a checkpoint, then a lost connection", {}, [START, *respond(named(CREATED, checkpoint("t1"), *said("a")), close=False), {"op": "fail", "request": 0}]
    yield "a checkpoint, then early ends", {}, [START, *respond(named(CREATED, *said("a"), checkpoint("t1"))), *respond(request=1), *respond(request=2), *respond(request=3), *respond(request=4)]
    yield "a checkpoint, then a refusal", {}, [START, *respond(named(CREATED, *said("a"), checkpoint("t1"))), *refuse(400, google_error(400, "X"), request=1)]


def fuzz_script(rng, kind):
    """Steps chosen as the script runs, from what upstream may be waiting for."""
    slow = {"stream_idle_timeout_secs": 0.3, "retry_timeout_secs": 0.15, "retry_on_timeout": rng.random() < 0.5}
    script = {"service": kind, "metrics": rng.random() < 0.5, "functions": ["lookup"], "options": slow}
    n = 0

    def part():
        nonlocal n
        n += 1
        out = rng.choice([
            {"text": f"w{n} "}, {"text": f"w{n} "}, {"text": f"t{n}", "thought": True}, {"text": ""},
            {"functionCall": {"id": f"c{n}", "name": rng.choice(["lookup", "nope"]), "args": {"n": n}}},
            {"inlineData": {"mimeType": "image/png", "data": b64(PNG)}},
        ])
        if rng.random() < 0.3:
            out["thoughtSignature"] = b64(f"s{n}".encode())
        return out

    def gemini():
        extra = {}
        if rng.random() < 0.15:
            extra["groundingMetadata"] = GROUNDING
        if rng.random() < 0.15:
            extra["continuationToken"] = b64(f"t{rng.randint(0, 3)}".encode())
        finish = rng.choice([None] * 6 + ["STOP", "MAX_TOKENS", "CONTINUATION"])
        usage = {"promptTokenCount": n, "candidatesTokenCount": 2 * n, "thoughtsTokenCount": 1} if rng.random() < 0.5 else None
        return event(candidate(*[part() for _ in range(rng.randint(0, 2))], finish=finish, usage=usage, **extra))

    def interactions():
        nonlocal n
        n += 1
        i = rng.randint(0, 3)
        return named(rng.choice([
            step_start(i, type="model_output"), step_start(i, type="thought"), step_start(i, type="function_call", id=f"c{n}", name="lookup", arguments={"n": n}),
            step_delta(i, type="text", text=f"w{n} "), step_delta(i, type="text", text=f"w{n} "), step_delta(i, type="arguments_delta", arguments=rng.choice(['{"a": 1}', "{"])),
            step_delta(i, type="thought_signature", signature=b64(f"s{n}".encode())), step_delta(i, type="thought_summary", content={"type": "text", "text": "t"}),
            step_stop(i), step_stop(i), completed(rng.choice(["completed", "incomplete"]), TOTALS),
            completed("requires_continuation", TOTALS, continuation_token=f"t{rng.randint(0, 3)}"),
            {"event_type": "interaction.status_update", "interaction_id": "i1", "status": "in_progress", "continuation_token": f"t{rng.randint(0, 3)}"},
            {"event_type": "error", "error": {"message": "Busy"}},
        ]))

    def steps(server):
        started = set()
        for _ in range(rng.randint(8, 16)):
            waiting = [i for i, x in enumerate(server.exchanges) if not x.over.done() and not x.writer.is_closing()]
            if not waiting or rng.random() < 0.08:
                yield {**START, "context": rng.choice([HELLO, HELLO, FILE_CONTEXT])}
                continue
            at = waiting[-1]
            kind_of_step = rng.random()
            if kind_of_step < 0.05:
                yield {"op": "send", "frame": "interruption"}
            elif kind_of_step < 0.12:
                yield {"op": "sleep", "secs": rng.choice([0.2, 0.4])}
            elif at not in started:
                started.add(at)
                if rng.random() < 0.12:
                    status = rng.choice([400, 403, 429] if kind == "gemini" else [400, 403])
                    yield from refuse(status, google_error(status, rng.choice(["INVALID_ARGUMENT", "OTHER"])), at)
                else:
                    yield {"op": "head", "request": at}
            elif kind_of_step < 0.17:
                yield {"op": "fail", "request": at}
            elif kind_of_step < 0.27:
                yield {"op": "close", "request": at}
            else:
                data = "".join(gemini() if kind == "gemini" else interactions() for _ in range(rng.randint(1, 2)))
                cut = rng.randint(1, len(data) - 1)
                pieces = [data] if rng.random() < 0.7 else [data[:cut], data[cut:]]
                for p in pieces:
                    yield {"op": "chunk", "request": at, "data": p}

    script["steps"] = steps
    return script


# ---------------------------------------------------------------- the rest


def model_cases():
    names = [*google_utils._THINKING_DEFAULTS, "gemini-2.5-flash", "gemini-2.5-pro", "gemini-2.5-flash-lite-001", "models/Gemini-3.6-Flash", "publishers/google/models/gemini-3.8-flash", "gemini-3.6-flash-0012",
             "gemini-9-xenon", "gemini-helium-2", "gemini-flash-latest", "gemini-pro-latest", "gemini-3.1-flash-tts", "gemini-3-pro-image", "gemini-2.0-flash", "gemini-1.5-pro", "gemini-3-foo", "gemini-3.1-foo", "gemma-4-new", "gemma-3", "gemini-embedding-001", "gemini-exp-2.4", "gemini-flash-lite-2.5", "gemini-10", "", "a/b/c-123", "text-gemini-3"]
    models = []
    for name in names:
        full, can_think = google_utils._thinking_default(name)
        level, can_level = google_utils._thinking_default(name, levels_only=True)
        probe = SimpleNamespace(_settings=SimpleNamespace(model=name), _PREFILL_SUPPORTED_PATTERNS=GoogleLLMService._PREFILL_SUPPORTED_PATTERNS)
        models.append({"model": name, "name": google_utils._model_name(name), "thinking": full, "can_think": can_think, "level": level, "can_level": can_level,
                       "takes_level": google_utils._model_name(name).startswith(google_utils._MODELS_SUPPORTING_THINKING_LEVEL),
                       "trailing_user": GoogleLLMService._should_inject_trailing_user_message(probe), "schema": GoogleLLMService.model_supports_response_schema(name)})
    urls = ["https://generativelanguage.googleapis.com/v1beta/files/a", "https://googleapis.com/a", "https://GOOGLEAPIS.com/a", "http://a.googleapis.com/a", "https://evilgoogleapis.com/a", "https://googleapis.com.evil.com/a",
            "https://user@a.googleapis.com:443/a", "https://a.googleapis.com@evil.com/", "gs://b/a", "https://", "https://evil.com/?a.googleapis.com", "https://evil.com#.googleapis.com", ""]
    pairs = [("a b", "a  b c"), ("a b c", "a\nb"), ("", "a"), ("a", ""), ("a", " "), ("x", "y"), (" a", "a"), ("ab", "a c")]
    return {"models": models, "urls": [[u, gemini_adapter.gemini_supports_file_url(u)] for u in urls], "bookmarks": [[a, b, gemini_adapter.gemini_text_bookmark_matches(a, b)] for a, b in pairs]}


async def record_image(case):
    async with Server() as server:
        settings = GoogleImageGenService.Settings(**case["settings"])
        service = GoogleImageGenService(api_key="key-1", settings=settings, http_options={"base_url": server.url}, name="image")
        down, up = [], []
        service._next, service._prev = h.Recorder(down), h.Recorder(up)
        await setup(service, True)
        await service.queue_frame(StartFrame())
        await service.queue_frame(TextFrame("a red square"))
        for i, (status, body) in enumerate(case["answers"]):
            for _ in range(500):
                if len(server.exchanges) > i:
                    break
                await asyncio.sleep(0.002)
            server.exchanges[i].head(status, JSON)
            server.exchanges[i].chunk(json.dumps(body).encode())
            server.exchanges[i].close()
        await asyncio.sleep(0.05)
        await settle()
        out = {**case, "down": down, "up": up, "paths": [x.path for x in server.exchanges], "bodies": [json.loads(x.body) for x in server.exchanges]}
        await service.cleanup()
        return out


def image_cases():
    def answer(*parts):
        return [200, {"candidates": [{"content": {"role": "model", "parts": list(parts)}}]}]

    def image(*args):
        return {"inlineData": {"mimeType": "image/png", "data": b64(png(*args))}}

    return [
        {"name": "one image", "settings": {}, "answers": [answer({"text": "Here."}, image())]},
        {"name": "transparency", "settings": {"aspect_ratio": "16:9", "image_size": "2K"}, "answers": [answer(image("RGBA", (2, 2), (1, 2, 3, 4)))]},
        {"name": "grey", "settings": {"aspect_ratio": None}, "answers": [answer(image("L", (1, 1), 9))]},
        {"name": "three images", "settings": {"number_of_images": 3, "model": "models/other"}, "answers": [answer(image()), answer(image("RGB", (1, 1), (7, 8, 9))), answer(image())]},
        {"name": "no image", "settings": {"number_of_images": 2}, "answers": [answer({"text": "No."})]},
        {"name": "no answer", "settings": {}, "answers": [[200, {}]]},
        {"name": "refused", "settings": {}, "answers": [[400, google_error(400, "INVALID_ARGUMENT")]]},
        {"name": "no model", "settings": {"model": None}, "answers": []},
    ]


def pooled(cases):
    """The cases as lines of JSON. The first line holds the values that occur more than once, and `{"$": i}` stands for each."""

    def text(value):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))

    counts = {}

    def count(value):
        if not isinstance(value, (dict, list, str)) or len(key := text(value)) <= 40:
            return
        counts[key] = counts.get(key, 0) + 1
        if counts[key] == 1 and not isinstance(value, str):
            for part in value.values() if isinstance(value, dict) else value:
                count(part)

    count(cases)
    pool = {key: i for i, key in enumerate(k for k, n in counts.items() if n > 1)}

    def short(value, whole=False):
        if not whole and isinstance(value, (dict, list, str)) and (key := text(value)) in pool:
            return {"$": pool[key]}
        if isinstance(value, dict):
            return {k: short(v) for k, v in value.items()}
        return [short(v) for v in value] if isinstance(value, list) else value

    return [text([short(json.loads(key), whole=True) for key in pool])] + [text(short(c, whole=True)) for c in cases]


async def main(out, seeds=24):
    logger.remove()
    requests = []
    for case in request_cases():
        requests.append({**case, "request": await record_request(case)})
    scripts = []
    for kind, cases in [("gemini", gemini_scripts()), ("interactions", interactions_scripts())]:
        for name, options, steps in cases:
            scripts.append(await run_script({"name": f"{kind}: {name}", "service": kind, **options, "steps": steps}))
    fuzz = []
    for seed in range(seeds):
        kind = ("gemini", "interactions")[seed % 2]
        recorded = await run_script({"name": f"seed {seed}", **fuzz_script(random.Random(seed), kind)})
        del recorded["bodies"]
        fuzz.append(recorded)
    images = [await record_image(c) for c in image_cases()]
    for name, cases in [("requests", requests), ("scripts", scripts), ("fuzz", fuzz), ("images", images), ("models", [model_cases()])]:
        lines = pooled(cases)
        pathlib.Path(out, f"{name}.json").write_text("[\n" + ",\n".join(lines) + "\n]\n")
        print(name, len(cases))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], *map(int, sys.argv[2:])))
