"""Record upstream's Bedrock service for the `pipecat.aws` tests.

    python -P tools/oracle/aws_bedrock.py testdata/aws

A real `AWSBedrockLLMService` and a real aiobotocore client, driven by the harness of `llm.py` over answers that the
script gives. See aws_signing.py for what it needs. Nothing is sent.

bedrock_requests.json  settings and context in, and the body of the request out or the error text; the first ones with
                       their address and signature
bedrock_streams.json   step scripts, and the frames of upstream after each step
"""

import importlib.util
import json
import pathlib
import random
import struct
import sys
import zlib


def sibling(name):
    spec = importlib.util.spec_from_file_location(name, pathlib.Path(__file__).with_name(f"{name}.py"))
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


lib, h = sibling("aws_lib"), sibling("llm")

import asyncio  # noqa: E402
import base64  # noqa: E402

import aiobotocore.session  # noqa: E402
import aiohttp  # noqa: E402
import botocore.retryhandler  # noqa: E402
import httpx2  # noqa: E402
from botocore.config import Config  # noqa: E402
from botocore.exceptions import EndpointConnectionError, ReadTimeoutError  # noqa: E402
from loguru import logger  # noqa: E402

from pipecat.adapters.llm.services.bedrock_adapter import AWSBedrockLLMAdapter, _sanitize_bedrock_document_name  # noqa: E402
from pipecat.frames.frames import LLMEnablePromptCachingFrame  # noqa: E402
from pipecat.services.aws.llm import AWSBedrockLLMService  # noqa: E402

HELLO, WEATHER, TIME = h.HELLO, h.WEATHER, h.TIME
send = h.send
current = None  # The transport of the script that runs.


class Request:
    def __init__(self, request):
        self.method, self.url, self.content = request.method, request.url, request.body
        self.headers = lib.shown_headers(request)


async def respond(request):
    transport = current
    exchange = h.Exchange(Request(request))
    transport.exchanges.append(exchange)
    answer = await exchange.response
    if isinstance(answer, httpx2.TimeoutException):
        raise ReadTimeoutError(endpoint_url=request.url)
    if isinstance(answer, Exception):
        raise EndpointConnectionError(endpoint_url=request.url)

    async def chunks():
        try:
            async for c in exchange.body:
                yield c
        except httpx2.TimeoutException:
            raise TimeoutError()
        except httpx2.HTTPError as e:
            raise aiohttp.ClientPayloadError(str(e))

    return lib.HttpAnswer(request.url, answer.status_code, dict(answer.headers), chunks())


session = aiobotocore.session.get_session()
aiobotocore.session.get_session = lambda: session


def build_service(transport, settings, **kwargs):
    global current
    current = transport
    settings = dict(settings)
    keys = kwargs.pop("keys", {"aws_access_key": lib.KEY, "aws_secret_key": lib.SECRET, "aws_region": "us-east-1"})
    llm = AWSBedrockLLMService(**keys, settings=AWSBedrockLLMService.Settings.from_mapping(settings), name="llm", **kwargs)

    # Otherwise upstream looks hosts up to tell private ones, which the Blood port leaves to the application.
    adapter = llm.get_llm_adapter()
    prepare = adapter.prepare_file_content

    async def without_lookups(context):
        if "http" not in str(context.get_messages()):
            await prepare(context)

    adapter.prepare_file_content = without_lookups
    return llm


plain_describe, plain_frame = h.describe, h.make_frame


def describe(frame):
    out = plain_describe(frame)
    if out["frame"] == "LLMThoughtStartFrame":
        out.update(append_to_context=frame.append_to_context, llm=frame.llm)
    elif out["frame"] == "LLMThoughtEndFrame":
        out["signature"] = frame.signature
    return out


def make_frame(step):
    if step["frame"] == "caching":
        return LLMEnablePromptCachingFrame(enable=step["enable"])
    return plain_frame(step)


h.build_service, h.describe, h.make_frame = build_service, describe, make_frame
h.OpenAILLMService = AWSBedrockLLMService


# ---------------------------------------------------------------- events


def message(headers, payload):
    head = b"".join(bytes([len(k)]) + k.encode() + b"\x07" + struct.pack(">H", len(v.encode())) + v.encode() for k, v in headers.items())
    data = struct.pack(">II", 16 + len(head) + len(payload), len(head))
    data += struct.pack(">I", zlib.crc32(data)) + head + payload
    return data + struct.pack(">I", zlib.crc32(data))


def event(kind, **fields):
    return message({":event-type": kind, ":content-type": "application/json", ":message-type": "event"}, json.dumps(fields, ensure_ascii=False).encode())


def exception(kind, **fields):
    return message({":exception-type": kind, ":content-type": "application/json", ":message-type": "exception"}, json.dumps(fields).encode())


START = event("messageStart", role="assistant")


def delta(index, **d):
    return event("contentBlockDelta", contentBlockIndex=index, delta=d)


def stop(index):
    return event("contentBlockStop", contentBlockIndex=index)


def text(index, *parts):
    return b"".join(delta(index, text=p) for p in parts) + stop(index)


def tool(index, name, tool_id, *parts):
    return event("contentBlockStart", contentBlockIndex=index, start={"toolUse": {"toolUseId": tool_id, "name": name}}) + b"".join(delta(index, toolUse={"input": p}) for p in parts) + stop(index)


def thinking(index, *parts, signature="sig=="):
    out = b"".join(delta(index, reasoningContent={"text": p}) for p in parts)
    return out + (delta(index, reasoningContent={"signature": signature}) if signature else b"") + stop(index)


def end(reason="end_turn", **usage):
    usage = {"inputTokens": 25, "outputTokens": 15, "totalTokens": 40, **usage}
    return event("messageStop", stopReason=reason) + event("metadata", usage=usage, metrics={"latencyMs": 5})


def head(request=0, **fields):
    return {"op": "head", "request": request, "headers": {"content-type": "application/vnd.amazon.eventstream"}, **fields}


def chunk(data, request=0):
    if isinstance(data, str):
        return {"op": "chunk", "request": request, "data": data}
    return {"op": "chunk", "request": request, "b64": base64.b64encode(data).decode()}


def close(request=0):
    return {"op": "close", "request": request}


def answer(request, *events):
    return [head(request), chunk(b"".join(events), request), close(request)]


def ask(*events, request=0):
    return [send("context"), *answer(request, *events)]


def pieces(data, size, request=0):
    return [chunk(data[i : i + size], request) for i in range(0, len(data), size)]


def error(status, body, request=0, **headers):
    data = body if isinstance(body, str) else json.dumps(body)
    return [{"op": "head", "request": request, "status": status, "headers": headers}, chunk(data, request), close(request)]


W = ("get_weather", "t1", '{"city":', ' "Paris"}')
T = ("get_time", "t2", "", "{}")
PDF = {"type": "file_base64", "file": {"file_data": "data:application/pdf;base64,JVBERg==", "filename": "a.pdf", "mime_type": "application/pdf"}}


def scripts():
    m = {"metrics": True}
    calls = {"functions": [WEATHER, TIME], **m}
    whole = START + thinking(0, "Let me", " see.") + text(1, "Hi ", "there!") + end(cacheReadInputTokens=11, cacheWriteInputTokens=7)
    yield "text", {**m, "steps": [send("context"), head(), *(chunk(e) for e in (START, delta(0, text="Hello"), delta(0, text=" there"), stop(0), end())), close()]}
    yield "thinking and cache", {**m, "steps": ask(whole)}
    yield "small pieces", {**m, "steps": [send("context"), head(), *pieces(START + text(0, "Héllo 👋 你好") + end(), 97), close()]}
    yield "a call alone", {**calls, "steps": [*ask(START, tool(0, *W), end("tool_use")), {"op": "finish", "id": "t1", "result": {"t": 21}}]}
    yield "text before two calls", {**calls, "steps": ask(START, text(0, "Let me look."), tool(1, *W), tool(2, *T), end("tool_use"))}
    yield "a call without arguments", {**calls, "steps": ask(START, tool(1, "get_time", "t2"), end("tool_use"))}
    yield "a call with bad arguments", {**calls, "steps": ask(START, text(0, "x"), tool(1, "get_weather", "t1", '{"ci'), tool(2, *T), end("tool_use"))}
    yield "calls that interleave", {**calls, "steps": ask(
        START, event("contentBlockStart", contentBlockIndex=0, start={"toolUse": {"toolUseId": "a", "name": "get_time"}}),
        event("contentBlockStart", contentBlockIndex=1, start={"toolUse": {"toolUseId": "b", "name": "get_weather"}}),
        delta(0, toolUse={"input": '{"a'}), delta(1, toolUse={"input": '{"b": 1}'}), delta(0, toolUse={"input": '": 2}'}), stop(1), stop(0), end("tool_use"))}
    used = {"messages": [
        {"role": "user", "content": "q"}, {"role": "assistant", "tool_calls": [{"id": "c", "type": "function", "function": {"name": "f", "arguments": "{}"}}]},
        {"role": "tool", "tool_call_id": "c", "content": "r"}]}
    yield "the placeholder is not called", {**calls, "steps": [send("context", context=used), *answer(0, START, text(0, "a"), tool(1, "no_operation", "t9"), end("tool_use"))]}
    yield "an unknown function", {**m, "steps": ask(START, tool(0, *W), end("tool_use"))}
    yield "tagged thinking", {**m, "steps": ask(START, text(0, "<thin", "king> Hm, ", "so.</thi", "nking>\n\n", "Hello", " <thinking>"), end())}
    yield "tagged thinking that never ends", {**m, "steps": ask(START, text(0, "<thinking>Hm, so"), text(1, " <th"), end())}
    yield "tagged thinking cut off", {**m, "steps": [send("context"), head(), chunk(START + delta(0, text="<thinking>Hm, so it")), send("interruption")]}
    yield "a block that never stops", {**m, "steps": ask(START, delta(0, text="<thinki"), end())}
    yield "thinking cut off", {**m, "steps": [send("context"), head(), chunk(START + delta(0, reasoningContent={"text": "Hm, so"}) + delta(0, reasoningContent={"signature": "s"})), send("interruption")]}
    yield "thinking that never stops", {**m, "steps": ask(START, delta(0, reasoningContent={"text": "Hm"}), end())}
    yield "a signature alone", {**m, "steps": ask(START, thinking(0), text(1, "a"), end())}
    yield "thinking without a signature", {**m, "steps": ask(START, thinking(0, "x", signature=None), text(1, "a"), end())}
    yield "hidden thinking", {**m, "steps": ask(START, delta(0, reasoningContent={"redactedContent": "eA=="}), stop(0), text(1, "a"), end())}
    yield "no usage", {**m, "steps": ask(START, text(0, "a"), end(inputTokens=0, outputTokens=0))}
    yield "no events", {**m, "steps": ask()}
    yield "an unfinished stream", {**m, "steps": ask(START, text(0, "a"), end()[:50])}
    yield "an unknown event", {**m, "steps": ask(START, event("aNewEvent", x=1), text(0, "a"), end())}
    yield "queued frames wait", {"steps": [send("context"), send("text", text="after"), *answer(0, START, text(0, "a"), end())]}
    said = delta(0, text="Well, it's naïve — 你好_1 ½ x.")
    yield "interrupted after text", {**m, "steps": [send("context"), head(), chunk(START + said), send("interruption"), chunk(said), *ask(START, text(0, "b"), end(), request=1)]}
    yield "interrupted within a call", {**calls, "steps": [send("context"), head(), chunk(START + tool(0, *W)), send("interruption")]}
    yield "interrupted before anything", {**m, "steps": [send("context"), send("interruption"), send("context"), head(1), send("interruption")]}
    yield "cancelled", {**m, "steps": [send("context"), head(), chunk(START + said), send("cancel")]}
    for kind in ("throttlingException", "validationException", "modelStreamErrorException", "internalServerException", "serviceUnavailableException"):
        yield f"{kind} in the stream", {**m, "steps": ask(START, text(0, "a"), exception(kind, message="It's \"over\""))}
    yield "an exception without a message", {"steps": ask(START, exception("throttlingException"))}
    yield "an unmodeled error in the stream", {"steps": ask(START, message({":message-type": "error", ":error-code": "SomeError", ":error-message": "gone"}, b""))}
    file = {"messages": [{"role": "user", "content": [PDF]}]}
    yield "a file refused in the stream", {"steps": [send("context", context=file), *answer(0, START, exception("validationException", message="bad file"))]}
    yield "a file refused", {"steps": [send("context", context=file), *error(400, {"message": "bad name"}, **{"x-amzn-ErrorType": "ValidationException:http://x/"})]}
    yield "a file and no access", {"steps": [send("context", context=file), *error(403, {"message": "no"}, **{"x-amzn-ErrorType": "AccessDeniedException"})]}
    for status, body, kind in [
        (400, {"message": "It's bad é"}, "ValidationException"), (401, {"Message": "who"}, None), (403, {"__type": "com.amazon.coral#AccessDeniedException", "message": "no"}, None),
        (404, {}, "ResourceNotFoundException"), (424, {"message": "m", "originalStatusCode": 500}, "ModelErrorException"), (408, {"message": "slow"}, "ModelTimeoutException"), (418, "tea", None), (413, "", None),
    ]:
        yield f"status {status}", {**m, "steps": [send("context"), *error(status, body, **({"x-amzn-ErrorType": kind} if kind else {})), send("settings", delta={"temperature": 0.5})]}
    slow = {"x-amzn-ErrorType": "ThrottlingException"}
    wait = lambda s: {"op": "sleep", "secs": s + 0.05}
    yield "throttled, then fine", {**m, "steps": [send("context"), *error(429, {"message": "slow down"}, **slow), wait(0.5), *answer(1, START, text(0, "ok"), end())]}
    yield "throttled four times", {"steps": [send("context"), *[s for i in range(4) for s in (*error(429, {"message": "slow down"}, i, **slow), wait([0.5, 1, 2, 0][i]))]]}
    yield "unavailable four times", {"steps": [send("context"), *[s for i in range(4) for s in (*error(503, "", i), wait([0.5, 1, 2, 0][i]))]]}
    yield "refused connections", {**m, "steps": [send("context"), *[s for i in range(4) for s in ({"op": "fail", "request": i, "error": "connect"}, wait([0.5, 1, 2, 0][i]))]]}
    yield "a silent server", {"steps": [send("context"), *[s for i in range(4) for s in ({"op": "fail", "request": i, "error": "timeout"}, wait([0.5, 1, 2, 0][i]))]]}
    yield "lost in the middle", {**m, "steps": [send("context"), head(), chunk(START + said), {"op": "fail", "request": 0, "error": "read"}]}
    yield "silent in the middle", {**m, "steps": [send("context"), head(), chunk(START + said), {"op": "fail", "request": 0, "error": "timeout"}, send("text", text="next")]}
    yield "retry on timeout", {"options": {"retry_on_timeout": True, "retry_timeout_secs": 0.1}, "steps": [send("context"), {"op": "sleep", "secs": 0.05}, {"op": "sleep", "secs": 0.15}, *answer(1, START, text(0, "ok"), end())]}
    zipped = {"messages": [{"role": "user", "content": [{"type": "file_base64", "file": {"file_data": "data:application/zip;base64,YQ==", "filename": "z", "mime_type": "application/zip"}}]}]}
    yield "a file of an unsupported type", {**m, "steps": [send("context", context=zipped), *ask(START, text(0, "ok"), end())]}
    yield "caching switched by frame", {"settings": {"system_instruction": "Be brief."}, "bodied": True, "steps": [
        send("caching", enable=True), *ask(START, text(0, "a"), end()), send("caching", enable=False, dir="up"), *ask(START, end(), request=1)]}
    yield "settings change the next request", {**m, "bodied": True, "settings": {"model": "amazon.nova-pro-v1:0", "effort": "low"}, "steps": [
        send("settings", delta={"model": "us.anthropic.claude-sonnet-5", "effort": None, "temperature": 0.3, "max_tokens": 9}), *ask(START, text(0, "a"), end())]}
    yield "skip tts", {"steps": [send("configure", skip_tts=True), *ask(START, thinking(0, "x"), text(1, "a"), end())]}
    yield "a speculative reply is held", {**m, "steps": [send("context", speculation=True), *answer(0, whole), send("user_stopped")]}

    talk = {"messages": [{"role": "system", "content": "S"}, {"role": "user", "content": "one"}, {"role": "assistant", "content": "two"}, {"role": "user", "content": "last"}]}
    summary = send("summary", context=talk, keep=1, tokens=500)
    reply = lambda *content: [{"op": "head", "request": 0, "headers": {"content-type": "application/json"}}, chunk(json.dumps({"output": {"message": {"role": "assistant", "content": list(content)}}, "stopReason": "end_turn"})), close()]
    yield "a summary", {"bodied": True, "settings": {"system_instruction": "Not this."}, "steps": [summary, *reply({"reasoningContent": {"reasoningText": {"text": "t"}}}, {"text": ""}, {"text": " Sum. "}, {"text": "More"})]}
    yield "an empty summary", {"steps": [summary, *reply()]}
    yield "a refused summary", {"steps": [summary, *error(400, {"message": "no"}, **{"x-amzn-ErrorType": "ValidationException"})]}
    for seed in range(10):
        yield f"seed {seed}", {**calls, "steps": random_reply(random.Random(seed))}


def random_reply(rng):
    """A context answered by random blocks in random pieces, that may be interrupted, broken off or go wrong."""
    words = ["a", " b-c", "Ünï", "\n\n", "...", "", "你好 ", "<thinking>", "</thinking>", "</think", "don't_x ", "½²٣"]
    events = [START]
    for i in range(rng.randint(0, 5)):
        kind = rng.randrange(6)
        parts = [rng.choice(words) for _ in range(rng.randint(0, 4))]
        if kind < 3:
            events.append(text(i, *parts))
        elif kind == 3:
            events.append(thinking(i, *parts, signature=rng.choice(["s", None])))
        else:
            events.append(tool(i, rng.choice(["get_weather", "get_time", "ghost"]), f"t{i}", *rng.choice([[], ["{", "}"], ['{"a": [1', ".50]}"], ["{,}"]])))
    events.append(end(outputTokens=rng.randint(0, 30)))
    steps = [send("context"), head(), *pieces(b"".join(events), rng.randint(300, 900))]
    how = rng.random()
    if how < 0.25:
        return [*steps[: rng.randint(1, len(steps))], send(rng.choice(["interruption", "cancel"]))]
    if how < 0.35:
        return [*steps[: rng.randint(2, len(steps))], {"op": "fail", "request": 0, "error": rng.choice(["read", "timeout"])}]
    return [*steps, close()]


# ---------------------------------------------------------------- requests

TOOLS = [
    {"name": "get_weather", "description": "Weather", "properties": {"city": {"type": "string", "enum": ["a", "b"]}}, "required": ["city"]},
    {"name": "now", "description": "The time", "properties": {}, "required": []},
]


def user(*content):
    return {"messages": [{"role": "user", "content": list(content)}]}


def request_cases():
    everything = {
        "model": "us.anthropic.claude-opus-4-8", "system_instruction": "Be brief.", "temperature": 0.7, "top_p": 1, "top_k": 40, "max_tokens": 100, "stop_sequences": ["\n", "é"],
        "latency": "optimized", "effort": "medium", "service_tier": "flex", "enable_prompt_caching": True, "additional_model_request_fields": {"thinking": {"type": "adaptive"}, "x": [1.0, 2]},
    }
    full = {"messages": [{"role": "user", "content": "a"}, {"role": "assistant", "content": "b"}], "tools": TOOLS, "tool_choice": "auto"}
    for inference in (None, {}, {"max_tokens": 50}, {"system_instruction": "Other."}, {"response_schema": {"type": "object"}}):
        yield "defaults", {}, HELLO, {}, inference
        yield "every setting", everything, full, {}, inference
    yield "a session token", {}, HELLO, {"keys": {"aws_access_key": lib.KEY, "aws_secret_key": lib.SECRET, "aws_session_token": lib.TOKEN, "aws_region": "eu-west-1"}}, None
    yield "an inference profile", {"model": "arn:aws:bedrock:us-east-1:1:application-inference-profile/a~b"}, HELLO, {}, None
    for model in ("anthropic.claude-3-5-haiku-20241022-v1:0", "us.anthropic.claude-sonnet-4-5", "eu.anthropic.claude-sonnet-4-6", "my-claude", "amazon.nova-pro-v1:0"):
        yield model, {"model": model}, {"messages": [{"role": "user", "content": "a"}, {"role": "assistant", "content": "b"}]}, {}, None
    for name, settings in [
        ("nothing extra", {"stop_sequences": [], "latency": "fast", "effort": "", "service_tier": None}), ("standard latency", {"latency": "standard"}),
        ("zeros", {"temperature": 0.0, "top_p": 0, "max_tokens": 1}), ("caching without a system prompt", {"enable_prompt_caching": True}),
    ]:
        yield name, settings, HELLO, {}, None
    for choice in ("auto", "none", {"type": "function", "function": {"name": "now"}}, {"type": "function"}):
        yield f"tool choice {choice}", {}, {**HELLO, "tools": TOOLS, "tool_choice": choice}, {}, None

    png, pdf = "data:image/png;base64,AA==", "data:application/pdf;base64,JVBERg=="
    b64 = lambda mime, data, name="f": {"type": "file_base64", "file": {"file_data": data, "filename": name, "mime_type": mime}}
    url = lambda mime, address, **more: {"type": "file_url", "file": {"url": address, "mime_type": mime, **more}}
    image = lambda address: {"type": "image_url", "image_url": {"url": address}}
    say = lambda s: {"type": "text", "text": s}
    call = lambda i, arguments="{}": {"id": i, "type": "function", "function": {"name": "f", "arguments": arguments}}
    any_file = [b64(mime, "data:x/y;base64,aGk=", name) for mime, name in [
        ("application/pdf", "notes.pdf"), ("text/csv", "a_b.c  d.csv"), ("application/msword", "(x) [y]-z"), ("application/vnd.openxmlformats-officedocument.wordprocessingml.document", ""),
        ("application/vnd.ms-excel", None), ("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "日本"), ("text/html", "..."), ("text/plain", " a\tb\n"), ("text/markdown", "é.md"),
        ("image/png", "p"), ("image/jpeg", "p"), ("image/gif", "p"), ("image/webp", "p"), ("video/x-flv", "v"), ("video/x-matroska", "v"), ("video/quicktime", "v"), ("video/mpeg", "v"),
        ("video/mpeg", "v.MPG"), ("video/mp4", "v"), ("video/3gpp", "v"), ("video/webm", "v"), ("video/x-ms-wmv", "v")]]
    for name, context in [
        ("nothing", {"messages": []}), ("a lone system message", {"messages": [{"role": "system", "content": "S"}]}), ("only an assistant", {"messages": [{"role": "assistant", "content": "A"}]}),
        ("system in parts", {"messages": [{"role": "system", "content": [say("a"), image(png), say("b")]}, {"role": "user", "content": "u"}]}),
        ("developer first", {"messages": [{"role": "developer", "content": "D"}, {"role": "user", "content": [say("u")]}, {"role": "system", "content": "later"}]}),
        ("inline picture", user(say("look"), image("data:image/jpeg;base64,YWJj"))), ("a web picture", user(say("two"), image("https://x.test/a"))), ("a web picture alone", user(image("https://x.test/a"))),
        ("every kind of file", user(*any_file)), ("a picture, a video and a file", user(say("x"), b64("image/png", png), say("y"), b64("video/mp4", png), b64("application/pdf", pdf))),
        ("two pictures", user(say("x"), b64("image/png", png), b64("image/png", png))),
        ("files in S3", user(url("image/png", "s3://b/k"), url("application/pdf", "s3://b/k.pdf", filename="k.pdf"), url("video/mpeg", "s3://b/k", filename="k.mpg"), url("text/plain", "s3://b/k"))),
        ("an unsupported file in S3", user(url("application/zip", "s3://b/k"))), ("a file as a data url", user(say("x"), url("application/pdf", pdf))),
        ("a web file", user(url("application/pdf", "https://x.test/b"))), ("an unsupported file", user(b64("application/zip", pdf))), ("a file without data", user(b64("application/pdf", "data:application/pdf;base64"))),
        ("a file without a type", user({"type": "file_base64", "file": {"file_data": png, "filename": "f"}})), ("a file without a name", user({"type": "file_base64", "file": {"file_data": png, "mime_type": "image/png"}})),
        ("a data url without data", user(image("data:image/png;base64"))), ("a data url without a type", user(image("data:,x"))), ("a picture without a url", user({"type": "image_url", "image_url": {}})),
        ("a part without a type", user({"text": "x"})), ("text without text", user({"type": "text"})), ("an unknown part", user(say("a"), {"type": "search_result", "source": "s"})),
        ("no role", {"messages": [{"content": "x"}]}), ("no content", {"messages": [{"role": "user"}]}), ("no content between", {"messages": [{"role": "user", "content": "a"}, {"role": "user"}]}),
        ("empty contents", {"messages": [{"role": "user", "content": ""}, {"role": "assistant", "content": []}, {"role": "user", "content": [say("")]}]}),
        ("calls", {"messages": [
            {"role": "user", "content": "q", "name": "n"}, {"role": "assistant", "content": "dropped", "tool_calls": [call("1", '{"q": [1, 2.50, null], "q": "last"}'), call("2")]},
            {"role": "tool", "tool_call_id": "1", "content": ' {"a": "é", "b": [1.0]} '}, {"role": "tool", "tool_call_id": "2", "content": "{not json}"}, {"role": "user", "content": "go"}]}),
        ("plain results", {"messages": [{"role": "tool", "tool_call_id": "1", "content": "[1]"}, {"role": "tool", "tool_call_id": "2", "content": ""}]}),
        ("a call with bad arguments", {"messages": [{"role": "assistant", "tool_calls": [call("1", "")]}]}), ("a call without a function", {"messages": [{"role": "assistant", "tool_calls": [{"id": "1"}]}]}),
        ("a result without a call", {"messages": [{"role": "tool", "content": "x"}]}), ("no calls", {"messages": [{"role": "assistant", "content": "x", "tool_calls": []}]}),
        ("specific messages", {"messages": [
            {"llm": "aws", "message": {"role": "user", "content": [{"text": "mine"}]}}, {"llm": "openai", "message": {"role": "user", "content": "theirs"}},
            {"llm": "aws", "message": {"type": "thought", "text": "T", "signature": "s"}}, {"llm": "aws", "message": {"type": "thought", "text": "", "signature": "s"}},
            {"llm": "aws", "message": {"type": "thought", "signature": "s2"}}, {"llm": "aws", "message": {"type": "thought", "text": "unsigned"}},
            {"role": "assistant", "tool_calls": [call("1")]}, {"role": "tool", "tool_call_id": "1", "content": "r"}]}),
        ("a specific system message", {"messages": [{"llm": "aws", "message": {"role": "system", "content": [{"text": "x"}]}}, {"role": "user", "content": "y"}]}),
        ("a specific message without a role", {"messages": [{"llm": "aws", "message": {"content": [{"text": "x"}]}}]}),
    ]:
        yield name, {}, context, {}, None
    yield "two calls, tools and caching", {"enable_prompt_caching": True, "system_instruction": "Own."}, {"messages": [{"role": "system", "content": "Theirs."}, {"role": "assistant", "tool_calls": [call("1")]}], "tools": TOOLS}, {}, None

    for seed in range(24):
        rng = random.Random(seed)
        messages = []
        for i in range(rng.randint(1, 8)):
            parts = [rng.choice([say(rng.choice(["", "t"])), image(rng.choice([png, "https://a.b/c"])), b64("application/pdf", pdf), b64("video/mp4", png), url("image/gif", "s3://b/g")]) for _ in range(rng.randint(0, 4))]
            messages.append(rng.choice([
                {"role": "system", "content": rng.choice([f"s{i}", parts])}, {"role": "user", "content": parts}, {"role": "user", "content": rng.choice(["", f"u{i}"])},
                {"role": "assistant", "content": rng.choice(["", f"a{i}", parts])}, {"role": "assistant", "content": f"x{i}", "tool_calls": [call(f"c{i}", json.dumps({"n": i})), call(f"e{i}")][: rng.randint(0, 2)]},
                {"role": "tool", "tool_call_id": f"c{i}", "content": rng.choice([f"r{i}", "{}"])}, {"llm": rng.choice(["aws", "openai"]), "message": {"type": "thought", "text": f"h{i}", "signature": rng.choice(["", "S"])}},
            ]))
        settings = {"model": rng.choice(["amazon.nova-lite-v1:0", "claude-sonnet-5-5"]), "enable_prompt_caching": rng.random() < 0.5}
        if rng.random() < 0.5:
            settings["system_instruction"] = "I."
        yield f"seed {seed}", settings, {"messages": messages, **({"tools": TOOLS} if seed % 9 == 0 else {})}, {}, None


async def record_request(settings, context, options, inference):
    transport = h.Transport()
    llm = build_service(transport, settings, **options)
    own = h.make_context(context)
    errors = []
    if inference is None:
        async def push_frame(frame, direction=None):
            pass

        async def push_error(error_msg, exception=None, **kwargs):
            errors.append(error_msg)

        llm.push_frame, llm.push_error = push_frame, push_error
        coroutine = llm._process_context(own)
    else:
        coroutine = llm.run_inference(own, **inference)
    task = asyncio.create_task(coroutine)
    while not transport.exchanges and not task.done():
        await asyncio.sleep(0.001)
    if not transport.exchanges:
        return {"error": errors[0] if errors else str(task.exception())}
    task.cancel()
    r = transport.exchanges[0].request
    return {"method": r.method, "url": r.url, "headers": {k.lower(): v for k, v in r.headers.items() if k.lower() not in ("user-agent", "content-length", "host")}, "body": json.loads(r.content)}


def lines(cases):
    return "[\n" + ",\n".join(json.dumps(c, ensure_ascii=False, separators=(",", ":")) for c in cases) + "\n]\n"


async def main(out):
    logger.remove()
    lib.Clock().install()
    lib.answer_with(respond)
    botocore.retryhandler.random.random = lambda: 0.5
    await record_request({}, HELLO, {}, None)  # Loads the description of the service.
    requests = []
    for name, settings, context, options, inference in request_cases():
        r = await record_request(settings, context, options, inference)
        if "Parameter validation failed" in r.get("error", ""):
            print("refused by the client:", name, r["error"].splitlines()[1])
            continue
        if len(requests) > 14:
            r = {k: v for k, v in r.items() if k in ("body", "error")}
        case = {"name": name, "settings": settings, "context": context, "options": options, "inference": inference, "request": r}
        if len(requests) % 6 == 0 and "error" not in r:
            case["log"] = AWSBedrockLLMAdapter().get_messages_for_logging(h.make_context(context))
        requests.append({k: v for k, v in case.items() if v or k == "inference"})
    streams = []
    for name, script in scripts():
        bodied = script.pop("bodied", False)
        streams.append({"name": name, "thoughts": True, **await h.run_script(script)})
        if not bodied:
            del streams[-1]["bodies"]
        for r in streams[-1]["record"]:
            for key, usual in (("down", []), ("up", []), ("usable", True)):
                if r[key] == usual:
                    del r[key]
    names = ["notes.pdf", "a__b", "  ", "", "a\u3000b", "x-(1)[2]", "tab\there", "ünïcode.txt", "..a..b.."]
    pathlib.Path(out, "bedrock_requests.json").write_text(lines(requests))
    pathlib.Path(out, "bedrock_streams.json").write_text(lines(streams))
    pathlib.Path(out, "bedrock_names.json").write_text(json.dumps({n: _sanitize_bedrock_document_name(n) for n in names}, ensure_ascii=False) + "\n")
    print(len(requests), len(streams))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
