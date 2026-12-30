"""Record upstream's Anthropic service for the `pipecat.anthropic` tests.

    python -P tools/oracle/anthropic_llm.py testdata/anthropic

Needs a Python with upstream and its `anthropic` extra (the versions of upstream's uv.lock). Uses the harness of
`llm.py`, beside this file: a real `AnthropicLLMService` and a real SDK client over a transport the script controls.

models.json    what upstream derives from model ids
requests.json  settings and context in, and the HTTP request about to be sent, or the error text; part of the
               contexts are generated. Method, address and headers are left out where they are the first request's
logging.json   contexts as upstream writes them to its log
streams.json   step scripts, and the frames and warnings of upstream after each step; part of the event streams are
               generated
"""

import asyncio
import base64
import importlib.util
import json
import pathlib
import random
import sys

import anthropic
from loguru import logger

from pipecat.frames.frames import LLMEnablePromptCachingFrame
from pipecat.adapters.llm.services.anthropic_adapter import AnthropicLLMAdapter
from pipecat.services.anthropic import llm as upstream
from pipecat.services.anthropic.llm import AnthropicLLMService

spec = importlib.util.spec_from_file_location("llm", pathlib.Path(__file__).with_name("llm.py"))
h = importlib.util.module_from_spec(spec)
spec.loader.exec_module(h)

HELLO, WEATHER, TIME, SLOW = h.HELLO, h.WEATHER, h.TIME, h.SLOW
send = h.send
MODEL = "claude-sonnet-4-6"


def build_service(transport, settings, **kwargs):
    settings = dict(settings)
    extra = settings.pop("extra", {})
    settings = AnthropicLLMService.Settings.from_mapping(settings)
    settings.extra.update(extra)
    client = anthropic.AsyncAnthropic(
        api_key="sk-test",
        base_url=kwargs.pop("base_url", None),
        default_headers=kwargs.pop("default_headers", None),
        http_client=anthropic.DefaultAsyncHttpxClient(transport=transport),
    )
    client._platform = "Linux"
    llm = AnthropicLLMService(
        api_key="unused",
        client=client,
        settings=settings,
        name="llm",
        **kwargs,
    )
    # Otherwise upstream looks hosts up to tell private ones, which the Blood port leaves to the application.
    async def nothing(context):
        pass

    llm.get_llm_adapter().prepare_file_content = nothing
    return llm


plain_describe, plain_frame = h.describe, h.make_frame


def describe(frame):
    out = plain_describe(frame)
    if out["frame"] == "LLMThoughtStartFrame":
        out.update(append_to_context=frame.append_to_context, llm=frame.llm)
    elif out["frame"] == "LLMThoughtTextFrame":
        out["text"] = frame.text
    elif out["frame"] == "LLMThoughtEndFrame":
        out["signature"] = frame.signature
    return out


def make_frame(step):
    if step["frame"] == "caching":
        return LLMEnablePromptCachingFrame(enable=step["enable"])
    return plain_frame(step)


h.build_service, h.describe, h.make_frame = build_service, describe, make_frame
h.OpenAILLMService = AnthropicLLMService


# ---------------------------------------------------------------- events


def event(kind, name=None, **fields):
    body = {"type": kind, **fields}
    return f"event: {name or kind}\ndata: {json.dumps(body, ensure_ascii=False)}\n\n"


def start(**usage):
    usage = {"input_tokens": 25, "output_tokens": 1, **usage}
    message = {
        "id": "msg_1",
        "type": "message",
        "role": "assistant",
        "content": [],
        "model": MODEL,
        "stop_reason": None,
        "stop_sequence": None,
        "usage": usage,
    }
    return event("message_start", message=message)


def block(index, content, *deltas):
    return (
        event("content_block_start", index=index, content_block=content)
        + "".join(event("content_block_delta", index=index, delta=d) for d in deltas)
        + event("content_block_stop", index=index)
    )


def text(index, *parts, **extra):
    return block(index, {"type": "text", "text": "", **extra}, *({"type": "text_delta", "text": p} for p in parts))


def tool(index, name, tool_id, *parts, kind="tool_use"):
    return block(
        index,
        {"type": kind, "id": tool_id, "name": name, "input": {}},
        *({"type": "input_json_delta", "partial_json": p} for p in parts),
    )


def thinking(index, *parts, signature="sig=="):
    return block(
        index,
        {"type": "thinking", "thinking": "", "signature": ""},
        *({"type": "thinking_delta", "thinking": p} for p in parts),
        *([{"type": "signature_delta", "signature": signature}] if signature is not None else []),
    )


def stop(reason="end_turn", details=None, **usage):
    delta = {"stop_reason": reason, "stop_sequence": None}
    if details is not None:
        delta["stop_details"] = details
    return event("message_delta", delta=delta, usage={"output_tokens": 15, **usage}) + event("message_stop")


def head(request=0, **fields):
    return {"op": "head", "request": request, **fields}


def chunk(data, request=0):
    return {"op": "chunk", "request": request, "data": data}


def close(request=0):
    return {"op": "close", "request": request}


def respond(request, *events):
    return [head(request), chunk("".join(events), request), close(request)]


def ask(*events, request=0):
    return [send("context"), *respond(request, *events)]


def pieces(data, size, request=0):
    raw = data.encode()
    return [
        {"op": "chunk", "request": request, "b64": base64.b64encode(raw[i : i + size]).decode()}
        for i in range(0, len(raw), size)
    ]


W = ("get_weather", "toolu_1", '{"city":', ' "Paris"}')
T = ("get_time", "toolu_2", "", "{}")


def scripts():
    m = {"metrics": True}
    calls = {"functions": [WEATHER, TIME], **m}
    whole = start(cache_creation_input_tokens=7, cache_read_input_tokens=11) + thinking(0, "Let me", " see.") + text(1, "Hi ", "there!") + stop(output_tokens_details={"thinking_tokens": 4})
    yield "text", {**m, "steps": [send("context"), head(), *(chunk(e + "\n\n") for e in (start() + event("ping") + text(0, "Hello", " there") + stop()).split("\n\n")[:-1]), close()]}
    yield "thinking, cache and usage details", {**m, "steps": ask(whole)}
    yield "split every eleven bytes", {**m, "steps": [send("context"), head(), *pieces(start() + text(0, "Héllo 👋 你好") + stop(), 41), close()]}
    yield "carriage returns", {"steps": ask((start() + text(0, "a") + stop()).replace("\n", "\r\n"))}
    yield "a call alone", {**calls, "steps": [*ask(start(), tool(0, *W), stop("tool_use")), {"op": "finish", "id": "toolu_1", "result": {"t": 21}}]}
    yield "text before a call without arguments", {**calls, "steps": ask(start(), text(0, "Let me look."), tool(1, "get_time", "toolu_2"), stop("tool_use"))}
    yield "a thought before a call", {**calls, "steps": ask(start(), thinking(0, "Hm"), tool(1, *W), stop("tool_use"))}
    yield "of two calls only the last runs", {**calls, "steps": ask(start(), tool(0, *W), tool(1, *T), stop("tool_use"))}
    yield "a call cut off by the token limit", {**calls, "steps": ask(start(), tool(0, "get_weather", "toolu_1", '{"ci'), stop("max_tokens"))}
    yield "a call with bad arguments", {**calls, "steps": ask(start(), text(0, "x"), tool(1, "get_weather", "toolu_1", '{"ci'), stop("tool_use"))}
    yield "an unknown function", {**m, "steps": ask(start(), tool(0, *W), stop("tool_use"))}
    yield "a second message_delta repeats the call", {**calls, "steps": ask(start(), tool(0, *W), stop("tool_use"), stop("tool_use", output_tokens=20))}
    search = [
        {"type": "web_search_result", "title": "T", "url": "https://x.test", "encrypted_content": "e", "page_age": None}
    ]
    result = block(1, {"type": "web_search_tool_result", "tool_use_id": "srvtoolu_1", "content": search})
    cited = block(
        2,
        {"type": "text", "text": "", "citations": []},
        {"type": "text_delta", "text": "It is sunny."},
        {"type": "citations_delta", "citation": {"type": "web_search_result_location", "cited_text": "c", "encrypted_index": "i", "title": "T", "url": "https://x.test"}},
    )
    served = tool(0, "web_search", "srvtoolu_1", '{"query": "w"}', kind="server_tool_use")
    yield "a search that Anthropic runs", {**calls, "steps": ask(start(), served, result, cited, stop(server_tool_use={"web_search_requests": 1}))}
    yield "a search before a call", {**calls, "steps": ask(start(), served, result, tool(3, *W), stop("tool_use"))}
    yield "a search after a call spoils its arguments", {**calls, "steps": ask(start(), tool(0, *W), served, stop("tool_use"))}
    yield "hidden thinking", {**m, "steps": ask(start(), block(0, {"type": "redacted_thinking", "data": "x"}), text(1, "a"), stop())}
    yield "thinking without text", {**m, "steps": ask(start(), thinking(0), text(1, "a"), stop())}
    def odd(**fields):
        return block(0, {"type": "text", "text": ""}, fields)

    yield "parts of kinds the SDK does not know", {**m, "steps": [send("context"), head(), chunk(start() + odd(type="new_delta", text="two words")), chunk(odd(text="untyped", index=1)), send("interruption")]}
    yield "parts without text", {**m, "steps": ask(start(), odd(type="compaction_delta", content="c", encrypted_content=None), odd(type="input_json_delta", partial_json="{}"), stop())}
    yield "a speculative reply is withdrawn", {**m, "steps": [send("context", speculation=True), head(), chunk(start() + text(0, "one two")), send("response_cancel"), *ask(start(), text(0, "b"), stop(), request=1)]}
    for reason, details in [
        ("end_turn", None), ("stop_sequence", None), ("max_tokens", None), ("model_context_window_exceeded", None), ("pause_turn", None),
        ("a_new_reason", None), (None, None), ("refusal", {"type": "refusal", "category": "cyber", "explanation": "No."}), ("refusal", {"type": "refusal", "category": None}), ("refusal", None),
    ]:
        yield f"stopped for {reason} {details and details['category']}", {**m, "steps": ask(start(), text(0, "Sure"), stop(reason, details))}
    yield "refused before any text", {**m, "steps": ask(start(), stop("refusal", {"type": "refusal", "category": "bio"}))}
    yield "no usage at all", {**m, "steps": ask(start(input_tokens=0, output_tokens=0), text(0, "a"), stop(output_tokens=0))}
    yield "null counts keep the earlier ones", {**m, "steps": ask(start(cache_read_input_tokens=3), text(0, "a"), stop(input_tokens=None, cache_read_input_tokens=None, cache_creation_input_tokens=2))}
    yield "an unfinished stream", {**m, "steps": ask(start(), text(0, "a"), 'event: message_delta\ndata: {"type"')}
    yield "no events", {**m, "steps": ask("")}
    yield "events without a name, or data, or a known type", {**m, "steps": ask(
        start(), 'data: {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "unnamed"}}\n\n', "event: message_stop\n\n",
        event("a_new_event", x=1), event("content_block_delta", name="other", index=0, delta={"type": "text_delta", "text": "misnamed"}), stop())}
    yield "an event that is not JSON", {**m, "steps": ask(start(), text(0, "a"), "event: message_delta\ndata: {oops\n\n")}
    overloaded = {"type": "error", "error": {"type": "overloaded_error", "message": "It's \"over\""}, "request_id": None}
    yield "an error in the stream", {**m, "steps": ask(start(), text(0, "a"), f"event: error\ndata: {json.dumps(overloaded)}\n\n")}
    yield "an error that is not JSON", {**m, "steps": ask(start(), "event: error\ndata: gone wrong\n\n")}
    yield "an error without data", {**m, "steps": ask(start(), "event: error\n\n")}
    yield "queued frames wait", {"steps": [send("context"), send("text", text="after"), *respond(0, start(), text(0, "a"), stop())]}
    partial = start(cache_read_input_tokens=5) + event("content_block_start", index=0, content_block={"type": "text", "text": ""})
    said = event("content_block_delta", index=0, delta={"type": "text_delta", "text": "Well, it's naïve — 你好_1 ½ x."})
    yield "interrupted after text", {**m, "steps": [send("context"), head(), chunk(partial + said), send("interruption"), chunk(said), *ask(start(), text(0, "b"), stop(), request=1)]}
    yield "interrupted within a call", {**calls, "steps": [send("context"), head(), chunk(start() + tool(0, *W)), send("interruption")]}
    yield "interrupted with usage and thinking", {**m, "steps": [send("context"), head(), chunk(start() + thinking(0, "Hm")), chunk(event("message_delta", delta={"stop_reason": None}, usage={"output_tokens": 9, "output_tokens_details": {"thinking_tokens": 2}})), send("interruption")]}
    yield "interrupted before anything", {**m, "steps": [send("context"), send("interruption"), send("context"), head(1), send("interruption")]}
    yield "cancelled", {**m, "steps": [send("context"), head(), chunk(partial + said), send("cancel")]}
    for status, body in [
        (400, {"type": "error", "error": {"type": "invalid_request_error", "message": "It's bad"}}), (401, {"type": "error", "error": {"type": "authentication_error", "message": "invalid x-api-key"}, "n": [1.0, None, True]}),
        (402, {}), (403, " forbidden\n"), (404, ""), (413, "null"), (422, [1]), (418, '"tea"'),
    ]:
        data = body if isinstance(body, str) else json.dumps(body)
        yield f"status {status}", {**m, "steps": [send("context"), head(status=status, headers={}), chunk(data), close(), send("settings", delta={"temperature": 0.5})]}
    picture = {"messages": [{"role": "user", "content": [{"type": "image_url", "image_url": {"url": "https://x.test/a.png"}}]}]}
    for status in (400, 413, 500):
        yield f"status {status} with a picture", {"steps": [send("context", context=picture), head(status=status, headers={"x-should-retry": "false"}), chunk("{}"), close()]}
    yield "overloaded, then fine", {**m, "steps": [send("context"), head(status=529, headers={}), {"op": "sleep", "secs": 0.55}, *respond(1, start(), text(0, "ok"), stop())]}
    yield "overloaded three times", {"steps": [send("context"), head(status=529, headers={}), {"op": "sleep", "secs": 0.55}, head(1, status=500, headers={}), {"op": "sleep", "secs": 1.05}, head(2, status=529, headers={}), chunk('{"a": 1}', 2), close(2)]}
    yield "the server asks for a long wait", {"steps": [send("context"), head(status=429, headers={"retry-after": "500"}), {"op": "sleep", "secs": 0.6}, send("interruption")]}
    yield "refused connections", {**m, "steps": [send("context"), {"op": "fail", "request": 0, "error": "connect"}, {"op": "sleep", "secs": 0.55}, {"op": "fail", "request": 1, "error": "connect"}, {"op": "sleep", "secs": 1.05}, {"op": "fail", "request": 2, "error": "connect"}]}
    yield "a silent server", {"steps": [send("context"), {"op": "fail", "request": 0, "error": "timeout"}, {"op": "sleep", "secs": 0.55}, {"op": "fail", "request": 1, "error": "timeout"}, {"op": "sleep", "secs": 1.05}, {"op": "fail", "request": 2, "error": "timeout"}]}
    yield "lost in the middle", {**m, "steps": [send("context"), head(), chunk(partial + said), {"op": "fail", "request": 0, "error": "read"}]}
    yield "silent in the middle", {**m, "steps": [send("context"), head(), chunk(partial + said), {"op": "fail", "request": 0, "error": "timeout"}, send("text", text="next")]}
    yield "silent in an error's body", {"steps": [send("context"), head(status=400, headers={}), {"op": "fail", "request": 0, "error": "timeout"}]}
    yield "lost in an error's body", {"steps": [send("context"), head(status=400, headers={}), {"op": "fail", "request": 0, "error": "read"}]}
    yield "retry on timeout", {"options": {"retry_on_timeout": True, "retry_timeout_secs": 0.1}, "steps": [send("context"), {"op": "sleep", "secs": 0.05}, {"op": "sleep", "secs": 0.05}, {"op": "sleep", "secs": 0.15}, *respond(1, start(), text(0, "ok"), stop())]}
    csv = {"type": "file_base64", "file": {"file_data": "data:text/csv;base64,YQ==", "mime_type": "text/csv"}}
    yield "a file of an unsupported type", {**m, "steps": [send("context", context={"messages": [{"role": "user", "content": [csv]}]}), send("interruption"), *ask(start(), text(0, "ok"), stop())]}
    yield "a message without content", {**m, "steps": [send("context", context={"messages": [{"role": "user"}]})]}
    yield "caching switched by frame", {"settings": {"system_instruction": "Be brief."}, "steps": [
        send("caching", enable=True), *ask(start(), text(0, "a"), stop()), send("caching", enable=False, dir="up"), *ask(start(), stop(), request=1)]}
    yield "settings change the next request", {**m, "settings": {"model": "claude-opus-4-5", "effort": "low"}, "steps": [
        send("settings", delta={"model": "claude-haiku-4-5", "effort": None, "temperature": 0.3, "max_tokens": 9}), *ask(start(), text(0, "a"), stop())]}
    yield "skip tts", {"steps": [send("configure", skip_tts=True), *ask(start(), thinking(0, "x"), text(1, "a"), stop())]}
    yield "a speculative reply is held", {**m, "steps": [send("context", speculation=True), *respond(0, whole), send("user_stopped")]}

    talk = {"messages": [{"role": "system", "content": "S"}, {"role": "user", "content": "one"}, {"role": "assistant", "content": "two"}, {"role": "user", "content": "last"}]}

    def answer(status=200, stop_reason="end_turn", content=({"type": "thinking", "thinking": "t", "signature": "s"}, {"type": "text", "text": " Sum. "}, {"type": "text", "text": "More"})):
        body = {"id": "m", "type": "message", "role": "assistant", "model": MODEL, "content": list(content), "stop_reason": stop_reason, "stop_sequence": None, "usage": {"input_tokens": 1, "output_tokens": 1}}
        return [head(status=status, headers={"content-type": "application/json"}), chunk(json.dumps(body)), close()]

    ask_summary = send("summary", context=talk, keep=1, tokens=500)
    yield "a summary", {"settings": {"model": "claude-opus-5-5", "system_instruction": "Not this."}, "steps": [ask_summary, *answer()]}
    yield "an empty summary", {"steps": [ask_summary, *answer(content=())]}
    yield "a refused summary", {"steps": [ask_summary, head(status=400, headers={}), chunk('{"type": "error", "error": {"message": "no"}}'), close()]}
    yield "a summary too long to wait for", {"steps": [send("summary", context=talk, keep=1, tokens=30000)]}
    yield "a summary after a refused connection", {"steps": [ask_summary, {"op": "fail", "request": 0, "error": "connect"}, {"op": "sleep", "secs": 0.55}, *[{**s, "request": 1} for s in answer()]]}

    for seed in range(45):
        rng = random.Random(seed)
        yield f"seed {seed}", {**calls, "steps": random_reply(rng)}


def random_reply(rng):
    """A context answered by random blocks in random pieces, that may be interrupted, broken off or go wrong."""
    words = ["a", " b-c", "Ünï", "\n\n", "...", "", "你好 ", "👋🏽", "don't_x ", "½²٣", "e\u0301"]
    events = [start(cache_read_input_tokens=rng.choice([None, 0, 8]))]
    for i in range(rng.randint(0, 5)):
        kind = rng.randrange(6)
        parts = [rng.choice(words) for _ in range(rng.randint(0, 4))]
        if kind < 2:
            events.append(text(i, *parts))
        elif kind == 2:
            events.append(thinking(i, *parts, signature=rng.choice(["s", None])))
        elif kind == 3:
            events.append(tool(i, rng.choice(["get_weather", "get_time", "ghost"]), f"t{i}", *rng.choice([[], ["{", "}"], ['{"a": [1', ".50]}"], ["{,}"], ["[2]"]])))
        elif kind == 4:
            events.append(tool(i, "web_search", f"s{i}", '{"q": 1}', kind="server_tool_use"))
        else:
            events.append(event("ping"))
    events.append(stop(rng.choice(["end_turn", "tool_use", "tool_use", "tool_use", "max_tokens", "pause_turn"]), output_tokens=rng.randint(0, 30)))
    data = "".join(events)
    steps = [send("context"), head(), *pieces(data, rng.randint(150, 900))]
    end = rng.random()
    if end < 0.25:
        return [*steps[: rng.randint(1, len(steps))], send(rng.choice(["interruption", "cancel"]))]
    if end < 0.35:
        return [*steps[: rng.randint(2, len(steps))], {"op": "fail", "request": 0, "error": rng.choice(["read", "timeout"])}]
    return [*steps, close()]


# ---------------------------------------------------------------- requests

TOOLS = [
    {"name": "get_weather", "description": "Weather", "properties": {"city": {"type": "string", "enum": ["a", "b"]}}, "required": ["city"]},
    {"name": "now", "description": "", "properties": {}, "required": []},
]
SCHEMA = {"type": "object", "properties": {"ok": {"type": "boolean"}}, "required": ["ok"], "additionalProperties": False}


def user(*content):
    return {"messages": [{"role": "user", "content": list(content)}]}


def request_cases():
    everything = {
        "model": "claude-opus-4-8", "system_instruction": "Be brief.", "temperature": 0.7, "top_p": 1, "top_k": 40, "max_tokens": 100,
        "frequency_penalty": 0.1, "presence_penalty": 0.2, "seed": 3, "enable_prompt_caching": True, "system_prompt_cache_ttl": "1h",
        "thinking": {"type": "adaptive", "display": "summarized"}, "effort": "medium",
    }
    full = {"messages": [{"role": "user", "content": "a"}, {"role": "assistant", "content": "b"}, {"role": "user", "content": "c"}], "tools": TOOLS, "tool_choice": "auto"}
    inferences = [None, {}, {"max_tokens": 50}, {"system_instruction": "Other."}, {"response_schema": SCHEMA}, {"max_tokens": 21333}, {"max_tokens": 21334}]
    for inference in inferences:
        yield "defaults", {}, HELLO, {}, inference
        yield "every setting", everything, full, {}, inference
    for model in ("claude-opus-5-5", "claude-sonnet-5-5", "claude-sonnet-5", "claude-sonnet-6", "claude-3-5-haiku-latest", "claude-haiku-4-5"):
        for inference in (None, {"response_schema": SCHEMA}):
            yield model, {"model": model}, {"messages": [{"role": "user", "content": "a"}, {"role": "assistant", "content": "b"}]}, {}, inference
    for name, settings in [
        ("null settings", {"temperature": None, "top_k": None, "max_tokens": None}), ("no thinking default", {"use_provider_thinking_default": True}),
        ("manual thinking", {"model": "claude-sonnet-4-5", "thinking": {"type": "enabled", "budget_tokens": 2048}}), ("no system prompt to cache", {"enable_prompt_caching": True}),
        ("effort alone", {"effort": "max"}), ("extra thinking", {"extra": {"thinking": {"type": "adaptive"}}}), ("extra effort", {"extra": {"output_config": {"effort": "low"}}}),
        ("extra output_config without effort", {"model": "claude-opus-5-5", "extra": {"output_config": {"format": {"type": "json_schema", "schema": SCHEMA}}}}),
        ("extra fields", {"extra": {"metadata": {"user_id": "u"}, "stop_sequences": ["\n"], "service_tier": "auto", "tool_choice": {"type": "none"}, "speed": "fast"}}),
        ("server tools", {"extra": {"tools": [{"type": "web_search_20250305", "name": "web_search", "max_uses": 5}], "betas": ["other-2025-01-01", "more"]}}),
        ("extra body", {"temperature": 0.2, "top_p": 0.9, "extra": {"extra_body": {"temperature": 0.9, "new_field": None, "max_tokens": 7}}}),
        ("extra headers", {"extra": {"extra_headers": {"X-Test": "1", "anthropic-beta": "mine"}, "user_profile_id": "up", "workspace_id": "ws"}}),
        ("extra query", {"extra": {"extra_query": {"a": "b c", "d": 1, "e/f": "ü&~*'"}, "timeout": 30}}),
        ("an unknown argument", {"extra": {"no_such_field": 1}}),
        ("a query of every kind", {"extra": {"extra_query": {"n": None, "t": True, "f": False, "x": 1.0, "e": "", "l": [1, None, ["b"]], "o": {"a b": {"c": 1}, "d": [{}]}}}}),
        ("a query with beta", {"extra": {"extra_query": {"a": 1, "beta": "false"}}}),
    ]:
        for inference in {"extra query": (None, {"max_tokens": 30000}), "null settings": (None,), "an unknown argument": (None, {}, {"max_tokens": 30000})}.get(name, (None, {})):
            yield name, settings, {**HELLO, "tools": TOOLS} if name == "server tools" else HELLO, {}, inference
    yield "client options", {}, HELLO, {"base_url": "https://example.test/api/", "default_headers": {"X-A": "b", "anthropic-version": "2024-01-01"}}, None

    png, pdf = "data:image/png;base64,AA==", "data:application/pdf;base64,JVBERg=="
    b64 = lambda mime, data, **more: {"type": "file_base64", "file": {"file_data": data, "filename": "f", "mime_type": mime}, **more}
    url = lambda mime, address: {"type": "file_url", "file": {"url": address, "mime_type": mime}}
    image = lambda address, **more: {"type": "image_url", "image_url": {"url": address}, **more}
    say = lambda s: {"type": "text", "text": s}
    call = lambda i, arguments="{}": {"id": i, "type": "function", "function": {"name": "f", "arguments": arguments}}
    for name, context in [
        ("nothing", {"messages": []}), ("a lone system message", {"messages": [{"role": "system", "content": "S"}]}), ("only an assistant", {"messages": [{"role": "assistant", "content": "A"}]}),
        ("system in parts", {"messages": [{"role": "system", "content": [say("a"), image(png), say("b")]}, {"role": "user", "content": "u"}]}),
        ("developer first", {"messages": [{"role": "developer", "content": "D"}, {"role": "user", "content": [say("u")]}, {"role": "system", "content": "later"}]}),
        ("inline picture", user(say("look"), image("data:image/jpeg;base64,abc,def", cache_control={"type": "ephemeral"}))),
        ("web pictures", user(say("two"), image("https://x.test/a"), image("http://x.test/b"))), ("a picture nowhere", user(image("s3://b/k"))),
        ("inline files", user(b64("application/pdf", pdf, title="t"), say(""), b64("image/png", png))), ("web files", user(url("image/png", "https://x.test/a"), url("application/pdf", "http://x.test/b"))),
        ("a file as a data url", user(say("x"), say("y"), url("application/pdf", pdf))),
        ("a file nobody can fetch", user(url("application/pdf", "s3://b/k.pdf"))), ("a web file of another type", user(url("text/csv", "https://x.test/a.csv"))),
        ("a data url without data", user(image("data:image/png;base64"))), ("a file without a type", user({"type": "file_base64", "file": {"file_data": png}})),
        ("a picture without a url", user({"type": "image_url", "image_url": {}})), ("a part without a type", user({"text": "x"})), ("text without text", user({"type": "text"})),
        ("an unsupported file", user(b64("text/plain", "data:text/plain;base64,YQ=="))), ("no role", {"messages": [{"content": "x"}]}), ("no content", {"messages": [{"role": "user"}]}),
        ("unknown parts pass", user({"type": "search_result", "source": "s", "title": "t", "content": [say("c")]})),
        ("empty contents", {"messages": [{"role": "user", "content": ""}, {"role": "assistant", "content": []}, {"role": "user", "content": [say("")]}]}),
        ("null content alone", {"messages": [{"role": "user", "content": None}]}),
        ("calls", {"messages": [
            {"role": "user", "content": "q", "name": "n"}, {"role": "assistant", "content": "dropped", "tool_calls": [call("1", '{"q": [1, 2.50, null], "q": "last"}'), call("2")]},
            {"role": "tool", "tool_call_id": "1", "content": "one"}, {"role": "tool", "tool_call_id": "2", "content": [say("two")]}, {"role": "user", "content": "go"}]}),
        ("calls with bad arguments", {"messages": [{"role": "assistant", "tool_calls": [call("1", "")]}]}), ("a call without a function", {"messages": [{"role": "assistant", "tool_calls": [{"id": "1"}]}]}),
        ("a result without a call", {"messages": [{"role": "tool", "content": "x"}]}), ("no calls", {"messages": [{"role": "assistant", "content": "x", "tool_calls": []}]}),
        ("specific messages", {"messages": [
            {"llm": "anthropic", "message": {"role": "user", "content": "mine"}}, {"llm": "openai", "message": {"role": "user", "content": "theirs"}},
            {"llm": "anthropic", "message": {"type": "thought", "text": "T", "signature": "s"}}, {"llm": "anthropic", "message": {"type": "thought", "text": "", "signature": "s"}},
            {"llm": "anthropic", "message": {"type": "thought", "signature": "s2"}}, {"llm": "anthropic", "message": {"type": "thought", "text": "unsigned"}},
            {"role": "assistant", "tool_calls": [call("1")]}, {"role": "tool", "tool_call_id": "1", "content": "r"}]}),
        ("a specific system message", {"messages": [{"llm": "anthropic", "message": {"role": "system", "content": "x"}}, {"role": "user", "content": "y"}]}),
        ("two mistakes in different messages", {"messages": [{"llm": "anthropic", "message": {"content": "x"}}, {"role": "user", "content": [b64("text/plain", "data:text/plain;base64,YQ==")]}]}),
        ("a specific message without content", {"messages": [{"llm": "anthropic", "message": {"role": "user"}}]}),
    ]:
        for settings in ({"model": "claude-haiku-4-5"}, {"enable_prompt_caching": True, "system_instruction": "Own."}):
            yield name, settings, context, {}, None

    for seed in range(100):
        rng = random.Random(seed)
        messages = []
        for i in range(rng.randint(0, 9)):
            parts = [rng.choice([say(rng.choice(["", "t"])), image(rng.choice([png, "https://a.b/c", "ftp://x"])), b64("application/pdf", pdf), url("image/gif", "https://a.b/g")]) for _ in range(rng.randint(0, 4))]
            messages.append(rng.choice([
                {"role": "system", "content": rng.choice([f"s{i}", parts])}, {"role": "developer", "content": f"d{i}"}, {"role": "user", "content": parts}, {"role": "user", "content": rng.choice(["", f"u{i}"])},
                {"role": "assistant", "content": rng.choice(["", f"a{i}", parts])}, {"role": "assistant", "content": f"x{i}", "tool_calls": [call(f"c{i}", json.dumps({"n": i})), call(f"e{i}")][: rng.randint(0, 2)]},
                {"role": "tool", "tool_call_id": f"c{i}", "content": f"r{i}"}, {"llm": rng.choice(["anthropic", "openai"]), "message": {"type": "thought", "text": f"h{i}", "signature": rng.choice(["", "S"])}},
            ]))
        settings = {"model": rng.choice(["claude-haiku-4-5", "claude-sonnet-5-5"]), "enable_prompt_caching": rng.random() < 0.5}
        if rng.random() < 0.5:
            settings["system_instruction"] = "I."
        yield f"seed {seed}", settings, {"messages": messages, **({"tools": TOOLS} if seed % 9 == 0 else {})}, {}, None


async def record_request(settings, context, options, inference):
    """The request, or the text of the error that kept it from being sent."""
    transport, errors = h.Transport(), []
    llm = build_service(transport, settings, **options)

    async def fail(error_msg, exception=None, category=None):
        errors.append(error_msg)

    async def drop(*args):
        pass

    llm.push_error, llm.push_frame = fail, drop
    if inference is None:
        coroutine = llm._process_context(h.make_context(context))
    else:
        coroutine = llm.run_inference(h.make_context(context), **inference)
    task = asyncio.create_task(coroutine)
    while not transport.exchanges and not task.done():
        await asyncio.sleep(0.001)
    if not transport.exchanges:
        return {"error": errors[0] if errors else str(task.exception())}
    task.cancel()
    request = transport.exchanges[0].request
    keep = ("x-api-key", "content-type", "accept", "x-a", "x-test")
    return {
        "method": request.method,
        "url": str(request.url),
        "headers": {k: v for k, v in request.headers.items() if k in keep or k.startswith("anthropic-")},
        "body": json.loads(request.content),
    }


IDS = [
    *upstream._THINKING_DEFAULTS, "anthropic.claude-sonnet-5", "us.anthropic.claude-sonnet-5-20260630-v1:0", "claude-sonnet-5@20260630", "claude-sonnet-5-20260630",
    "CLAUDE-Haiku-4-5-20251001", "claude-haiku-4-5-2025100", "claude-haiku-4-5-120251001", "claude-haiku-4-5-v12:34", "claude-haiku-4-5-v1:", "claude-haiku-4-5:1", "-v1:0", "20250101", "-20250101",
    "claude-sonnet-6", "claude-3-5-sonnet-20241022", "claude-3-opus", "claude-2.1", "claude-instant-1", "claude-sonnet-4-20250514", "claude-sonnet-4-10", "claude-opus-4-100", "claude-opus-4-1x", "claude-opus-4-5x",
    "claude-preview", "claude", "claude-", "claude-claude-3-5", "claude-x-y-4-5", "claude-4-opus", "claude-10", "my-model", "", "a.", "arn:aws:bedrock:us-east-1:1:application-inference-profile/abc",
]


async def main(out):
    logger.remove()
    warnings = []
    logger.add(lambda m: warnings.append(m.record["message"]), level="WARNING", filter=lambda r: "response incomplete" in r["message"])
    models = []
    for m in IDS:
        prefill = any(m.startswith(p) for p in AnthropicLLMService._PREFILL_SUPPORTED_PATTERNS)
        name = upstream._model_name(m)
        models.append({"id": m, "name": name, "thinking": upstream._THINKING_DEFAULTS.get(name), "schema": AnthropicLLMService.model_supports_response_schema(m), "prefill": prefill})
    requests, logs = [], []
    for name, settings, context, options, inference in request_cases():
        case = {"name": name, "settings": settings, "context": context, "options": options, "inference": inference}
        case["request"] = await record_request(settings, context, options, inference)
        first = requests[0]["request"] if requests else {}
        case["request"] = {k: v for k, v in case["request"].items() if k == "body" or first.get(k) != v}
        requests.append({k: v for k, v in case.items() if v or k == "inference"})
        if len(logs) < 30 and "error" not in case["request"] and "seed" in name:
            logs.append({"context": context, "log": AnthropicLLMAdapter().get_messages_for_logging(h.make_context(context))})
    streams = []
    for name, script in scripts():
        warnings.clear()
        streams.append({"name": name, **await h.run_script(script), "warnings": [w.split(": ", 1)[1] for w in warnings]})
        for r in streams[-1]["record"]:
            for key in ("down", "up"):
                if not r[key]:
                    del r[key]
        if len(streams[-1]["bodies"]) < 2 and "summary" not in name and "settings" not in name:
            del streams[-1]["bodies"]
    for name, cases in [("models", models), ("requests", requests), ("logging", logs), ("streams", streams)]:
        with open(f"{out}/{name}.json", "w") as f:
            f.write("[\n" + ",\n".join(json.dumps(c, ensure_ascii=False, separators=(",", ":")) for c in cases) + "\n]\n")
        print(name, len(cases))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
