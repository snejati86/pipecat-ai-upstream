"""Record how upstream's LLM service treats hostile streams, odd headers and crowded pipelines.

    python -I tools/oracle/llm_edges.py testdata/llm [number of generated scripts]

Uses the harness of `llm.py`, beside this file, and writes the same three kinds of file:
edge_requests.json, edge_streams.json and edge_fuzz.json. The generated scripts differ from those of
`llm.py` in that each step is chosen from what upstream is waiting for, so that contexts queue behind
responses, requests fail and are retried, and frames that cannot be interrupted take part.
"""

import asyncio
import base64
import importlib.util
import json
import pathlib
import random
import sys

from loguru import logger

from pipecat.frames.frames import ServiceSwitcherRequestMetadataFrame, SystemFrame

spec = importlib.util.spec_from_file_location("llm", pathlib.Path(__file__).with_name("llm.py"))
h = importlib.util.module_from_spec(spec)
spec.loader.exec_module(h)

HELLO, WEATHER, TIME, SLOW, W, T, S = h.HELLO, h.WEATHER, h.TIME, h.SLOW, h.W, h.T, h.S
send, sse, delta, respond, usage_chunk = h.send, h.sse, h.delta, h.respond, h.usage_chunk
calls_response = h.calls_response
CANCELLABLE = {**SLOW, "cancellable_by_llm": True}

# The transport of the script being run, for steps chosen as it runs.
current = None
plain_frame = h.make_frame


class Transport(h.Transport):
    def __init__(self):
        global current
        super().__init__()
        current = self


def make_frame(step):
    if step["frame"] == "metadata_request":
        return ServiceSwitcherRequestMetadataFrame(service=None)
    frame = plain_frame(step)
    if step.get("interruptible") is False:
        frame.interruptible = False
    return frame


plain_service = h.build_service


def patient_service(*args, **options):
    """A service that lets what it started settle before it handles the next queued frame.

    Upstream runs function calls in tasks of their own. When frames are queued behind a response that calls
    functions, the event loop decides whether the calls start before or after those frames are handled, and so
    whether a speculation gate holds the calls' frames. Waiting here picks the order in which calls start first.
    """
    llm = plain_service(*args, **options)
    process_frame = llm.process_frame

    async def later(frame, direction):
        if not isinstance(frame, SystemFrame):
            await asyncio.sleep(0.001)
        await process_frame(frame, direction)

    llm.process_frame = later
    return llm


h.Transport, h.make_frame = Transport, make_frame


def raw(data, close=True, **head):
    """Answer the first request with these bytes."""
    data = data if isinstance(data, bytes) else data.encode()
    out = [
        send("context"),
        {"op": "head", "request": 0, **head},
        {"op": "chunk", "request": 0, "b64": base64.b64encode(data).decode()},
    ]
    return [*out, {"op": "close", "request": 0}] if close else out


def tool(name=None, arguments=None, **fields):
    function = {k: v for k, v in (("name", name), ("arguments", arguments)) if v is not None}
    return delta(tools=[{**fields, "function": function}])


def completion(content):
    message = {"role": "assistant", "content": content}
    choice = {"index": 0, "finish_reason": "stop", "message": message}
    return {"id": "x", "object": "chat.completion", "created": 1, "model": "m", "choices": [choice]}


def scripts():
    one = sse(delta("a"), done=True)
    for name, data in {
        "an event with an empty name": "event:\n\n" + one,
        "an event with an empty id": "id:\n\n" + one,
        "an id without data": "id: 7\n\n" + one,
        "an id makes the next blank line an event": f"id: 7\ndata: {json.dumps(delta('a'))}\n\n\n" + one,
        "an event with only a retry": "retry: 5\n\n" + one,
        "an unusable retry": "retry: soon\n\n" + one,
        "a data field without a colon": "data\n\n" + one,
        "comments and unknown fields": ": hi\nfoo: bar\n baz\n\n" + one,
        "no space after the colon": one.replace("data: ", "data:"),
        "data on two lines": 'data: {"choices":\ndata: [{"delta": {"content": "x"}}]}\n\n' + one,
        "carriage returns alone": one.replace("\n", "\r"),
        "text after the done marker": one + sse(delta("late")),
        "bytes that are not UTF-8": b"data: " + json.dumps(delta("a")).encode() + b"\n\ndata: \xff\xfe\n\n" + one.encode(),
        "bytes that are not UTF-8 in a comment": b": \xff\n\n" + one.encode(),
        "the end marker without a blank line": sse(delta("a")) + "data: [DONE]",
        "an empty body": "",
        "a null event": "data: null\n\n" + one,
        "a number event": "data: 5\n\n" + one,
        "a list event": "data: []\n\n" + one,
        "an event that is a string": 'data: "x"\n\n' + one,
        "no choices": sse({"id": "x"}, {"choices": None}, {"choices": []}) + one,
        "a choice without a delta": sse({"choices": [{"index": 0}]}, {"choices": [{"delta": None}]}) + one,
        "content that is null or empty": sse(delta(""), {"choices": [{"delta": {"content": None}}]}) + one,
        "two choices": sse({"choices": [{"delta": {"content": "x"}}, {"delta": {"content": "y"}}]}) + one,
        "no tool calls": sse(delta("x", tools=[])) + one,
        "falsy errors": sse({**delta("x"), "error": None}, {**delta("y"), "error": {}}, {**delta("z"), "error": 0}) + one,
        "an error with a message that is not text": sse({"error": {"message": 5}}),
        "an error that is a list": sse({"error": ["x"]}),
        "a filtered error in the stream": sse({"error": {"message": "no", "code": "content_filter"}}),
    }.items():
        yield name, {"metrics": True, "steps": raw(data)}
    for name, usage in {
        "usage without details": {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3},
        "usage with empty details": {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3, "prompt_tokens_details": {}, "completion_tokens_details": {}},
        "usage with null details": {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3, "prompt_tokens_details": None, "completion_tokens_details": {"reasoning_tokens": None}},
        "usage with zero counts": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0, "prompt_tokens_details": {"cached_tokens": 0, "cache_write_tokens": 9}},
    }.items():
        yield name, {"metrics": True, "steps": raw(sse({**delta("a"), "usage": usage}, done=True))}

    # Tool calls.
    for name, chunks in {
        "tool calls without an index": [tool("get_weather", "{}", id="call_1")],
        "tool calls without an index in parts": [tool("get_weather", "", id="call_1"), tool(None, "{}")],
        "a tool call with a null index": [tool("get_weather", "{}", id="call_1", index=None)],
        "the same index for two calls": [tool("get_weather", "{}", id="call_1", index=0), tool("get_time", "", id="call_2", index=0)],
        "an index that skips": [tool("get_weather", "{}", id="call_1", index=0), tool("get_time", "{", id="call_2", index=2), tool(None, "}", index=2)],
        "an index that goes back": [tool("get_weather", "{}", id="call_1", index=0), tool("get_time", "{}", id="call_2", index=1), tool(None, " ", index=0)],
        "a name in two parts": [tool("get_", "", id="call_1", index=0), tool("weather", "{}", id="call_1", index=0)],
        "a repeated id on later parts": [tool("get_weather", "{", id="call_1", index=0), tool("", "}", id="call_x", index=0)],
        "arguments before the name": [tool(None, "{", index=0), tool("get_weather", "}", id="call_1", index=0)],
        "arguments without a name": [tool(None, "{}", index=0)],
        "two calls in one chunk": [delta(tools=[{"index": 0, "id": "call_1", "function": {"name": "get_weather", "arguments": "{}"}}, {"index": 1, "id": "call_2", "function": {"name": "get_time", "arguments": "{}"}}])],
        "a tool call beside text": [delta("x", tools=[{"index": 0, "id": "call_1", "function": {"name": "get_weather", "arguments": "{}"}}])],
        "one of three calls has bad arguments": h.call_deltas([W, ("get_time", "call_2", "{]"), ("get_time", "call_3", "{}")]),
        "arguments with spaces around": [tool("get_weather", ' {"a": 1.0, "b": [1e2, -0]} \n', id="call_1", index=0)],
        "arguments that are not an object": [tool("get_weather", "[1]", id="call_1", index=0), tool("get_time", "null", id="call_2", index=1)],
        "arguments with a repeated key": [tool("get_weather", '{"a": 1, "a": 2}', id="call_1", index=0)],
        "arguments with something after": [tool("get_weather", '{"a": 1} x', id="call_1", index=0)],
        "arguments with a control character": [tool("get_weather", '{"a": "\n"}', id="call_1", index=0)],
        "a negative index": [tool("get_weather", "{}", id="call_1", index=-1)],
        "a tool call without a function": [delta(tools=[{"index": 0, "id": "call_1"}])],
        "nothing but an empty tool call": [delta(tools=[{"index": 0}])],
    }.items():
        yield name, {"functions": [WEATHER, TIME], "steps": raw(sse(*chunks, done=True))}
    yield "tool calls cut off by a lost connection are not run", {
        "functions": [WEATHER],
        "steps": [*raw(sse(*h.call_deltas([W])), close=False), {"op": "fail", "request": 0, "error": "read"}],
    }

    # Responses.
    for status, headers, body in [
        (204, {}, ""),
        (304, {}, ""),
        (304, {}, '{"error": {"message": "moved"}}'),
        (400, {}, '{"error": null}'),
        (400, {}, '{"error": {"message": ""}, "message": "outer"}'),
        (400, {}, '{"message": "flat"}'),
        (400, {}, '{"code": "content_filter"}'),
        (400, {}, "<html>"),
        (400, {}, '"text"'),
        (403, {}, '{"error": {"message": "no", "code": "content_filter"}}'),
        (418, {"retry-after": "1"}, ""),
        (429, {"x-should-retry": "false", "retry-after": "1"}, '{"error": {"message": "slow"}}'),
        (429, {"retry-after-ms": "120001"}, "{}"),
        (429, {"retry-after": "1e400"}, "{}"),
        (500, {"retry-after": "121", "x-should-retry": "true"}, "{}"),
    ]:
        yield f"status {status} {json.dumps(headers)} {body}", {
            "steps": raw(body, status=status, headers=headers),
        }
    for name, headers, before, after in [
        ("zero waits as usual", {"retry-after": "0"}, 0.3, 0.25),
        ("negative waits as usual", {"retry-after": "-3"}, 0.3, 0.25),
        ("infinity waits as usual", {"retry-after": "inf"}, 0.3, 0.25),
        ("not a number waits as usual", {"retry-after": "nan"}, 0.3, 0.25),
        ("nonsense waits as usual", {"retry-after": "soon"}, 0.3, 0.25),
        ("negative milliseconds give way to seconds", {"retry-after-ms": "-5", "retry-after": "0.2"}, 0.1, 0.15),
        ("infinite milliseconds give way to seconds", {"retry-after-ms": "inf", "retry-after": "0.2"}, 0.1, 0.15),
        ("nonsense milliseconds give way to seconds", {"retry-after-ms": "x", "retry-after": "0.2"}, 0.1, 0.15),
        ("zero milliseconds wait as usual", {"retry-after-ms": "0", "retry-after": "0.1"}, 0.3, 0.25),
        ("seconds may have a fraction", {"retry-after": "0.2"}, 0.1, 0.15),
        ("a date in the past waits as usual", {"retry-after": "Fri, 31 Dec 1999 23:59:59 GMT"}, 0.3, 0.25),
        ("a date far ahead", {"retry-after": "Fri, 31 Dec 9999 23:59:59 GMT"}, 0.3, 0.25),
    ]:
        yield f"retry after: {name}", {
            "steps": [
                send("context"),
                {"op": "head", "request": 0, "status": 503, "headers": headers},
                {"op": "sleep", "secs": before},
                {"op": "sleep", "secs": after},
                {"op": "close", "request": 0},
            ]
        }
    yield "an error body that is lost", {
        "steps": [
            send("context"),
            {"op": "head", "request": 0, "status": 400, "headers": {}},
            {"op": "chunk", "request": 0, "data": '{"error":'},
            {"op": "fail", "request": 0, "error": "read"},
            {"op": "sleep", "secs": 0.55},
            {"op": "sleep", "secs": 1.05},
        ]
    }
    yield "interrupted while waiting to retry", {
        "metrics": True,
        "steps": [
            send("context"),
            {"op": "head", "request": 0, "status": 500, "headers": {}},
            send("text", text="dropped"),
            send("interruption"),
            {"op": "sleep", "secs": 0.55},
            send("text", text="kept"),
        ],
    }
    yield "retry on timeout during a backoff", {
        "options": {"retry_on_timeout": True, "retry_timeout_secs": 0.2},
        "steps": [
            send("context"),
            {"op": "head", "request": 0, "status": 500, "headers": {}},
            {"op": "sleep", "secs": 0.25},
            {"op": "head", "request": 1, "status": 500, "headers": {"retry-after-ms": "100"}},
            {"op": "sleep", "secs": 0.15},
            *respond(2, delta("ok")),
        ],
    }
    yield "retry on timeout while an error body arrives", {
        "options": {"retry_on_timeout": True, "retry_timeout_secs": 0.15},
        "steps": [
            send("context"),
            {"op": "head", "request": 0, "status": 400, "headers": {}},
            {"op": "sleep", "secs": 0.2},
            *respond(1, delta("ok")),
        ],
    }
    yield "interrupted before a reissue", {
        "options": {"retry_on_timeout": True, "retry_timeout_secs": 0.15},
        "steps": [send("context"), send("interruption"), {"op": "sleep", "secs": 0.2}],
    }

    # Settings and metadata.
    yield "the same prompt again makes an unusable service usable", {
        "settings": {"system_instruction": "Base."},
        "functions": [SLOW],
        "steps": [
            *raw("{}", status=401, headers={}),
            send("settings", delta={"model": "gpt-4.1"}),
            send("settings", delta={"system_instruction": "Base."}),
        ],
    }
    yield "a switcher asks for metadata", {"steps": [send("metadata_request"), send("metadata_request", dir="up")]}
    yield "a new model is named in metrics", {
        "metrics": True,
        "steps": [send("settings", delta={"model": "other"}), send("context"), *respond(0, delta("a"))],
    }

    # Calls.
    yield "cancel tool arguments", {
        "functions": [CANCELLABLE],
        "steps": [
            *calls_response(S),
            *calls_response(("cancel_slow", "c1", '{"tool_call_id": 5}'), request=1),
            *calls_response(("cancel_slow", "c2", "[]"), request=2),
            *calls_response(("cancel_slow", "c3", "null"), request=3),
            *calls_response(("cancel_slow", "c4", '{"tool_call_id": ""}'), request=4),
            *calls_response(("cancel_slow", "c5", '{"tool_call_id": null}'), request=5),
        ],
    }
    job = ("slow", "job_1", "{}")
    stop = ("cancel_slow", "stop_1", "{}")
    for name, calls in {
        "a call": [stop, job],
        "a call before others": [stop, job, W, T],
        "a call between others": [W, stop, T, job, ("get_time", "call_9", "{}")],
        "one of two calls": [stop, job, ("slow", "job_2", "{}")],
        "a named call": [("cancel_slow", "stop_1", '{"tool_call_id": "job_2"}'), job, ("slow", "job_2", "{}")],
        "a call twice before it": [stop, ("cancel_slow", "stop_2", "{}"), job],
        "a call twice after it": [job, stop, ("cancel_slow", "stop_2", "{}")],
        "a call before another call": [job, stop, W],
    }.items():
        for parallel in (True, False):
            yield f"cancelling {name} of the same response, parallel {parallel}", {
                "options": {"run_in_parallel": parallel},
                "functions": [CANCELLABLE, WEATHER, TIME],
                "steps": calls_response(*calls),
            }
    yield "ids used by several calls", {
        "options": {"function_call_timeout_secs": 0.4},
        "functions": [{**WEATHER, "timeout_secs": 0.15}, TIME],
        "steps": [
            *calls_response(("get_weather", "same", "{}"), ("get_time", "same", "{}")),
            {"op": "sleep", "secs": 0.2},
            {"op": "sleep", "secs": 0.25},
        ],
    }
    yield "a cancelled id is used again", {
        "functions": [WEATHER],
        "steps": [
            *calls_response(W),
            send("interruption"),
            *calls_response(W, request=1),
            {"op": "finish", "id": "call_1", "result": 2},
        ],
    }
    yield "a negative timeout has passed", {
        "functions": [{**WEATHER, "timeout_secs": -1}],
        "steps": [*calls_response(W), {"op": "sleep", "secs": 0.01}],
    }

    # Contexts that queue, and that cannot be interrupted.
    yield "contexts queue behind a response", {
        "metrics": True,
        "steps": [
            send("context"),
            send("text", text="1"),
            send("context", interruptible=False),
            send("text", text="2"),
            send("interruption"),
            *respond(1, delta("b")),
        ],
    }
    yield "an uninterruptible response is withdrawn", {
        "metrics": True,
        "steps": [
            send("context", speculation=True, interruptible=False),
            {"op": "head", "request": 0},
            {"op": "chunk", "request": 0, "data": sse(delta("a"))},
            send("text", text="queued"),
            send("response_cancel"),
            {"op": "chunk", "request": 0, "data": sse(delta("b"), done=True)},
            {"op": "close", "request": 0},
            send("text", text="after"),
        ],
    }

    # Attachments that cannot be sent.
    for name, item in {
        "without its file": {"type": "file_base64"},
        "without a name": {"type": "file_base64", "file": {"mime_type": "application/pdf", "file_data": "AA=="}},
        "that is an image without a name": {"type": "file_base64", "file": {"mime_type": "image/png", "file_data": "AA=="}},
        "without a type": {"type": "file_base64", "file": {"filename": "a", "file_data": "AA=="}},
        "without data": {"type": "file_base64", "file": {"filename": "a", "mime_type": "application/pdf"}},
        "of another type": {"type": "file_base64", "file": {"filename": "a", "mime_type": "text/csv", "file_data": "AA=="}},
        "with a data URL and no name": {"type": "file_url", "file": {"mime_type": "application/pdf", "url": "data:application/pdf;base64,AA=="}},
    }.items():
        context = {"messages": [{"role": "user", "content": [item]}]}
        yield f"an attachment {name}", {"steps": [send("context", context=context), send("text", text="after")]}

    # Summaries.
    def tool_call(tool_id, **function):
        return {"id": tool_id, "type": "function", "function": {"name": "f", "arguments": "{}", **function}}

    def update(tool_id, status, role="developer", **fields):
        content = {"type": "async_tool", "status": status, "tool_call_id": tool_id, "description": "d", **fields}
        return {"role": role, "content": json.dumps(content), **({"tool_call_id": tool_id} if role == "tool" else {})}

    user = {"role": "user", "content": "u"}
    talks = {
        "a finished asynchronous call": [user, {"role": "assistant", "tool_calls": [tool_call("x")]}, update("x", "running", "tool"), user, update("x", "finished", result="1")],
        "a running asynchronous call": [user, {"role": "assistant", "tool_calls": [tool_call("x")]}, update("x", "running", "tool"), user, update("x", "running", result="1")],
        "a result in a tool message": [user, {"role": "assistant", "tool_calls": [tool_call("x")]}, update("x", "running", "tool", result="1"), user],
        "an asynchronous message with an unknown status": [user, {"role": "assistant", "tool_calls": [tool_call("x")]}, update("x", "odd", "tool"), user],
        "a placeholder": [user, {"role": "assistant", "tool_calls": [tool_call("x")]}, {"role": "tool", "tool_call_id": "x", "content": "IN_PROGRESS"}, user],
        "the first of two open calls": [user, {"role": "assistant", "tool_calls": [tool_call("x"), tool_call("y")]}, {"role": "tool", "tool_call_id": "y", "content": "1"}, {"role": "assistant", "tool_calls": [tool_call("z")]}, user],
        "calls without ids or functions": [{"role": "assistant", "content": "c", "tool_calls": [tool_call(""), {"id": None}, {"function": {"name": "g"}}]}, user],
        "another provider's messages": [{"llm": "google", "message": {"role": "system"}}, {"llm": "openai", "message": {"x": 1}}, user],
        "a system message in the middle": [user, {"role": "system", "content": "s"}, {"content": "no role"}, {"role": "tool", "content": "no id"}, user],
        "content parts": [{"role": "user", "content": [{"type": "text", "text": "a"}, {"type": "image_url", "image_url": {"url": "u"}}, {"type": "text"}, "loose"]}, {"role": "user", "content": []}, {"role": "user"}, user],
        "content that is not text": [{"role": "user", "content": x} for x in ({}, 0, False, 5, True)] + [user, user],
        "calls that lack parts": [{"role": "assistant", "tool_calls": [{"id": "a"}, tool_call("b"), tool_call("c", arguments="x" * 9)]}, *({"role": "tool", "tool_call_id": i, "content": "r"} for i in "abc"), user],
        "spaces and unusual roles": [{"role": "unusual", "content": " \u2003a\u00a0 "}, {"role": "tool", "tool_call_id": "q", "content": " r "}, user],
        "only a system message": [{"role": "system", "content": "s"}],
    }
    def summary_answer(content):
        return [
            {"op": "head", "request": 0, "headers": {"content-type": "application/json"}},
            {"op": "chunk", "request": 0, "data": json.dumps(completion(content))},
            {"op": "close", "request": 0},
        ]

    for name, messages in talks.items():
        for keep in (0, 1):
            script = {"steps": [send("summary", context={"messages": messages}, keep=keep, tokens=9)]}
            yield f"summary keeping {keep}: {name}", script
    talk = {"messages": [user, user]}
    yield "a summary of spaces", {"steps": [send("summary", context=talk, keep=0, tokens=9), *summary_answer(" \n ")]}
    yield "a summary inside unusual spaces", {
        "steps": [send("summary", context=talk, keep=0, tokens=9), *summary_answer("\u00a0\u2003a b\u3000\x1f")]
    }
    yield "a zero summary timeout means the default", {
        "steps": [send("summary", context=talk, keep=0, tokens=9, timeout=0), {"op": "sleep", "secs": 0.05}, *summary_answer("s")]
    }
    yield "a negative summary timeout has passed", {
        "steps": [send("summary", context=talk, keep=0, tokens=9, timeout=-1.0), {"op": "sleep", "secs": 0.01}]
    }
    yield "a summary beside a cancellable function", {
        "functions": [CANCELLABLE],
        "settings": {"system_instruction": "Base."},
        "steps": [send("summary", context=talk, keep=0, tokens=9), *summary_answer("s")],
    }
    yield "a summary beside a response", {
        "steps": [
            send("context"),
            {"op": "head", "request": 0},
            send("summary", context=talk, keep=0, tokens=9),
            send("text", text="waits"),
            {"op": "chunk", "request": 0, "data": sse(delta("a"), done=True)},
            {"op": "close", "request": 0},
            {"op": "head", "request": 1, "status": 429, "headers": {"retry-after": "121"}},
            {"op": "close", "request": 1},
        ]
    }
    lost = [{"op": "fail", "request": 0, "error": "read"}, {"op": "sleep", "secs": 0.55}]
    for name, steps in {
        "that is lost on its way is asked for again": summary_answer("s")[:2] + lost,
        "that is refused waits for its body": [
            {"op": "head", "request": 0, "status": 503, "headers": {"retry-after-ms": "100"}},
            {"op": "sleep", "secs": 0.15},
            {"op": "close", "request": 0},
            {"op": "sleep", "secs": 0.15},
        ],
        "refused for good": [
            {"op": "head", "request": 0, "status": 400, "headers": {}},
            {"op": "chunk", "request": 0, "data": '{"error": {"message": "no"}}'},
            {"op": "close", "request": 0},
        ],
        "whose refusal is lost is asked for again": [{"op": "head", "request": 0, "status": 400, "headers": {}}, *lost],
        "that is lost may be forbidden to ask again": [{"op": "head", "request": 0, "headers": {"x-should-retry": "false"}}, *lost],
        "that is lost asks for a short wait": [
            {"op": "head", "request": 0, "status": 429, "headers": {"retry-after-ms": "100"}},
            {"op": "fail", "request": 0, "error": "read"},
            {"op": "sleep", "secs": 0.15},
        ],
        "that is lost asks for a long wait": [{"op": "head", "request": 0, "status": 429, "headers": {"retry-after": "121"}}, *lost],
    }.items():
        yield f"a summary {name}", {"steps": [send("summary", context=talk, keep=0, tokens=9), *steps]}
    yield "end drops a summary", {
        "steps": [
            send("summary", context=talk, keep=0, tokens=9),
            summary_answer("late")[0],
            send("end"),
            *summary_answer("late")[1:],
        ]
    }
    yield "an interruption leaves a summary alone", {
        "steps": [send("summary", context=talk, keep=0, tokens=9), send("interruption"), *summary_answer("s")]
    }


def crowded(rng):
    """A script whose steps are chosen from what upstream is waiting for."""
    functions = [
        {"name": n, "cancel_on_interruption": rng.random() < 0.5, "client": rng.random() < 0.2}
        for n in ("f0", "f1")
    ]
    functions.append({"name": "job", "cancel_on_interruption": False, "cancellable_by_llm": True})
    script = {
        "functions": functions,
        "options": {"run_in_parallel": rng.random() < 0.6, "group_parallel_tools": rng.random() < 0.7},
        "metrics": rng.random() < 0.5,
        "steps": None,
    }
    clients = {f["name"] for f in functions if f.get("client")}

    def body(ids):
        chunks = [delta(rng.choice(["a", "é", "😀"])) for _ in range(rng.randint(0, 2))]
        calls = []
        for _ in range(rng.choice([0, 0, 1, 1, 2, 3])):
            name = rng.choice(["f0", "f1", "job", "job", "cancel_job", "ghost"])
            tool_id = f"c{len(ids)}"
            arguments = "{}" if rng.random() < 0.8 else rng.choice(['{"n": 1}', "{", ""])
            if name == "cancel_job" and ids and rng.random() < 0.4:
                arguments = json.dumps({"tool_call_id": rng.choice(list(ids))})
            ids[tool_id] = name
            calls.append((name, tool_id, arguments))
        chunks += h.call_deltas(calls)
        if rng.random() < 0.6:
            chunks.append(usage_chunk(details=False))
        if rng.random() < 0.1:
            chunks.append({"error": {"message": "broken"}})
        slim = [{k: v for k, v in c.items() if k in ("choices", "usage", "error") and v} for c in chunks]
        return sse(*slim, done=rng.random() < 0.8, newline=rng.choice(["\n", "\r\n", "\r"])).encode()

    def steps():
        ids, bodies, closed, retry_in, count, summaries = {}, {}, set(), None, 0, 0
        for _ in range(rng.randint(12, 40)):
            if retry_in is not None:
                retry_in -= 1
                if retry_in <= 0:
                    retry_in = None
                    yield {"op": "sleep", "secs": 0.2}
                    continue
            roll = rng.random()
            waiting = [i for i, x in enumerate(current.exchanges) if not x.response.done()]
            flowing = [i for i in bodies if i not in closed]
            if roll < 0.25 and waiting:
                i = rng.choice(waiting)
                kind = rng.random()
                if kind < 0.75:
                    streams = json.loads(current.exchanges[i].request.content)["stream"]
                    text = json.dumps(completion(rng.choice(["s", " s\n", ""])))
                    bodies[i] = text.encode() if not streams else body(ids) if rng.random() < 0.95 else b"not an event stream"
                    head = {} if streams else {"headers": {"content-type": "application/json"}}
                    yield {"op": "head", "request": i, **head}
                elif kind < 0.9:
                    bodies[i] = json.dumps({"error": {"message": "refused"}}).encode()
                    yield {"op": "head", "request": i, "status": rng.choice([400, 401, 429]), "headers": {"x-should-retry": "false"}}
                elif retry_in is None:
                    retry_in = 5
                    yield {"op": "head", "request": i, "status": 503, "headers": {"retry-after-ms": "200"}}
            elif roll < 0.55 and flowing:
                i = rng.choice(flowing)
                if bodies[i]:
                    n = rng.choice([1, 9, 200, len(bodies[i])])
                    piece, bodies[i] = bodies[i][:n], bodies[i][n:]
                    yield {"op": "chunk", "request": i, "b64": base64.b64encode(piece).decode()}
                else:
                    closed.add(i)
                    yield {"op": "close", "request": i} if rng.random() < 0.85 else {"op": "fail", "request": i, "error": "read"}
            elif roll < 0.68:
                yield send("context", speculation=rng.random() < 0.3, interruptible=rng.random() < 0.8)
            elif roll < 0.8 and ids:
                tool_id = rng.choice(list(ids))
                if ids[tool_id] in clients:
                    yield send("client_result", id=tool_id, result=rng.randint(0, 9))
                elif rng.random() < 0.15:
                    yield {"op": "raise", "id": tool_id, "message": "boom"}
                else:
                    yield {"op": "finish", "id": tool_id, "result": 1, "is_final": rng.random() < 0.8}
            elif roll < 0.86:
                yield send("interruption")
            elif roll < 0.9:
                count += 1
                yield send("text", text=str(count), interruptible=rng.random() < 0.7)
            elif roll < 0.92 and ids:
                yield send("cancel_calls", ids=rng.sample(list(ids), min(2, len(ids))))
            elif roll < 0.94:
                yield send("settings", delta={"temperature": rng.randint(0, 2)})
            elif roll < 0.95 and not summaries:
                summaries += 1
                yield send("summary", context=HELLO, keep=0, tokens=9)
            elif roll < 0.96:
                yield send("configure", skip_tts=rng.random() < 0.5)
            else:
                yield send(rng.choice(["user_started", "user_stopped", "response_cancel", "metadata_request"]))
        if rng.random() < 0.3:
            yield send(rng.choice(["end", "cancel"]))
            for i in list(bodies):
                if i not in closed:
                    yield {"op": "chunk", "request": i, "b64": base64.b64encode(bodies[i]).decode()}
                    yield {"op": "close", "request": i}

    script["steps"] = steps()
    return script


def request_cases():
    item = lambda **file: {"messages": [{"role": "user", "content": [{"type": "file_url", "file": file}]}]}
    yield "extra replaces a field", {"stream_options": {"include_usage": False}, "n": 2}, HELLO, {"service_tier": "flex"}
    yield "extra service tier", {"service_tier": "auto"}, HELLO, {"service_tier": "flex"}
    yield "extra messages", {"messages": [{"role": "user", "content": "mine"}]}, HELLO, {}
    yield "extra timeout", {"timeout": 5}, HELLO, {}
    yield "extra body replaces a field", {"extra_body": {"stream_options": None, "model": "x"}}, HELLO, {}
    yield "extra query", {"extra_query": {"a": "b c", "d": 1, "e/f": "ü&~*'()!-._"}}, HELLO, {}
    yield "a data url", {}, item(url="data:application/pdf;base64,AA==", mime_type="application/pdf"), {}
    yield "an image data url", {}, item(url="data:image/png;base64,AA==", mime_type="image/png", filename="a.png"), {}
    yield "headers replace each other", {"extra_headers": {"authorization": "Token x", "X-A": "2"}}, HELLO, {"default_headers": {"x-a": "1", "X-Test": "t"}}
    yield "unusual text", {"system_instruction": "\u2028 \x7f \" \\ \x01 😀"}, HELLO, {}


async def main(out, seeds=80):
    logger.remove()
    requests = []
    for name, settings, context, options in request_cases():
        for inference in [None, {"max_tokens": 5}]:
            case = {"name": name, "settings": settings, "context": context, "options": options, "inference": inference}
            requests.append({**case, "request": await h.record_request(settings, context, options, inference)})
    streams = [{"name": name, **await h.run_script(script)} for name, script in scripts()]
    fuzz = []
    h.build_service = patient_service
    for seed in range(seeds):
        result = await h.run_script(crowded(random.Random(seed)))
        del result["bodies"]
        fuzz.append({"name": f"seed {seed}", **result})
    for name, cases in [("edge_requests", requests), ("edge_streams", streams), ("edge_fuzz", fuzz)]:
        with open(f"{out}/{name}.json", "w") as f:
            f.write("[\n" + ",\n".join(json.dumps(c, ensure_ascii=False, separators=(",", ":")) for c in cases) + "\n]\n")
        print(name, len(cases))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], *map(int, sys.argv[2:])))
