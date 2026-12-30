"""Record more of what upstream's LLM providers do, for `pipecat/llm_providers/verify_tests.blood`.

    python -I tools/oracle/llm_providers_verify.py testdata/llm_providers [seed count]

verify_requests.json            Chat Completions requests, hand-written and generated
verify_streams.json             the same for step scripts of responses
verify_responses_requests.json  Responses API requests
verify_responses_streams.json   Responses API step scripts over HTTP
verify_socket.json              the same over a WebSocket

The files have the form of those by `llm_providers.py` and `llm_responses.py`, whose fakes do the recording.
"""

import asyncio
import importlib.util
import random
import sys
import warnings
from pathlib import Path
from unittest.mock import patch

from loguru import logger
from openai.types.chat.chat_completion_chunk import ChoiceDeltaAudio

from pipecat.utils.file_resolver import FileResolver
from pipecat.utils.security.ssrf import UrlReachability

spec = importlib.util.spec_from_file_location("responses_oracle", Path(__file__).with_name("llm_responses.py"))
api = importlib.util.module_from_spec(spec)
spec.loader.exec_module(api)
chat = api.providers
base = chat.base
d = base.delta

# Upstream reads a transcript with `get`, which the object of the installed SDK lacks. An older SDK gives a plain
# dictionary, which is what upstream was written for.
ChoiceDeltaAudio.get = lambda self, key: getattr(self, key, None)
ChoiceDeltaAudio.__getitem__ = lambda self, key: getattr(self, key)

async def is_public(self, url):
    return UrlReachability.PUBLIC


FileResolver.classify = is_public

ALL = {"base_url": "https://own.test/v1/", "organization": "org", "project": "proj", "service_tier": "flex", "default_headers": {"X-Own": "1"}}
AZURE = {"organization": "org", "project": "proj", "default_headers": {"X-Own": "1"}}


# ---------------------------------------------------------------- Chat Completions requests

TEXTS = ["Hi", "", "Größe 👋", 'a "b"\n']


def random_message(rng):
    roll = rng.random()
    if roll < 0.1:
        return chat.CALL
    if roll < 0.2:
        return chat.RESULT
    if roll < 0.25:
        return {**chat.CALL, "content": None}
    if roll < 0.3:
        return {"llm": rng.choice(["openai", "openai_responses", "google"]), "message": {"role": "user", "content": "own"}}
    role = rng.choice(["system", "system", "developer", "user", "user", "assistant", "assistant", "tool"])
    content = rng.choice(TEXTS)
    if rng.random() < 0.3:
        content = [{"type": "text", "text": t} for t in rng.sample(TEXTS, rng.randint(0, 2))]
    message = {"role": role, "content": content}
    if rng.random() < 0.1:
        message[rng.choice(["name", "prefix", "reasoning_content"])] = "x"
    return message


NUMBERS = {
    "temperature": [0, 0.5, None], "top_p": [1, None], "top_k": [5, None], "max_tokens": [100, None], "seed": [7, None, 1.5],
    "frequency_penalty": [0.1, None], "presence_penalty": [0.2, None], "max_completion_tokens": [50, None],
}
OWN = {
    "DeepSeek": {"thinking": [None, {"type": "enabled"}, {"type": "enabled", "budget": 5}], "safety_check": [None, {"level": "high", "x": 1}]},
    "Deepgram": {"reasoning_effort": [None, "low"]}, "Groq": {"reasoning_effort": [None, "low"]},
    "Inception": {"reasoning_effort": [None, "low"], "realtime": [None, True, False]}, "Mistral": {"prompt_cache_key": [None, "", "k"]},
    "OpenRouter": {
        "model": ["google/gemini-3"],
        "provider": [None, {}, {"sort": {"by": "price", "partition": None}, "zdr": None}, {"only": ["a"], "extra": None, "other": [None]}],
    },
    "Sarvam": {
        "model": ["gemma4", "glm5.3", "sarvam-105b", "sarvam-105b-conversations"], "wiki_grounding": [None, False], "reasoning_effort": [None, "low"],
        "session_affinity": [None, "", "s"], "repetition_penalty": [None, 1.1], "use_provider_thinking_default": [True, False],
    },
    "Smallest": {"prompt_cache_key": [None, "", "k"]}, "Together": {"reasoning": [None, {"enabled": False}], "reasoning_effort": [None, "low"]},
    "Xai": {"reasoning_effort": [None, "low"], "guidelines": [None, [], [{"type": "policy"}]]},
}


def random_request(rng):
    provider = rng.choice(list(chat.PROVIDERS))
    settings = {k: rng.choice(v) for k, v in {**NUMBERS, **OWN.get(provider, {})}.items() if rng.random() < 0.3}
    if rng.random() < 0.3:
        settings["system_instruction"] = rng.choice(TEXTS)
    if rng.random() < 0.2:
        settings["extra_body"] = {rng.choice(["top_k", "provider", "thinking", "guidelines", "own"]): rng.choice([None, 1])}
    if rng.random() < 0.2:
        settings["extra_headers"] = {rng.choice(["X-Extra", "x-session-affinity"]): "h"}
    options = {k: v for k, v in (AZURE if provider == "Azure" else ALL).items() if rng.random() < 0.3}
    context = {"messages": [random_message(rng) for _ in range(rng.randint(0, 7))]}
    if rng.random() < 0.3:
        context["tools"] = chat.TOOLS
    if rng.random() < 0.2:
        context["tool_choice"] = rng.choice(["auto", {"type": "function", "function": {"name": "get_weather"}}])
    inference = None
    if rng.random() < 0.3:
        inference = {k: v for k, v in {**chat.INFERENCE, "system_instruction": rng.choice(TEXTS)}.items() if rng.random() < 0.6}
    return provider, options, settings, context, inference


def written_requests():
    hello = chat.CONTEXTS["hello"]
    yield "Azure", AZURE, {}, hello, None
    yield "Azure", {**AZURE, "endpoint": "https://r.test/openai/v1"}, {}, hello, None
    yield "Azure", {"endpoint": "https://r.test", "entra_token": "tok"}, {"model": "a/b c?d#é+&=:@~*'()!$,;%."}, hello, None
    yield "DeepSeek", {}, {"thinking": {"type": "enabled", "budget": 5}}, hello, None
    # What a context chooses is checked. What the extra settings put into the request is not.
    yield "Sarvam", {}, {"tool_choice": "auto"}, hello, None
    yield "Sarvam", {}, {"tools": [{"type": "function"}]}, {**hello, "tool_choice": "auto"}, None
    yield "Sarvam", {}, {"tools": []}, chat.CONTEXTS["tools"], None
    yield "Sarvam", {}, {"messages": chat.CONTEXTS["image"]["messages"]}, hello, None


def request_cases(rng, count):
    yield from written_requests()
    for _ in range(count):
        yield random_request(rng)


async def record_requests(cases):
    contexts, wanted = {}, []
    for provider, options, settings, context, inference in cases:
        name = f"c{len(contexts)}"
        contexts[name] = context
        wanted.append((provider, options, settings, name, inference))
    chat.CONTEXTS.update(contexts)
    chat.request_cases = lambda: wanted
    return {"contexts": contexts, "cases": await chat.record_requests()}


# ---------------------------------------------------------------- Chat Completions streams

BIG = 2**63


def choice(**fields):
    return {**d(), "choices": [{"index": 0, "finish_reason": None, **fields}]}


def usage_of(prompt, completion, total, **more):
    return {**d(), "choices": [], "usage": {"prompt_tokens": prompt, "completion_tokens": completion, "total_tokens": total, **more}}


def answered(*chunks):
    return [chat.CONTEXT, chat.HEAD, *(chat.chunk(c) for c in chunks), *chat.end()]


def written_streams():
    part = chat.part
    spoken = d(audio={"id": "a", "transcript": "Said"})
    for provider in ("Groq", "SambaNova", "Nvidia"):
        yield provider, "transcript", answered(spoken, d("Hi")), {}
    yield "Nvidia", "hidden content with a transcript", answered(d("<think>a", audio={"transcript": "Said"}), d("</think>b")), {}
    yield "Nvidia", "content beside a call", answered({**part(0, "get_time", "c1", "{}"), "choices": [
        {"index": 0, "finish_reason": None, "delta": {"content": "<think>x</think>y", "tool_calls": part(0, "get_time", "c1", "{}")["choices"][0]["delta"]["tool_calls"]}}]}), {}
    yield "Xai", "very many tokens", answered(d("Hi"), usage_of(BIG, BIG, 5, completion_tokens_details={"reasoning_tokens": 9})), {}
    repeated = '{"a": 1, "a": 2}'
    for provider in ("Groq", "SambaNova"):
        yield provider, "repeated argument", answered(part(0, "get_time", "c1", repeated)), {}
        yield provider, "arguments that are no object", answered(part(0, "get_time", "c1", "5"), part(1, "get_weather", "c2", "null")), {}
    talk = {"messages": [{"role": r, "content": c} for r, c in (("user", "a"), ("assistant", "b"), ("user", "c"), ("assistant", "d"))]}
    ask = base.send("summary", context=talk, keep=1, tokens=500)
    reply = {"id": "x", "object": "chat.completion", "created": 1, "model": "m", "choices": [
        {"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": " Short. "}}]}
    for provider in ("Sarvam", "Deepgram", "Mistral"):
        yield provider, "summary", [ask, {"op": "head", "request": 0, "headers": {"content-type": "application/json"}},
                                    {"op": "chunk", "request": 0, "data": base.json.dumps(reply)}, {"op": "close", "request": 0}], {}
    yield "Sarvam", "refuses a summary", [ask], {"model": "sarvam-105b-conversations", "reasoning_effort": "low"}
    body = {"op": "chunk", "request": 0, "data": '{"error": {"message": "No", "code": "content_filter"}}'}
    for provider in ("Azure", "Deepgram", "Sarvam"):
        yield provider, "filtered", [chat.CONTEXT, {"op": "head", "request": 0, "status": 400, "headers": {"content-type": "application/json"}},
                                     body, {"op": "close", "request": 0}], {}


def random_stream(rng):
    """Responses made of anything a provider may send, some of them interrupted."""
    steps, request = [], 0
    for _ in range(rng.randint(1, 3)):
        steps += [base.send("context", context=chat.CONTEXTS[rng.choice(["hello", "tools"])]), {"op": "head", "request": request}]
        index = 0
        for _ in range(rng.randint(1, 8)):
            kind = rng.choice(["text", "text", "tag", "thought", "call", "more", "usage", "empty", "both", "said"])
            if kind == "text":
                chunk = d(rng.choice(["Hi", " there", " ", ""]))
            elif kind == "tag":
                chunk = d(rng.choice(["<th", "ink>", "<think>", "a</th", "</think>", "\n\n"]))
            elif kind == "thought":
                chunk = d(**{rng.choice(["reasoning_content", "reasoning"]): rng.choice(["t", "", None])})
            elif kind == "call":
                index += rng.choice([0, 1, 1])
                chunk = chat.part(index, rng.choice(["get_weather", "get_time", None]), rng.choice(["c1", f"c{index}x{request}"]), rng.choice(["{}", "", "{", None]))
            elif kind == "more":
                chunk = chat.part(index, arguments=rng.choice(['"a": 1}', "}", ""]))
            elif kind == "usage":
                n = rng.choice([0, 3])
                chunk = usage_of(20, 7, rng.choice([27, 30]), **rng.choice([
                    {"completion_tokens_details": {"reasoning_tokens": n}}, {"reasoning_tokens": n}, {}, {"completion_tokens_details": None, "reasoning_tokens": n},
                    {"prompt_tokens_details": {"cached_tokens": n}}, {"completion_tokens_details": {}, "reasoning_tokens": n}]))
            elif kind == "empty":
                chunk = rng.choice([d(), choice(delta=None), {**d(), "choices": []}, d(finish="stop")])
            elif kind == "said":
                chunk = d(audio=rng.choice([{"transcript": "Said"}, {"transcript": ""}, {"id": "x"}]))
            else:
                chunk = d(rng.choice(["Hi", "<think>"]), reasoning_content="t")
            steps.append(chat.chunk(chunk, request=request))
        steps += rng.choice([chat.end(request), chat.end(request), [{"op": "close", "request": request}], [base.send("interruption")],
                             [{"op": "fail", "request": request, "error": "read"}]])
        request += 1
    return steps


def stream_cases(rng, count):
    yield from written_streams()
    for n in range(count):
        yield rng.choice(["Nvidia", "Nvidia", "SambaNova", "SambaNova", "Mistral", "Modal", "Xai", "Groq"]), f"random {n}", random_stream(rng), {}


async def record_streams(cases):
    chat.stream_scripts = lambda: cases
    return await chat.record_streams()


# ---------------------------------------------------------------- Responses API


def random_part(rng):
    return rng.choice([
        {"type": "text", "text": "See"}, {"type": "image_url", "image_url": {"url": "https://x.test/a.png"}},
        {"type": "file_url", "file": {"mime_type": "image/png", "url": "data:image/png;base64,AA=="}}, {"type": "refusal", "refusal": "no"},
        {"type": "file_base64", "file": {"mime_type": "image/png", "file_data": "data:image/png;base64,AA=="}},
    ])


def responses_message(rng):
    roll = rng.random()
    if roll < 0.15:
        return {"llm": rng.choice(["openai_responses", "openai"]), "message": api.REASONING}
    message = random_message(rng)
    if roll < 0.4 and "llm" not in message:
        message = {**message, "content": [random_part(rng) for _ in range(rng.randint(0, 3))]}
    return message


def responses_request(rng):
    service = rng.choice(["Http", "Agent"])
    choices = {
        **NUMBERS, "model": ["gpt-5.1", "gpt-4", "GPT-6-astra-2026-01-02", "openai/gpt-5.1"],
        "reasoning": [None, {}, {"effort": "low"}, {"summary": "auto", "mode": None}], "use_provider_thinking_default": [True, False],
    }
    if service == "Agent":
        choices |= {"preset": [None, "", "low"], "web_search": [True, False], "max_steps": [None, 0, 3], "language_preference": [None, "", "es"]}
    settings = {k: rng.choice(v) for k, v in choices.items() if rng.random() < 0.3}
    if rng.random() < 0.3:
        settings["system_instruction"] = rng.choice(TEXTS)
    if rng.random() < 0.2:
        settings["extra_body"] = {rng.choice(["preset", "own", "max_steps"]): rng.choice([None, "x"])}
    options = {k: v for k, v in ALL.items() if rng.random() < 0.3}
    context = {"messages": [responses_message(rng) for _ in range(rng.randint(0, 6))]}
    if rng.random() < 0.4:
        context["tools"] = chat.TOOLS
    if rng.random() < 0.2:
        context["custom_tools"] = rng.choice([[{"type": "web_search", "x": 1}], [{"type": "y"}]])
    inference = None
    if rng.random() < 0.3:
        inference = {k: v for k, v in {**chat.INFERENCE, "system_instruction": rng.choice(TEXTS)}.items() if rng.random() < 0.6}
    return service, options, settings, context, inference


def web_files():
    """Files the API fetches itself, since every address counts as public here."""
    items = [{"type": "file_url", "file": {"mime_type": m, "url": "https://1.1.1.1/a"}} for m in ("image/png", "application/pdf")]
    return "Http", {}, {}, {"messages": [{"role": "user", "content": items}]}, None


async def record_responses_requests(cases):
    contexts, wanted = {}, []
    for service, options, settings, context, inference in cases:
        name = f"c{len(contexts)}"
        contexts[name] = context
        wanted.append((service, options, settings, name, inference))
    api.CONTEXTS.update(contexts)
    api.request_cases = lambda: wanted
    return {"contexts": contexts, "cases": await api.record_requests()}


def written_responses():
    chunk, text, response = api.chunk, api.text, api.response
    yield "Http", "empty usage", [chunk(text("Hi")), chunk(response(usage={})), api.CLOSE]
    yield "Http", "error event without a message", [chunk(text("Hi")), chunk({"type": "error", "code": None})]
    yield "Http", "repeated argument", [chunk(*api.whole_call(arguments='{"a": 1, "a": 2}')), chunk(response()), api.CLOSE]
    yield "Http", "events that are no objects", [{"op": "chunk", "request": 0, "data": "data: 5\n\ndata: []\n\ndata: null\n\n"}, chunk(text("Hi")), api.CLOSE]
    yield "Http", "very many tokens", [chunk(text("Hi")), chunk(response(usage={"input_tokens": BIG, "output_tokens": BIG, "total_tokens": 2 * BIG - 1})), api.CLOSE]


def random_response(rng):
    steps, calls = [], 0
    for _ in range(rng.randint(1, 8)):
        kind = rng.choice(["text", "thought", "reasoned", "call", "added", "done", "search", "broken"])
        if kind == "text":
            event = [api.text(rng.choice(["Hi", " ", ""]))]
        elif kind == "thought":
            event = [api.thought("t")]
        elif kind == "reasoned":
            event = [api.item("done", rng.choice([api.REASONING, {**api.REASONING, "encrypted_content": ""}]), rng.randint(0, 2))]
        elif kind == "call":
            calls += 1
            event = api.whole_call(f"f{calls}", rng.choice(["get_weather", "get_time"]), f"c{calls}", rng.choice(["{}", "", "["]), rng.randint(0, 2))
        elif kind == "added":
            event = [api.item("added", api.call(f"f{rng.randint(1, 3)}", "get_time", "cx"), rng.randint(0, 2))]
        elif kind == "done":
            event = [api.item("done", api.call(f"f{rng.randint(1, 3)}", "get_weather", "cy", "{}"), rng.randint(0, 2))]
        elif kind == "search":
            event = [api.item("done", {"type": "search_results", "id": "s", "results": []}, rng.randint(0, 2))]
        else:
            event = [api.arguments_done("{}", f"f{rng.randint(1, 3)}")]
        steps.append(api.chunk(*event))
    last = rng.choice(["completed", "completed", "failed", "incomplete", "error", "nothing", "interruption", "read"])
    if last == "interruption":
        return [*steps, base.send("interruption")]
    if last == "read":
        return [*steps, {"op": "fail", "request": 0, "error": "read"}]
    if last == "error":
        return [*steps, api.chunk({"type": "error", "code": "x", "message": "Overloaded"})]
    if last != "nothing":
        details = {"error": {"code": "x", "message": "Broke"}} if last == "failed" else {}
        steps.append(api.chunk(api.response(last, usage=rng.choice([None, api.USAGE]), **details)))
    return [*steps, api.CLOSE] if last in ("completed", "nothing") else steps


def response_cases(rng, count):
    for service, name, steps in written_responses():
        yield service, name, [api.CONTEXT, api.HEAD, *steps], {}, {}
    for n in range(count):
        yield rng.choice(["Http", "Agent"]), f"random {n}", [api.CONTEXT, api.HEAD, *random_response(rng)], {}, {}


async def record_responses_streams(cases):
    api.http_scripts = lambda: cases
    return await api.record_streams()


# ---------------------------------------------------------------- Responses API over a WebSocket


def random_socket_steps(rng):
    """A conversation with tool calls, changed settings and lost connections, made up as it runs."""
    user, bot, on = api.user, api.bot, api.on

    def reply(n):
        """What a response may bring before its end, and what the context then holds of it."""
        events, items, said = [], [], []
        for _ in range(rng.randint(0, 3)):
            kind = rng.choice(["text", "call", "reasoning", "unfinished"])
            if kind == "text":
                events.append(api.text(f"A{n}"))
                items.append(api.message(f"A{n}"))
                said.append(bot(f"A{n}"))
            elif kind == "call":
                call = f"call{n}x{len(items)}"
                events += api.whole_call(f"f{len(items)}", "get_time", call, '{"a": 1}', len(items))
                items.append(api.call(f"f{len(items)}", "get_time", call, '{"a": 1}'))
                said += [{"role": "assistant", "tool_calls": [{"id": call, "type": "function", "function": {
                    "name": "get_time", "arguments": rng.choice(['{"a": 1}', '{"a":1}'])}}]}, {"role": "tool", "tool_call_id": call, "content": "done"}]
            elif kind == "reasoning":
                events += [api.thought("Hm"), api.item("done", api.REASONING, len(items))]
                items.append(api.REASONING)
                said.append({"llm": "openai_responses", "message": api.REASONING})
            else:
                events.append(api.item("added", api.call("g", "get_weather", "cut"), len(items)))
        return events, items, said

    def steps(network):
        history, n = [user("Hi")], 0
        for _ in range(rng.randint(10, 30)):
            last = len(network.sockets) - 1
            state = network.sockets[last].state
            if state is api.State.CONNECTING:
                yield rng.choice([api.opened(last), api.opened(last), {"op": "unreachable", "socket": last}, {"op": "refuse", "socket": last, "status": 503}])
                continue
            lane = rng.choice([None, 0, 1, 2, 3])
            kind = rng.choice(["ask", "ask", "reply", "reply", "reply", "cut", "error", "interruption", "settings", "drop", "sleep"])
            if kind == "ask":
                n += 1
                if rng.random() < 0.6:
                    history = [*history, user(f"Q{n}")]
                yield api.ask(*history, **({"tools": chat.TOOLS} if rng.random() < 0.2 else {}))
            elif kind == "reply":
                n += 1
                events, items, said = reply(n)
                if rng.random() < 0.8:
                    history = [*history, *said, user(f"Q{n}")]
                yield on(lane, *events, api.response(id=f"r{n}", output=items), socket=last)
            elif kind == "cut":
                yield on(lane, *reply(n)[0], socket=last)
            elif kind == "error":
                events = rng.choice([[], [api.text("a")], [api.item("added", api.call("g", "get_time", "cut"))]])
                yield on(lane, *events, rng.choice([
                    api.NOT_FOUND, api.LIMIT, api.OVERLOADED, api.FAILED, api.response("incomplete"), {"type": "error"}, {"type": "error", "error": {}},
                    api.response("incomplete", incomplete_details={"reason": "max_output_tokens"}), api.response("failed", usage=None)]), socket=last)
            elif kind == "interruption":
                yield base.send("interruption")
            elif kind == "settings":
                yield base.send("settings", delta=rng.choice([{"model": "gpt-5.1"}, {"temperature": 0.5}, {"system_instruction": "Be brief."}, {"model": "gpt-4.1"}]))
            elif kind == "drop" and state is api.State.OPEN:
                yield api.closed(last, *rng.choice([(1006, ""), (1001, ""), (1011, "oops")]))
            elif kind == "sleep":
                yield api.sleep(rng.choice([0.6, 1.2, 4.2]))

    return steps


def order_calls(frames):
    """Put what a response's calls push before the frames that waited for the response to end. Upstream runs the two
    as tasks of their own, so either may come first."""
    ends = [i for i, f in enumerate(frames) if f["frame"] == "LLMFullResponseEndFrame"]
    if ends:
        rest = frames[ends[-1] + 1:]
        calls = [f for f in rest if f["frame"].startswith("FunctionCall")]
        frames[ends[-1] + 1:] = calls + [f for f in rest if f not in calls]


async def record_socket(first, count):
    scripts = await asyncio.gather(*[api.run_socket({
        "name": f"seed {seed}", "options": {"retry_on_timeout": True, "retry_timeout_secs": 0.3} if seed % 3 == 0 else {},
        "settings": {"reasoning": {"effort": "low"}} if seed % 2 else {}, "steps": random_socket_steps(random.Random(seed)),
    }) for seed in range(first, first + count)])
    for script in scripts:
        for r in script["record"]:
            order_calls(r["down"])
    return scripts


async def main():
    out = Path(sys.argv[1])
    seed, count = (int(a) for a in sys.argv[2:4]) if len(sys.argv) > 2 else (1, 40)
    rng = random.Random(seed)
    values = {
        "verify_requests": await record_requests(list(request_cases(rng, count))),
        "verify_streams": await record_streams(list(stream_cases(rng, count))),
        "verify_responses_requests": await record_responses_requests([web_files(), ("Http", {}, {"reasoning": {"effort": "low", "budget": 5}}, chat.CONTEXTS["hello"], None), *(responses_request(rng) for _ in range(count))]),
        "verify_responses_streams": await record_responses_streams(list(response_cases(rng, count))),
        "verify_socket": await record_socket(1000 * seed, (count + 1) // 2),
    }
    for name, value in values.items():
        chat.write(out / f"{name}.json", value)
        print(name, len(value.get("cases", value) if isinstance(value, dict) else value))


if __name__ == "__main__":
    chat.forbid_network()
    logger.remove()
    warnings.simplefilter("ignore")
    with patch.object(api.websocket_service, "websocket_connect", api.connect), patch.object(random, "uniform", lambda a, b: a):
        asyncio.run(main())
