"""Record what upstream's OpenAI-compatible LLM services do for the `pipecat.llm_providers` tests.

    python -I tools/oracle/llm_providers.py testdata/llm_providers

chat_requests.json  provider, options, settings and context in, the HTTP request upstream was about to send out
chat_streams.json   step scripts and the frames upstream pushed after each step, as `llm.py` records them

Every request comes from a real upstream service whose HTTP transport is the fake of `llm.py`.
"""

import asyncio
import importlib
import importlib.util
import json
import socket
import sys
import uuid
import warnings
from collections import Counter
from pathlib import Path
from unittest.mock import patch

import openai
from loguru import logger

spec = importlib.util.spec_from_file_location("llm_oracle", Path(__file__).with_name("llm.py"))
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)

import pipecat.services.openai.base_llm as base_llm  # noqa: E402

PROVIDERS = {
    "Azure": ("azure", "AzureLLMService"),
    "Baseten": ("baseten", "BasetenLLMService"),
    "Cerebras": ("cerebras", "CerebrasLLMService"),
    "Crusoe": ("crusoe", "CrusoeLLMService"),
    "Deepgram": ("deepgram", "DeepgramLLMService"),
    "DeepSeek": ("deepseek", "DeepSeekLLMService"),
    "Fireworks": ("fireworks", "FireworksLLMService"),
    "Groq": ("groq", "GroqLLMService"),
    "Inception": ("inception", "InceptionLLMService"),
    "Mistral": ("mistral", "MistralLLMService"),
    "Modal": ("modal", "ModalLLMService"),
    "Nebius": ("nebius", "NebiusLLMService"),
    "Novita": ("novita", "NovitaLLMService"),
    "Nvidia": ("nvidia", "NvidiaLLMService"),
    "Ollama": ("ollama", "OLLamaLLMService"),
    "OpenRouter": ("openrouter", "OpenRouterLLMService"),
    "PerplexitySonar": ("perplexity", "PerplexityLLMService"),
    "Qwen": ("qwen", "QwenLLMService"),
    "SambaNova": ("sambanova", "SambaNovaLLMService"),
    "Sarvam": ("sarvam", "SarvamLLMService"),
    "Smallest": ("smallest", "SmallestLLMService"),
    "Together": ("together", "TogetherLLMService"),
    "Xai": ("xai", "GrokLLMService"),
}
SESSION = uuid.UUID("11111111-2222-4333-8444-555555555555")
# What identifies the caller differs by design, or is the SDK's own.
HEADERS = ("authorization", "api-key", "api-subscription-key", "x-session-affinity", "modal-routing-affinity-key",
           "x-source", "openai-organization", "openai-project", "x-own", "x-extra", "content-type")


def service_class(provider):
    module, name = PROVIDERS[provider]
    return getattr(importlib.import_module(f"pipecat.services.{module}.llm"), name)


def build(provider, transport, options, settings, **kwargs):
    cls = service_class(provider)
    options = dict(options)
    if "entra_token" in options:
        token = options.pop("entra_token")

        async def token_provider():
            return token

        options["token_provider"] = token_provider
    elif provider != "Ollama":
        options.setdefault("api_key", "sk-test")

    def client(**own):
        return openai.DefaultAsyncHttpxClient(**own, transport=transport)

    module = sys.modules[cls.__module__]
    patches = [patch.object(base_llm, "DefaultAsyncHttpxClient", client), patch("uuid.uuid4", lambda: SESSION)]
    if hasattr(module, "DefaultAsyncHttpxClient"):
        patches.append(patch.object(module, "DefaultAsyncHttpxClient", client))
    for p in patches:
        p.start()
    try:
        llm = cls(settings=cls.Settings.from_mapping(settings), **options, **kwargs)
    finally:
        for p in patches:
            p.stop()
    # Azure's client brings its own transport, so make sure of it here, whatever the constructor did.
    hooks = llm._client._client.event_hooks
    llm._client._client = openai.DefaultAsyncHttpxClient(transport=transport, trust_env=False, event_hooks=hooks)
    llm._client._platform = "Linux"
    return llm


def forbid_network():
    """Fail rather than talk to a provider, should a client ever get past the fake transport."""

    def refuse(*args, **kwargs):
        raise RuntimeError("the oracle must not use the network")

    socket.getaddrinfo = refuse
    socket.socket.connect = refuse
    socket.socket.connect_ex = refuse


TOOLS = [
    {"name": "get_weather", "description": "The weather", "properties": {"city": {"type": "string"}}, "required": ["city"]}
]
CALL = {
    "role": "assistant",
    "tool_calls": [{"id": "c1", "type": "function", "function": {"name": "get_weather", "arguments": '{"city": "Oslo"}'}}],
}
RESULT = {"role": "tool", "tool_call_id": "c1", "content": "cold"}
CONTEXTS = {
    "hello": {"messages": [{"role": "user", "content": "Hi"}]},
    "empty": {"messages": []},
    "roles": {
        "messages": [
            {"role": "system", "content": "One"},
            {"role": "system", "content": "Two"},
            {"role": "user", "content": "Hi"},
            {"role": "user", "content": [{"type": "text", "text": "again"}]},
            {"role": "system", "content": "Later"},
            {"role": "developer", "content": "Notes"},
            {"role": "assistant", "content": "Yes"},
            {"role": "assistant", "content": "Well"},
        ]
    },
    "tools": {
        "messages": [{"role": "user", "content": "Weather?"}, CALL, RESULT, {"role": "user", "content": "And?"}],
        "tools": TOOLS,
        "tool_choice": "auto",
    },
    "answered": {
        "messages": [
            {"role": "developer", "content": "Brief"}, CALL, RESULT, {"role": "assistant", "content": "Cold."},
            {"role": "user", "content": "Ok"}, CALL, RESULT,
        ],
        "tools": TOOLS,
    },
    "image": {
        "messages": [
            {"role": "user", "content": [
                {"type": "text", "text": "See"}, {"type": "image_url", "image_url": {"url": "data:image/png;base64,AA=="}}]}
        ]
    },
    "continued": {
        "messages": [{"role": "user", "content": "Count"}, {"role": "assistant", "content": "One", "prefix": False, "reasoning_content": "r"}]
    },
}
FULL = {
    "system_instruction": "Be brief.", "temperature": 0.5, "top_p": 0.9, "top_k": 5, "max_tokens": 100, "seed": 7,
    "frequency_penalty": 0.1, "presence_penalty": 0.2, "max_completion_tokens": 50, "filter_incomplete_user_turns": False,
}
NULLS = {k: None for k in ("temperature", "top_p", "max_tokens", "seed", "frequency_penalty", "presence_penalty", "reasoning_effort")}
EXTRA = {
    "extra_headers": {"X-Extra": "1"}, "extra_query": {"q": "a b"},
    "extra_body": {
        "own": 1, "thinking": {"type": "enabled"}, "realtime": False, "random_seed": 1, "prompt_cache_key": "mine", "provider": {"sort": "price"},
        "wiki_grounding": False, "top_k": 1, "reasoning": {"enabled": True}, "guidelines": "x",
    },
    "stream_options": {"include_usage": False}, "metadata": {"a": "b"},
}
INFERENCE = {
    "max_tokens": 20, "system_instruction": "Other.",
    "response_schema": {"type": "object", "properties": {"a": {"type": "string"}}, "required": ["a"], "additionalProperties": False},
}
# Settings and options only one provider has.
SPECIAL = [
    ("Azure", {"endpoint": "https://r.openai.azure.com/", "entra_token": "tok"}, {}, "hello"),
    ("Azure", {"endpoint": "https://r.openai.azure.com/openai/v1/"}, {}, "hello"),
    ("Azure", {"endpoint": "https://r.openai.azure.com/openai/v1", "entra_token": "tok"}, {}, "hello"),
    ("Azure", {"endpoint": "https://r.openai.azure.com", "api_version": "2024-10-21"}, {"extra_query": {"a": "b"}}, "hello"),
    ("Deepgram", {"mip_opt_out": True}, {"reasoning_effort": "low"}, "tools"),
    ("Deepgram", {"mip_opt_out": False, "default_headers": {"X-Own": "1"}, "organization": "o"}, {}, "hello"),
    ("DeepSeek", {}, {"thinking": {"type": "enabled"}, "safety_check": {"level": "high"}}, "tools"),
    ("DeepSeek", {}, {"thinking": None}, "answered"),
    ("DeepSeek", {}, {"extra_body": {"a": 1}}, "hello"),
    ("Groq", {}, {"reasoning_effort": "low"}, "hello"),
    ("Inception", {}, {"reasoning_effort": "instant", "realtime": False}, "hello"),
    ("Inception", {}, {"realtime": None}, "hello"),
    ("Mistral", {}, {"prompt_cache_key": "k", "seed": 0}, "answered"),
    ("Modal", {}, {"model": "my-endpoint.eu-west.modal.direct"}, "hello"),
    ("Modal", {}, {"model": "a.b.ap-south.modal.direct"}, "hello"),
    ("Modal", {}, {"model": "x.modal.direct"}, "hello"),
    ("Modal", {"base_url": "https://own.test/v1", "default_headers": {"Modal-Routing-Affinity-Key": "mine"}}, {"model": "org/model"}, "roles"),
    ("Ollama", {"api_key": "k", "base_url": "http://box:1/v1"}, {"model": "qwen3"}, "hello"),
    ("OpenRouter", {}, {"provider": {"order": ["a", "b"], "allow_fallbacks": False, "zdr": None, "new": 1}}, "hello"),
    ("OpenRouter", {}, {"model": "google/Gemini-3-flash", "system_instruction": "S"}, "roles"),
    ("Sarvam", {}, {"model": "sarvam-105b-conversations", "top_k": 3, "repetition_penalty": 1.1}, "tools"),
    ("Sarvam", {}, {"model": "sarvam-105b-conversations", "reasoning_effort": "low"}, "hello"),
    ("Sarvam", {}, {"model": "sarvam-105b-conversations", "wiki_grounding": True}, "hello"),
    ("Sarvam", {}, {"model": "glm5.3", "wiki_grounding": True}, "hello"),
    ("Sarvam", {}, {"model": "gemma4", "wiki_grounding": True, "reasoning_effort": "high"}, "image"),
    ("Sarvam", {}, {"wiki_grounding": False, "reasoning_effort": "none", "max_completion_tokens": 9}, "hello"),
    ("Sarvam", {}, {"max_completion_tokens": 9, "max_tokens": 3}, "hello"),
    ("Sarvam", {}, {"model": "gemma4", "extra_body": {"reasoning_effort": "low"}}, "hello"),
    ("Sarvam", {}, {"model": "gemma4", "use_provider_thinking_default": True}, "hello"),
    ("Sarvam", {"base_url": "https://own.test/v1/"}, {"model": "gemma4"}, "hello"),
    ("Sarvam", {}, {"session_affinity": "s"}, "hello"),
    ("Sarvam", {}, {"session_affinity": None}, "hello"),
    ("Sarvam", {"default_headers": {"X-Session-Affinity": "h"}}, {}, "hello"),
    ("Sarvam", {"default_headers": {"X-Session-Affinity": "h"}}, {"session_affinity": "s"}, "hello"),
    ("Sarvam", {}, {"session_affinity": "s", "extra_headers": {"X-SESSION-AFFINITY": "e", "X-Extra": "2"}}, "hello"),
    ("Sarvam", {}, {}, "no_tools"),
    *[("Sarvam", {}, {"model": m}, "hello") for m in (
        "deepseekv4.1-flash", "deepseekv4.1-flash-1017", "deepseekv4.1-flash-1017-interactive", "deepseekv4.1-flash-1214",
        "glm5.3", "glm5.3-flash", "qwen38-27b")],
    ("Smallest", {}, {"prompt_cache_key": "conv"}, "roles"),
    ("Together", {}, {"reasoning": {"enabled": False}, "reasoning_effort": "low"}, "hello"),
    ("Xai", {}, {"reasoning_effort": "low", "guidelines": "Do."}, "hello"),
]
CONTEXTS["no_tools"] = {**CONTEXTS["hello"], "tool_choice": "auto"}


def required(provider, options, settings):
    """What a provider cannot do without, unless the case chooses it."""
    if provider == "Azure":
        return {"endpoint": "https://r.openai.azure.com/", **options}, {"model": "my deploy", **settings}
    if provider == "Modal":
        return options, {"model": "e.us-west.modal.direct", **settings}
    return options, settings


def request_cases():
    for provider in PROVIDERS:
        for name in ("hello", "roles", "tools", "answered", "image", "continued", "empty"):
            yield provider, {}, {}, name, None
        shared = {"base_url": "https://own.test/v1", "organization": "org", "project": "proj", "service_tier": "flex", "default_headers": {"X-Own": "1"}}
        if provider == "Azure":
            shared = {"service_tier": "flex", "default_headers": {"X-Own": "1"}}
        yield provider, shared, FULL, "tools", None
        yield provider, {}, NULLS, "roles", None
        yield provider, {}, EXTRA, "hello", None
        yield provider, {}, FULL, "hello", INFERENCE
        yield provider, {}, {}, "roles", {"max_tokens": 20}
    for case in SPECIAL:
        yield (*case, None)
    yield "Sarvam", {}, {"max_completion_tokens": 5}, "hello", {"max_tokens": 20}
    yield "Sarvam", {}, {}, "image", {"max_tokens": 20}


async def record_requests():
    out = []
    for provider, options, settings, context, inference in request_cases():
        options, settings = required(provider, options, settings)
        transport = base.Transport()
        errors = []
        llm = build(provider, transport, options, settings)

        async def note(error_msg, **kwargs):
            errors.append(error_msg)

        llm.push_error = note
        own = base.make_context(CONTEXTS[context])

        async def run():
            if inference is None:
                await llm._process_context(own)
            else:
                await llm.run_inference(own, **inference)

        task = asyncio.create_task(run())
        while not transport.exchanges and not task.done():
            await asyncio.sleep(0.001)
        case = {"provider": provider, "options": options, "settings": settings, "context": context, "inference": inference}
        if transport.exchanges:
            r = transport.exchanges[0].request
            case["request"] = {
                "url": str(r.url),
                "headers": {k: v for k, v in r.headers.items() if k in HEADERS},
                "body": json.loads(r.content),
            }
        elif task.done() and task.exception():
            case["raised"] = f"{type(task.exception()).__name__}: {task.exception()}"
        else:
            case["error"] = errors[0]
        out.append(case)
        task.cancel()
        try:
            await task
        except BaseException:
            pass
    return out


def chunk(*payloads, request=0, **kwargs):
    slim = [{k: v for k, v in p.items() if k in ("choices", "usage") and v is not None} for p in payloads]
    return {"op": "chunk", "request": request, "data": base.sse(*slim, **kwargs)}


def end(request=0):
    return [chunk(done=True, request=request), {"op": "close", "request": request}]


HEAD = {"op": "head", "request": 0}
CONTEXT = base.send("context")


def usage(reasoning_at="details", total=None, reasoning=3):
    u = {"prompt_tokens": 20, "completion_tokens": 7, "total_tokens": total or 27}
    if reasoning_at == "details":
        u["completion_tokens_details"] = {"reasoning_tokens": reasoning}
    elif reasoning_at == "top":
        u["reasoning_tokens"] = reasoning
    return {**base.delta(), "choices": [], "usage": u}


def part(index, name=None, id=None, arguments=None):
    f = {k: v for k, v in (("name", name), ("arguments", arguments)) if v is not None}
    return base.delta(tools=[{"index": index, "id": id, "type": "function", "function": f}])


def nvidia_scripts():
    d = base.delta
    yield "reasoning field", [CONTEXT, HEAD, chunk(d(role="assistant", content="")), chunk(d(reasoning_content="Let")),
                              chunk(d(reasoning_content=" me")), chunk(d("Hi"), d(" there")), chunk(usage()), *end()]
    yield "reasoning under its other name", [CONTEXT, HEAD, chunk(d(reasoning="Hm")), chunk(d("Hi")), *end()]
    yield "reasoning and content at once", [CONTEXT, HEAD, chunk(d("a", reasoning_content="t")), chunk(d("b")), *end()]
    yield "reasoning never ends", [CONTEXT, HEAD, chunk(d(reasoning_content="t")), chunk(usage()), *end()]
    yield "reasoning resumes", [CONTEXT, HEAD, chunk(d(reasoning_content="t")), chunk(d("a")), chunk(d(reasoning_content="u")), *end()]
    yield "think tags", [CONTEXT, HEAD, chunk(d("<th")), chunk(d("ink>one")), chunk(d(" two</thi")), chunk(d("nk>\n\nHi")), chunk(d(" <think>")), *end()]
    yield "think tags in one piece", [CONTEXT, HEAD, chunk(d("<think>a</think>b")), *end()]
    yield "no tags", [CONTEXT, HEAD, chunk(d("Hi")), chunk(d(" <think>x</think>")), *end()]
    yield "held text is released", [CONTEXT, HEAD, chunk(d(" <th")), *end()]
    yield "open tag at the end", [CONTEXT, HEAD, chunk(d("<think>abc</th")), *end()]
    yield "interrupted in a tag", [CONTEXT, HEAD, chunk(d("<think>a long thought</th")), base.send("interruption")]
    yield "interrupted in reasoning", [CONTEXT, HEAD, chunk({**d(reasoning_content="t"), "usage": usage()["usage"]}), base.send("interruption"),
                                       CONTEXT, {"op": "head", "request": 1}, chunk(d("Hi"), request=1), *end(1)]
    yield "interrupted while holding text", [CONTEXT, HEAD, chunk(d("<thi")), base.send("interruption")]
    yield "error in reasoning", [CONTEXT, HEAD, chunk(d(reasoning_content="t")), {"op": "fail", "request": 0, "error": "read"}]
    yield "reasoning then a call", [CONTEXT, HEAD, chunk(d(reasoning_content="t")), chunk(part(0, "get_weather", "c1", "{}")), *end()]


def stream_scripts():
    d = base.delta
    for provider in PROVIDERS:
        yield provider, "text", [CONTEXT, HEAD, chunk(d("Hi")), chunk(d(finish="stop"), usage()), *end()], {}
    for name, steps in nvidia_scripts():
        yield "Nvidia", name, steps, {}
    for where, total in (("details", 27), ("details", 30), ("top", 27), ("none", 27)):
        for provider in ("Modal", "Xai", "Groq"):
            yield provider, f"usage {where} {total}", [CONTEXT, HEAD, chunk(d("Hi"), usage(where, total)), *end()], {}
    weather = part(0, "get_weather", "c1", '{"city": "Oslo"}')
    calls = {
        "one call": [weather],
        "two calls": [weather, part(1, "get_time", "c2", '{"z": 1}')],
        "call without arguments": [part(0, "get_time", "c2")],
        "last call without arguments": [weather, part(1, "get_time", "c2")],
        "first call without arguments": [part(0, "get_time", "c2"), part(1, "get_weather", "c1", '{"city": "Oslo"}')],
        "calls numbered from one": [part(1, "get_weather", "c1", '{"city": "Oslo"}')],
        "broken arguments": [part(0, "get_time", "c2", "{"), part(1, "get_weather", "c1", "{}")],
        "call in pieces": [part(0, "get_weather", "c1", ""), part(0, arguments='{"city"'), part(0, arguments=': "Rome"}')],
    }
    for provider in ("SambaNova", "Mistral", "Groq"):
        for name, parts in calls.items():
            yield provider, name, [CONTEXT, HEAD, chunk(*parts), chunk(usage()), *end()], {}
    asked = base.send("context", context=CONTEXTS["tools"])
    for provider in ("Mistral", "Groq"):
        yield provider, "repeated call", [asked, HEAD, chunk(weather), *end()], {}
        yield provider, "repeated call and a new one", [asked, HEAD, chunk(weather, part(1, "get_time", "c2", "{}")), *end()], {}
    yield "SambaNova", "interrupted in a call", [CONTEXT, HEAD, chunk(weather, usage()), base.send("interruption")], {}
    for name, context, settings in (
        ("image", "image", {}), ("tool choice", "no_tools", {}), ("effort", "hello", {"model": "sarvam-105b-conversations", "reasoning_effort": "low"}),
    ):
        yield "Sarvam", f"refuses {name}", [
            base.send("context", context=CONTEXTS[context]), base.send("settings", delta={"model": "gemma4"}),
            base.send("context", context=CONTEXTS["image"]), HEAD, chunk(d("Seen")), *end()], settings


async def record_streams():
    out = []
    for provider, name, steps, settings in stream_scripts():
        options, settings = required(provider, {}, settings)
        script = {
            "name": f"{provider} {name}", "provider": provider, "options": options, "settings": settings, "metrics": True,
            "functions": [{"name": "get_weather"}, {"name": "get_time"}], "steps": steps,
        }
        cls = service_class(provider)

        def build_service(transport, settings, **kwargs):
            return build(provider, transport, kwargs, settings, name="llm")

        with patch.object(base, "build_service", build_service), patch.object(base, "OpenAILLMService", cls):
            case = await base.run_script(script)
        # `chat_requests.json` covers these.
        del case["bodies"]
        out.append(case)
    return out


def write(path, value):
    """Write recorded cases. Whatever occurs again goes into `shared` once, and `{"$": n}` stands for it."""
    counts = Counter()

    def count(v):
        if isinstance(v, (dict, list)) and v:
            text = json.dumps(v)
            counts[text] += 1
            if counts[text] == 1:
                for x in v.values() if isinstance(v, dict) else v:
                    count(x)

    count(value)
    shared, places = [], {}

    def shrink(v):
        if not isinstance(v, (dict, list)) or not v:
            return v
        text = json.dumps(v)
        if text in places:
            return {"$": places[text]}
        small = {k: shrink(x) for k, x in v.items()} if isinstance(v, dict) else [shrink(x) for x in v]
        if counts[text] < 2 or len(text) < 24:
            return small
        shared.append(small)
        places[text] = len(shared) - 1
        return {"$": places[text]}

    small = shrink(value)
    lines = ",\n".join(json.dumps(x, ensure_ascii=False, separators=(",", ":")) for x in shared)
    path.write_text(f'{{"shared":[{lines}],\n"value":{json.dumps(small, ensure_ascii=False, separators=(",", ":"))}}}\n')


async def main():
    out = Path(sys.argv[1])
    out.mkdir(parents=True, exist_ok=True)
    requests = {"contexts": CONTEXTS, "cases": await record_requests()}
    streams = await record_streams()
    for name, value in (("chat_requests", requests), ("chat_streams", streams)):
        write(out / f"{name}.json", value)
        print(name, len(value.get("cases", value) if isinstance(value, dict) else value))


if __name__ == "__main__":
    forbid_network()
    logger.remove()
    warnings.simplefilter("ignore")
    asyncio.run(main())
