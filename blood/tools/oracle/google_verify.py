"""A second set of recordings of upstream's Google services, on what `google_services.py` leaves out: odd settings, tools and events,
several events in one piece of the stream, and what interruptions do to metrics and to image generation.

    python -I tools/oracle/google_verify.py testdata/google

It writes `verify_requests.json`, `verify_scripts.json` and `verify_images.json`, which `verify_tests.blood` replays. It needs what
`google_services.py` needs. To keep the files small, a field that says nothing new is left out.
"""

import asyncio
import importlib.util
import io
import json
import pathlib
import sys
import warnings

warnings.filterwarnings("ignore")
spec = importlib.util.spec_from_file_location("google_oracle", pathlib.Path(__file__).with_name("google_services.py"))
g = importlib.util.module_from_spec(spec)
spec.loader.exec_module(g)

from loguru import logger  # noqa: E402
from PIL import Image  # noqa: E402
from pipecat.frames import frames as F  # noqa: E402

h = g.h
HELLO, START, PNG, TOKEN, USAGE = g.HELLO, g.START, g.PNG, g.TOKEN, g.USAGE
user, bot, call, result, signed, b64 = g.user, g.bot, g.call, g.result, g.signed, g.b64
event, named, candidate, respond, refuse, google_error = g.event, g.named, g.candidate, g.respond, g.refuse, g.google_error
STOP = {"op": "send", "frame": "interruption"}
METRICS = {"metrics": True}
LOOKUP = {"functions": ["lookup"]}


def request_cases():
    cases = []

    def add(name, services, context=HELLO, settings=None, options=None):
        for service in services.split():
            case = {"name": f"{service}: {name}", "service": service}
            if context is not HELLO:
                case["context"] = context
            cases.append({**case, **({"settings": settings} if settings else {}), **({"options": options} if options else {})})

    both, apis = "gemini interactions", "gemini vertex"
    for thinking in ({"thinking_level": None, "include_thoughts": True}, {"thinking_level": None}, {"thinking_level": "ultra_Max"}, {"thinking_level": "xhigh"}):
        add(f"thinking {thinking}", both, settings={"thinking": thinking})
    for model in ("a/../b", "m?x=1", "m&n", "m n", "\u00e9/x:y", "tunedModels/a", "a/b/c", "projects/p/locations/l/endpoints/1"):
        add(f"model {model}", apis, settings={"model": model})

    schemas = {
        "one of": {"b": {"oneOf": [{"type": "string"}]}},
        "reference": {"a": {"$ref": "#/$defs/x"}},
        "deep const": {"a": {"type": "array", "items": {"anyOf": [{"const": "x"}]}}},
        "nulls": {"a": {"type": "string", "description": None, "default": None}},
        "no schema": {"a": True},
        "every name": {
            "a": {"type": "array", "minItems": 1, "maxItems": 3, "title": "A", "nullable": True, "example": [{"minItems": 1}]},
            "b": {"type": "object", "minProperties": 1, "maxProperties": 2, "propertyOrdering": ["y"], "properties": {"y": {"type": "Number", "minimum": 0, "maximum": 1.5}}},
            "c": {"type": "string", "minLength": 1, "maxLength": 4, "pattern": "^a$", "format": "date-time", "default": "abc"},
        },
    }
    for name, properties in schemas.items():
        add(f"schema with {name}", both, {"messages": [user("Hi")], "tools": [{"name": "t", "description": "d", "properties": properties, "required": []}]})

    function = {"name": "f", "behavior": "NON_BLOCKING", "response": {"type": "string"}, "parameters_json_schema": {"additionalProperties": False}}
    tools = {
        "excluded domains": [{"google_search": {"exclude_domains": ["a.com"]}}],
        "search types": [{"google_search": {"search_types": {"web_search": {}}}}],
        "a map": [{"google_maps": {"enable_widget": True}}],
        "a file search": [{"file_search": {"file_search_store_names": ["x"], "top_k": 3}}],
        "an enterprise search": [{"enterprise_web_search": {}}],
        "no functions": [{"function_declarations": []}],
        "a null": [{"google_search": None}],
        "a function's response": [{"google_search": {}, "function_declarations": [function]}, {"functionDeclarations": [{"name": "g"}]}],
        "an unknown name": [{"google_smell": {}}],
    }
    for name, value in tools.items():
        add(f"tools with {name}", apis, {"messages": [user("Hi")], "custom_tools": value})
    add("own tools", "gemini", options={"tools": tools["a map"]})

    extra = {
        "stop_sequences": ["a"],
        "candidateCount": 2,
        "response_schema": {"type": "object", "properties": {"aB": {"type": "string", "maxLength": 3}}},
        "response_json_schema": {"type": "object", "additionalProperties": False, "properties": {"a_b": {"type": ["string", "null"], "default": None}}},
        "routing_config": {"auto_mode": {"model_routing_preference": "BALANCED"}},
        "model_selection_config": {"feature_selection_preference": "BALANCED"},
        "labels": {"a_b": "c"},
        "speech_config": "Puck",
        "audio_timestamp": True,
        "image_config": {"aspect_ratio": "1:1", "image_size": "1K"},
        "enable_enhanced_civic_answers": True,
        "model_armor_config": {"prompt_template_name": "x"},
        "service_tier": "flex",
        "store": True,
        "continuation_token": "dG9r",
        "automatic_function_calling": {"disable": True},
        "automatic_continuation": False,
        "should_return_http_response": False,
        "cached_content": "a/b",
        "generation_output_config": {},
        "tool_config": {
            "function_calling_config": {"mode": "any", "allowed_function_names": None},
            "retrieval_config": {"lat_lng": {"latitude": 1.0, "longitude": 2.0}},
            "include_server_side_tool_invocations": True,
        },
        "unknown_field": 1,
    }
    for name, value in extra.items():
        add(f"extra {name}", apis, settings={name: value})
    voice = {"prebuilt_voice_config": {"voice_name": "Puck"}}
    add("two voices", apis, settings={"speech_config": {"voice_config": voice, "language_code": "en", "multi_speaker_voice_config": {"speaker_voice_configs": [{"speaker": "a", "voice_config": voice}]}}})
    add("another image config", apis, settings={"image_config": {"person_generation": "ALLOW_ALL", "output_mime_type": "image/png"}})
    add("a safety method", "gemini vertex", settings={"safety_settings": [{"category": "HARM_CATEGORY_HATE_SPEECH", "threshold": "BLOCK_NONE", "method": "PROBABILITY"}]})
    for config in ({"function_calling_config": {"mode": None}}, {"function_calling_config": None}, {"function_calling_config": {"mode": "any", "allowed_function_names": ["a_b"]}}):
        add(f"tool config {config}", apis, options={"tool_config": config})
    own = {
        "generation_config": {"temperature": None, "top_p": 0.5},
        "unknown_field": 1,
        "response_modalities": ["text"],
        "previous_interaction_id": "x",
        "agent_config": {"type": "x"},
    }
    for name, value in own.items():
        add(f"extra {name}", "interactions", settings={"temperature": 0.3, name: value})

    messages = {
        "no text": [{"role": "user", "content": [{"type": "text", "text": None}]}, user("x")],
        "repeated keys": [user("a"), call("c1", arguments='{"a":1,"b":3,"a":{"c":1,"c":2}}'), result("c1", '{"x":1,"x":{"y":1,"y":2}}')],
        "nulls in a call": [user("a"), call("c1", arguments='{"a":null,"b":[null]}'), result("c1", '{"x":null}')],
        "a list of arguments": [user("a"), call("c1", arguments="[1]"), result("c1")],
        "null for arguments": [user("a"), call("c1", arguments="null"), result("c1")],
        "an object for content": [{"role": "user", "content": {"a": 1}}, user("b")],
        "two signed out of order": [user("a"), signed({"function_call": "c2"}), {"role": "assistant", "tool_calls": [call("c1")["tool_calls"][0], call("c2")["tool_calls"][0]]}, result("c2"), result("c1"), user("b")],
    }
    for name, value in messages.items():
        add(f"messages with {name}", both, {"messages": value})
    files = "https://generativelanguage.googleapis.com"
    for url in (
        "https://e.com/a.JPG?x=.gif", "https://e.com/a", "https://e.com/a.tar.gz", "https://e.com/a.jpg.gz", "https://e.com/.png", "https://e.com/a.m3u8",
        "https://e.com/a.svgz", "https://e.com/a.jfif", "https://e.com/a.", "http://e.com", f"{files}/v1beta/files/ab-1", f"{files}/v1zzz/x/files/a", "gs://b/a.png",
        "a.png", "https://e.com/a.png;v=1", "https://e.com/a.b/c", "https://e.com/a.docx", "https://e.com/\u00e9.webp",
    ):
        add(f"image {url}", "gemini", {"messages": [{"role": "user", "content": [{"type": "image_url", "image_url": {"url": url}}]}]})
    return cases


def picture(size, color, kind, mode="RGB", **options):
    out = io.BytesIO()
    Image.new(mode, size, color).save(out, kind, **options)
    return out.getvalue()


def inline(data, mime="image/png", **more):
    return {"inlineData": {"mimeType": mime, "data": b64(data)}, **more}


hello = candidate({"text": "Hello"})


def piece(text, token=None, finish=None, usage=None):
    return candidate({"text": text}, finish=finish, usage=usage, **({"continuationToken": token} if token else {}))


def gemini_scripts():
    def answer(*events, close=False):
        return [START, *respond(event(*events), close=close)]

    def ask(id):
        return {"functionCall": {"id": id, "name": "lookup", "args": {}}}

    source = {"groundingChunks": [{"web": {"uri": "https://a"}}]}
    yield "a bad picture with a checkpoint", METRICS, answer(candidate({"text": "a"}, inline(b"junk"), {"text": "b"}, continuationToken=TOKEN))
    yield "a bad picture, a source and more", {}, answer(candidate({"text": "a"}, inline(b"junk"), {"text": "b"}, groundingMetadata=source), hello)
    yield "a source, then a bad picture and more", {}, answer(candidate({"text": "a"}, groundingMetadata=source), candidate(inline(b"junk"), {"text": "b"}), hello)
    yield "an error before a checkpoint in one piece", METRICS, answer(hello, google_error(500, "INTERNAL"), piece("b", TOKEN, usage=USAGE))
    yield "an error after a checkpoint in one piece", {}, [*answer(piece("a", TOKEN), google_error(500, "INTERNAL"), piece("b", None, "STOP")), *respond(event(piece("c", None, "STOP")), request=1)]
    for name, error in {"a negative code": {"code": -1}, "a fractional code": {"code": 400.5}, "a code of 302": {"code": 302}}.items():
        yield f"an error of {name}", {}, answer({"error": error})
    for name, value in {"list": [], "number": 5, "text": "x", "null": None, "text of an error": "error", "list of an error": ["error"], "flag": True}.items():
        yield f"an event that is a {name}", {}, answer(value, hello)
    yield "a call with repeated keys", LOOKUP, [START, *respond('data: {"candidates":[{"content":{"parts":[{"functionCall":{"id":"c","name":"lookup","args":{"a":1,"a":2}}}]}}]}\n\n')]
    yield "text and a call in one part", LOOKUP, answer(candidate({"text": "x", **ask("c1"), "thoughtSignature": b64(b"s")}))
    yield "a jpeg", {}, answer(candidate(inline(picture((8, 8), (128, 128, 128), "JPEG"), "image/jpeg")))
    yield "a cut png", {}, answer(candidate(inline(PNG[:40])))
    broken = {"inlineData": {"mimeType": "image/png", "data": "a"}}
    yield "text, and data that is not base64", {}, answer(candidate({"text": "a"}, broken))
    yield "text, and a signature that is not base64", {}, answer(candidate({"text": "a"}, {"text": "b", "thoughtSignature": "a"}))
    yield "text that is a number", {}, answer(candidate({"text": "a"}, {"text": 5}))
    yield "a null part", {}, answer(candidate({"text": "a"}, None))
    yield "a thought by another name", {}, answer(candidate({"text": "a", "thought": "yes"}, {"text": "b", "thought": 0}))
    yield "arguments that are a list", LOOKUP, answer(candidate({"text": "a"}, {"functionCall": {"id": "c", "name": "lookup", "args": [1]}}))
    yield "calls over a continuation", LOOKUP, [*answer(candidate(ask("c1"), finish="CONTINUATION", continuationToken=TOKEN), close=True), *respond(event(candidate(ask("c2"), finish="STOP")), request=1)]
    yield "an error that is no object", {}, [START, *refuse(400, "5")]
    bad = {**START, "context": {"messages": [user("Hi"), call("c1", arguments="{")]}}
    yield "a context that cannot be converted, then an interruption", METRICS, [bad, STOP]
    yield "a request that cannot be made, then an interruption", {**METRICS, "settings": {"unknown_field": 1}}, [START, STOP]
    yield "a refusal, then an interruption", METRICS, [START, *refuse(400, google_error(400, "X")), STOP]
    yield "an interruption while waiting to ask again", METRICS, [START, {"op": "fail", "request": 0}, STOP, {"op": "sleep", "secs": 1.1}, START, *respond(event(hello), request=1)]


def interactions_scripts():
    start, said, completed = g.step_start, g.said, g.completed

    def ask(*deltas):
        return [START, *respond(named(start(0, type="function_call", id="c1", name="lookup", arguments={}), *[g.step_delta(0, type="arguments_delta", arguments=d) for d in deltas], g.step_stop(0), completed()))]

    yield "a repeated argument", LOOKUP, ask('{"a":1,', '"a":2}')
    yield "a list of arguments", LOOKUP, ask("[1]")
    events = {
        "an empty object": {}, "a list": [], "no index": {"event_type": "step.start", "step": {"type": "model_output"}}, "no step": {"event_type": "step.start", "index": 0},
        "a null error": {"event_type": "error", "error": None}, "a null type": {"event_type": None}, "an unknown type": {"event_type": "x"},
        "only an error": {"error": {"message": "x"}}, "no type": {"index": 0},
    }
    for name, value in events.items():
        yield f"an event with {name}", {}, [START, *respond(event(value, *said("b", 1), completed()))]
    bad = {**START, "context": {"messages": [user("Hi"), call("c1", arguments="{")]}}
    yield "a context that cannot be converted, then an interruption", METRICS, [bad, STOP]
    yield "a request that cannot be made, then an interruption", {**METRICS, "settings": {"unknown_field": 1}}, [START, STOP]
    yield "a refusal, then an interruption", METRICS, [START, *refuse(400, google_error(400, "X")), STOP]
    yield "an error that is null", {}, [START, *refuse(400, "null")]
    yield "an error that is a list", {}, [START, *refuse(400, "[1]")]
    for status in (201, 302):
        yield f"status {status}", {}, [START, {"op": "head", "request": 0, "status": status}, *respond(named(*said("a"), completed()))[1:]]
    for kind in ("text/html", "Text/Event-Stream; charset=utf-8"):
        yield f"an answer of {kind}", {}, [START, {"op": "head", "request": 0, "headers": {"content-type": kind}}, *respond(named(*said("a"), completed()))[1:]]
    yield "an answer of no type", {}, [START, {"op": "head", "request": 0, "headers": {}}, *respond(named(*said("a"), completed()))[1:]]


def image_cases():
    def answer(request, *parts):
        return {"op": "answer", "request": request, "body": {"candidates": [{"content": {"parts": list(parts)}}]}}

    image = inline(PNG)
    prompt = {"op": "send", "frame": "text"}
    refusal = {"op": "answer", "request": 0, "status": 400, "body": google_error(400, "X")}
    return [
        {"name": "text of the model and of speech", "steps": [{"op": "send", "frame": "llm_text"}, answer(0, image), {"op": "send", "frame": "tts_text"}, answer(1, image)]},
        {"name": "an interruption before the answer", "steps": [prompt, STOP, prompt, answer(1, image)]},
        {"name": "an interruption between images", "settings": {"number_of_images": 2}, "steps": [prompt, answer(0, image), STOP, answer(1, image)]},
        {"name": "an interruption after a refusal", "steps": [prompt, refusal, STOP, STOP]},
        {"name": "an interruption without a prompt", "steps": [STOP]},
        {"name": "a prompt after a refusal", "steps": [prompt, refusal, prompt, answer(1, image)]},
        {"name": "only the first time counts", "only_initial": True, "steps": [prompt, answer(0, image), prompt, answer(1, image)]},
        {"name": "the time of a refusal counts", "only_initial": True, "steps": [prompt, refusal, prompt, answer(1, image)]},
        {"name": "a cancellation", "steps": [prompt, {"op": "send", "frame": "cancel"}]},
        {"name": "two prompts at once", "steps": [prompt, prompt, answer(0, image), answer(1, image)]},
        {"name": "no model", "settings": {"model": None}, "steps": [prompt, STOP]},
        {"name": "no images", "settings": {"number_of_images": 0}, "steps": [prompt, STOP]},
        {"name": "a model that leaves the path", "settings": {"model": "../x"}, "steps": [prompt, STOP]},
        {"name": "an empty size", "settings": {"image_size": "", "aspect_ratio": ""}, "steps": [prompt]},
        {"name": "a bad picture", "steps": [prompt, answer(0, inline(b"junk"))]},
        {"name": "a picture that is not base64", "steps": [prompt, answer(0, {"inlineData": {"mimeType": "image/png", "data": "a"}})]},
        {"name": "a list for an answer", "steps": [prompt, {"op": "answer", "request": 0, "body": []}]},
    ]


async def record_image(case):
    frames = {
        "text": lambda: F.TextFrame("a red square"), "llm_text": lambda: F.LLMTextFrame("red"), "tts_text": lambda: F.TTSTextFrame("blue", aggregated_by="word"),
        "interruption": F.InterruptionFrame, "cancel": F.CancelFrame,
    }
    async with g.Server() as server:
        settings = g.GoogleImageGenService.Settings(**case.get("settings", {}))
        service = g.GoogleImageGenService(api_key="key-1", settings=settings, http_options={"base_url": server.url}, name="image")
        down, up = [], []
        service._next, service._prev = h.Recorder(down), h.Recorder(up)
        await g.setup(service, True)
        if case.get("only_initial"):
            service._setup.report_only_initial_ttfb = True
        await service.queue_frame(F.StartFrame())
        await g.settle()
        down.clear(), up.clear()
        record = []
        for step in case["steps"]:
            if step["op"] == "send":
                await service.queue_frame(frames[step["frame"]]())
            elif step["request"] < len(server.exchanges):
                x = server.exchanges[step["request"]]
                x.head(step.get("status", 200), g.JSON)
                x.chunk(json.dumps(step["body"]).encode())
                x.close()
            await g.settle()
            await g.settle()
            record.append({"step": step, "down": list(down), "up": list(up), "requests": len(server.exchanges)})
            down.clear(), up.clear()
        out = {k: v for k, v in case.items() if k != "steps"}
        await service.cleanup()
        return compact({**out, "record": record})


def compact(case):
    """The case without what its reader assumes."""
    for r in case["record"]:
        for key, usual in (("down", []), ("up", []), ("usable", True)):
            if r.get(key) == usual:
                del r[key]
    if "bodies" in case and len(case["bodies"]) < 2:
        del case["bodies"]
    return case


async def main(out):
    logger.remove()
    requests = []
    for case in request_cases():
        got = await g.record_request({"settings": {}, "context": HELLO, "options": {}, **case})
        want = {"error": got["error"][0].split("\n")} if "error" in got else {"body": got["body"]}
        if " model " in case["name"] and "body" in want:
            want = {"url": got["url"], "method": got["method"]}
        requests.append({**case, "request": want})
    scripts = []
    for kind, cases in (("gemini", gemini_scripts()), ("interactions", interactions_scripts())):
        for name, options, steps in cases:
            scripts.append(compact(await g.run_script({"name": f"{kind}: {name}", "service": kind, **options, "steps": steps})))
    images = [await record_image(case) for case in image_cases()]
    for name, cases in (("requests", requests), ("scripts", scripts), ("images", images)):
        lines = g.pooled(cases)
        pathlib.Path(out, f"verify_{name}.json").write_text("[\n" + ",\n".join(lines) + "\n]\n")
        print(name, len(cases))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
