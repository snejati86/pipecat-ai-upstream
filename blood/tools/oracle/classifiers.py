"""Record what upstream's classifiers do, as expected values for pipecat/classifiers/oracle_tests.blood.

Run with a Python that has upstream Pipecat installed, with httpx, h2 and google-genai:

    python tools/oracle/classifiers.py

Nothing leaves the machine: every client gets a transport that records its requests and plays back scripted
responses. Waits are recorded instead of slept, and random parts of them are left out.
"""

import asyncio
import base64
import hashlib
import json
import random
import re
import uuid
from pathlib import Path
from types import SimpleNamespace

import httpx
import numpy as np

from pipecat.classifiers.base_classifier import (
    ChoiceQuestion,
    ChoiceResult,
    ClassifierAudio,
    ClassifierError,
    ClassifierFile,
    ClassifierImage,
    ScoreQuestion,
    ScoreResult,
    YesNoQuestion,
    YesNoResult,
)
from pipecat.classifiers.cloudflare.clef.classifier import ClefClassifier
from pipecat.classifiers.google.decisions.classifier import GoogleDecisionsClassifier
from pipecat.classifiers.hume.audio_decisions.classifier import HumeAudioClassifier
from pipecat.classifiers.llm.classifier import LLMClassifier
from pipecat.classifiers.nvidia.nemotron_decision import client as nemotron
from pipecat.classifiers.nvidia.nemotron_decision.classifier import NemotronDecisionClassifier
from pipecat.classifiers.openai.decisions.classifier import OpenAIDecisionsClassifier
from pipecat.classifiers.tone import model as tone_model
from pipecat.classifiers.tone.classifier import PipecatToneClassifier
from pipecat.classifiers.typesafe.jev.classifier import JevClassifier
from pipecat.classifiers.voice import model as voice_model
from pipecat.classifiers.voice.classifier import PipecatVoiceClassifier
from pipecat.classifiers.zoom.decisions import client as zoom
from pipecat.classifiers.zoom.decisions.classifier import ZoomDecisionsClassifier

OUT = Path(__file__).resolve().parents[2] / "testdata" / "classifiers"
RealClient = httpx.AsyncClient
real_sleep = asyncio.sleep

MASK = (1 << 64) - 1


class SplitMix:
    """The generator behind Blood's `std.rand.seeded`, for the same UUIDs."""

    def __init__(self, seed):
        self.state = seed

    def next(self):
        self.state = (self.state + 0x9E3779B97F4A7C15) & MASK
        z = self.state
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK
        return z ^ (z >> 31)

    def uuid4(self):
        value = self.next().to_bytes(8, "big") + self.next().to_bytes(8, "big")
        return uuid.UUID(bytes=value, version=4)


PROVIDERS = {
    "openai": lambda **k: OpenAIDecisionsClassifier(api_key="key", **k),
    "zoom": lambda **k: ZoomDecisionsClassifier(api_key="key", **k),
    "nemotron": lambda **k: NemotronDecisionClassifier(api_key="key", **k),
    "hume": lambda **k: HumeAudioClassifier(api_key="key", **k),
    "clef": lambda **k: ClefClassifier(account_id="acct", api_key="key", **k),
    "jev": lambda **k: JevClassifier(api_key="key", **k),
    "google": lambda **k: GoogleDecisionsClassifier(api_key="key", **k),
}

HEADERS = (
    "authorization",
    "content-type",
    "x-hume-api-key",
    "x-goog-api-key",
    "x-zm-trackingid",
    "typesafe-danger-zone-images",
)


def question(q):
    kind, spec = next(iter(q.items()))
    return {"yes_no": YesNoQuestion, "choice": ChoiceQuestion, "score": ScoreQuestion}[kind](**spec)


def classifier_input(i):
    kind = i["kind"]
    if kind == "image":
        return ClassifierImage(data=base64.b64decode(i["data"]), content_type=i["type"])
    if kind == "silence":
        return ClassifierAudio(audio=bytes(2 * i["samples"]), sample_rate=i["rate"])
    if "url" in i:
        return ClassifierFile(content_type=i["type"], url=i["url"])
    return ClassifierFile(content_type=i["type"], data=base64.b64decode(i["data"]))


def number(x):
    """A float as text, since JSON has no infinities."""
    return repr(float(x))


def result_of(r):
    if isinstance(r, YesNoResult):
        return {"yes": number(r.probability)}
    if isinstance(r, ChoiceResult):
        return {
            "choice": r.choice,
            "probabilities": {k: number(v) for k, v in r.probabilities.items()},
            "confidence": number(r.confidence),
        }
    assert isinstance(r, ScoreResult)
    return {
        "score": number(r.score),
        "levels": [number(level.probability) for level in r.levels],
        "confidence": number(r.confidence),
    }


def body_of(request):
    content = request.content
    kind = request.headers.get("content-type", "")
    found = re.search(r"boundary=(\S+)", kind)
    if not found:
        return content.decode()
    # The WAV is known by its digest, and the boundary is random.
    text = content.replace(found.group(1).encode(), b"BOUNDARY")
    start, end = text.index(b"RIFF"), text.rindex(b"\r\n--BOUNDARY--")
    digest = hashlib.sha256(text[start:end]).hexdigest()
    return (text[:start] + digest.encode() + text[end:]).decode()


def request_of(request):
    headers = {k: request.headers[k] for k in HEADERS if k in request.headers}
    if "boundary=" in headers.get("content-type", ""):
        headers["content-type"] = "multipart/form-data; boundary=BOUNDARY"
    if not request.content:
        # google-genai describes the body of its GET, which has none.
        headers.pop("content-type", None)
    return {
        "method": request.method,
        "url": str(request.url),
        "headers": headers,
        "body": body_of(request),
    }


class Clock:
    """Time that passes only in recorded waits."""

    def __init__(self):
        self.now = 0.0
        self.waits = []

    async def sleep(self, secs):
        if secs > 0:
            self.waits.append(round(secs, 6))
        self.now += secs
        await real_sleep(0)


async def play(case, *, requests):
    """Run one case. Fills in what upstream sent, waited for and answered."""
    seen = []
    script = [dict(step) for step in case["steps"]]
    clock = Clock()

    async def handler(request):
        await request.aread()
        seen.append(request)
        step = script.pop(0) if len(script) > 1 else script[0]
        if "lost" in step:
            kind = {"timeout": httpx.ReadTimeout, "connect": httpx.ConnectError, "read": httpx.ReadError}
            raise kind[step["lost"]](step.get("message", ""), request=request)
        return httpx.Response(
            step["status"],
            headers=step.get("headers", {}),
            content=bytes.fromhex(step["hex"]) if "hex" in step else step.get("body", "").encode(),
        )

    def client(**kwargs):
        kwargs.pop("http2", None)
        return RealClient(transport=httpx.MockTransport(handler), **kwargs)

    ids = SplitMix(7)
    saved = (httpx.AsyncClient, asyncio.sleep, uuid.uuid4, random.random, random.uniform)
    httpx.AsyncClient = client
    try:
        c = PROVIDERS[case["provider"]](**case.get("config", {}))
        if "max_retries" in case:
            c.client._max_retries = case["max_retries"]
        uuid.uuid4 = ids.uuid4
        random.random = lambda: 0.0
        random.uniform = lambda a, b: a
        asyncio.sleep = clock.sleep
        zoom.time = nemotron.time = SimpleNamespace(monotonic=lambda: clock.now)
        out = {}
        try:
            if case.get("connect"):
                await c.client.connect()
                out["connected"] = True
            else:
                results = await c.ask(
                    case["state"],
                    {name: question(q) for name, q in case["questions"].items()},
                    inputs=[classifier_input(i) for i in case.get("inputs", [])],
                )
                out["answers"] = {name: result_of(r) for name, r in results.items()}
        except ClassifierError as e:
            out["error"] = str(e).replace(str(c), type(c).__name__)
        except Exception as e:  # an error upstream doesn't handle
            out["escaped"] = type(e).__name__
        if not case.get("connect"):
            u = c.client.usage
            out["usage"] = [
                u.input_tokens,
                getattr(u, "output_tokens", 0),
                getattr(u, "cached_input_tokens", 0),
            ]
    finally:
        (httpx.AsyncClient, asyncio.sleep, uuid.uuid4, random.random, random.uniform) = saved
    out["tries"] = len(seen)
    if clock.waits:
        out["waits"] = clock.waits
    if requests:
        out["requests"] = [request_of(r) for r in seen]
    return {**case, "want": out}


YES = {"yes_no": {"instructions": "Is it?"}}
PICK = {"choice": {"instructions": "Which?", "options": {"a": None, "b": "the b"}}}
RATE = {"score": {"instructions": "How much?", "levels": ["low", "mid", "high"]}}
LABELS = {"Y": {"q": YES}, "P": {"q": PICK}, "R": {"q": RATE}, "I": {"it's": PICK}}
PNG = base64.b64encode(b"\x89PNG\r\n\x1a\nxyz").decode()
JPEG = base64.b64encode(b"\xff\xd8\xff\xe0abc").decode()
WEBP = base64.b64encode(b"RIFF\0\0\0\0WEBPabc").decode()
SILENCE = {"kind": "silence", "samples": 16000, "rate": 16000}

LISTED = ("openai", "zoom")


def wrap(provider, answers, usage=None):
    """A reply with these answers, as the provider writes one."""
    if provider in LISTED:
        body = {"answers": [{"name": k, **v} if isinstance(v, dict) else v for k, v in answers.items()]}
    else:
        body = {"answers": answers}
    if usage is not None:
        body["received" if provider == "hume" else "usage"] = usage
    return {"result": body} if provider == "clef" else body


def ok(body):
    return {"status": 200, "headers": {"Content-Type": "application/json"}, "body": compact(body)}


def compact(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def failure(status, body=None, **headers):
    text = body if isinstance(body, str) else "" if body is None else compact(body)
    kind = {} if isinstance(body, str) or body is None else {"Content-Type": "application/json"}
    return {"status": status, "headers": {**kind, **headers}, "body": text}


def answer(provider, kind):
    yes = "probability" if provider in LISTED else "noul"
    if kind == "yes":
        return {yes: 0.75, "type": "predicate" if provider in LISTED else "noul"}
    keys = {"a": 0.25, "b": 0.75} if kind == "pick" else {"0": 0.1, "1": 0.2, "2": 0.7}
    given = (
        [{"value": k, "probability": v} for k, v in keys.items()] if provider in LISTED else keys
    )
    if kind == "pick":
        return {"type": "choice", "choice": "b", "probabilities": given, "confidence": 0.8}
    return {"type": "score", "score": 1.6, "probabilities": given, "confidence": 0.65}


def generated(kind, n):
    """A question with `n` options or levels, or `n` questions."""
    names = [str(i) for i in range(n)]
    if kind == "options":
        return {"q": {"choice": {"instructions": "?", "options": dict.fromkeys(names)}}}
    if kind == "levels":
        return {"q": {"score": {"instructions": "?", "levels": names}}}
    return {name: YES for name in names}


def inputs_for(provider):
    return [SILENCE] if provider == "hume" else []


def request_cases(provider):
    """What a request looks like for all kinds of questions, states and inputs."""
    structured = {
        "rules": ["é", {"n": 1.50, "big": 1e22, "none": None, "deep": [[], {}, [True, False]]}],
        "quote": 'a "b" \\ \n\t\u007f\u2028😀',
    }
    kinds = {
        "plain": {"q": YES, "r": PICK, "s": RATE},
        "yes": {"q": {"yes_no": {"instructions": "x", "yes": "sure"}}},
        "no": {"q": {"yes_no": {"instructions": "x", "no": ["never", 1]}}},
        "both": {"é q": {"yes_no": {"instructions": structured, "yes": {"k": "v"}, "no": ""}}},
        "structured": {
            "p": {"choice": {"instructions": ["pick"], "options": {"x y": {"d": 1}, "é": "e", "z": None}}},
            "s": {"score": {"instructions": "?", "levels": [{"l": 0}, "one", ["two"]]}},
        },
    }
    replies = {"yes_no": "yes", "choice": "pick", "score": "rate"}
    out = []

    def add(state, questions, inputs, **more):
        body = {}
        for name, q in questions.items():
            kind = next(iter(q))
            a = dict(answer(provider, replies[kind]))
            if kind == "choice":
                a["choice"] = list(q["choice"]["options"])[-1]
            body[name] = a
        out.append(
            {
                "provider": provider,
                "state": state,
                "questions": questions,
                "inputs": inputs_for(provider) + inputs,
                "steps": [ok(wrap(provider, body))],
                **more,
            }
        )

    for questions in kinds.values():
        add("some état", questions, [])
    for state in ("", {}, [], {"user": "hé", "n": [1, 2.0, {"a": {}}]}, ["x"], structured):
        add(state, {"q": YES}, [])
    images = [{"kind": "image", "type": t, "data": d} for t, d in (("image/png", PNG), ("image/jpeg", JPEG))]
    if provider not in ("hume", "nemotron"):
        add({"a": 1}, {"q": YES, "r": PICK}, images)
        add("look", {"q": YES}, [{"kind": "image", "type": "image/webp", "data": WEBP}])
        add("many", {"q": YES}, images * 3)
    if provider == "google":
        files = [
            {"kind": "file", "type": "application/pdf", "data": PNG},
            {"kind": "file", "type": "video/mp4", "url": "https://x/y.mp4"},
            {"kind": "silence", "samples": 40, "rate": 16000},
        ]
        add("read", {"q": YES}, images + files)
    config = {"timeout": 3.0}
    if provider not in ("hume",):
        config["model"] = "other/m-1"
    if provider in ("openai", "nemotron", "jev", "hume"):
        config["base_url"] = "https://local.test/base/"
    add("x", {"q": YES}, [], config=config)
    for kind, n in [("options", 255), ("options", 256), ("options", 257), ("levels", 10), ("levels", 11), ("levels", 257),
                    ("many", 10), ("many", 11), ("many", 257)] + ([("many", 513)] if provider == "nemotron" else []):  # fmt: skip
        # The replies answer nothing, so what isn't refused fails for its missing answers.
        add("x", generated(kind, n), [], brief=True, generated=[kind, n])
        out[-1]["steps"] = [ok(wrap(provider, {}))]
    return out


def refused_inputs(provider):
    image = {"kind": "image", "type": "image/png", "data": PNG}
    pdf = {"kind": "file", "type": "application/pdf", "data": PNG}
    odd = {"kind": "file", "type": "text/plain", "data": PNG}
    sets = [[image], [pdf], [odd], [SILENCE, SILENCE], [], [{**SILENCE, "samples": 15999}], [{**SILENCE, "samples": 160}]]
    sets += [[{"kind": "silence", "samples": 8000 * 301, "rate": 8000}], [SILENCE], [{**SILENCE, "samples": 0}]]
    return [
        {
            "provider": provider,
            "state": "x",
            "questions": {"q": YES},
            "inputs": inputs,
            "steps": [ok(wrap(provider, {"q": answer(provider, "yes")}))],
        }
        for inputs in sets
    ]


def reply_cases(provider):
    """What becomes of odd replies."""
    yes = "probability" if provider in LISTED else "noul"
    out = []

    def add(questions, body, raw=None):
        step = ok(body) if raw is None else {**ok({}), "body": raw}
        out.append(
            {
                "provider": provider,
                "state": "x",
                "questions": questions,
                "inputs": inputs_for(provider),
                "steps": [step],
            }
        )

    def keyed(d):
        return [{"value": k, "probability": v} for k, v in d.items()] if provider in LISTED else d

    texts = ["0.3", " 1_0.5 ", "nan", "-Infinity", "+inf", "1e3", ".5", "5.", "", "x", "1__0", "_1", "0x10", "1e", "--1"]
    for v in [0, 1, True, False, None, [], [0.5], {}, 1.5, -2, 1e300, *texts]:
        add({"q": YES}, wrap(provider, {"q": {yes: v}}))
        add({"q": PICK}, wrap(provider, {"q": {"choice": "a", "probabilities": keyed({"a": v}), "confidence": 0.5}}))
    for a in [
        {"choice": "c"}, {"choice": 1}, {"choice": None}, {}, {"choice": True}, {"choice": ["a"]}, {"choice": {"a": "é'"}},
        {"choice": "a"}, {"choice": "a", "confidence": "x"}, {"choice": "a", "confidence": 0.5},
        {"choice": "a", "confidence": 0.5, "probabilities": None}, {"choice": "a", "confidence": 0.5, "probabilities": []},
        {"choice": "a", "confidence": 0.5, "probabilities": [1]}, {"choice": "a", "confidence": 0.5, "probabilities": "z"},
        {"choice": "a", "confidence": 0.5, "probabilities": 3}, {"choice": "a", "confidence": 0.5, "probabilities": 0},
        {"choice": "a", "confidence": 0.5, "probabilities": {"a": 0.4, "z": "no"}},
        {"choice": "b", "confidence": 0.5, "probabilities": [{"value": "a", "probability": 0.3}, {"value": "b"}]},
        {"choice": "b", "confidence": 0.5, "probabilities": [{"value": "b", "probability": 0.3}, {"value": "b", "probability": 0.4}, {"probability": 1}]},
        {"type": "refusal", "choice": "a"}, {"type": "other", "choice": "a", "confidence": 1}, {"type": "choice", "choice": "a", "confidence": 1},
    ]:
        add({"it's": PICK}, wrap(provider, {"it's": a}))
    for a in [
        {}, {"score": 1}, {"score": 1, "confidence": 0.5}, {"score": "1.5", "confidence": 1, "probabilities": keyed({"0": 0.5, "2": 0.5})},
        {"score": 1, "confidence": 0.5, "probabilities": [{"value": 0, "probability": 0.5}, {"value": 1, "probability": 0.2}]},
        {"score": 1, "confidence": 0.5, "probabilities": keyed({"1": "bad"})},
    ]:
        add({"q": RATE}, wrap(provider, {"q": a}))
    add({"q": YES, "r": PICK}, wrap(provider, {"q": answer(provider, "yes")}))
    add({"q": YES, "r": PICK, "s": RATE}, wrap(provider, {"z": answer(provider, "yes")}))
    good = {"q": answer(provider, "yes")}
    for a in [None, 3, "x", []]:
        add({"q": YES}, wrap(provider, {"q": a}))
    for body in [{}, [], 3, None, "x", {"answers": None}, {"answers": "x"}, {"answers": 0}, {"result": {}}, {"result": []},
                 {"answers": [{"name": 1}, {"name": "q", yes: 0.1}, {"name": "q", yes: 0.9}]},
                 {"prompt_feedback": {"block_reason": "safety"}},
                 {"prompt_feedback": {"block_reason": "other", "block_reason_message": "not that"}}]:
        add({"q": YES}, body)
    for raw in ["", "nope", '{"a":', "\ufeff{}"]:
        add({"q": YES}, None, raw)
    names = {
        "zoom": ("input_units", "output_units"),
        "google": ("total_input_tokens", "total_output_tokens"),
    }.get(provider, ("input_tokens", "output_tokens"))
    counts = [None, 7, 7.0, 7.5, "7", "7.0", "x", True, False, -3, [], 0]
    for v in counts:
        add({"q": YES}, wrap(provider, good, {names[0]: v}))
        add({"q": YES}, wrap(provider, good, {names[0]: 5, names[1]: v}))
    for u in [None, [], "x", {}, {names[0]: 3, "details": {"cached_input_tokens": 2}}, {names[0]: 3, "details": {"cached_input_tokens": 0}}, {names[0]: 3, "details": 4}]:
        add({"q": YES}, wrap(provider, good, u))
    # Tokens count even when the answers are no good.
    add({"q": YES, "missing": YES}, wrap(provider, good, {names[0]: 11, names[1]: 4}))
    add({"q": YES}, wrap(provider, {"q": {}}, {names[0]: 11, names[1]: 4}))
    return out


def failure_cases(provider):
    """What becomes of errors, for a question and for the connection made early."""
    good = ok(wrap(provider, {"q": answer(provider, "yes")}))
    bodies = [
        None, "oops", [], 3, {}, {"error": "why"}, {"error": {"message": "the reason "}}, {"error": {"message": None}}, {"error": {"message": {"a": "é"}}},
        {"message": "top"}, {"message": ["m", 1]}, {"detail": "lost"}, {"detail": {"message": "deep"}}, {"detail": [{"loc": "é"}]},
        {"code": "E1", "message": "m", "param": "p"}, {"code": 0, "param": 7}, {"errors": [{"message": "one"}, {"message": 2}, {}, 3]}, {"errors": "x"}, {"errors": None},
    ]
    scripts = [[failure(400, b)] for b in bodies]
    scripts += [[failure(s, {"message": "m", "error": {"message": "e"}})] for s in (201, 204, 302, 401, 403, 404, 408, 409, 422, 429, 500, 501, 502, 503, 504, 529)]
    scripts += [[failure(s, {"message": "m"}), good] for s in (408, 409, 429, 500, 503, 529)]
    scripts += [[failure(429, None, **{"Retry-After": v}), good] for v in ("1", "0", "-1", "0.1", "1.75", "2.0", "2.5", "11", "1000000", "soon", " 1 ", "nan", "inf")]
    scripts += [[failure(429, None, **{"retry-after-ms": v, "retry-after": "1"}), good] for v in ("700", "0", "-1", "x")]
    scripts += [[failure(429, None, **{"Retry-After": "5"}), failure(429, None, **{"Retry-After": "4"}), failure(429, None, **{"Retry-After": "3"}), good]]
    scripts += [[{"lost": "timeout"}], [{"lost": "connect", "message": "it's gone"}], [{"lost": "read", "message": ""}]]
    scripts += [[failure(429), {"lost": "connect", "message": "x"}]]
    out = []
    for steps in scripts:
        case = {"provider": provider, "state": "x", "questions": {"q": YES}, "inputs": inputs_for(provider), "steps": steps}
        out.append(case)
        connect = [{**s, "body": "{}"} if s is good else s for s in steps]
        out.append({"provider": provider, "connect": True, "steps": connect})
    out.append({"provider": provider, "state": "x", "questions": {"q": YES}, "inputs": inputs_for(provider), "steps": [failure(429)], "max_retries": 0})
    return [c for c in out if not (provider == "google" and ("max_retries" in c or infinite_wait(c)))]


def infinite_wait(case):
    """google-genai would sleep past any limit, which the recording can't."""
    waits = [s.get("headers", {}).get("Retry-After", "") for s in case["steps"]]
    return any(w in ("inf", "nan", "11", "1000000", "5") for w in waits)


async def record(name, cases, *, requests=False):
    """Record cases by provider."""
    done = {}
    for case in cases:
        played = await play(case, requests=requests and not case.get("brief"))
        done.setdefault(case["provider"], []).append(brief(played))
    parts = [f"{json.dumps(p)}:{rows(cases)}" for p, cases in done.items()]
    (OUT / f"{name}.json").write_text("{" + ",\n".join(parts) + "}\n")


def brief(case):
    """Leave out of a recorded case what the reader fills in."""
    case = {k: v for k, v in case.items() if k != "brief" and not (k == "questions" and "generated" in case)}
    if case.get("state") == "x":
        del case["state"]
    label = next((k for k, q in LABELS.items() if case.get("questions") == q), None)
    if label:
        case["questions"] = label
    if case.get("inputs") == inputs_for(case["provider"]):
        del case["inputs"]
    steps = []
    for s in case["steps"]:
        if "hex" in s:
            s = [s["hex"], s["status"], s["headers"], "hex"]
        elif s.get("headers") == {"Content-Type": "application/json"}:
            s = [s["body"]] if s["status"] == 200 else [s["body"], s["status"]]
        elif "status" in s:
            s = [s["body"], s["status"], s["headers"]]
        steps.append(s)
    case["steps"] = steps
    del case["provider"]
    want = case["want"]
    if want.get("tries") == 1:
        del want["tries"]
    if want.get("usage") == [0, 0, 0]:
        del want["usage"]
    return case


def rows(values):
    return "[\n" + ",\n".join(json.dumps(v, separators=(",", ":")) for v in values) + "\n]"


def write(name, values):
    (OUT / f"{name}.json").write_text(rows(values) + "\n")


class FakeLLM:
    """Gives one reply, and keeps what it was asked."""

    class settings:
        model = "gpt-4.1"

    def __init__(self, reply):
        self.reply = reply

    def __str__(self):
        return "LLM"

    async def run_inference(self, context, **kwargs):
        self.messages, self.kwargs = context.messages, kwargs
        return self.reply


async def record_llm():
    cases = []
    prompts = [c for c in request_cases("jev") if not c.get("brief") and "config" not in c]
    replies = [
        '{"q": {"probability": 0.5}}', '{"probability": 0.5}', '```json\n{"probability": 0.5}\n```', 'Sure: {"q": {"probability": 2}} ok?',
        '```{"q": {"probability": -1}}``` {"q": {"probability": 1}}', '```json {"probability": 0.1}', "no", "", None, "{", "}{", '{"q": 3}', '{"q": {}}',
        '{"q": {"probability": "0.25"}}', '{"q": {"probability": "x"}}', '{"q": {"probability": null}}', "[]", '[{"probability": 0.3}]', '{"q": {"probability": "nan"}}',
        '```\n\n``` {"q": {"probability": 0.4}}', '``````{"probability": 0.4}', "it's {'q': 1}",
    ]
    for r in replies:
        cases.append(({"q": YES}, r))
    for a in [{"choice": "a"}, {"choice": "c"}, {"choice": "b", "probabilities": {"a": 0.2, "b": 7}}, {"choice": "b", "probabilities": [1]}, {"choice": "a", "probabilities": {"a": "x", "b": None}}, {}]:
        cases.append(({"q": PICK}, json.dumps(a)))
    for a in [{"probabilities": {"0": 0.2, "1": 0.2, "2": 0.4}}, {"probabilities": {}}, {"probabilities": None}, {"probabilities": {"0": 1, "1": 3, "2": "1"}}, {"probabilities": {"2": 0.3}}, {}]:
        cases.append(({"q": RATE}, json.dumps(a)))
    cases.append(({"q": YES, "r": PICK, "s": RATE}, json.dumps({"q": {"probability": 0.9}, "r": {"choice": "a", "probabilities": {"a": 1}}, "s": {"probabilities": {"0": 1}}})))
    cases.append(({"q": YES, "r": PICK}, json.dumps({"q": {"probability": 0.9}})))
    out = []

    async def run(case, reply):
        llm = FakeLLM(reply)
        c = LLMClassifier(llm=llm)
        try:
            results = await c.ask(case["state"], {n: question(q) for n, q in case["questions"].items()}, inputs=[classifier_input(i) for i in case["inputs"]])
            want = {"answers": {n: result_of(r) for n, r in results.items()}}
        except ClassifierError as e:
            want = {"error": str(e)}
        return llm, want

    for case in prompts:
        llm, _ = await run(case, "")
        want = {"messages": llm.messages, "schema": llm.kwargs["response_schema"], "instructions": llm.kwargs["system_instruction"]}
        out.append({"state": case["state"], "questions": case["questions"], "inputs": case["inputs"], "want": want})
    for questions, reply in cases:
        case = {"state": "x", "questions": questions, "inputs": []}
        _, want = await run(case, reply)
        out.append({**case, "reply": reply, "want": want})
    write("llm", out)


async def record_local():
    """The voice and tone readers around a network that gives chosen values."""
    rng = random.Random(3)
    voice, tone = [], []
    heard = []

    class Session:
        def __init__(self, values):
            self.values = values

        def run(self, _, feeds):
            self.feeds = feeds
            return [np.asarray([v], dtype=np.float64) for v in self.values]

    def features(window, *, do_normalize):
        heard.append(window)
        return np.zeros((80, 800), dtype=np.float32)

    voice_model.compute_whisper_log_mel_features = features
    names = ["sad", "tone", "sarcasm", "laughter", "arousal", "upset", "speech_rate"]
    for samples in (12800, 12799, 16000, 32000, 64001, 128000, 128001):
        for _ in range(3):
            tones = [rng.random() for _ in range(4)]
            values = [tones if n == "tone" else rng.uniform(-1, 14) if n == "speech_rate" else rng.random() for n in names]
            pcm = np.array([(i * 7919) % 20011 - 9000 for i in range(samples)], dtype=np.int16)
            m = voice_model.PipecatVoiceReaderModel.__new__(voice_model.PipecatVoiceReaderModel)
            m._outputs, m._tones, m._sarcasm_threshold = names, ["positive", "neutral", "sad", "frustrated"], 0.066
            m._read_frames, m._session = [200, 400, 800], Session(values)
            c = PipecatVoiceClassifier()
            c._model = m
            case = {"samples": samples, "values": values}
            try:
                r = await c.ask({}, c.questions, inputs=[ClassifierAudio(audio=pcm.tobytes(), sample_rate=16000)])
                window = heard[-1]
                case["want"] = {
                    "frames": m._session.feeds["input_features"].shape[2],
                    "window": [number(window[i]) for i in (0, 1, 5000, 12799, 12800, 64000, 127999)],
                    "answers": {n: result_of(x) for n, x in r.items()},
                }
            except ClassifierError as e:
                case["want"] = {"error": str(e).replace(str(c), "PipecatVoiceClassifier")}
            voice.append(case)
    write("voice", voice)

    texts = []

    class Encoding:
        ids, attention_mask = [1], [1]

    class Tokenizer:
        def encode(self, text):
            texts.append(text)
            return Encoding()

    config = {
        "emotions": ["neutral", "happy", "angry", "sad"], "moves": ["asks", "answers", "other"], "intensities": ["low", "high"],
        "outputs": ["move", "emotion", "emotion_intensity", "sarcasm", "backchannel"],
        "calibration": {"emotion_temperature": 1.7, "move_temperature": 0.6, "sarcasm": {"a": 1.3, "b": -0.4}}, "sarcasm_tau_raw": 0.3,
    }
    plain = {**config, "calibration": None}
    states = ["Oh great.", "  spaced\u2003", "", {"user": "Oh great.", "assistant": "Forty minutes."}, {"user": "x", "assistant": "  "}, {"user": "x", "assistant": None},
              {"user": "x"}, {"assistant": "x"}, {"user": 1}, ["x"], {"user": "x", "assistant": 3}]
    for i, state in enumerate(states * 2):
        logits = [[rng.gauss(0, 3) for _ in range(n)] for n in (3, 4, 2, 2, 2)]
        if i == 3:
            logits[3] = [40.0, -40.0]
        m = tone_model.PipecatToneReaderModel.__new__(tone_model.PipecatToneReaderModel)
        m.config = config if i % 3 else plain
        cal = m.config["calibration"] or {}
        m._tokenizer, m._session = Tokenizer(), Session(logits)
        m._emotion_temperature, m._move_temperature = cal.get("emotion_temperature", 1.0), cal.get("move_temperature", 1.0)
        m._sarcasm_curve, m._sarcasm_threshold = cal.get("sarcasm"), 0.3
        c = PipecatToneClassifier()
        c._model, c._questions = m, c._model_questions(m)
        case = {"config": m.config, "state": state, "values": logits}
        try:
            r = await c.ask(state, c.questions)
            case["want"] = {"text": texts[-1], "answers": {n: result_of(x) for n, x in r.items()}}
        except ClassifierError as e:
            case["want"] = {"error": str(e).replace(str(c), "PipecatToneClassifier")}
        tone.append(case)
    write("tone", tone)


async def main():
    OUT.mkdir(parents=True, exist_ok=True)
    names = list(PROVIDERS)
    await record("requests", [c for p in names for c in request_cases(p)], requests=True)
    await record("inputs", [c for p in names for c in refused_inputs(p)])
    await record("replies", [c for p in names for c in reply_cases(p)])
    await record("failures", [c for p in names for c in failure_cases(p)], requests=False)
    await record("connects", [{"provider": p, "connect": True, "steps": [ok({})]} for p in names], requests=True)
    await record_llm()
    await record_local()


if __name__ == "__main__":
    asyncio.run(main())
