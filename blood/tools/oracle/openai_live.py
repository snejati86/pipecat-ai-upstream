"""Records what upstream's OpenAI Live service does, for `pipecat/openai_realtime/live_tests.blood`.

Run with upstream's Python environment, from anywhere:  python openai_live.py [random-cases [seed]]
With no arguments it writes `testdata/openai_realtime/live.json` and `live_values.json`. With them it prints that many
random cases. Besides the steps of `realtime_harness.py` it has some for a fake backend:

    ["backend", "attached"]             the backend takes the attachment
    ["backend", "refuse", error]        it will not take the next request
    ["backend", "output", text, spoken]
    ["backend", "idle"]
    ["backend", "failed", error]
    ["backend", "call"]                 it calls a function of its own
    ["backend", "gone"]
"""

import asyncio
import json
import random
import sys
import warnings
from pathlib import Path
from unittest.mock import patch

from openai_realtime import INTERRUPT, USER, frame, say
from realtime_harness import World, play, schema

from pipecat.services.openai.live import llm as live
from pipecat.services.openai.responses.llm import OpenAIResponsesLLMSettings, OpenAIResponsesReasoningConfig
from pipecat.workers.llm.backend_llm_worker import (
    TRANSCRIPT_REQUEST_INSTRUCTION,
    BackendError,
    BackendIdle,
    BackendOutput,
    BackendToolCall,
)

warnings.simplefilter("ignore")
OUT = Path(__file__).parents[2] / "testdata" / "openai_realtime"
CONTEXT = ["context", "down"]


class FakeBackend:
    """Stands in for `_BackendSession`."""

    world = None

    def __init__(self, worker, name, *, timeout_secs):
        self.name = name
        self.detached = False
        self.ready = asyncio.Event()
        self.queue = asyncio.Queue()
        self.refusal = None
        self.gone = False
        FakeBackend.world.backend = self

    def log(self, *what):
        FakeBackend.world.log.append(["backend", *what])

    async def __aenter__(self):
        self.log("attach", self.name)
        try:
            await self.ready.wait()
        except asyncio.CancelledError:
            self.log("detach")
            raise
        return self

    async def __aexit__(self, *_):
        if not self.gone:
            self.log("detach")

    async def send(self, request):
        self.log("send", request.replace(TRANSCRIPT_REQUEST_INSTRUCTION, "<act on it>"))
        if self.refusal:
            refusal, self.refusal = self.refusal, None
            raise Exception(refusal)

    def __aiter__(self):
        return self

    async def __anext__(self):
        event = await self.queue.get()
        if event is None:
            self.gone = True
            raise StopAsyncIteration
        return event


class LiveWorld(World):
    backend = None

    def delta(self, v):
        return live.OpenAILiveLLMService.Settings.from_mapping(v)

    async def play(self, svc, step):
        if step[0] != "backend":
            return await super().play(svc, step)
        b, kind = self.backend, step[1]
        if b is None:
            return
        if kind == "attached":
            b.ready.set()
        elif kind == "refuse":
            b.refusal = step[2]
        elif b.ready.is_set():
            b.queue.put_nowait({
                "output": lambda: BackendOutput(step[2], prefers_spoken=step[3]), "idle": BackendIdle, "failed": lambda: BackendError(step[2]),
                "call": lambda: BackendToolCall("in_progress", "f", "x", {}), "gone": lambda: None,
            }[kind]())


def server(kind, **fields):
    return ["server", {"type": kind, **fields}]


STARTED = server("session.started", session={"id": "s"})
CLOSED = server("session.closed", reason="done", usage={"seconds": 1.5})


def heard(delta):
    return server("session.input_transcript.delta", delta=delta, start_ms=1)


def said(delta):
    return server("session.output_transcript.delta", delta=delta)


def delegated(id_, target="client"):
    return server("session.delegation.created", delegation={"id": id_, "target": target})


def inner(kind, delegation=None, **fields):
    return server("response.event", **({"delegation_id": delegation} if delegation else {}), event={"type": kind, **fields})


def call(call_id, name, arguments="{}", delegation=None, status="completed"):
    return inner("response.output_item.done", delegation, item={"type": "function_call", "status": status, "call_id": call_id, "name": name, "arguments": arguments})


def finished(delegation=None, kind="completed", **response):
    return inner(f"response.{kind}", delegation, response={"id": "r", **response})


def b(*what):
    return ["backend", *what]


RESPONSES = {"responses": {"model": "backend-model"}}
CLIENT = {"client": 120}
OPENING = [["say", USER], CONTEXT, STARTED]


def scripted():
    c = {}
    c["turns"] = dict(script=[
        *OPENING, CONTEXT, heard("  "), heard("Wait"), ["wait", 300], said("Let me"), heard(" what?"), ["wait", 799], said(" see."), server("session.output_audio.delta", delta="audio:480"),
        ["wait", 1], ["wait", 800], heard(""), heard(" \n"), ["wait", 800], said("a"), INTERRUPT, frame("InputAudioRawFrame", bytes=100), CLOSED, frame("InputAudioRawFrame", bytes=100), frame("EndFrame"),
    ])
    c["ending"] = dict(script=[*OPENING, said("Bye"), heard("Bye"), frame("EndFrame"), ["wait", 500], said(" now"), CLOSED])
    c["ending takes too long"] = dict(script=[*OPENING, frame("EndFrame"), ["wait", 9999], ["wait", 1]])
    c["cancelled"] = dict(script=[*OPENING, said("Bye"), frame("CancelFrame")])
    c["never started"] = dict(script=[["say", USER], CONTEXT, frame("InputAudioRawFrame", bytes=100), frame("EndFrame")])
    c["startup error"] = dict(script=[["say", USER], CONTEXT, server("error", error={"code": "bad", "message": "No.", "param": "model"}), STARTED, server("error", error={"type": "t", "message": "Later."}), ["reset"], server("error", error={})])
    c["not understood"] = dict(script=[server("mystery"), *OPENING, server("session.delegation.created", delegation={"id": "d", "target": "other"}), server("session.usage.updated", usage={"seconds": 2}), server("session.updated", session={}), said("ok")])
    c["connection lost"] = dict(script=[*OPENING, said("a"), ["close", 1011, "oops"], frame("InputAudioRawFrame", bytes=10), ["wait", 800], ["reset"], STARTED])
    c["closed politely"] = dict(script=[*OPENING, ["close", 1000, ""], frame("InputAudioRawFrame", bytes=10)])
    c["no connection"] = dict(refuse="refused", script=[*OPENING[:2], frame("EndFrame")])
    c["session"] = dict(settings={"system_instruction": "Own.", "voice": "v", "speech_eagerness": "low"}, options={"store": False, "safety_identifier": "x"}, script=[
        ["say", say("system", "Theirs.")], ["say", say("user", [{"type": "text", "text": "a"}, {"type": "image_url", "image_url": {"url": "u"}}, {"type": "text", "text": "b"}])],
        ["say", {"role": "assistant", "tool_calls": [{"id": "x", "type": "function", "function": {"name": "f", "arguments": "{}"}}]}], ["say", {"role": "tool", "tool_call_id": "x", "content": "1"}],
        ["say", say("assistant", "Sure.")], ["say", say("system", " Greet them. ")], CONTEXT, STARTED,
    ])
    c["context prompt"] = dict(settings={"store": True}, script=[["say", say("system", "Theirs.")], CONTEXT, STARTED])
    c["only an instruction"] = dict(script=[["say", say("developer", "Greet them.")], CONTEXT, STARTED, ["reset"], STARTED])
    c["a long history"] = dict(script=[*[["say", say("user", str(i))] for i in range(130)], CONTEXT])
    c["settings"] = dict(script=[*OPENING, frame("LLMUpdateSettingsFrame", delta={"system_instruction": "New.", "voice": "w", "store": True}), ["reset"], STARTED])
    c["responses session"] = dict(tools=["quick"], delegation={"responses": {
        "model": "m", "system_instruction": "Work.", "max_completion_tokens": 100, "reasoning": {"effort": "low"}, "temperature": 0.5, "top_p": 1.0, "extra": {"truncation": "auto", "x": None},
    }, "service_tier": "flex"}, script=[*OPENING, frame("LLMSetToolsFrame", tools=["quick"]), frame("LLMSetToolsFrame", tools=["slow"]), frame("LLMSetToolsFrame", tools=[])])
    c["tools change early"] = dict(tools=["quick"], delegation=RESPONSES, script=[frame("LLMSetToolsFrame", tools=["later"]), ["say", USER], CONTEXT, frame("LLMSetToolsFrame", tools=["slow"]), STARTED])
    c["delegated calls"] = dict(tools=["quick", "slow", "later"], delegation=RESPONSES, script=[
        *OPENING, inner("response.created", "d1"), call("c1", "slow", '{"q": "é"}', "d1"), call("c2", "quick", "", "d1"), call("c1", "slow", "{}", "d1"), call("c3", "later", "{}", "d1", "incomplete"),
        finished("d1", usage={"input_tokens": 5, "output_tokens": 2, "total_tokens": 7, "input_tokens_details": {"cached_tokens": 1}}), ["result", "c1", {"n": "é"}, "final"],
        inner("response.created"), call("c4", "later"), ["result", "c4", 1, "partial"], INTERRUPT, ["result", "c4", None, "final"], finished(),
        finished("d9"), inner("response.created", "d2"), finished("d2", usage={"total_tokens": 0}), call("", "slow"), inner("response.output_item.done", item={"type": "message"}), inner("response.other"),
        call("c5", "brief"), finished(), ["wait", 2000], call("c6", "slow"), call("c7", "missing"), finished("uncorrelated"), INTERRUPT,
        finished(kind="failed", error={"message": "Broke."}), finished(kind="incomplete", incomplete_details={"reason": "max"}), finished(kind="failed", status="failed"), finished(kind="failed"),
        call("c8", "slow"), CONTEXT, ["reset"], STARTED, ["result", "c8", 1, "final"], frame("EndFrame"), CLOSED,
    ])
    c["nobody works"] = dict(script=[*OPENING, delegated("d"), delegated("e", "responses")])
    c["a backend works"] = dict(delegation=CLIENT, script=[
        b("attached"), *OPENING, heard(" What is"), said("Hm"), heard(" the time?"), delegated("d1"), b("output", "Thinking.", False), b("call"), b("output", "Noon.", True), b("output", "", True),
        heard("And here?"), delegated("d2"), b("idle"), b("idle"), b("output", "By the way.", True), b("idle"), delegated("d3"), b("refuse", "busy"), b("failed", "Broke."), delegated("d4"),
        delegated("d5"), frame("EndFrame"), CLOSED,
    ])
    c["a backend takes too long"] = dict(delegation=CLIENT, script=[b("attached"), *OPENING, delegated("d1"), delegated("d2"), ["wait", 120000], b("attached"), b("idle"), delegated("d3"), ["reset"], STARTED])
    c["a backend is late"] = dict(delegation=CLIENT, script=[*OPENING, delegated("d1"), said("Hold on."), ["wait", 1000], b("attached"), b("idle"), b("gone"), delegated("d2"), ["wait", 5000], delegated("d3"), ["wait", 120000]])
    c["a backend never comes"] = dict(delegation=CLIENT, script=[*OPENING, delegated("d1"), delegated("d2"), said("Hm"), ["wait", 4999], ["wait", 1], ["wait", 5000], ["wait", 5000]])
    c["a long answer"] = dict(delegation={"client": 5}, script=[b("attached"), *OPENING, delegated("d1"), b("output", "One sentence here. " * 120, True), b("idle"), delegated("d2"), ["wait", 5000]])
    return c


def random_script(rng, client):
    steps = [["say", say(rng.choice(["user", "developer", "system"]), "Hi.")], CONTEXT]
    if client and rng.random() < 0.8:
        steps.insert(0, b("attached"))
    if rng.random() < 0.9:
        steps.append(STARTED)
    n = iter(range(1, 1000))
    calls = []

    def make_call():
        c = f"c{next(n)}"
        calls.append(c)
        return call(c, rng.choice(["quick", "slow", "later", "brief"]), delegation=rng.choice(["d1", None]))

    common = [
        (3, lambda: heard(rng.choice(["a", " b", " ", "."]))), (3, lambda: said(rng.choice(["a", " b", " ", "."]))), (4, lambda: ["wait", rng.choice([1, 100, 799, 800, 1000, 5000])]),
        (1, lambda: INTERRUPT), (0.4, lambda: ["reset"]), (0.4, lambda: STARTED), (0.2, lambda: frame("EndFrame")), (0.2, lambda: CLOSED), (0.5, lambda: CONTEXT),
    ]
    work = [
        (4, lambda: delegated(f"d{next(n)}")), (2, lambda: b("attached")), (3, lambda: b("idle")), (3, lambda: b("output", rng.choice(["x", "y. z"]), rng.random() < 0.7)), (0.7, lambda: b("failed", "no")),
        (0.7, lambda: b("refuse", "busy")), (0.3, lambda: b("gone")), (0.4, lambda: ["wait", 20000]),
    ] if client else [
        (5, make_call), (4, lambda: finished(rng.choice(["d1", None]))), (2, lambda: inner("response.created", rng.choice(["d1", None]))), (1, lambda: frame("LLMSetToolsFrame", tools=rng.choice([[], ["quick"]]))),
        (6, lambda: ["result", rng.choice(calls or ["c0"]), rng.choice([1, None]), rng.choice(["partial", "final", "final"])]), (1, lambda: finished(kind="failed")),
    ]
    actions = common + work
    for _ in range(rng.randrange(8, 25)):
        s = rng.choices([a for _, a in actions], [w for w, _ in actions])[0]()
        if s == ["reset"]:
            # Upstream shares its context with the aggregators. The port has what it was last given.
            steps.append(CONTEXT)
        steps.append(s)
        if s[0] == "frame" and s[1] == "EndFrame":
            steps.append(["wait", 10000])
            break
    return steps


def delegation_of(d):
    if d is None:
        return None
    if "client" in d:
        return live.ClientDelegation("backend", timeout_secs=d["client"])
    s = dict(d["responses"])
    extra = s.pop("extra", {})
    if "reasoning" in s:
        s["reasoning"] = OpenAIResponsesReasoningConfig(**s["reasoning"])
    settings = OpenAIResponsesLLMSettings(**s)
    settings.extra = extra
    return live.ResponsesDelegation(settings, d.get("service_tier"))


def record(case):
    w = FakeBackend.world = LiveWorld("pipecat.services.openai.live.llm")
    if case.get("tools"):
        w.context.set_tools(schema(case["tools"]))

    def make():
        cls = live.OpenAILiveLLMService
        return cls(api_key="key", settings=cls.Settings.from_mapping(case.get("settings", {})), delegation=delegation_of(case.get("delegation")), **case.get("options", {}))

    with patch.object(live, "_BackendSession", FakeBackend):
        return play(w, make, json.loads(json.dumps(case["script"])), refuse=case.get("refuse"))


def random_cases(count, seed):
    rng = random.Random(seed)
    for i in range(count):
        client = rng.random() < 0.5
        yield {"name": f"random {seed}/{i}", "tools": [] if client else ["quick"], "delegation": {"client": 12} if client else RESPONSES, "script": random_script(rng, client)}


def values(rng):
    """Chunks of random text."""
    pieces = ["word ", "Yes. ", "x" * 9, "\u3002", "\uff01 ", "\u65e5\u672c", "\n", "\n\n", "? ", "\u3000", "caf\u00e9 ", ".", "\u00a0", "!\t"]
    texts = ["".join(rng.choices(pieces, k=rng.randrange(1, 60))) for _ in range(80)]
    return [[t, n, live._chunk_text(t, n)] for t in texts for n in [rng.choice([1, 5, 20])]]


def main():
    if len(sys.argv) > 1:
        cases = list(random_cases(int(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 0))
    else:
        cases = [{"name": k, **v} for k, v in scripted().items()] + list(random_cases(26, 7))
    lines = [json.dumps({**c, "want": record(c)}, ensure_ascii=False, separators=(",", ":")) for c in cases]
    out = "[\n" + ",\n".join(lines) + "\n]\n"
    if len(sys.argv) > 1:
        print(out)
    else:
        (OUT / "live.json").write_text(out)
        (OUT / "live_values.json").write_text(json.dumps(values(random.Random(3)), ensure_ascii=False, separators=(",", ":")) + "\n")


if __name__ == "__main__":
    main()
