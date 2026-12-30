"""Records what upstream's Meta realtime service does, for `pipecat/realtime_meta/meta_oracle_tests.blood`.

Run with upstream's Python environment, from anywhere:  python meta_realtime.py [random-cases [seed]]
With no arguments it writes `testdata/realtime_meta/meta.json`. With them it prints that many random cases.
`python meta_realtime.py values COUNT SEED FILE` writes that many odd events and contexts.
Besides the steps of `realtime_harness.py` and the backend's of `openai_live.py` there are:

    ["turn", role, text]        an aggregator writes a turn to the context and says so with a frame
    ["refuse", message]         connecting fails from now on, or works again with null
    ["raw", text]               a text frame as it is
    ["binary"]                  a binary frame

A text "repeat:a:5000" stands for that many of the letter.
"""

import asyncio
import json
import random
import sys
import warnings
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from openai_live import FakeBackend, LiveWorld
from openai_realtime import CONTEXT, INTERRUPT, USER, append, frame, say
from realtime_harness import Connection, Server, VirtualLoop, play, schema

from pipecat import version
from pipecat.adapters.llm.schemas.function_schema import FunctionSchema
from pipecat.adapters.llm.schemas.tools_schema import ToolsSchema
from pipecat.frames import frames as F
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.meta.realtime import llm as meta
from pipecat.utils.types import NOT_GIVEN

warnings.simplefilter("ignore")
OUT = Path(__file__).parents[2] / "testdata" / "realtime_meta"
Service = meta.MetaRealtimeLLMService


class MetaConnection(Connection):
    def __init__(self, server, url, headers):
        super().__init__(server, url, {k: v.replace(version(), "<version>") for k, v in headers.items()})
        self.transport = SimpleNamespace(abort=self.abort)
        self.gone = False
        self.close_code, self.close_reason = 1006, ""

    def abort(self):
        self.gone = True
        self.server.log.append(["abort"])

    async def close(self):
        self.gone = True
        await super().close()

    async def recv(self):
        return await self.__anext__()

    async def __anext__(self):
        message = await self.queue.get()
        if message is None:
            raise StopAsyncIteration
        if isinstance(message, Exception):
            raise message
        return message


class MetaServer(Server):
    async def connect(self, uri, additional_headers, max_size, close_timeout):
        if self.refuse:
            raise ConnectionRefusedError(self.refuse)
        self.connections.append(MetaConnection(self, uri, additional_headers))
        return self.connections[-1]

    def sent(self, event):
        id_ = event.pop("event_id", None)
        if event["type" if "type" in event else "model"] == "response.cancel":
            event["event_id"] = id_
        self.log.append(self.rename(event))

    def rename(self, v):
        if isinstance(v, str) and v.startswith("evt_client-"):
            return self.ids.setdefault(v, f"#{len(self.ids) + 1}")
        if isinstance(v, str) and len(v) > 400 and not v.startswith("AAAA"):
            return f"{v[:20]}<{len(v)} characters>"
        return super().rename(v)

    def give(self, message):
        c = self.connections[-1] if self.connections else None
        if c and not c.gone and not c.ended:
            c.queue.put_nowait(message)

    def receive(self, event):
        self.give(json.dumps({"event_id": "e", **self.real(event)}))

    def end(self, code, reason):
        c = self.connections[-1] if self.connections else None
        if not c or c.gone or c.ended:
            return
        super().end(code, reason)
        c.close_code, c.close_reason = code, reason
        # Unlike iterating, `recv` raises for a proper close, too.
        if code in (1000, 1001) and self.world.svc._websocket is not c:
            c.queue.get_nowait()
            c.queue.put_nowait(c.ended)


def expand(v):
    if isinstance(v, dict):
        return {k: expand(x) for k, x in v.items()}
    if isinstance(v, list):
        return [expand(x) for x in v]
    if isinstance(v, str) and v.startswith("repeat:"):
        _, letter, n = v.split(":")
        return letter * int(n)
    return v


class ExactLoop(VirtualLoop):
    """Adding up tenths of a second leaves no traces."""

    def time(self):
        return round(self.now, 6)


def counted(items):
    """Messages sent several times in a row, with their number."""
    out = []
    for x in items:
        if out and out[-1][1] == x:
            out[-1][0] += 1
        else:
            out.append([1, x])
    return [x if n == 1 else ["times", n, x] for n, x in out]


class MetaWorld(LiveWorld):
    def __init__(self, module):
        super().__init__(module)
        self.forced = False

    def take(self):
        log = [x for x in self.log if isinstance(x, dict) or x[0] in ("connect", "close", "abort")]
        out = [counted(log), *([x for x in self.log if isinstance(x, list) and x[0] in ways] for ways in [("up", "down"), ("backend",)])]
        self.log.clear()
        return json.loads(json.dumps(out if out[2] else out[:2]))

    def delta(self, v):
        return Service.Settings.from_mapping(v)

    def describe(self, f):
        if isinstance(f, F.ErrorFrame):
            return ["ErrorFrame", f.error, f.category.name, self.forced or f.category.is_permanent]
        return super().describe(f)

    async def play(self, svc, step):
        kind = step[0]
        if kind == "turn":
            self.context.add_message({"role": step[1], "content": step[2]})
            cls = F.LLMContextUserTurnFrame if step[1] == "user" else F.LLMContextAssistantTurnFrame
            await svc.queue_frame(cls(text=step[2], timestamp=""), FrameDirection.DOWNSTREAM)
        elif kind == "refuse":
            self.server.refuse = step[1]
        elif kind == "raw":
            self.server.give(step[1])
        elif kind == "binary":
            self.server.give(b"{}")
        else:
            await super().play(svc, step)


def ev(kind, **message):
    return ["server", {"type": kind, "message": message}]


HELLO = ev("session.created", session={"id": "s"})
SPEAKS = ev("input_audio_buffer.speech_started", item_id="u", audio_start_ms=0)
STOPS = ev("input_audio_buffer.speech_stopped", item_id="u", audio_end_ms=10)


def hears(text, final=True):
    if final:
        return ev("conversation.item.input_audio_transcription.completed", item_id="u", transcript=text)
    return ev("conversation.item.input_audio_transcription.delta", item_id="u", delta=text)


def begun(id_="r"):
    return ev("response.created", response={"id": id_, "status": "in_progress"})


def audio(id_="r", n=4800):
    return ev("response.output_audio.delta", response_id=id_, item_id="a", delta=f"audio:{n}")


def words(text, id_="r"):
    return ev("response.output_audio_transcript.delta", response_id=id_, item_id="a", delta=text)


def done(id_="r", status="completed", **fields):
    return ev("response.done", response={"id": id_, "status": status, **fields})


def called(delegation, call_id, name, arguments="{}"):
    return ev("delegation.tool_call", delegation_id=delegation, call_id=call_id, name=name, arguments=arguments)


def stepped(delegation, status="completed", **fields):
    return ev("delegation.response.done", delegation_id=delegation, status=status, **fields)


def handed(delegation):
    return ev("conversation.delegation.created", delegation_id=delegation)


def error(message, kind="invalid_request_error", **fields):
    return ev("error", error={"type": kind, "message": message, **fields})


def heard(n=4800):
    return frame("InputAudioRawFrame", bytes=n)


def settings(**delta):
    return frame("LLMUpdateSettingsFrame", delta=delta)


def b(*what):
    return ["backend", *what]


OPENING = [["say", USER], CONTEXT, HELLO]
MANUAL = {"turn_detection": "manual_endpointing"}
CLIENT = {"client": 120}
PROMPT = say("system", "Be nice.")
GREET = say("developer", "Greet them.")
STOPPED = frame("UserStoppedSpeakingFrame")


def scripted():
    c = {}
    c["a greeting and a turn"] = dict(settings={"system_instruction": "Own.", "voice": "rain", "endpointing_delay_ms": 600, "max_tokens": 99}, script=[
        heard(), ["say", PROMPT], ["say", GREET], CONTEXT, HELLO, begun(), ["wait", 120], audio(), words("Hel"), audio(), words("lo."), words(""), ["wait", 30],
        done(usage={"total_tokens": 9, "input_tokens": 6, "output_tokens": 3}), ["turn", "assistant", "Hello."], heard(), heard(40000), SPEAKS, INTERRUPT, hears("Wh", False), hears("", False),
        ["wait", 500], STOPS, hears(" What? "), ["turn", "user", "What?"], begun("s"), ["wait", 200], audio("s"), words("It", "s"), SPEAKS, INTERRUPT, audio("s"), words("late", "s"), hears("  "),
        done("s", "cancelled"), done("s"), ev("conversation.item.added", item={"id": "x"}), ev("safety_violation", violation_type="PROMPT"), frame("EndFrame"), audio("s"),
    ])
    c["audio waits for the session"] = dict(script=[heard(), heard(), ["say", say("user", "x")], ["say", say("assistant", "y")], CONTEXT, heard(100), heard(30000), heard(30000), HELLO, heard(10), frame("CancelFrame")])
    c["paused"] = dict(options={"start_audio_paused": True}, script=[*OPENING, heard(), ["wait", 29900], ["wait", 100], ["wait", 250], ["close", 1000, "x"], ["wait", 40000]])
    c["idle"] = dict(script=[*OPENING, ["wait", 20000], heard(), ["wait", 29000], ["wait", 1200], heard(), ["wait", 100], ["wait", 100], ["wait", 30100]])
    c["the pipeline takes turns"] = dict(options=MANUAL, settings={"endpointing_delay_ms": 600}, script=[
        ["say", say("assistant", "Hi.")], CONTEXT, STOPPED, HELLO, SPEAKS, INTERRUPT, heard(), STOPPED, STOPS, hears(" Hey"), begun(), audio(), done(), STOPPED,
        SPEAKS, STOPPED, ev("conversation.item.input_audio_transcription.failed", error={"message": "?"}), hears("x"), SPEAKS, STOPPED, hears(""), hears(""),
        frame("ServiceSwitcherRequestMetadataFrame"),
    ])
    c["interruptions before a reply"] = dict(script=[
        *OPENING, INTERRUPT, INTERRUPT, begun("a"), audio("a"), done("a", "cancelled"), begun("b"), audio("b"), INTERRUPT, words("x", "b"), done("b", "cancelled"), error("no", event_id="#1"),
        error("no", event_id="#9"), error("Nothing to CANCEL"), error("other"), begun(None), INTERRUPT, audio(None), begun(""), INTERRUPT, audio(""),
    ])
    c["a refused reply"] = dict(script=[*OPENING, INTERRUPT, error("busy", "server_error"), append([say("developer", "Go.")], True), error("busy", event_id="x"), append([say("developer", "Go.")], True), begun(), done("r", "failed", status_details={"error": {"message": "Broke."}}), done("r", "failed")])
    c["a reply is owed"] = dict(script=[*OPENING, append([GREET], True), append([GREET], True), done(), begun(), append([GREET], True), INTERRUPT, done(), done()])
    c["responses delegation"] = dict(tools=["quick", "slow", "later"], delegation={"model": "m", "instructions": "Work.", "reasoning_effort": "low", "web_search": True, "parallel_tool_calls": False, "max_tool_calls_per_answer": 3}, settings={"delegation_instructions": "Weather."}, script=[
        *OPENING, begun(), handed("d"), called("d", "c1", "quick", '{"q": "é"}'), stepped("d"), stepped("d", output_text="Fine."),
        called("d", "c2", "slow"), called("d", "c3", "quick", {"q": 1}), called("d", "c4", "later", None), stepped("d"), ["result", "c4", 5, "partial"], ["result", "c4", {"é": 1}, "final"], ["result", "c2", None, "final"],
        called("d", "c5", "slow", "[1]"), called("e", "c6", "slow", "{"), stepped("d"), INTERRUPT, stepped("e", "failed", error={"message": "Model."}), called("e", "c7", "missing", ""), stepped("e", "failed"),
        called("f", "c8", "brief"), stepped("f"), ["wait", 2000], called("g", "c9", "slow"), stepped("g", "superseded"), ["result", "c9", 1, "final"],
        called("h", "c1", "quick"), called("i", "d1", "slow"), stepped("h"), stepped("i"), ["result", "d1", 1, "final"], called("j", "d2", "later"), ["close", 1011, "x"], ["result", "d2", 1, "final"], HELLO,
    ])
    c["tools change"] = dict(tools=["quick"], script=[
        *OPENING, begun(), audio(), words("One."), ["turn", "assistant", "One."], frame("LLMSetToolsFrame", tools=["quick"]), frame("LLMSetToolsFrame", tools=["slow"]), heard(), HELLO, frame("LLMSetToolsFrame", tools=[]),
        frame("LLMSetToolsFrame", tools=["later"]), HELLO, HELLO, settings(voice="v"), HELLO, settings(voice="v", temperature=1.0), settings(delegation_instructions="More."), HELLO,
        settings(endpointing_delay_ms=5), settings(system_instruction="repeat:x:40001"), settings(delegation_instructions="repeat:x:12001", voice="z"), settings(delegation_instructions="repeat:x:12000"), settings(model="other", max_tokens=5),
    ])
    c["no delegation"] = dict(tools=["quick"], delegation="off", settings={"delegation_instructions": "Weather."}, script=[*OPENING, handed("d"), INTERRUPT, frame("LLMSetToolsFrame", tools=[]), CONTEXT])
    c["a client's backend"] = dict(tools=["quick"], delegation=CLIENT, settings={"delegation_instructions": "Weather."}, script=[
        *OPENING, b("attached"), hears(" What is", False), hears(" the time?", False), words("Hm"), words(" yes"), handed("d1"), b("output", "Thinking.", False), b("call"), b("output", "Noon.", True), b("output", "", True),
        hears("And here?", False), handed("d2"), b("idle"), b("idle"), b("output", "By the way.", True), b("idle"), handed("d3"), b("refuse", "busy"), b("failed", "Broke."), ["wait", 50], handed("d4"), handed("d5"), b("gone"), ["wait", 120000], frame("EndFrame"),
    ])
    c["a backend is late"] = dict(delegation=CLIENT, script=[
        *OPENING, handed("d1"), words("Hold on."), ["wait", 1000], b("attached"), b("idle"), b("failed", "x"), ["wait", 50], handed("d2"), handed("d3"), ["wait", 120000], ["wait", 5000], ["close", 1000, ""], heard(), ["wait", 5000], HELLO, handed("d4"), ["close", 1011, "y"], words("x"), b("attached"), ["wait", 1000], HELLO,
    ])
    c["a backend never comes"] = dict(delegation=CLIENT, script=[*OPENING, handed("d1"), handed("d2"), words("Hm"), ["close", 1011, "y"], ["wait", 4999], ["wait", 1], ["wait", 5000], ["wait", 1000], HELLO, handed("d3"), INTERRUPT, ["reset"], HELLO])
    c["a backend is as late as the work may take"] = dict(delegation={"client": 5}, script=[*OPENING, handed("d1"), ["wait", 5000], ["wait", 5000]])
    c["numbers past 64 bits"] = dict(script=[*OPENING, begun(), done(usage={"total_tokens": 2**63, "input_tokens": 2**53 + 1, "output_tokens": "9223372036854775808"}), begun("s"), error("m", code=2**64), done("s", usage={"total_tokens": 1e19})])
    c["a long answer"] = dict(delegation={"client": 5}, script=[*OPENING, b("attached"), handed("d1"), b("output", "One sentence here. " * 220, True), b("output", "Two sentences here. " * 220, False), ["wait", 5000]])
    c["messages"] = dict(script=[
        *OPENING, append([GREET], None), ["apply"], append([PROMPT, GREET], True), ["apply"], append([say("user", "a"), GREET], True), ["apply"], CONTEXT, append([say("developer", "repeat:é:3600")], None),
        frame("LLMMessagesUpdateFrame", messages=[USER, GREET, say("developer", "New.")], run_llm=True), ["apply"], frame("LLMMessagesTransformFrame", keep_last=1, run_llm=True), ["apply"], ["reset"], HELLO,
    ])
    c["messages before the session"] = dict(script=[append([say("user", "a")], True), ["apply"], ["say", say("assistant", "b")], CONTEXT, append([GREET], True), ["apply"], HELLO])
    c["history"] = dict(settings={"system_instruction": "Own."}, script=[
        ["say", PROMPT], ["say", PROMPT], ["say", say("user", [{"type": "text", "text": "a"}, {"type": "image_url", "image_url": {"url": "u"}}, {"type": "text", "text": "b"}])], ["say", say("assistant", "")],
        ["say", {"role": "assistant", "content": "x", "tool_calls": [{"id": "x", "type": "function", "function": {"name": "f", "arguments": "{}"}}]}], ["say", {"role": "tool", "tool_call_id": "x", "content": "1"}],
        ["say", {"role": "assistant", "content": "y", "tool_calls": []}], CONTEXT, HELLO,
    ])
    c["a long history"] = dict(script=[["say", PROMPT], *[["say", say("user", f"repeat:{c}:5000")] for c in "abcdef"], CONTEXT, HELLO])
    c["refused handshakes"] = dict(script=[["say", USER], CONTEXT, error("No.", param="authorization.access_token"), CONTEXT, heard(), settings(voice="a"), CONTEXT, heard(), error("Bad."), ["reset"], settings(voice="b"), ["reset"], error("Oops", "server_error"), ["wait", 1000], error("Oops", "server_error"), ["wait", 1999], ["wait", 1], HELLO])
    c["failing handshakes"] = dict(script=[
        ["say", USER], CONTEXT, begun(), ["wait", 1000], ["raw", "{"], ["wait", 2000], ["binary"], ["wait", 9000], settings(voice="b"), ["reset"], ev("mystery"), ["wait", 1000], ev("error", error={"type": 5}), ["wait", 2000], HELLO, ["reset"],
        ["wait", 30000], ["wait", 1000], heard(), frame("EndFrame"),
    ])
    c["closed handshakes"] = dict(script=[["say", USER], CONTEXT, ["close", 1011, "x"], ["wait", 1000], ["close", 1000, ""], ["wait", 1500], ["close", 1000, ""], ["wait", 500], ["close", 1008, "bad key"], ["wait", 9000]])
    c["no connection"] = dict(script=[["refuse", "refused"], ["say", USER], CONTEXT, ["wait", 1000], ["refuse", None], ["wait", 2000], HELLO, ["refuse", "again"], ["close", 1011, ""], ["wait", 4000], ["wait", 4000]])
    c["closed at once"] = dict(script=[*OPENING, audio(), ["close", 1011, "x"], ["wait", 1000], HELLO, ["wait", 4000], ["close", 1000, ""], ["wait", 2000], HELLO, ["wait", 6000], ["close", 1008, "time limit"], HELLO, ["close", 1011, ""], ["wait", 1000], HELLO, ["close", 1011, ""], ["wait", 2000], HELLO, ["close", 1011, "y"], ["wait", 9000]])
    c["ending while it opens"] = dict(script=[["say", USER], CONTEXT, frame("EndFrame"), HELLO, ["reset"]])
    c["odd events"] = dict(script=[
        *OPENING, ["raw", "[]"], ["raw", '{"message": {"type": "input_audio_buffer.speech_started"}}'], ["raw", '{"type": "", "message": {"type": "input_audio_buffer.speech_stopped"}}'], ["raw", '{"type": 5}'], ["binary"],
        ["raw", '{"type": "response.created"}'], ["raw", '{"type": "response.done", "message": 3}'], words(None), words(5), ["raw", '{"type": "error"}'], error(5), ev("response.output_audio.delta", delta="!"),
        ev("input_audio_buffer.speech_started", audio_start_ms="7"), ev("input_audio_buffer.speech_started", audio_start_ms="x"), ev("input_audio_buffer.speech_stopped", audio_end_ms=None), ev("input_audio_buffer.speech_stopped", audio_end_ms=1.5),
        done(usage={"total_tokens": "7", "input_tokens": 2.0}), done(usage={"total_tokens": 1.5}), done(usage={"total_tokens": 0}), done(usage={"input_tokens": 1}), done(usage=None), done(5), stepped("d", None), stepped("d", error=None, usage={"total_tokens": True}),
        called("d", "c", "quick", 5), called("d", "c", "quick", [1]), called(None, "c", "quick"), error("x", code=5), error("x", code=1.5), error("x", param=1), ev("safety_violation", violation_type=None), handed(5), ev("session.created", session=None), HELLO,
    ])
    return c


def random_script(rng, client, manual):
    steps = [["say", say(rng.choice(["user", "developer", "system", "assistant"]), "Hi.")], CONTEXT]
    if rng.random() < 0.9:
        steps.append(HELLO)
    if client and rng.random() < 0.8:
        steps.append(b("attached"))
    n = iter(range(1, 1000))
    calls, replies = [], ["r0"]

    def reply():
        replies.append(f"r{next(n)}")
        return begun(replies[-1])

    def make_call():
        c = f"c{next(n)}"
        calls.append(c)
        return called(rng.choice(["d", "e"]), c, rng.choice(["quick", "slow", "later", "brief"]), rng.choice(["{}", '{"q": 1}']))

    def late():
        return rng.choice(replies[-2:])

    common = [
        (3, reply), (4, lambda: audio(late())), (3, lambda: words(rng.choice(["a", " b", " ", "."]), late())), (4, lambda: done(late(), rng.choice(["completed", "completed", "cancelled", "failed"]))),
        (2, lambda: SPEAKS), (2, lambda: STOPS), (2, lambda: hears(rng.choice(["a", " b", " "]), rng.random() < 0.6)), (4, lambda: INTERRUPT), (2, lambda: heard(rng.choice([100, 20000]))),
        (3, lambda: ["wait", rng.choice([1, 100, 1000, 5000, 31000])]), (1.5, lambda: CONTEXT), (2, lambda: ["turn", rng.choice(["user", "assistant"]), f"T{next(n)}."]), (3 if manual else 0.3, lambda: STOPPED),
        (0.7, lambda: ["reset"]), (4, lambda: HELLO), (0.7, lambda: ["close", rng.choice([1000, 1008, 1011]), "x"]), (0.5, lambda: error(rng.choice(["no", "cancel"]), rng.choice(["server_error", "invalid_request_error"]))),
        (1.5, lambda: append([say(rng.choice(["developer", "system", "user"]), f"M{next(n)}.")], rng.choice([True, None]))), (0.7, lambda: settings(voice=rng.choice(["a", "b"]))), (0.1, lambda: frame("EndFrame")),
        (0.3, lambda: ["refuse", rng.choice([None, "no"])]),
    ]
    work = [
        (4, lambda: handed(f"d{next(n)}")), (3, lambda: b("attached")), (3, lambda: b("idle")), (3, lambda: b("output", rng.choice(["x", "y. z"]), rng.random() < 0.7)), (0.7, lambda: b("failed", "no")),
        (0.7, lambda: b("refuse", "busy")), (0.3, lambda: b("gone")), (0.4, lambda: ["wait", 20000]),
    ] if client else [
        (6, make_call), (6, lambda: stepped(rng.choice(["d", "e"]), rng.choice(["completed", "completed", "completed", "failed"]))), (1, lambda: stepped(rng.choice(["d", "e"]), output_text="x")),
        (6, lambda: ["result", rng.choice(calls or ["c0"]), rng.choice([1, None]), rng.choice(["partial", "final", "final"])]), (0.7, lambda: frame("LLMSetToolsFrame", tools=rng.choice([[], ["quick"]]))),
    ]
    actions = common + work
    for _ in range(rng.randrange(8, 30)):
        s = rng.choices([a for _, a in actions], [w for w, _ in actions])[0]()
        if s == ["reset"] or s[0] == "frame" and s[1].startswith("LLMMessages"):
            steps += [["apply"], CONTEXT] if s[0] == "reset" else []
        steps.append(s)
        if s[0] == "frame" and s[1].startswith("LLMMessages"):
            # A turn an aggregator writes says nothing of the edits before it. The next context does.
            steps += [["apply"], CONTEXT]
        if s[0] == "frame" and s[1] == "EndFrame":
            steps.append(["wait", 10000])
            break
    return steps


def delegation_of(d):
    if d is None:
        return NOT_GIVEN
    if d == "off":
        return None
    if "client" in d:
        return meta.ClientDelegation("backend", timeout_secs=d["client"])
    return meta.ResponsesDelegation(**d)


def record(case):
    w = FakeBackend.world = MetaWorld("pipecat.services.meta.realtime.llm")
    if case.get("tools"):
        w.context.set_tools(schema(case["tools"]))

    class Bound(MetaServer):
        world = w

    def make():
        svc = Service(api_key=case.get("api_key", " Bearer key "), settings=Service.Settings.from_mapping(case.get("settings", {})), delegation=delegation_of(case.get("delegation")), **case.get("options", {}))
        push = svc.push_error_frame

        async def push_error_frame(error, force_treat_as_permanent=False):
            w.forced = force_treat_as_permanent
            await push(error, force_treat_as_permanent)

        svc.push_error_frame = push_error_frame
        return svc

    with patch.object(meta, "_BackendSession", FakeBackend), patch("realtime_harness.Server", Bound), patch("realtime_harness.VirtualLoop", ExactLoop), patch("time.monotonic", lambda: asyncio.get_running_loop().time()):
        return play(w, make, expand(case["script"]))


def random_cases(count, seed):
    rng = random.Random(seed)
    for i in range(count):
        client, manual = rng.random() < 0.4, rng.random() < 0.3
        case = {"name": f"random {seed}/{i}", "tools": [] if client else ["quick"], "script": random_script(rng, client, manual)}
        if client:
            case["delegation"] = {"client": 12}
        if manual:
            case["options"] = MANUAL
        yield case


def shortened(cases):
    """The cases with a number for each step, message and frame that comes up more than once, and what they stand for."""
    seen = {}

    def visit(use):
        for c in cases:
            c["script"] = [use(x) for x in c["script"]]
            c["want"] = [[[use(x) for x in part] for part in w] for w in c["want"]]

    def count(x):
        key = json.dumps(x, ensure_ascii=False, separators=(",", ":"))
        seen[key] = seen.get(key, 0) + 1
        return x

    visit(count)
    table = {k: i for i, k in enumerate(k for k, n in seen.items() if n > 1 and len(k) > 5)}
    visit(lambda x: table.get(json.dumps(x, ensure_ascii=False, separators=(",", ":")), x))
    return list(map(json.loads, table)), cases


def written(cases):
    table, cases = shortened(cases)
    return '{"table":' + json.dumps(table, ensure_ascii=False, separators=(",", ":")) + ',"cases":[\n' + ",\n".join(json.dumps(c, ensure_ascii=False, separators=(",", ":")) for c in cases) + "\n]}\n"


def write(cases, name):
    out = written([{**c, "want": record(c)} for c in cases])
    if len(sys.argv) > 1:
        print(out)
    else:
        OUT.mkdir(parents=True, exist_ok=True)
        (OUT / name).write_text(out)


def spoiled_events(count, rng):
    """Events with odd values, and what reading them gives: null for one that is ignored."""
    odd = [None, True, 5, 1.0, 1.5, "", "x", "7", " 7.0 ", "7.5", [], [1], {}, {"type": "t"}, {"type": 5}, {"message": None}, {"total_tokens": "3"}, {"total_tokens": 0.5}, {"id": 5}, {"id": "i", "usage": {"input_tokens": "x"}},
           {"status_details": {"error": {"code": 1}}}, {"status_details": {"error": 1}}, {"code": 1.5}, {"code": 2.0}, {"param": "p", "event_id": 3}]
    names = {
        "error": ["error"], "session.created": ["session"], "input_audio_buffer.speech_started": ["item_id", "audio_start_ms"], "input_audio_buffer.speech_stopped": ["item_id", "audio_end_ms"],
        "conversation.item.input_audio_transcription.delta": ["item_id", "delta"], "conversation.item.input_audio_transcription.completed": ["item_id", "transcript"],
        "conversation.item.input_audio_transcription.failed": ["item_id", "error"], "conversation.item.added": ["item", "previous_item_id"], "response.created": ["response"],
        "response.output_audio.delta": ["response_id", "item_id", "delta"], "response.output_audio_transcript.delta": ["response_id", "item_id", "delta"], "response.done": ["response"],
        "conversation.delegation.created": ["delegation_id"], "delegation.tool_call": ["delegation_id", "call_id", "name", "arguments"],
        "delegation.response.done": ["delegation_id", "status", "output_text", "error", "usage"], "safety_violation": ["violation_type"], "mystery": ["x"],
    }
    out = []
    for _ in range(count):
        kind = rng.choice(list(names))
        event = {"event_id": rng.choice(["e", None, 5]), "type": kind, "message": {rng.choice([*names[kind], "extra"]): rng.choice(odd) for _ in range(rng.randrange(0, 3))}}
        if rng.random() < 0.2:
            event[rng.choice(["type", "message"])] = rng.choice(odd)
        text = json.dumps(event)
        try:
            got = meta.events.parse_server_event(text)
            out.append([text, None if got is None else [got.type, got.event_id]])
        except meta.events.MalformedEventError as e:
            out.append([text, e.event_type])
    return out


async def read_contexts(count, rng):
    """Contexts and what the adapter reads in them."""
    texts = ["", "a", " b ", "\u00e9", [{"type": "text", "text": "c"}, {"type": "image_url", "image_url": {"url": "u"}}, {"type": "text", "text": ""}, {"type": "text", "text": "d"}], [], None]
    out = []
    for _ in range(count):
        messages = []
        for _ in range(rng.randrange(0, 6)):
            m = {"role": rng.choice(["system", "user", "assistant", "developer", "tool", "other"]), "content": rng.choice(texts)}
            if rng.random() < 0.15:
                m["tool_calls"] = rng.choice([[], None, [{"id": "x"}]])
            if rng.random() < 0.1:
                m = {"role": "developer", "content": json.dumps({"type": "async_tool", "tool_call_id": "x", "status": "running", "description": "d"})}
            messages.append(m)
        context = meta.LLMContext(messages=messages)
        own = rng.choice([None, "", "Own."])
        tools = [{"name": n, "description": rng.choice(["", "D."]), "properties": rng.choice([{}, {"q": {"type": "string"}}]), "required": rng.choice([[], ["q"]])} for n in rng.choice([[], ["f"], ["f", "g"]])]
        if tools:
            context.set_tools(ToolsSchema(standard_tools=[FunctionSchema(**t) for t in tools]))
        got = await meta.MetaRealtimeLLMAdapter().get_llm_invocation_params(context, system_instruction=own)
        out.append([messages, tools, own, got["system_instruction"], [[h.role, h.text] for h in got["preseeded_history"]], got["tools"]])
    return out


def write_values(count, rng, path):
    values = {"events": spoiled_events(count, rng), "contexts": asyncio.run(read_contexts(count, rng))}
    path.write_text(json.dumps(values, ensure_ascii=False, separators=(",", ":")) + "\n")


def main():
    if sys.argv[1:2] == ["values"]:
        write_values(int(sys.argv[2]), random.Random(int(sys.argv[3])), Path(sys.argv[4]))
    elif len(sys.argv) > 1:
        write(list(random_cases(int(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 0)), "")
    else:
        write([{"name": k, **v} for k, v in scripted().items()] + list(random_cases(14, 7)), "meta.json")
        write_values(120, random.Random(3), OUT / "meta_values.json")


if __name__ == "__main__":
    main()
