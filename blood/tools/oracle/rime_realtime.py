"""Records what upstream's Rime realtime service does, for `pipecat/realtime_meta/rime_oracle_tests.blood`.

Run with upstream's Python environment, from anywhere:  python rime_realtime.py [random-cases [seed]]
With no arguments it writes `testdata/realtime_meta/{rime,rime_values}.json`. With them it prints that many random cases,
or with a third argument that many events, settings and so on, as in `rime_values.json`.
RIME_SDK names the directory that has `rimelabs_sdk`, which `pipecat-ai[rime]` installs.

`Prism` below answers what the service sends as Prism does, and what it answers becomes part of the recorded script, so
a replay needs no such server. Besides the steps of `realtime_harness.py` there are:

    ["refuse", null | message | [status, body, headers]]   connecting fails like this from now on, or works again with null
    ["raw", text], ["binary"]                              a frame as it is

A function in a script gets the `Prism` and returns the events it sends.
"""

import copy
import json
import os
import random
import re
import sys
import time
import warnings
from fractions import Fraction
from pathlib import Path
from unittest.mock import MagicMock, patch

for name in ["httpx", "grpc", "grpc.aio", "rime_api", "rime_api.text_to_speech_pb2", "rime_api.speech_to_text_pb2"]:
    sys.modules[name] = MagicMock()  # The SDK's other half: speech over HTTP and gRPC.
sys.path.append(os.environ.get("RIME_SDK", ""))

import asyncio

from meta_realtime import ExactLoop, counted, written
from realtime_harness import EPOCH, Connection, Server, World, play, schema, settle
from rimelabs_sdk import _client as sdk
from rimelabs_sdk import _pcm
from rimelabs_sdk import realtime as r
from rimelabs_sdk.realtime import _client, _protocol
from websockets.datastructures import Headers
from websockets.exceptions import InvalidStatus
from websockets.http11 import Response

from pipecat.adapters.llm.schemas.function_schema import FunctionSchema
from pipecat.adapters.llm.schemas.tools_schema import ToolsSchema
from pipecat.frames import frames as F
from pipecat.metrics.metrics import TTFAMetricsData
from pipecat.processors.frame_processor import FrameProcessor
from pipecat.services.rime.realtime import llm as rime
from pipecat.services.rime.realtime._conversation import RimeStartupParams

warnings.simplefilter("ignore")
OUT = Path(__file__).parents[2] / "testdata" / "realtime_meta"
Service = rime.RimeRealtimeLLMService
rime.websocket_connect = None


async def closed(self):
    pass


sdk.Rime.close = closed


def truncation(v):
    return r.RetentionRatio(retention_ratio=v["retention_ratio"]) if isinstance(v, dict) else v


def settings(v):
    v = copy.deepcopy(v)
    if v.get("tools") is not None:
        v["tools"] = ToolsSchema(standard_tools=[FunctionSchema(name=t["name"], description=t.get("description", ""), properties=t["properties"], required=t.get("required", [])) for t in v["tools"]])
    if v.get("tool_fillers") is not None:
        v["tool_fillers"] = {k: r.PrismFiller(**x) for k, x in v["tool_fillers"].items()}
    if "truncation" in v:
        v["truncation"] = truncation(v["truncation"])
    return Service.Settings.from_mapping(v)


class RimeConnection(Connection):
    gone = False
    close_code = None

    async def close(self):
        if not self.gone:
            self.gone = True
            await super().close()


class RimeServer(Server):
    """Hands what the service sends to `Prism`."""

    def __init__(self, refuse=None):
        super().__init__(refuse)
        self.prism = None

    async def connect(self, uri, *, additional_headers, open_timeout, close_timeout, max_size, max_queue, proxy):
        if isinstance(self.refuse, list):
            status, body, *headers = self.refuse
            raise InvalidStatus(Response(status, "", Headers(*headers), body.encode()))
        if self.refuse:
            raise ConnectionRefusedError(self.refuse)
        assert (open_timeout, max_size, proxy) == (self.prism.connect_s, 2**20, None)
        self.connections.append(RimeConnection(self, uri, additional_headers))
        self.prism.opened()
        return self.connections[-1]

    def give(self, message):
        c = self.connections[-1] if self.connections else None
        if c and not c.gone and not c.ended:
            c.queue.put_nowait(message)

    def sent(self, event):
        self.log.append(self.rename(event))
        self.prism.request(self.log[-1])

    def rename(self, v):
        if isinstance(v, dict):
            return {k: self.rename(x) for k, x in v.items()}
        if isinstance(v, str) and re.match("(evt_)?client-", v):
            return self.ids.setdefault(v, f"#{len(self.ids) + 1}")
        return super().rename(v)

    def receive(self, event):
        self.give(json.dumps({"event_id": "e", **self.real(event)}))

    def end(self, code, reason):
        c = self.connections[-1] if self.connections else None
        if c and not c.gone and not c.ended:
            c.close_code = code
            super().end(code, reason)


class Prism:
    """What Prism has and answers. Ports the `Peer` of upstream's tests."""

    def __init__(self, connect_s=10.0, unversioned=False):
        self.connect_s = connect_s
        self.unversioned = unversioned
        self.out = []
        self.settings = {}
        self.revision = 0
        self.serial = 0
        self.items = 0
        self.replies = []  # Requests that wait for `start`.
        self.history = []
        self.refusals = {}
        self.held = {}
        self.current = None

    def opened(self):
        if "session" not in self.held:
            self.out.append({"type": "session.created", "session": {"id": "s1"}})

    def request(self, event):
        kind = event["type"]
        if kind in self.held:
            self.held[kind].append(event)
        else:
            self.answer(event)

    def answer(self, event):
        kind = event["type"]
        say = self.out.append
        id_ = event.get("event_id")
        ack = {"prism_request_event_id": id_}
        key = "labels" if kind == "session.update" and "prism_response_metadata" in event["session"] else kind
        if self.refusals.get(key):
            code, scope = self.refusals[key].pop(0)
            if code:
                say({"type": "error", "error": {"code": code, "message": "Refused.", "scope": scope, "owner": {"kind": "event", "event_id": id_}}})
                if kind == "response.create":
                    say({"type": "prism.typed_input.ready"})
                return
        if kind == "session.update":
            turn = {**self.settings.get("turn_detection", {}), **event["session"].get("turn_detection", {})}
            self.settings.update(event["session"])
            self.settings["turn_detection"] = turn
            self.revision += 1
            say({"type": "session.updated", **ack, "session": {"id": "s1", "voice": self.settings.get("voice", "v"), "request_id": "q1", **({} if self.unversioned else {"prism_settings_revision": self.revision}), "prism_effective_interrupt_response": turn.get("interrupt_response", True)}})
            say({"type": "prism.typed_input.ready"})
        elif kind == "conversation.item.create":
            self.items += 1
            item = {"id": f"h{self.items}", **event["item"]}
            self.history.append(item["id"])
            say({"type": "conversation.item.created", **ack, "item": {k: x for k, x in item.items() if k in ("id", "type", "call_id")}})
        elif kind == "conversation.item.delete":
            say({"type": "conversation.item.deleted", **ack, "item_id": event["item_id"]})
        elif kind == "prism.playback.drained":
            say({"type": "prism.typed_input.ready"})
        elif kind == "response.cancel":
            self.finish(event["response_id"], "cancelled")
        elif kind == "conversation.item.truncate":
            say({"type": "conversation.item.truncated", "item_id": event["item_id"], "content_index": event["content_index"], "audio_end_ms": event["audio_end_ms"]})
        elif kind == "response.create":
            self.replies.append(event)

    def finish(self, id_, status="completed", ready=True, usage=None, **more):
        self.out.append({"type": "response.done", "response": {"id": id_, "status": status, "metadata": {"prism_drain_token": f"d{id_}"}, **({"usage": usage} if usage else {}), **more}})
        if ready:
            self.out.append({"type": "prism.typed_input.ready"})


# What a script's functions do


def event(kind, **fields):
    return lambda p: p.out.append({"type": kind, **fields})


READY = event("prism.typed_input.ready")


def start(inputs=None, asked=True, **more):
    """A reply starts: the one that was asked for, or one to speech."""

    def act(p):
        request = p.replies.pop(0) if asked and p.replies else None
        p.serial += 1
        p.current = f"r{p.serial}"
        response = {"id": p.current, **({} if p.unversioned else {"prism_settings_revision": p.revision}), "metadata": request["response"].get("metadata") if request and "response" in request else {"prism_cause": "user_audio"}}
        if inputs is not None:
            response["prism_input_item_ids"] = inputs
        for k, v in more.items():
            if k == "metadata":
                response["metadata"] = {**response["metadata"], **v}
            else:
                response[k] = v
        p.out.append({"type": "response.created", "response": response, **({"prism_request_event_id": request["event_id"]} if request else {})})

    return act


def part(kind, item="m", id_=None, **fields):
    def act(p):
        ref = id_ or p.current
        p.out.append({"type": kind, "response_id": ref, "output_index": 0, "item_id": f"{item}-{ref}", "content_index": 0, **fields})

    return act


def begin(item="m", id_=None):
    def act(p):
        ref = id_ or p.current
        p.out.append({"type": "response.output_item.added", "response_id": ref, "output_index": 0, "item": {"id": f"{item}-{ref}", "type": "message"}})

    return act


def text(delta, item="m", id_=None):
    return part("response.text.delta", item, id_, delta=delta)


def full(words, item="m", id_=None):
    return part("response.text.done", item, id_, text=words)


def audio(size, item="m", id_=None):
    return part("response.audio.delta", item, id_, delta=f"audio:{size}")


def quiet(item="m", id_=None):
    return part("response.audio.done", item, id_)


def message(words="Hi.", size=9600, item="m", id_=None):
    return [begin(item, id_), text(words, item, id_), full(words, item, id_), audio(size, item, id_), quiet(item, id_)]


def end(status="completed", id_=None, **more):
    return lambda p: p.finish(id_ or p.current, status, **more)


def call(id_, name="slow", arguments="{}", response=None):
    return lambda p: p.out.append({"type": "response.function_call_arguments.done", "response_id": response or p.current, "output_index": 1, "item_id": f"i-{id_}", "call_id": id_, "name": name, "arguments": arguments})


def refuse(kind, *codes, scope="event"):
    """The next requests of this kind fail with these codes; None lets one through."""
    return lambda p: p.refusals.setdefault(kind, []).extend((c, scope) for c in codes)


def hold(kind):
    return lambda p: p.held.setdefault(kind, [])


def let(kind):
    def act(p):
        for e in p.held.pop(kind, []):
            p.answer(e)

    return act


def fault(code="oops", text="It broke.", scope="session", **owner):
    return event("error", error={"code": code, "message": text, "scope": scope, "owner": {"kind": scope, **owner}})


def frame(name, *more, **fields):
    return ["frame", name, fields, *more]


def say(role, text, **more):
    return {"role": role, "content": text, **more}


def adds(messages, run_llm=None):
    return frame("LLMMessagesAppendFrame", messages=messages, run_llm=run_llm)


def update(**delta):
    return frame("LLMUpdateSettingsFrame", delta=delta)


def sound(n, rate=16000, channels=1):
    return frame("InputAudioRawFrame", bytes=n, rate=rate, channels=channels)


CONTEXT = ["context", "down"]
ASK = ["context", "up"]
USER = say("user", "Hello.")
OPENING = [["say", USER], CONTEXT]
BOT_STOPS = frame("BotStoppedSpeakingFrame", "up")
INTERRUPT = frame("InterruptionFrame")
END = frame("EndFrame")
FIRST = [*OPENING, start(), *message(), end(), BOT_STOPS]
USAGE = {"input_tokens": 5, "output_tokens": 7, "total_tokens": 12, "context_window": 9000}


class RimeWorld(World):
    forced = False

    def __init__(self, module, prism):
        super().__init__(module)
        self.prism = prism
        self.contexts = {}
        self.recorded = []
        self.outputs = []

    def take(self):
        out = [counted([x for x in self.log if isinstance(x, dict) or x[0] not in ("up", "down")]), [x for x in self.log if isinstance(x, list) and x[0] in ("up", "down")]]
        self.log.clear()
        return json.loads(json.dumps(out))

    def delta(self, v):
        return settings(v)

    def describe(self, f):
        if isinstance(f, F.ErrorFrame):
            # A failed transcription is reported as the `repr` of the SDK's object, which Blood does not copy.
            error = re.sub(r"^RealtimeFault\(code='(.*?)', message='(.*?)'.*", r"\1: \2", f.error)
            return ["ErrorFrame", error, f.category.name, self.forced or f.category.is_permanent]
        if isinstance(f, (F.TTSStartedFrame, F.TTSStoppedFrame)):
            return [type(f).__name__, self.contexts.setdefault(f.context_id, f"@{len(self.contexts) + 1}")]
        if isinstance(f, F.LLMFullResponseStartFrame):
            return [*super().describe(f), f.metadata["rime"]]
        return super().describe(f)

    def describe_metric(self, d):
        if isinstance(d, TTFAMetricsData):
            return ["TTFAMetricsData", round(d.ttfa, 3), round(d.ttfb, 3), round(d.leading_silence, 3)]
        return super().describe_metric(d)

    def build_frame(self, name, x):
        if name == "InputAudioRawFrame":
            return F.InputAudioRawFrame(audio=bytes(x["bytes"]), sample_rate=x["rate"], num_channels=x["channels"])
        return super().build_frame(name, x)

    async def step(self, svc, step):
        self.recorded.append(step)
        if step[0] == "refuse":
            self.server.refuse = step[1]
        elif step[0] == "raw":
            self.server.give(step[1])
        elif step[0] == "binary":
            self.server.give(b"{}")
        else:
            await super().play(svc, step)
        await settle()
        self.outputs.append(self.take())

    async def play(self, svc, step):
        self.server.prism = self.prism
        if callable(step):
            step(self.prism)
        else:
            await self.step(svc, step)
        while self.prism.out:
            await self.step(svc, ["server", self.prism.out.pop(0)])


TOOL = {"name": "extra", "description": "An extra.", "properties": {"q": {"type": "string"}}, "required": ["q"]}
FULL = {
    "system_instruction": "Be brief.", "voice": "luna", "interrupt_on_speech": False, "speed": 1.1, "truncation": {"type": "retention_ratio", "retention_ratio": 0.5}, "response_metadata": {"team": "a"},
    "interrupt_min_words": 3, "interrupt_phrases": ["stop"], "acknowledgment_phrases": [], "tools": [TOOL], "tool_fillers": {"extra": {"type": "text", "text": "One moment."}},
}
ALL = ["quick", "slow", "later"]


def scripted():
    c = {}
    c["replies"] = dict(script=[
        *FIRST, ["written", say("assistant", "Hi."), ["m-r1"]], ["wait", 500], event("input_audio_buffer.speech_started", item_id="u1", audio_start_ms=10), ["wait", 300],
        event("conversation.item.input_audio_transcription.delta", item_id="u1", delta="How "), event("conversation.item.input_audio_transcription.delta", item_id="u1", delta="are"),
        event("conversation.item.input_audio_transcription.delta", item_id="u1", delta="x", transcript="How are you"), event("input_audio_buffer.speech_stopped", item_id="u1", audio_end_ms=900), event("input_audio_buffer.committed", item_id="u1"),
        event("conversation.item.input_audio_transcription.completed", item_id="u1", transcript="How are you?"), ["written", say("user", "How are you?"), ["u1"]], ["wait", 200], start(["u1"], metadata={"team": "a", "prism_instruction_item_id": "n"}),
        begin(), ["wait", 100], text("Fi"), text("ne."), audio(4800), ["wait", 50], audio(4801 * 2), full("Fine."), quiet(), begin("k"), full("Bye.", "k"), audio(960, "k"), end(usage=USAGE), text("late"), BOT_STOPS, BOT_STOPS, CONTEXT, READY, END,
    ])
    c["everything set"] = dict(settings=FULL, options={"request_id": "mine", "turn_detection": {"eagerness": "low", "end_of_turn_timeout_ms": 2000, "end_of_turn_min_silence_ms": 100}}, script=[*FIRST, END])
    c["the user speaks first"] = dict(tools=ALL, script=[sound(3200), CONTEXT, sound(100), sound(1280), start(), end(), sound(4800, 24000), sound(9600, 48000, 2), sound(640, 8000), sound(882, 44100), sound(600, 48000, 3), sound(882, 44100), sound(882, 22050), END])
    c["bad audio"] = dict(script=[*OPENING, sound(3), sound(10), INTERRUPT, adds([USER], True)])
    c["too much audio"] = dict(script=[sound(1_900_000), sound(30_000), sound(10)])
    c["interruptions"] = dict(script=[
        *OPENING, start(), begin(), text("Once"), audio(48000), ["wait", 300], INTERRUPT, text(" more"), audio(960), ["written", say("assistant", "Once"), ["m-r1"]],
        adds([say("user", "And?")], True), ASK, INTERRUPT, start(), begin(), audio(10), ["wait", 10], adds([say("user", "Now?")], True), ASK, start(), *message(size=4800), end(), ["wait", 900], INTERRUPT, INTERRUPT,
        start(asked=False), *message(size=4800), *message("Two.", 4800, "k"), end(), ["wait", 150], INTERRUPT,
    ])
    c["an interruption while others wait"] = dict(script=[*FIRST, hold("response.cancel"), hold("conversation.item.truncate"), start(asked=False), begin(), audio(4800), start(asked=False), begin(), audio(4800), ["wait", 40], INTERRUPT, INTERRUPT, let("response.cancel"), ["wait", 40], let("conversation.item.truncate"), END])
    c["appended messages"] = dict(script=[
        adds([say("user", "Early.")]), *OPENING, start(), adds([say("system", "Be kind."), say("user", [{"type": "text", "text": "One"}, {"type": "text", "text": "two"}])], True), *message(), end(), ASK, start(), end(), ASK, adds([say("user", "Three.")], False),
        adds([say("user", {"type": "x"})], True), adds([say("user", [{"type": "image_url", "image_url": {"url": "data:image/jpeg;base64,AA"}}])], True), adds([say("assistant", None, tool_calls=[{"id": "c", "type": "function", "function": {"name": "f", "arguments": "{}"}}])], True), ASK,
    ])
    c["a turn answers what was appended"] = dict(script=[*FIRST, adds([say("user", "A")], True), start(asked=False), ASK, end(), hold("conversation.item.create"), adds([say("user", "B")], True), start(asked=False), let("conversation.item.create"), end(), ASK, start(), end(), END])
    done = say("assistant", None, tool_calls=[{"id": "c1", "type": "function", "function": {"name": "slow", "arguments": '{"q": 1}'}}])
    history = [say("system", "S."), say("developer", "D."), say("user", "U."), done, say("tool", "4", tool_call_id="c1"), say("assistant", "Four."), say("user", ""), say("user", "More.")]
    c["a history to open with"] = dict(script=[*[["say", m] for m in history], CONTEXT, start(), end()])
    c["a call still open"] = dict(script=[["say", USER], ["say", done], CONTEXT, sound(1280), adds([USER], True), ASK, start()])
    c["a refused history"] = dict(script=[refuse("conversation.item.create", "bad"), ["say", USER], ["say", say("assistant", "B")], CONTEXT, start(), end(), refuse("conversation.item.create", None, "bad"), adds([say("user", "C"), say("user", "D")], True), ASK, start(), end(), refuse("conversation.item.create", "bad", scope="session"), adds([say("user", "E")], True), adds([USER], True)])
    c["tools"] = dict(tools=ALL, script=[
        *OPENING, start(), call("c1", "quick", '{"q": 3}'), call("c1", "quick"), end(), CONTEXT, ASK, start(), call("c2"), call("c3"), ["result", "c2", {"a": 1}, "final"], ASK, end(), ["result", "c3", "x", "final"], ASK, ASK, start(), *message(), end(),
        start(asked=False), call("c4", "missing"), end(), ASK, start(), end(), END,
    ])
    c["a round that is over"] = dict(tools=ALL, script=[
        *FIRST, start(asked=False), call("c1"), end(), start(asked=False), end(), ["result", "c1", 5, "final"], ASK, start(), *message(), end(), start(asked=False), call("c2"), end(), INTERRUPT, ["result", "c2", 6, "final"], ASK,
        start(asked=False), call("c3"), call("c4"), end(), fault("tool_result_timeout", "Too slow.", "tool_roundtrip", call_ids=["c3"]), ["result", "c3", 1, "final"], ASK, start(), end(), ["result", "c4", 2, "final"], ASK, start(), end(), fault("tool_result_timeout", "Too slow.", "tool_roundtrip", call_ids=["c4"]),
    ])
    c["progress"] = dict(tools=ALL, script=[
        *FIRST, start(asked=False), call("c1", "later"), end(), ["result", "c1", {"n": 1}, "partial"], ASK, start(), *message(), end(), ["written", say("assistant", "Hi."), ["m-r3"]], ["result", "c1", {"n": 2}, "final"], ASK, start(), end(),
        start(asked=False), call("c2", "later"), end(), ["result", "c2", 1, "partial"], frame("LLMCancelFunctionCallsFrame", tool_call_ids=["c2"]), ASK, start(), end(), frame("LLMMessagesTransformFrame", keep_last=1, run_llm=True), ["apply"], ASK, start(), end(),
    ])
    c["a refused continuation"] = dict(tools=ALL, script=[*FIRST, start(asked=False), call("c1", "quick"), end(), refuse("response.create", "tool_continuation_unavailable"), ASK, start(), end(), start(asked=False), call("c2", "quick"), end(), refuse("response.create", "other"), ASK, adds([USER], True), ASK, start(), end()])
    c["a refused result"] = dict(tools=ALL, script=[*FIRST, start(asked=False), refuse("conversation.item.create", "bad"), call("c1", "quick"), end(), ASK])
    c["edits"] = dict(tools=ALL, script=[
        ["say", say("user", "One.")], ["say", say("assistant", "Two.")], CONTEXT, start(), *message(), end(), ["written", say("assistant", "Hi."), ["m-r1"]], frame("LLMMessagesUpdateFrame", messages=[say("system", "Zero."), say("user", "One."), done, say("tool", "4", tool_call_id="c1"), say("assistant", "Hi.")], run_llm=True), ["apply"], ASK, start(), end(),
        frame("LLMMessagesTransformFrame", keep_last=1, run_llm=False), ["apply"], refuse("conversation.item.delete", "gone"), frame("LLMMessagesTransformFrame", keep_last=0, run_llm=True), ["apply"], ASK, start(), end(),
        event("input_audio_buffer.speech_stopped", item_id="u9", audio_end_ms=1), frame("LLMMessagesUpdateFrame", messages=[say("user", "New.")], run_llm=False), ["apply"], ["written", say("user", "Old."), ["u9"]],
    ])
    c["messages that play one after another"] = dict(script=[
        *FIRST, start(asked=False), *message("One.", 9600, "a"), ["wait", 100], *message("Two.", 9600, "b"), end(), ["wait", 100], BOT_STOPS, ["wait", 50], INTERRUPT, start(asked=False), begin("c"), audio(9600, "c"), BOT_STOPS, ["wait", 30], INTERRUPT,
        start(asked=False), *message("Three.", 4800, "d"), end(), start(asked=False), *message("Four.", 4800, "e"), end(), ["wait", 20], INTERRUPT, start(asked=False), *message(size=960), end(), BOT_STOPS, ["wait", 10], INTERRUPT, start(asked=False), begin("f"), begin("g"), audio(960, "f"), audio(960, "g"), audio(960, "f"), quiet("f"), quiet("g"), ["wait", 5], INTERRUPT,
    ])
    c["edits before there is a session"] = dict(script=[hold("session"), *OPENING, frame("LLMMessagesUpdateFrame", messages=[say("user", "Other.")], run_llm=True), ["apply"], event("session.created", session={"id": "s"}), start(), end(), ASK, start(), end()])
    c["settings"] = dict(tools=ALL, settings={"tools": [TOOL], "system_instruction": "A."}, script=[
        *FIRST, update(voice="nova", system_instruction="B."), update(voice="nova"), update(speed=0.9, interrupt_on_speech=False), update(interrupt_min_words=2, interrupt_phrases=["no"]), update(truncation="disabled", response_metadata={"a": "b"}), update(response_metadata=None),
        update(tools=[], tool_fillers={}), update(tools=[TOOL], tool_fillers={"extra": {"type": "auto", "instructions": "Hum."}}), update(tool_fillers={"other": {"type": "none"}}), update(voice=None), update(speed=3), update(interrupt_min_words=0), update(temperature=1.0), update(model="x"),
        update(truncation="most"), update(response_metadata={"prism_x": "y"}), refuse("session.update", "bad"), update(voice="c"), refuse("labels", "bad"), update(voice="d", response_metadata={"e": "f"}), update(voice="d"), frame("LLMSetToolsFrame", tools=["quick"]), CONTEXT, frame("LLMSetToolsFrame", tools=["quick"]), refuse("session.update", "bad", scope="session"), update(voice="e"), update(voice="f"),
    ])
    c["settings while others wait"] = dict(script=[update(voice="early"), *OPENING, start(), end(), hold("session.update"), update(voice="b"), adds([say("user", "A")], True), sound(1280), start(asked=False), end(), let("session.update"), ASK, start(), end()])
    c["without tools"] = dict(tools=ALL, script=[
        *FIRST, frame("LLMSetToolChoiceFrame", tool_choice="none"), adds([USER], True), ASK, start(), *message(), end(), frame("LLMSetToolChoiceFrame", tool_choice="auto"), adds([USER], True), ASK, start(), call("c1", "quick"), end(), frame("LLMSetToolChoiceFrame", tool_choice="required"), ASK, start(), end(),
        frame("LLMSetToolChoiceFrame", tool_choice="none"), adds([USER], True), ASK, start(), call("c2", "quick"), adds([USER], True),
    ])
    c["without tools, and they don't come back"] = dict(tools=ALL, script=[*FIRST, frame("LLMSetToolChoiceFrame", tool_choice="none"), adds([USER], True), refuse("session.update", None, "bad"), ASK, start(), end()])
    c["without tools, unversioned"] = dict(tools=ALL, unversioned=True, script=[*FIRST, frame("LLMSetToolChoiceFrame", tool_choice="none"), adds([USER], True), ASK, hold("session.update"), start(), let("session.update"), end(), update(voice="x"), start(asked=False), call("c1", "quick"), end()])
    c["text only"] = dict(script=[*FIRST, frame("LLMConfigureOutputFrame", skip_tts=True), adds([USER], True), frame("LLMConfigureOutputFrame", skip_tts=False), ASK, start(), *message(), end(), adds([USER], True), ASK, start(), *message(), end()])
    c["playback discarded"] = dict(options={"playback": "discard"}, script=[*OPENING, start(), *message(), end(ready=False), READY, start(asked=False), start(asked=False), end(ready=False), end(id_="r2", ready=False), INTERRUPT, END])
    c["not admitted"] = dict(script=[hold("session.update"), *OPENING, let("session.update"), refuse("response.create", "typed_turn_busy"), adds([USER], True), start(), end(ready=False), ASK, ["wait", 500], READY, start(), end(ready=False), adds([USER], True), ASK, ["wait", 29999], ["wait", 1], READY, adds([USER], True), ASK, start(), end()])
    c["no answers"] = dict(script=[*FIRST, hold("conversation.item.create"), adds([USER], True), ["wait", 9999], ["wait", 1], adds([USER], True), sound(100)])
    c["no answer to a cancellation"] = dict(script=[*OPENING, start(), hold("response.cancel"), INTERRUPT, ["wait", 10000], adds([USER], True)])
    c["no reply comes"] = dict(script=[*FIRST, adds([USER], True), ASK, ["wait", 9999], ["wait", 21000]])
    c["errors"] = dict(script=[
        *FIRST, fault("odd", "An utterance failed.", "utterance"), event("conversation.item.input_audio_transcription.failed", item_id="u1", error={"code": "asr", "message": "Not heard."}), fault("odd", "", "response", response_id="r1"), event("surprise"),
        event("session.idle_timeout", reason="idle_timeout", idle_timeout_s=60), event("response.output_item.added", response_id="r1", output_index=0, item={"id": "z", "type": "function_call"}), text("x", "unknown"), adds([USER], True), start(),
    ])
    for secs in [1234567.5, 99999.95, 0.5]:
        c[f"idle for {secs} s"] = dict(script=[*FIRST, event("session.idle_timeout", reason="idle_timeout", idle_timeout_s=secs)])
    c["the session fails"] = dict(script=[*OPENING, start(), begin(), fault("over", "Time is up.", "session"), text("x"), adds([USER], True)])
    for name, step in {"nonsense": ["raw", "{"], "a list": ["raw", "[]"], "bytes": ["binary"], "a wrong field": ["server", {"type": "input_audio_buffer.speech_started", "item_id": 5, "audio_start_ms": 1}], "a second content": ["server", {"type": "response.text.done", "response_id": "r1", "output_index": 0, "item_id": "m", "content_index": 1, "text": "x"}], "closed": ["close", 1000, ""], "lost": ["close", 1011, "x"]}.items():
        c[name] = dict(script=[*FIRST, step, adds([USER], True)])
    c["lost while a message is written"] = dict(script=[*FIRST, hold("conversation.item.create"), adds([USER], True), ["close", 1011, "x"]])
    c["lost before the session"] = dict(script=[hold("session"), *OPENING, ["close", 1011, "x"]])
    c["another event before the session"] = dict(script=[hold("session"), *OPENING, start(), sound(10)])
    c["no session comes"] = dict(script=[hold("session"), *OPENING, ["wait", 9999], ["wait", 1], ["wait", 30000]])
    c["the settings are refused"] = dict(script=[refuse("session.update", "bad_voice"), *OPENING, adds([USER], True)])
    c["the settings go unanswered"] = dict(script=[hold("session.update"), *OPENING, ["wait", 60000]])
    refusals = {"refused": [401, ""], "refused with a reason": [403, '{"error": {"message": "No."}}'], "busy": [503, "{}"], "limited": [429, "", {"Retry-After": "5"}], "limited for long": [429, "", {"retry-after": "100"}], "not found": [404, "x"], "unreachable": "no route"}
    for name, how in refusals.items():
        c[name] = dict(refuse=how, script=[*OPENING, ["wait", 1999], ["wait", 3001], ["refuse", None], ["wait", 9000], start(), end()])
    c["always busy"] = dict(refuse=[500, ""], script=[*OPENING, ["wait", 60000], ["refuse", None], ["wait", 60000]])
    c["no retries"] = dict(refuse=[500, ""], options={"startup": {"max_retries": 0}}, script=[*OPENING, ["wait", 9000]])
    c["short of time"] = dict(options={"timeouts": {"connect_s": 1.0, "ready_s": 2.0, "request_s": 0.5}, "startup": {"attempt_timeout": 0.25}}, script=[hold("session"), *OPENING, ["wait", 249], ["wait", 1]])
    c["the end while a reply runs"] = dict(script=[*OPENING, start(), sound(882, 44100), END, ["wait", 100], *message(), end(), ["wait", 100]])
    c["the end takes too long"] = dict(script=[*OPENING, start(), END, ["wait", 4990], ["wait", 20], end()])
    c["the end without a context"] = dict(script=[sound(100), END])
    c["the end while it can't connect"] = dict(refuse=[500, ""], script=[*OPENING, END, ["wait", 9000]])
    c["cancelled"] = dict(script=[*OPENING, start(), begin(), audio(9600), frame("CancelFrame"), sound(10)])
    c["pictures"] = dict(script=[frame("InputImageRawFrame"), *FIRST, frame("InputImageRawFrame"), frame("ServiceSwitcherRequestMetadataFrame")])
    return c


def random_script(rng):
    """A conversation in which much happens at once. Prism holds back answers and refuses some requests."""
    steps = [*([["say", m] for m in random_history(rng)] if rng.random() < 0.15 else []), ["say", USER], *([["say", say("assistant", "A.")]] if rng.random() < 0.3 else []), CONTEXT]
    calls, open_calls, replies, held = 0, [], 0, None
    n = 0
    live = False
    for _ in range(rng.randrange(5, 40)):
        n += 1
        what = rng.random()
        if what < 0.2:
            steps += [start(asked=rng.random() < 0.8)]
            replies, live = replies + 1, True
        elif what < 0.36 and live:
            steps += rng.choice([message(f"T{n}.", rng.choice([480, 9600, 48000]), f"m{n}"), [begin(f"b{n}"), text("x", f"b{n}"), audio(4800, f"b{n}")], message(f"T{n}.", 960, f"m{n}")])
        elif what < 0.46 and live:
            calls += 1
            name = rng.choice(["quick", "slow", "later"])
            steps += [call(f"c{calls}", name, '{"q": 1}')]
            if name != "quick":
                open_calls.append(f"c{calls}")
        elif what < 0.6 and live:
            steps += [end(rng.choice(["completed", "completed", "failed"]), usage=rng.choice([None, USAGE]))]
            live = rng.random() < 0.2
        elif what < 0.68:
            steps += [adds([say("user", f"Q{n}.")], rng.choice([True, True, False, None]))]
        elif what < 0.78:
            steps += [ASK]
        elif what < 0.84 and open_calls:
            id_ = rng.choice(open_calls)
            how = rng.choice(["final", "final", "partial"])
            steps += [["result", id_, n, how]]
            if how == "final":
                open_calls.remove(id_)
        elif what < 0.88:
            steps += [INTERRUPT]
        elif what < 0.91:
            steps += [["wait", rng.choice([3, 77, 250, 1234])]]
        elif what < 0.93:
            steps += [BOT_STOPS]
        elif what < 0.95:
            steps += rng.choice([[update(voice=rng.choice("abc"))], [update(system_instruction=f"S{n}")], [frame("LLMSetToolChoiceFrame", tool_choice=rng.choice(["none", "auto"]))], [frame("LLMConfigureOutputFrame", skip_tts=rng.random() < 0.5)], [sound(rng.choice([1280, 3000]))]])
        elif what < 0.97:
            steps += rng.choice([[frame("LLMMessagesTransformFrame", keep_last=rng.choice([0, 1, 2]), run_llm=rng.random() < 0.5), ["apply"], ASK], [frame("LLMMessagesUpdateFrame", messages=[say("user", f"U{n}")], run_llm=rng.random() < 0.5), ["apply"], ASK]])
        elif held:
            steps += [let(held)]
            held = None
        else:
            held = rng.choice(["conversation.item.create", "session.update", "response.cancel", "conversation.item.truncate"])
            steps += [rng.choice([hold(held), refuse(held, "bad")])]
    if held:
        steps += [let(held)]
    return [*steps, *([END, ["wait", 6000]] if rng.random() < 0.3 else [])]


def record(case):
    """Plays a case and puts in what Prism answered."""
    prism = Prism(case.get("options", {}).get("timeouts", {}).get("connect_s", 10.0), case.pop("unversioned", False))
    w = RimeWorld("pipecat.services.rime.realtime.llm", prism)
    if case.get("tools"):
        w.context.set_tools(schema(case["tools"]))
    push = FrameProcessor.push_error

    async def noting(self, *args, force_treat_as_permanent=False, **kwargs):
        w.forced = force_treat_as_permanent
        await push(self, *args, force_treat_as_permanent=force_treat_as_permanent, **kwargs)

    def make():
        o = dict(case.get("options", {}))
        for name, of in [("turn_detection", r.TurnDetection), ("timeouts", r.RealtimeTimeouts), ("startup", RimeStartupParams)]:
            if name in o:
                o[name] = of(**o[name])
        svc = Service(settings=settings(case.get("settings", {})), **o)
        # It may wait for a reply, and time has stopped after the script.
        svc.cleanup = lambda: closed(svc)
        return svc

    async def connect(*args, **kwargs):
        w.server.prism = prism
        return await w.server.connect(*args, **kwargs)

    def now():
        # Milliseconds played are cut to whole ones, so a difference of times has to be exact.
        return Fraction(round(asyncio.get_running_loop().now * 1e6), 10**6)

    os.environ["RIME_API_KEY"] = "key"
    with (
        patch("realtime_harness.Server", RimeServer), patch("realtime_harness.VirtualLoop", ExactLoop), patch.object(FrameProcessor, "push_error", noting), patch("rimelabs_sdk.realtime._client.connect", connect),
        patch("time.monotonic", now), patch("pipecat.services.rime.realtime._conversation.uuid4", lambda: __import__("uuid").uuid4()),
    ):
        first = play(w, make, case["script"], refuse=case.get("refuse"), setup=case.get("setup"))[0]
    case["script"] = w.recorded
    case["want"] = [first, *w.outputs]
    return case


def limits():
    """Cases of what is kept at most, too long to record: `python rime_realtime.py limits`."""
    c = {}
    delta = lambda i, t="a": event("conversation.item.input_audio_transcription.delta", item_id=f"u{i}", delta=t)
    c["transcripts"] = dict(script=[*FIRST, *[delta(i) for i in range(129)]])
    c["a long transcript"] = dict(script=[*FIRST, delta(1, "a" * 65536), delta(1)])
    c["a long message"] = dict(script=[*OPENING, start(), begin(), text("é" * 65536), text("a")])
    c["messages"] = dict(script=[*OPENING, start(), *[begin(f"m{i}") for i in range(129)]])
    c["operations"] = dict(script=[hold("session"), *OPENING, *[adds([say("user", f"{i}")]) for i in range(130)]])
    c["interruptions"] = dict(script=[*OPENING, start(), hold("response.cancel"), *[INTERRUPT for _ in range(130)]])
    c["replies that wait"] = dict(script=[*OPENING, start(), *[x for _ in range(130) for x in (adds([USER], True), ASK)]])
    c["many replies"] = dict(tools=ALL, script=[*FIRST, start(asked=False), call("c1", "later"), end(), *[x for i in range(140) for x in (start(asked=False), end())], ["result", "c1", 1, "final"], ASK, start(), end(), text("x", "m", "r3"), end(id_="r3")])
    c["replies that go on"] = dict(script=[*FIRST, *[start(asked=False) for _ in range(130)]])
    c["replies with open calls"] = dict(tools=ALL, script=[*FIRST, *[x for i in range(130) for x in (start(asked=False), call(f"c{i}"), end())]])
    c["receipts"] = dict(options={"playback": "discard"}, script=[*OPENING, start(), end(), *[start(asked=False) for _ in range(130)]])
    c["results"] = dict(tools=ALL, script=[*FIRST, start(asked=False), *[call(f"c{i}") for i in range(40)], end(), *[["result", f"c{i}", i, "final"] for i in range(40)], ASK, start(), end()])
    c["replies without tools"] = dict(tools=ALL, script=[*FIRST, frame("LLMSetToolChoiceFrame", tool_choice="none"), *[x for _ in range(131) for x in (adds([USER], True), ASK, start(), end())], start(asked=False, prism_settings_revision=2)])
    c["calls"] = dict(tools=ALL, script=[*FIRST, start(asked=False), *[call(f"c{i}", "missing") for i in range(1025)]])
    return c


def random_history(rng):
    """Messages Prism's history may not be able to hold."""
    out, n = [], 0
    for _ in range(rng.randrange(1, 6)):
        n += 1
        call_ = {"id": rng.choice([f"h{n}", f"h{n}", "h1", ""]), "type": rng.choice(["function", "function", "function", "custom"]), "function": rng.choice([{"name": "f", "arguments": "{}"}, {"name": "f", "arguments": "{}"}, {"name": "", "arguments": "{}"}, {"name": "f"}])}
        text_ = rng.choice(["A", "", None, [{"type": "text", "text": "B"}], [{"type": "text", "text": "B"}, {"type": "text", "text": "C"}], [], [{"type": "input_audio"}]] if rng.random() < 0.3 else ["A"])
        out += rng.choice([[say("user", text_)], [say("system", text_)], [say("developer", text_)], [say("assistant", text_)], [say("assistant", text_, tool_calls=[call_]), say("tool", rng.choice(["R", [{"type": "text", "text": "R"}]]), tool_call_id=call_["id"])], [say("assistant", None, tool_calls=[call_])], [say("tool", "R", tool_call_id="h9")]])
    return out


def random_cases(count, seed):
    rng = random.Random(seed)
    for i in range(count):
        yield {"name": f"random {seed}/{i}", "tools": ALL, "script": random_script(rng)}


HI = 1_700_000_000  # Tue, 14 Nov 2023 22:13:20 GMT
EVENTS = [
    {"type": "session.updated", "session": {"id": "s", "request_id": "q", "version": "1", "voice": "v", "speed": 1.0, "prism_settings_revision": 3, "prism_effective_interrupt_response": True, "truncation": {"type": "retention_ratio", "retention_ratio": 0.5}, "prism_response_metadata": {"a": "b"},
     "turn_detection": {"eagerness": "low", "prism_end_of_turn_timeout_ms": 2000, "end_of_turn_min_silence_ms": 5, "interrupt_min_words": 2, "interrupt_phrases": ["a"]}, "prism_tool_waits": {"result_timeout_s": 5, "continuation_timeout_s": 6.5}, "prism_review": {"timeout_ms": 500, "on_timeout": "say", "timeout_line": "l"}}},
    {"type": "session.created", "session": {"id": "s"}, "server_time_ms": 5, "event_id": "e", "prism_request_event_id": "r"},
    {"type": "conversation.item.created", "item": {"id": "i", "type": "message"}}, {"type": "conversation.item.created", "item": {"id": "i", "type": "function_call_output", "call_id": "c"}},
    {"type": "prism.conversation", "items": [{"id": "a", "type": "message", "role": "user", "text": "t"}, {"id": "b", "type": "function_call", "call_id": "c", "name": "n", "arguments": "{}"}, {"id": "o", "type": "function_call_output", "call_id": "c", "output": ""}]},
    {"type": "conversation.item.deleted", "item_id": "i"}, {"type": "session.idle_timeout", "reason": "idle_timeout", "idle_timeout_s": 60}, {"type": "conversation.item.truncated", "item_id": "i", "content_index": 0, "audio_end_ms": 5, "prism_kept_text": "k"},
    {"type": "prism.typed_input.ready"}, {"type": "prism.input_audio_buffer.speech_hint", "audio_start_ms": 5}, {"type": "input_audio_buffer.speech_started", "item_id": "i", "audio_start_ms": 5.0}, {"type": "input_audio_buffer.speech_stopped", "item_id": "i", "audio_end_ms": 5, "prism_end_reason": "r"},
    {"type": "input_audio_buffer.committed", "item_id": "i"}, {"type": "conversation.item.input_audio_transcription.delta", "item_id": "i", "delta": "d", "transcript": "t"}, {"type": "conversation.item.input_audio_transcription.completed", "item_id": "i", "transcript": "t"},
    {"type": "conversation.item.input_audio_transcription.failed", "item_id": "i", "error": {"code": "c", "message": "m"}},
    {"type": "response.created", "response": {"id": "r", "prism_settings_revision": 1, "prism_input_item_ids": ["a"], "metadata": {"prism_cause": "proactive", "prism_parent_response_id": "p", "prism_input_item_id": "i", "prism_instruction_item_id": "n", "x": "y"}}},
    {"type": "response.done", "response": {"id": "r", "status": "completed", "status_details": {"reason": "r"}, "prism_truncation": {"items_left_out": 2, "first_kept_item_id": "f"}, "usage": USAGE, "metadata": {"prism_drain_token": "t"}}},
    {"type": "response.function_call_arguments.done", "response_id": "r", "output_index": 0, "call_id": "c", "item_id": "i", "name": "n", "arguments": "{}"},
    {"type": "response.output_item.added", "response_id": "r", "output_index": 0, "item": {"id": "i", "type": "message"}}, {"type": "response.text.done", "response_id": "r", "output_index": 0, "item_id": "i", "content_index": 0, "text": "t"},
    {"type": "response.audio.delta", "response_id": "r", "output_index": 0, "item_id": "i", "content_index": 0, "delta": "AAAA"},
    {"type": "error", "error": {"code": "c", "message": "m", "scope": "event", "param": "p", "correlation_id": "c", "owner": {"kind": "event", "event_id": "e", "response_id": "r", "item_id": "i", "call_ids": ["a"]}}},
    {"type": "prism.review.requested", "review_id": "v", "response_id": "r", "item_id": "i", "index": 0, "text": "t"}, {"type": "response.unheard"},
]
ODD = [None, "", "x", 0, 1, -1, 2.5, 3.0, True, False, [], [1], ["a", ""], {}, {"a": 1}, "[1]", "{", "AAA", "A===", 1e300, 20000, "review", "auto"]


def mutated(rng, v):
    """The event with something else in one place, or without it."""
    v = copy.deepcopy(v)
    places = []

    def walk(x):
        for k in list(x) if isinstance(x, dict) else range(len(x)):
            places.append((x, k))
            if isinstance(x[k], (dict, list)):
                walk(x[k])

    walk(v)
    x, k = rng.choice(places)
    if isinstance(x, dict) and rng.random() < 0.25:
        del x[k]
    else:
        x[k] = rng.choice(ODD)
    return v


def why(f):
    """None if it works, else what is wrong."""
    try:
        f()
    except Exception as e:
        return str(e)


def decoded(raw, session):
    try:
        e = _protocol.decode(raw, session)
    except Exception as e:
        return {"error": str(e)}
    return e and json.loads(raw)["type"]


def refused(status, headers, body):
    e = _client._handshake_error(InvalidStatus(Response(status, "", Headers(headers), body.encode())))
    return [str(e), e.retry_after_s]


def dialled(**options):
    """What is wrong with the arguments of `connect`."""

    async def go():
        async def unreachable(*args, **kwargs):
            raise ConnectionRefusedError

        with patch("rimelabs_sdk.realtime._client.connect", unreachable):
            async with sdk.Rime(api_key="k").realtime.connect(**options):
                pass

    said = why(lambda: asyncio.run(go()))
    return None if said == "Realtime endpoint is unavailable" else said


def values(rng, count):
    events = [[json.dumps(e), "s"] for e in EVENTS] + [[t, "s"] for t in ["", "5", "[]", "{", '{"type": 5}']]
    events += [[json.dumps(e), None] for e in EVENTS if "response" in e["type"]] + [[json.dumps(mutated(rng, rng.choice(EVENTS))), "s"] for _ in range(count)]
    dates = ["5", " 7 ", "007", "-1", "1.5", "", "Tue, 14 Nov 2023 22:14:20 GMT", "Tue, 14 Nov 2023 22:00:00 GMT", "Tue, 14 Nov 2023 22:14:20 +0000", "Tuesday, 14-Nov-23 22:14:20 GMT", "Tuesday, 14-Nov-73 22:13:19 GMT", "Tuesday, 14-Nov-73 22:14:20 GMT", "Monday, 01-Jan-24 00:00:00 GMT",
             "Tue Nov 14 22:14:20 2023", "Wed Nov  1 22:14:20 2024", "Wed Nov 01 22:14:20 2024", "Tue, 31 Feb 2024 00:00:00 GMT", "Thu, 29 Feb 2024 12:00:00 GMT", "Tue, 14 Nov 2023 25:14:20 GMT", "tue, 14 Nov 2023 22:14:20 GMT", "Fri, 14 Nov 0050 22:14:20 GMT", "9" * 300]
    answers = [[status, [], body] for status in [401, 402, 403, 429, 503, 500, 302] for body in ["", " plain  text\n"]]
    answers += [[500, [], b] for b in ["<html>", '{"error": {"message": " a\\tb "}}', '{"error": {"message": "\\u0001"}}', '{"error": 5}', "[1]", "{", '{"error": {"message": "<b>"}}', "\u0001", "x" * 1024, "é"]]
    answers += [[503, [["Retry-After", d]], ""] for d in dates] + [[503, [["retry-after", "1"], ["Retry-After", "2"]], ""]]
    urls = ["wss://a.b/v1/realtime", "WSS://a.b:80/v1/realtime//", "wss://a.b/v1/realtime?x=1", "wss://a.b/v1/realtime#x", "wss://a.b/v1/realtime#", "ws://a.b/v1/realtime", "ws://localhost:80/v1/realtime", "ws://127.0.0.1/v1/realtime", "ws://[::1]:8/v1/realtime", "ws://LocalHost/v1/realtime", "https://a.b/v1/realtime",
            "wss:///v1/realtime", "wss://u:p@a.b/v1/realtime", "wss://u@a.b/v1/realtime", "wss://a.b/v2/realtime", "wss://a.b", "", "a.b/v1/realtime", "wss://a.b/v1/realtime/x"]
    given = [{"speed": x} for x in [0.85, 1.3, 0.84, 1.31, 1, True, "1", None]] + [{"interrupt_min_words": x} for x in [0, 1, 10, 11, True, "1"]] + [{"interrupt_phrases": x} for x in [[], ["a"] * 100, ["a"] * 101, [1], "a"]]
    given += [{"acknowledgment_phrases": [None]}, {"interrupt_on_speech": None}, {"system_instruction": 5}, {"temperature": 0.5}, {"max_tokens": 5}, {"model": "x"}, {"filter_incomplete_user_turns": True}, {"voice": 5}]
    turns = [{"eagerness": "low"}, {"eagerness": "x"}, {"end_of_turn_timeout_ms": 999}, {"end_of_turn_timeout_ms": 10000}, {"end_of_turn_timeout_ms": 10001}, {"end_of_turn_min_silence_ms": 0}, {"end_of_turn_min_silence_ms": -1}, {"end_of_turn_min_silence_ms": 5001}, {"interrupt_min_words": 2}, {"interrupt_min_words": 12}]

    def made(s, turn):
        os.environ["RIME_API_KEY"] = "k"
        return Service(settings=Service.Settings.from_mapping(s), turn_detection=r.TurnDetection(**turn) if turn is not None else None)

    sounds = []
    for rate, channels in [(8000, 1), (24000, 1), (48000, 1), (48000, 2), (16000, 2), (8000, 2)]:
        c = _pcm.InputConverter(_pcm.PCMFormat(sample_rate=rate, channels=channels))
        chunks = [bytes(rng.choice([0, 127, 128, 255, rng.randrange(256)]) for _ in range(2 * channels * n)) for n in (1, 7, 12, 3)]
        sounds.append([rate, channels, [[x.hex(), c.process(x).hex()] for x in chunks]])
    with patch("time.time", lambda: HI + 0.5):
        return {
            "events": [[raw, s is not None, decoded(raw, s)] for raw, s in events],
            "refusals": [[*a, *refused(*a)] for a in answers],
            "endpoints": [[u, dialled(endpoint=u)] for u in urls],
            "request_ids": [[i, dialled(request_id=i)] for i in ["a", " ", "", "a b~", "é", "a\n"]],
            "settings": [[s, None, why(lambda: made(s, None))] for s in given] + [[{}, t, why(lambda: made({}, t))] for t in turns] + [[{"interrupt_min_words": 3}, {"interrupt_min_words": 2}, why(lambda: made({"interrupt_min_words": 3}, {"interrupt_min_words": 2}))]],
            "sounds": sounds,
        }


def main():
    if len(sys.argv) > 3:
        return print(json.dumps(values(random.Random(int(sys.argv[2])), int(sys.argv[1])), ensure_ascii=False))
    if sys.argv[1:] == ["limits"]:
        cases = [{"name": k, **v} for k, v in limits().items()]
    elif len(sys.argv) > 1:
        cases = list(random_cases(int(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 0))
    else:
        cases = [{"name": k, **v} for k, v in scripted().items()] + list(random_cases(6, 7))
    out = written([record(c) for c in cases])
    if len(sys.argv) > 1:
        print(out)
    else:
        (OUT / "rime.json").write_text(out)
        (OUT / "rime_values.json").write_text(json.dumps(values(random.Random(3), 60), ensure_ascii=False, separators=(",", ":")) + "\n")


if __name__ == "__main__":
    main()
