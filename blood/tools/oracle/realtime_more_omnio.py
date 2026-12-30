"""Records what upstream's Soniox Omnio service sends and pushes, for `realtime_more/omnio_tests.blood`.

More steps than in the harness:

    ["tell", kind, fields]      a `SonioxOmnioEventFrame`, `...StateFrame` or `...PlaybackFrame`
    ["say all", messages]       the context gets these messages in place of its own
    ["result", id, _, "raise"]  a function call fails

A server's message can have `["speech", secs, text]` for its audio, with the times of the characters of `text`. The
third part of what is recorded are the events of the service's handlers.
"""

import asyncio
import base64
import copy
import json
import random
import re
from pathlib import Path
from unittest.mock import patch

import realtime_more_harness as h
from realtime_harness import F, FrameDirection, play, schema
from pipecat.processors.aggregators.llm_context import LLMSpecificMessage
from pipecat.processors.aggregators.async_tool_messages import ASYNC_TOOL_INSTRUCTIONS
from pipecat.services.soniox.omnio import frames as own
from pipecat.services.soniox.omnio import llm as o
from pipecat.services.soniox.omnio import playback
from pipecat.transcriptions.language import Language

OUT = Path(__file__).parents[2] / "testdata/realtime_more/omnio.json"
# What Python's parser says of bad JSON.
JSON_ERROR = re.compile(r"Expecting .*line \d+ column \d+ \(char \d+\)")


def with_speech(m):
    if "speech" not in m:
        return m
    m = dict(m)
    secs, text = m.pop("speech")
    m["audio"] = base64.b64encode(bytes(round(secs * 24000) * 2)).decode()
    if text:
        times = [secs * n / len(text) for n in range(len(text) + 1)]
        m["timestamps"] = {"characters": list(text), "character_start_times_seconds": times[:-1], "character_end_times_seconds": times[1:]}
    return m


def message(m):
    return LLMSpecificMessage(llm=m["llm"], message=m["message"]) if "llm" in m else copy.deepcopy(m)


class OmnioWorld(h.MoreWorld):
    def __init__(self, module):
        super().__init__(module)
        self.events = []

    async def connect(self, uri, additional_headers):
        assert additional_headers == {"Authorization": "Bearer key"}
        c = await super().connect(uri)
        close = c.close

        async def slowly():
            await close()
            # The closing handshake.
            for _ in range(20):
                await asyncio.sleep(0)

        c.close = slowly
        return c

    def message(self, v):
        if v["type"] == "tool_result" and "error" in v:
            v["error"] = JSON_ERROR.sub("they are not JSON", v["error"])
        if v["type"] == "create":
            v["instructions"] = v["instructions"].replace(ASYNC_TOOL_INSTRUCTIONS, "<async tools>")
        if v["type"] == "position":
            v["played_s"] = round(v["played_s"], 3)
        return v

    def describe(self, f):
        if isinstance(f, F.LLMServiceMetadataFrame):
            return [type(f).__name__, str(f.kind.value), f.user_turn_strategies.start[0]._enable_interruptions]
        out = super().describe(f)
        if isinstance(f, F.ErrorFrame):
            out[1] = JSON_ERROR.sub("they are not JSON", out[1])
        return out

    def pushed(self, frame, way):
        # Upstream passes these on, but no processor takes them.
        if not isinstance(frame, (own.SonioxOmnioEventFrame, own.SonioxOmnioStateFrame)):
            super().pushed(frame, way)

    def patches(self):
        loop = asyncio.get_running_loop()
        return [patch.object(o, "websocket_connect", self.connect), patch.object(o.time, "monotonic", lambda: 100 + loop.now)]

    def delta(self, d):
        return o.SonioxOmnioLLMSettings.from_mapping(d)

    async def handler(self, params):
        if params.function_name in ("quick", "nothing"):
            return await super().handler(params)
        queue = self.pending[params.tool_call_id] = asyncio.Queue()
        while True:
            value, how = await queue.get()
            if how == "raise":
                raise RuntimeError("boom")
            if how == "final":
                self.pending.pop(params.tool_call_id, None)
                return await params.result_callback(value)
            await params.result_callback(value, properties=h.base.FunctionCallResultProperties(is_final=False))

    def register(self, svc):
        super().register(svc)
        for name in ("on_interaction_ready", "on_interaction_ended", "on_agent_output_start"):
            svc.add_event_handler(name, self.handler_of(name))

    def handler_of(self, name):
        async def happened(_, *args):
            self.events.append([name, *args])

        return happened

    def take(self):
        out = super().take()
        if self.events:
            out.append(self.events)
        self.events = []
        return out

    async def play(self, svc, step):
        if step[0] == "server":
            self.connection.queue.put_nowait(json.dumps(with_speech(step[1])))
        elif step[0] == "tell":
            cls = {"event": own.SonioxOmnioEventFrame, "state": own.SonioxOmnioStateFrame, "playback": own.SonioxOmnioPlaybackFrame}[step[1]]
            await svc.queue_frame(cls(**step[2]), FrameDirection.DOWNSTREAM)
        elif step[0] == "say":
            self.context.add_message(message(step[1]))
        elif step[0] == "say all":
            self.context.set_messages([message(m) for m in step[1]])
        else:
            await super().play(svc, step)


def settings(d):
    d = dict(d)
    if d.get("language_hints") is not None:
        d["language_hints"] = [Language(x) for x in d["language_hints"]]
    if d.get("initial_language") is not None:
        d["initial_language"] = Language(d["initial_language"])
    return o.SonioxOmnioLLMSettings(**d)


def record(case):
    w = OmnioWorld("pipecat.services.soniox.omnio.llm")
    if "tools" in case:
        w.context.set_tools(schema(case["tools"]))

    def make():
        s = {"settings": settings(case["settings"])} if "settings" in case else {}
        return o.SonioxOmnioLLMService(api_key="key", **s, **case.get("options", {}))

    return play(w, make, copy.deepcopy(case["script"]), refuse=case.get("refuse"), setup=case.get("setup"))


def server(kind, **fields):
    return ["server", {"type": kind, **fields}]


def start(i):
    return server("agent_output_start", output_index=i)


def text(i, t):
    return server("agent_output_text", output_index=i, text=t)


def audio(i, secs, t=""):
    return server("agent_output_audio", output_index=i, speech=[secs, t])


def text_end(i, t):
    return server("agent_output_text_end", output_index=i, text=t)


def end(i):
    return server("agent_output_end", output_index=i)


def cancel(i, cause="user"):
    return server("agent_output_cancel", output_index=i, cause=cause)


def output(i, t, secs):
    return [start(i), text(i, t), audio(i, secs, t), text_end(i, t), end(i)]


def hearing(final, nonfinal=""):
    return server("user_hearing", final=final, nonfinal=nonfinal)


def heard(t, typed=False):
    return server("user_input", text=t, typed=typed)


def tool_call(name, id_, arguments=None):
    return server("tool_call", call_id=id_, name=name, arguments=json.dumps({"q": name}) if arguments is None else arguments)


def say(role, t, **more):
    return ["say", {"role": role, "content": t, **more}]


def frame(name, way=None, **fields):
    return ["frame", name, fields] + ([way] if way else [])


def append(t, role="user"):
    return frame("LLMMessagesAppendFrame", messages=[{"role": role, "content": t}], run_llm=True)


def playback_report(i, played, done=False):
    return ["tell", "playback", {"output_index": i, "played_secs": played, "done": done}]


def event(content, **more):
    return ["tell", "event", {"content": content, **more}]


def state(name, content):
    return ["tell", "state", {"state_name": name, "content": content}]


SYSTEM = say("system", "Be brief.")
CONTEXT = ["context", "down"]
READY = server("interaction_ready", interaction_id="int_1", output_sample_rate=24000)
GO = [SYSTEM, CONTEXT, READY]
ENDED = server("interaction_ended", reason="client_stop")
END = frame("EndFrame")
STOP = [END, ENDED]
STARTED, STOPPED = frame("BotStartedSpeakingFrame", "up"), frame("BotStoppedSpeakingFrame", "up")
INTERRUPT = frame("InterruptionFrame")
OWN = {"options": {"auto_playback_reports": False}}


def called(id_, name="quick"):
    return {"id": id_, "type": "function", "function": {"name": name, "arguments": "{}"}}


def scripted():
    return {
        "create with a conversation and tools": {
            "settings": {"tool_timeout_secs": 30}, "tools": ["quick", "later"], "setup": {"audio_in_sample_rate": 8000, "audio_out_sample_rate": 48000},
            "script": [
                SYSTEM, say("user", "Hi."), say("assistant", "Hello!"), ["say", {"role": "assistant", "content": "Let me see.", "tool_calls": [called("c1")]}], ["say", {"role": "tool", "tool_call_id": "c1", "content": '{"n": 1}'}],
                ["say", {"role": "assistant", "tool_calls": [called("c2"), called("c3")]}], ["say", {"role": "tool", "tool_call_id": "c2", "content": "CANCELLED"}], ["say", {"role": "tool", "tool_call_id": "c3", "content": "IN_PROGRESS"}],
                ["say", {"role": "user", "content": [{"type": "text", "text": "a"}, {"type": "text", "text": "b"}]}], ["say", {"role": "user", "content": [{"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}]}],
                ["say", {"llm": "soniox-omnio", "message": {"type": "interruption"}}], ["say", {"llm": "other", "message": {"role": "user", "content": "x"}}], say("system", "It shipped."), say("assistant", "Bye."), CONTEXT, *STOP,
            ],
        },
        "create with every setting": {
            "settings": {
                "model": "omnio-v2", "system_instruction": "From settings.", "voice": "Daniel", "speed": 1.1, "language_hints": ["en-US", "sl", "en-GB"], "initial_language": "sl-SI", "single_language": False, "timezone": "Europe/Ljubljana",
                "recognition_context": {"terms": ["Pipecat"], "general": None}, "voice_isolation_enabled": True, "opening": {"mode": "agent", "text": "Hello."}, "typing_enabled": True, "user_events_enabled": True, "system_events_enabled": False,
                "max_duration_ms": 60000, "client_reference_id": "ref", "initial_state": {"cart": None, "page": "home"},
            },
            "script": [*GO, frame("CancelFrame")],
        },
        "no instructions": {"script": [CONTEXT, CONTEXT, event("a", source="user"), END]},
        "a specific message at the end is no opening": {"script": [SYSTEM, ["say", {"llm": "soniox-omnio", "message": {"type": "event", "source": "user", "content": "Clicked."}}], CONTEXT, END]},
        "a developer message at the end opens": {"script": [SYSTEM, say("developer", "Greet the user."), CONTEXT, END]},
        "the opening setting wins": {"settings": {"opening": {"mode": "user"}}, "script": [SYSTEM, say("developer", "Greet the user."), CONTEXT]},
        "a developer message further up does not": {"script": [say("developer", "Be kind."), SYSTEM, say("user", "Hi."), ["context", "up"], CONTEXT]},
        "settings give the instructions": {"settings": {"system_instruction": "S"}, "script": [say("developer", "Be kind."), say("user", ""), CONTEXT]},
        "nothing before the first context": {"script": [frame("InputAudioRawFrame", bytes=320), frame("InputTextRawFrame", text="a"), INTERRUPT, SYSTEM, CONTEXT, READY, END, ["wait", 3500]]},
        "what is told before ready waits": {
            "script": [SYSTEM, CONTEXT, INTERRUPT, frame("InputTextRawFrame", text="hello"), event("Clicked.", source="user"), frame("InputAudioRawFrame", bytes=320), state("page", "home"), append("Note.", "developer"), READY, frame("InputAudioRawFrame", bytes=102400), frame("UserAudioRawFrame", bytes=6), *STOP],
        },
        "ready without a rate": {"script": [SYSTEM, CONTEXT, server("interaction_ready"), *output(0, "Hi.", 0.1)]},
        "ready with another rate": {"script": [SYSTEM, CONTEXT, server("interaction_ready", interaction_id="i", output_sample_rate=16000), *output(0, "Hi.", 0.1)]},
        "events and state": {"script": [*GO, state("cart", '{"items": 2}'), event("Paid.", source="user", allow_interrupting_user=True), event("Late."), state("cart", None), *STOP]},
        "messages it ignores": {
            "script": [
                *GO, server("event_recorded", content="a", source="user"), server("event_recorded"), server("tool_start", call_id="c1"), server("something_new", field=1), ["raw", "nonsense"], ["raw", "[1]"], ["raw", '{"type": 3}'], server("agent_output_start"),
                server("agent_output_start", output_index="x"), server("agent_output_start", output_index=1.5), server("agent_output_text", output_index=0, text=None), server("user_input"), server("user_input", text="a", typed="maybe"),
                server("user_hearing", final=None), server("agent_output_audio", output_index=0, audio="AAAA", timestamps={"characters": ["a"]}), server("tool_call", call_id="c", name="quick"), server("agent_output_heard", output_index=0), server("agent_output_start", output_index="3"), *STOP,
            ],
        },
        "rejections": {"script": [*GO, server("user_text_rejected", reason="typing_disabled", message="No."), server("event_rejected"), server("state_rejected", reason=None), server("message_rejected", reason="x"), frame("InputAudioRawFrame", bytes=320), *STOP]},
        "the server ends it": {"script": [*GO, server("interaction_ended", reason="max_duration", message="Too long."), frame("InputAudioRawFrame", bytes=320), append("a"), END]},
        "the server ends it while an output plays": {"script": [*GO, STARTED, *output(0, "One.", 2.0), ["wait", 670], server("interaction_ended", reason="max_duration"), ["wait", 900], END]},
        "errors": {
            "script": [*GO, server("error", error_code=500, error_type="internal_error", error_message="Something broke.", request_id="int_1"), server("interaction_ended", reason="server_error"), END],
        },
        "more errors": {"script": [SYSTEM, CONTEXT, server("error", error_code=401), server("error"), server("error", error_code=429, validation_errors=[{"loc": "voice", "msg": "it's wrong"}]), server("error", error_code=400, error_type="bad", validation_errors=[]), ["close", 1000, ""], END]},
        "the connection is refused": {"refuse": "no", "script": [SYSTEM, CONTEXT, frame("InputTextRawFrame", text="a"), CONTEXT, END]},
        "a later context": {"script": [*GO, ["say all", [{"role": "system", "content": "Other."}]], CONTEXT, frame("LLMSetToolsFrame", tools=["quick"]), frame("LLMUpdateSettingsFrame", delta={"voice": "Daniel"}), *STOP]},
        "the end times out": {"script": [*GO, END, hearing("a"), ["wait", 2900], ["wait", 200]]},
        "the server hangs up": {"script": [*GO, ["close", 1001, "bye"], frame("InputAudioRawFrame", bytes=320), frame("InputTextRawFrame", text="a"), END]},
        "the server hangs up without a code": {"script": [*GO, ["close", 1005, ""], END]},
        "what is told as it ends is dropped": {"script": [*GO, END, event("Late."), state("page", "home"), ENDED]},
        "the connection breaks": {"script": [*GO, ["close", 1011, "oops"], frame("InputAudioRawFrame", bytes=320), END]},
        "the connection breaks as it ends": {"script": [*GO, END, ["close", 1006, ""]]},
        "the server hangs up as it ends": {"script": [*GO, END, ["close", 1000, ""]]},
        "a cancel as it ends": {"script": [*GO, *output(0, "a", 1.0), frame("CancelFrame")]},
        "words split over chunks": {
            **OWN, "script": [*GO, start(0), text(0, "Hello there."), audio(0, 0.1, "Hel"), audio(0, 0.1, "lo the"), audio(0, 0.1, "re."), server("agent_output_audio", output_index=0), end(0), start(1), playback_report(0, 0.3, True), audio(1, 0.1, "你好我是a"), audio(1, 0.1, "b 助手"), end(1), end(1)],
        },
        "text without chunks, and before the start": {**OWN, "script": [*GO, audio(0, 0.1), text(0, ""), ["wait", 200], start(0), text_end(0, "Hello."), text_end(0, "Hello."), end(0), start(0)]},
        "an output waits for the one before": {**OWN, "script": [*GO, *output(0, "One.", 0.2), *output(1, "Two.", 0.2), ["wait", 300], playback_report(0, 0.2, True), ["wait", 100]]},
        "late messages are dropped": {**OWN, "script": [*GO, *output(2, "Two.", 0.1), playback_report(2, 0.1, True), text(2, "Late."), start(1), text(1, "Old."), audio(1, 0.1), start(3), text(3, "New.")]},
        "the app's reports are checked": {
            **OWN, "script": [*GO, *output(0, "One.", 0.5), start(1), text(1, "Two."), audio(1, 0.5), *[playback_report(*r) for r in ((0, 0.2), (0, 0.1), (0, 0.9), (0, 0.5), (7, 0.1), (1, 0.1), (0, 0.5, True), (0, 0.5, True), (1, 0.2))]],
        },
        "done before the end is progress": {**OWN, "script": [*GO, start(0), audio(0, 0.5), playback_report(0, 0.3, True), end(0), playback_report(0, 0.1, True)]},
        "the app's reports in automatic mode": {"script": [*GO, *output(0, "One.", 0.2), playback_report(0, 0.2, True)]},
        "automatic reports": {"script": [*GO, *output(0, "Hi.", 1.013), ["wait", 330], STARTED, ["wait", 500], ["wait", 600], ["wait", 700], STOPPED, *output(1, "Again.", 0.62), ["wait", 900], ["wait", 1400], *STOP]},
        "reports without a transport": {"script": [*GO, *output(0, "Hi.", 0.6), *output(1, "Yes.", 0.3), ["wait", 1800], ["wait", 600], ["wait", 1800]]},
        "frames of the bot from above do not count": {"script": [*GO, *output(0, "Hi.", 0.6), frame("BotStartedSpeakingFrame"), ["wait", 900]]},
        "a cancel ends as last reported": {**OWN, "script": [*GO, start(0), text(0, "One."), audio(0, 1.0, "One."), start(1), text(1, "Two."), playback_report(0, 0.3), cancel(0), ["wait", 90], ["wait", 120], cancel(0), text(0, "x")]},
        "a cancel ends as played": {"script": [*GO, STARTED, start(0), audio(0, 2.0), start(1), text(1, "Two."), ["wait", 730], cancel(0), ["wait", 300]]},
        "a cancel of a held output": {**OWN, "script": [*GO, *output(0, "One.", 0.2), start(1), text(1, "Two."), cancel(1), playback_report(0, 0.2, True)]},
        "a cancel of an unknown output": {"script": [*GO, cancel(3), cancel(3), start(3)]},
        "a cancel of a played output": {"script": [*GO, STARTED, *output(0, "One.", 0.5), ["wait", 620], cancel(0), ["wait", 400]]},
        "a cancel, then the next": {**OWN, "script": [*GO, start(0), text(0, "One two."), audio(0, 1.0, "One two."), *output(1, "Next.", 0.1), playback_report(0, 0.2), cancel(0), server("agent_output_heard", output_index=0, text="One"), ["wait", 200]]},
        "cancels together": {"script": [*GO, *output(0, "One.", 1.0), *output(1, "Two.", 1.0), ["wait", 200], cancel(0), ["wait", 50], cancel(1), *output(2, "Three.", 0.1), ["wait", 200]]},
        "an interruption by the app": {**OWN, "script": [*GO, start(0), audio(0, 1.0, "One two"), start(1), audio(1, 0.5), playback_report(0, 0.2), INTERRUPT, cancel(0, "app"), cancel(1, "app"), start(2), audio(2, 0.1)]},
        "an interruption from below": {"script": [*GO, STARTED, start(0), audio(0, 1.0, "One two"), ["wait", 650], frame("InterruptionFrame", "up"), cancel(0, "app"), start(1), ["wait", 150]]},
        "a cancel while stopping": {**OWN, "script": [*GO, start(0), text(0, "One two."), audio(0, 2.0, "One two."), END, cancel(0, "shutdown"), ENDED]},
        "a turn heard": {"script": [*GO, hearing(""), hearing("What", "'s"), hearing("What's", " the time"), heard("What's the time?"), hearing(""), hearing("Mm-hm."), hearing(""), hearing("Uh"), start(0), heard("Book."), heard("A table.", True), heard(" "), *STOP]},
        "typed text is heard": {"script": [*GO, frame("InputTextRawFrame", text=" Hello "), hearing("Hello"), heard("Hello", True), hearing("Hello")]},
        "texts of the context stay out of transcripts": {
            "script": [*GO, append("Order 12."), append("Ship it."), hearing("Order 12. Ship it."), heard("Order 12. Ship it.", True), hearing("Hello"), append("Two."), hearing("", "For"), hearing("Two.", "For Friday"), heard("Two.For Friday.", True)],
        },
        "a rejected text": {"script": [*GO, append("Order 12."), frame("InputTextRawFrame", text="Too long."), server("user_text_rejected", reason="too_long"), heard("Order 12.", True), append("a"), server("user_text_rejected"), hearing("a")]},
        "messages added to the context": {
            "script": [*GO, heard("Hello."), say("user", "Order 12."), CONTEXT, CONTEXT, say("user", "Hello. Ship it."), say("developer", "Idle."), say("system", "Late."), say("assistant", "Ok."), ["say", {"role": "tool", "tool_call_id": "c", "content": "x"}], ["say", {"llm": "soniox-omnio", "message": {"type": "x"}}], CONTEXT],
        },
        "a transcript in the context is not sent": {"script": [*GO, heard("One."), heard("Two."), say("user", " One. Two. "), CONTEXT, append("Three."), say("user", "Three."), CONTEXT, say("user", "Three."), CONTEXT]},
        "a trimmed context": {"script": [*GO, say("user", "One."), CONTEXT, say("user", "Two."), CONTEXT, ["say all", [{"role": "user", "content": "Two."}, {"role": "user", "content": "Three."}]], CONTEXT, ["say all", []], CONTEXT, say("user", "Four."), CONTEXT]},
        "a replaced context": {"script": [*GO, say("user", "One."), CONTEXT, ["say all", [{"role": "system", "content": "S"}, {"role": "user", "content": "Old."}, {"role": "assistant", "content": "Older."}]], CONTEXT, say("user", "New."), CONTEXT, ["say all", [{"role": "system", "content": "S"}]], CONTEXT]},
        "messages appended": {"script": [*GO, frame("LLMMessagesAppendFrame", messages=[{"role": "user", "content": "Open?"}, {"role": "developer", "content": "Idle."}, {"role": "user", "content": ""}, {"role": "assistant", "content": "Yes."}], run_llm=False)]},
        "functions": {
            "script": [
                *GO, tool_call("quick", "c1"), tool_call("nothing", "c2"), tool_call("slow", "c3"), ["result", "c3", {"n": 1, "t": "é"}, "final"], tool_call("slow", "c4"), ["result", "c4", 0, "final"], tool_call("slow", "c5"), ["result", "c5", "text", "final"],
                tool_call("later", "c6"), ["result", "c6", {"p": 1}, "partial"], ["result", "c6", [], "final"], tool_call("slow", "c7"), ["result", "c7", None, "raise"], tool_call("missing", "c8"), tool_call("quick", "c9", ""), CONTEXT, *STOP,
            ],
        },
        "calls cancelled": {
            "script": [*GO, tool_call("slow", "c1"), tool_call("later", "c2"), INTERRUPT, ["result", "c2", 1, "final"], tool_call("slow", "c3"), server("tool_cancel", call_id="c3"), ["result", "c3", 1, "final"], server("tool_cancel", call_id="none"), tool_call("brief", "c4"), ["wait", 2500], start(0), text(0, "Never mind."), frame("LLMCancelFunctionCallsFrame", tool_call_ids=["c9"])],
        },
        "bad arguments": {"script": [*GO, tool_call("quick", "c1", "{city"), tool_call("quick", "c2", "{}")]},
        "metadata again": {"script": [frame("ServiceSwitcherRequestMetadataFrame"), frame("UserStartedSpeakingFrame"), frame("TTSSpeakFrame", text="a")]},
    }


def random_script(rng, own_reports):
    steps, calls, texts, index = list(GO), [], [], 0
    now = {}
    for _ in range(rng.randrange(15, 55)):
        kind = rng.randrange(24)
        i = rng.choice([index, max(index - 1, 0), index + 1])
        if kind in (0, 1, 2):
            steps.append(["wait", rng.choice([37, 113, 291, 717, 1531])])
        elif kind == 3:
            index = i + (1 if rng.random() < 0.7 else 0)
            steps.append(start(index))
        elif kind == 4:
            steps += output(index + 1, rng.choice(["One two.", "你好", "a"]), rng.choice([0.0801, 0.3303, 0.7707, 1.5111]))
            index += 1
        elif kind == 5:
            steps.append(text(i, rng.choice(["a", " b", ""])))
        elif kind in (6, 7):
            steps.append(audio(i, rng.choice([0.0801, 0.3303, 0.7707]), rng.choice(["", "ab", "c d", " ", "e "])))
        elif kind == 8:
            steps.append(rng.choice([end(i), text_end(i, "x")]))
        elif kind == 9:
            steps.append(cancel(i))
        elif kind == 10:
            steps.append(frame("InterruptionFrame", rng.choice(["up", None])))
        elif kind in (11, 12):
            steps.append(playback_report(i, rng.choice([0.05, 0.2, 0.6, 1.2]), rng.random() < 0.6) if own_reports else rng.choice([STARTED, STARTED, STOPPED]))
        elif kind == 13:
            t = f"t{len(texts)}"
            texts.append(t)
            steps.append(rng.choice([append(t), append(t, "developer"), frame("InputTextRawFrame", text=t), say("user", t)]))
        elif kind == 14:
            steps.append(["context", rng.choice(["up", "down"])])
        elif kind == 15:
            steps.append(hearing(rng.choice(["", "yes", *texts[-2:]]), rng.choice(["", " and"])))
        elif kind == 16:
            joined = " ".join(rng.sample(texts, min(len(texts), rng.randrange(3))))
            steps.append(heard(rng.choice(["", joined, "Hi.", joined + " more"]), rng.random() < 0.6))
        elif kind == 17:
            steps.append(server("user_text_rejected", reason="r"))
        elif kind == 18:
            calls.append(f"c{len(calls)}")
            steps.append(tool_call(rng.choice(["quick", "slow", "later", "brief", "missing"]), calls[-1]))
        elif kind == 19 and calls:
            steps.append(["result", rng.choice(calls), {"n": len(steps)}, rng.choice(["final", "final", "partial", "raise"])])
        elif kind == 20 and calls:
            steps.append(server("tool_cancel", call_id=rng.choice(calls)))
        elif kind == 21:
            steps.append(rng.choice([event("e"), state("s", None)]))
        elif kind == 22:
            steps.append(say(rng.choice(["user", "assistant", "developer"]), rng.choice(["Hi.", "yes", f"m{len(steps)}"])))
        elif kind == 23:
            steps.append(frame("InputAudioRawFrame", bytes=320))
    how = rng.random()
    if how < 0.3:
        steps += STOP
    elif how < 0.4:
        steps.append(["close", rng.choice([1000, 1011]), "x"])
    elif how < 0.5:
        steps.append(frame("CancelFrame"))
    return steps


def random_cases(count, seed):
    rng = random.Random(seed)
    for i in range(count):
        reports = rng.random() < 0.4
        yield {"name": f"random {seed}/{i}", **(OWN if reports else {}), "script": random_script(rng, reports)}


if __name__ == "__main__":
    h.main(OUT, scripted(), random_cases, record, 10)
