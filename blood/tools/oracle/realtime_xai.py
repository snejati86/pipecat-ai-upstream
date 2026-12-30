"""Records what upstream's Grok and Inworld realtime services do, for `pipecat/realtime_xai/oracle_tests.blood`.

Run with upstream's Python environment, from anywhere:  python realtime_xai.py [random-cases [seed]]
With no arguments it writes `testdata/realtime_xai`. With them it prints that many random conversations for each service.

Conversations are as in `realtime_harness.py`, with two more steps, ["force", text] and ["delete", id]. After what the
service sent and pushed comes what its event handlers heard. `events.json` has events, some spoiled, and whether
upstream's models take them. `sessions.json` has session properties, some spoiled, and what upstream makes of them.
"""

import copy
import json
import random
import re
import sys
import warnings
from pathlib import Path

from realtime_harness import World, play, schema

from pipecat.services.inworld.realtime import events as inworld_events
from pipecat.services.inworld.realtime.llm import InworldRealtimeLLMService
from pipecat.services.xai.realtime import events as grok_events
from pipecat.services.xai.realtime.llm import GrokRealtimeLLMService

warnings.simplefilter("ignore")

OUT = Path(__file__).parents[2] / "testdata" / "realtime_xai"

SERVICES = {"grok": (GrokRealtimeLLMService, grok_events, "xai"), "inworld": (InworldRealtimeLLMService, inworld_events, "inworld")}
HANDLERS = {
    "grok": ["on_conversation_item_created", "on_conversation_item_updated", "on_conversation_item_deleted", "on_conversation_item_truncated", "on_idle_timeout", "on_dtmf_received", "on_mcp_event"],
    "inworld": ["on_conversation_item_created", "on_conversation_item_updated"],
}

USER = {"role": "user", "content": "Hi."}
CONVERSATION = ["server", {"type": "conversation.created", "conversation": {"id": "conv", "object": "realtime.conversation"}}]
UPDATED = ["server", {"type": "session.updated", "session": {}}]
READY = {
    "grok": [["server", {"type": "session.created", "session": {"id": "s"}}], CONVERSATION, UPDATED],
    "inworld": [["server", {"type": "session.created", "session": {}}], UPDATED],
}
# The pipeline takes the turns.
OFF = {
    "grok": {"turn_detection": None},
    "inworld": {"model": "m", "audio": {"input": {"transcription": {"model": "t"}}, "output": {"voice": "Ann"}}},
}


def part(kind, item, **fields):
    return {"type": kind, "response_id": "r", "item_id": item, "output_index": 0, "content_index": 0, **fields}


def audio(item, n=4800, **x):
    return ["server", part("response.output_audio.delta", item, delta=f"audio:{n}", **x)]


def silent(item):
    return ["server", part("response.output_audio.done", item)]


def words(item, text):
    return ["server", part("response.output_audio_transcript.delta", item, delta=text)]


def text(item, delta, kind="response.output_text.delta"):
    return ["server", part(kind, item, delta=delta)]


def added(item, role=None, output=False, **fields):
    whole = {"id": item, "type": "message", **({"role": role} if role else {}), **fields}
    if output:
        return ["server", {"type": "response.output_item.added", "response_id": "r", "output_index": 0, "item": whole}]
    return ["server", {"type": "conversation.item.added", "item": whole}]


def complete(call_id, name, args):
    return ["server", {"type": "response.function_call_arguments.done", "call_id": call_id, "name": name, "arguments": args}]


def call(item, call_id, name, args):
    return [added(item, output=True, type="function_call", call_id=call_id, name=name), complete(call_id, name, args)]


def response(status, output=(), **fields):
    return {"id": "r", "object": "realtime.response", "status": status, "output": list(output), **fields}


CREATED = ["server", {"type": "response.created", "response": response("in_progress")}]


def done(status="completed", output=(), usage=None, **fields):
    return ["server", {"type": "response.done", "response": response(status, output, **fields), **({"usage": usage} if usage is not None else {})}]


DONE = done()
STARTED = ["server", {"type": "input_audio_buffer.speech_started", "item_id": "u"}]
STOPPED = ["server", {"type": "input_audio_buffer.speech_stopped", "item_id": "u"}]


def heard(item, transcript, partial=None):
    kind = "conversation.item.input_audio_transcription."
    if partial:
        return ["server", {"type": kind + partial, "item_id": item, "content_index": 0, "delta" if partial == "delta" else "transcript": transcript}]
    return ["server", {"type": kind + "completed", "item_id": item, "transcript": transcript}]


def error(code, message, **x):
    return ["server", {"type": "error", "error": {"type": "invalid", "code": code, "message": message, **x}}]


def frame(name, up=False, **fields):
    return ["frame", name, fields, *(["up"] if up else [])]


INTERRUPT = frame("InterruptionFrame")
CONTEXT = ["context", "down"]
OPENING = [["say", USER], CONTEXT]
USAGE = {"total_tokens": 9, "input_tokens": 6, "output_tokens": 3}


def mic(size, **x):
    return frame("InputAudioRawFrame", bytes=size, **x)


def append(messages, run_llm=None, up=False):
    return frame("LLMMessagesAppendFrame", up, messages=messages, run_llm=run_llm)


def update(**delta):
    return frame("LLMUpdateSettingsFrame", delta=delta)


def say(role, content):
    return {"role": role, "content": content}


def scripted(who):
    """Conversations both services have, and then those of one."""
    ready = READY[who]
    off = {"session_properties": OFF[who]}
    c = {}
    partial = "updated" if who == "grok" else "delta"
    c["an answer with audio"] = dict(script=[
        *ready, *OPENING, CREATED, added("a", "assistant", output=True), added("a", "assistant"), ["wait", 120], audio("a"), words("a", "Hel"), audio("a"), words("a", "lo."), words("a", ""),
        silent("a"), ["wait", 30], done(usage=USAGE, output=[{"id": "a", "type": "message", "role": "assistant"}]), ["written", say("assistant", "Hello."), ["a"]],
        frame("BotStoppedSpeakingFrame", True), silent("a"), STARTED, ["wait", 500], STOPPED, added("u", "user"), CREATED, heard("u", " Wh", partial), heard("u", "Wh", partial), heard("u", " ", partial),
        heard("u", "", partial), heard("u", " What? "), heard("v", "  "), heard("w", "And", partial), ["written", say("user", "What?"), ["u"]], CONTEXT, added("b", "assistant"),
        audio("b", 48000), ["wait", 400], STARTED, INTERRUPT, done("cancelled"), done(usage={}), done(usage={"total_tokens": 0}), done(status="completed", output=(), usage=None),
        ["server", {"type": "response.done", "response": response("completed", usage={"total_tokens": 5})}], ["close", 1000, ""], frame("EndFrame"),
    ])
    c["the session comes up late"] = dict(script=[["say", say("system", "Be nice.")], *OPENING, append([say("user", "More.")]), ["apply"], *ready, CREATED, DONE])
    c["the pipeline takes turns"] = dict(settings=off, script=[
        *ready, *OPENING, CREATED, added("a", "assistant"), audio("a", 9600), DONE, mic(30000), mic(4801), ["wait", 100], INTERRUPT, mic(4800), INTERRUPT, STARTED, STOPPED,
        frame("UserStoppedSpeakingFrame"), CREATED, audio("a"), frame("ServiceSwitcherRequestMetadataFrame"), frame("CancelFrame"),
    ])
    c["audio before the session is ready"] = dict(script=[mic(4800), mic(4800), *ready, mic(4800), *OPENING, mic(1000), mic(1880), mic(6000), ["reset"], mic(4800), *ready, mic(3000), CONTEXT, mic(2880)])
    c["paused"] = dict(options={"start_audio_paused": True}, script=[*ready, *OPENING, mic(9600)])
    c["other rates"] = dict(setup={"audio_in_sample_rate": 16000, "audio_out_sample_rate": 48000}, script=[
        *ready, *OPENING, mic(5000, sample_rate=16000), CREATED, audio("a", 48000), ["wait", 300], INTERRUPT, update(session_properties={"instructions": "New."}), audio("a"),
    ])
    c["function calls"] = dict(tools=["quick", "slow", "later", "nothing"], script=[
        *ready, *OPENING, CREATED, *call("f", "c1", "quick", '{"q": "é"}'), DONE, CONTEXT, CREATED, *call("g", "c2", "slow", "{}"), added("h", type="function_call", call_id="c3", name="later"),
        *call("h", "c3", "later", '{"q": 1}'), DONE, ["result", "c3", {"n": 1}, "partial"], CONTEXT, ["result", "c2", "done", "final"], CONTEXT, CREATED, added("a", "assistant"), words("a", "Ok."), DONE,
        ["written", say("assistant", "Ok."), ["a"]], ["written", say("user", "And?"), ["u"]], ["result", "c3", [1, None, 2.5], "final"], CONTEXT, DONE,
        *call("i", "c4", "nothing", "{}"), CONTEXT, *call("j", "c5", "missing", "{}"), CONTEXT, *call("k", "c6", "quick", "{"), complete("nope", "quick", "{}"),
    ])
    c["interrupted calls"] = dict(tools=["slow", "later"], script=[
        *ready, *OPENING, CREATED, *call("f", "c1", "slow", "{}"), *call("g", "c2", "later", "{}"), DONE, INTERRUPT, CONTEXT, ["result", "c2", "x", "final"], CONTEXT,
        *call("h", "c3", "brief", "{}"), ["wait", 1900], ["wait", 200], CONTEXT,
        *call("i", "c4", "later", "{}"), frame("LLMCancelFunctionCallsFrame", tool_call_ids=["c4"]), CONTEXT, *call("j", "c5", "slow", "{}"), frame("CancelFrame"),
    ])
    c["a response is owed"] = dict(tools=["quick"], script=[
        *ready, *OPENING, CREATED, append([say("user", "A.")], True), ["apply"], CONTEXT, append([say("user", "B.")], True), ["apply"], CONTEXT, DONE, CREATED, DONE,
        append([say("user", "C.")], True), CREATED, append([say("user", "D.")], True), STARTED, DONE, DONE,
    ])
    c["edits"] = dict(script=[
        *ready, ["say", say("system", "S.")], *OPENING, CREATED, DONE, ["written", say("assistant", "One."), ["a"]], ["written", say("user", "Two."), ["b", "c"]],
        append([say("developer", "Note."), say("assistant", "Three.")]), ["apply"],
        frame("LLMMessagesUpdateFrame", messages=[say("user", "First."), USER, say("user", "Two.")], run_llm=True), ["apply"], CONTEXT, CREATED, DONE, added("s", "user"),
        frame("LLMMessagesTransformFrame", keep_last=1, run_llm=False), ["apply"], frame("LLMMessagesUpdateFrame", messages=[], run_llm=None), ["apply"],
        append([say("user", [{"type": "text", "text": "a"}, {"type": "text", "text": "b"}])], None, True), ["apply"], CONTEXT,
        frame("LLMMessagesUpdateFrame", messages=[say("system", "Fresh."), say("user", "Start.")], run_llm=True), ["apply"], CONTEXT,
    ])
    c["settings"] = dict(settings={"system_instruction": "Base."}, script=[
        *ready, update(system_instruction="New."), *OPENING, CREATED, update(session_properties={"audio": {"output": {"format": {"type": "audio/pcm"}, "speed": 1.5}}}), audio("a"),
        update(temperature=0.5), update(model="other"), update(session_properties={"instructions": "Inner.", "model": "inner"}),
        frame("TTSMetadataFrame", speakers=["Ann", "Bob"]), update(instructions="Flat."), update(max_tokens=5), update(tools=[]),
        frame("LLMSetToolsFrame", tools=["quick"]), frame("LLMSetToolsFrame", tools=[]), update(system_instruction=None),
        update(session_properties={"audio": {"input": {"format": {"type": "audio/pcmu"}}, "output": {"format": {"type": "audio/pcma"}}}}), audio("a"), update(session_properties={}), audio("a"),
    ])
    same = {"instructions": "Same.", "audio": {"output": {"format": {"type": "audio/pcm", "rate": 24000}}}, "tools": [{"type": "function", "name": "f", "description": "d", "parameters": {}}]}
    c["settings given again"] = dict(script=[
        *ready, update(temperature=None, max_tokens=None, seed=None), update(system_instruction=None, filter_incomplete_user_turns=False), update(session_properties=same), *OPENING,
        update(system_instruction="Same."), update(temperature=0.5), update(temperature=0.5), update(temperature=None), update(temperature=None), update(voice="ann", tools=[]),
        frame("TTSMetadataFrame", speakers=["Ann", "Bob"]), update(session_properties={"instructions": ""}), update(session_properties={"instructions": ""}),
    ])
    c["messages that say too little"] = dict(script=[
        *ready, ["say", {"content": "Nobody."}], ["say", say("assistant", [])], ["say", say("user", [{"type": "text", "text": ""}])], *OPENING, append([{"content": "Nobody again."}, say("user", "")]), ["apply"], CONTEXT,
    ])
    c["a context with a prompt"] = dict(settings={"system_instruction": "Base."}, tools=["quick"], script=[["say", say("system", "Mine.")], ["say", say("developer", "Dev.")], *OPENING, *ready])
    c["a prompt is all there is"] = dict(script=[*ready, ["say", say("system", "Mine.")], CONTEXT, CREATED, DONE])
    c["a history with calls"] = dict(script=[
        ["say", say("assistant", None) | {"tool_calls": [{"id": "x", "type": "function", "function": {"name": "f", "arguments": "{}"}}]}],
        ["say", {"role": "tool", "tool_call_id": "x", "content": "[1]"}], ["say", say("assistant", "So.")], ["say", say("system", "Late.")], CONTEXT, *ready,
        added("#1", type="function_call", call_id="x", name="f"), added("#2", type="function_call_output"), added("#3", "assistant"), added("#4", "user"), added("#4", "user"),
    ])
    c["harmless errors"] = dict(script=[
        *ready, error("response_cancel_not_active", "m"), error("conversation_already_has_active_response", "m"),
        *([error("x", "Cancellation failed: No active response found"), error(None, "It already has an active response."), error("", "Could not truncate"), error("y", "Item Not Found: a")]
          if who == "grok" else [error("item_not_found", "m")]),
        *OPENING, error("bad", "it's \"bad\"", param="p"), CREATED, audio("a"), ["reset"], *ready,
    ])
    c["an error without a code"] = dict(script=[*ready, ["server", {"type": "error", "error": {"message": "it's bad"}}]])
    c["failed"] = dict(script=[
        *ready, *OPENING, CREATED, done("failed", status_details={"error": {"message": "Too much.", "code": None}}), CONTEXT, done("failed"), done("failed", status_details={}),
        done("failed", status_details="why"), done("incomplete", [{"id": "z", "type": "message"}]),
    ])
    c["the connection is lost"] = dict(script=[*ready, *OPENING, ["close", 1011, "oops"], mic(10000), CONTEXT, append([USER], True), ["reset"], *ready, frame("EndFrame")])
    c["closed politely"] = dict(script=[*ready, ["close", 1000, "bye"], mic(10)])
    c["no connection"] = dict(refuse="refused", script=[mic(10), *OPENING, frame("EndFrame")])
    c["reset"] = dict(tools=["slow"], script=[
        *ready, *OPENING, CREATED, *call("f", "c1", "slow", "{}"), ["written", say("assistant", "One."), ["a"]], ["reset"], *ready, ["result", "c1", 1, "final"], CONTEXT, CREATED, DONE, append([USER], True),
    ])
    c["attached"] = dict(script=[
        *ready, ["say", USER], ["attach"], append([say("user", "Go.")], True), ["apply"], CONTEXT, CREATED, append([say("user", "On.")], False), ["apply"], CONTEXT, ["delete", "#1"],
    ])
    c["odd events"] = dict(script=[
        ["server", {"type": "surprise"}], ["server", {}], ["server", {"type": "ping", "timestamp": 1}], *ready, ["server", {"type": "input_audio_buffer.speech_started"}], added("a", "robot"),
        audio("a"), audio("b"), ["wait", 30], audio("a", 10), INTERRUPT, DONE, ["server", {"type": "input_audio_buffer.committed", "item_id": "a"}],
        ["server", {"type": "response.function_call_arguments.delta", "call_id": "c", "delta": "{"}],
    ])
    c["metrics off"] = dict(setup={"enable_metrics": False, "enable_usage_metrics": False}, script=[*ready, *OPENING, CREATED, audio("a"), done(usage=USAGE)])
    if who == "grok":
        c["text"] = dict(script=[*ready, *OPENING, CREATED, added("a", "assistant"), text("a", "Hel"), text("a", ""), text("a", "lo.", "response.text.delta"), INTERRUPT, done("cancelled")])
        c["the phone and the clock"] = dict(script=[
            *ready, *[["server", {"type": "input_audio_buffer.dtmf_event_received", "digit": d}] for d in ("5", "#x", "*", "", None, "12")],
            ["server", {"type": "input_audio_buffer.timeout_triggered", "item_id": "u"}], ["wait", 40], audio("a"), ["server", {"type": "input_audio_buffer.timeout_triggered"}], DONE,
        ])
        c["remote tools"] = dict(script=[
            *ready, *[["server", {"type": t, "extra": 1}] for t in ("mcp_list_tools.in_progress", "mcp_list_tools.failed", "response.mcp_call_arguments.delta", "response.mcp_call.completed", "response.mcp_call.failed")],
        ])
        c["a forced message"] = dict(script=[
            *ready, ["force", "Please hold."], added("fm", "assistant", type="force_message"), audio("fm"), silent("fm"), DONE, ["delete", "fm"], ["server", {"type": "conversation.item.deleted", "item_id": "fm"}],
            audio("a", 9600), ["wait", 40], STARTED, ["server", {"type": "conversation.item.truncated", "item_id": "a", "content_index": 0, "audio_end_ms": 40}],
            ["server", {"type": "conversation.item.truncated", "item_id": "a"}],
        ])
        c["tools of its own"] = dict(settings={"session_properties": {"voice": "rex", "tools": [{"type": "web_search"}, {"type": "x_search", "allowed_x_handles": ["a"]}, {"type": "mcp", "server_url": "u", "x": None}]}},
                                     script=[*ready, *OPENING, frame("LLMSetToolsFrame", tools=["quick"]), frame("LLMSetToolsFrame", tools=[])])
        c["no voice"] = dict(settings={"session_properties": {"voice": None, "reasoning": {"effort": "none"}, "resumption": {"enabled": True}, "replace": {"a": "b"}}}, script=ready)
    else:
        c["a call without a name"] = dict(tools=["quick"], script=[
            *ready, *OPENING, CREATED, added("f", type="function_call", call_id="c1", name="quick"), complete("c1", None, "{}"), added("g", type="function_call", call_id="c2"), complete("c2", None, "{}"), DONE,
        ])
        c["a slow tool twice"] = dict(tools=["later"], script=[
            *ready, *OPENING, CREATED, *call("f", "c1", "later", "{}"), DONE, CONTEXT, CONTEXT, ["result", "c1", None, "partial"], ["result", "c1", 1, "final"], CONTEXT, ["reset"], *ready, CONTEXT, CONTEXT,
        ])
        c["a key and a query"] = dict(options={"base_url": "wss://h/session?x=1", "auth_type": "bearer", "llm_model": "l", "voice": "v", "tts_model": "t", "stt_model": "s"}, script=ready)
        c["provider data"] = dict(settings={"temperature": 0.25, "session_properties": {
            "provider_data": {"stt": {"voice_profile": True, "n": None}, "metadata": {"a": 1, "sdk": "mine"}, "auto_tool_response": True},
            "output_modalities": ["text"], "max_output_tokens": "inf", "tool_choice": {"name": "x", "y": None}, "temperature": 0.75,
            "text_generation_config": {"reasoning": {"effort": "LOW", "max_tokens": 5}, "top_p": 0.5, "logit_bias": [{"token_id": "1", "bias_value": 2}]},
        }}, script=[*ready, *OPENING, update(session_properties={"providerData": {"metadata": None}})])
    return c


def random_script(rng, who):
    """A conversation that goes roughly as real ones do, with events at odd moments."""
    ready = READY[who]
    steps = [] if rng.random() < 0.2 else list(ready)
    n = iter(range(1, 1000))
    calls = []
    unwritten = []

    def text_():
        return rng.choice(["A.", "B.", "C.", "Hi."]) if rng.random() < 0.5 else f"T{next(n)}."

    def some_messages():
        return [say(rng.choice(["user", "assistant", "developer", "system"]), text_()) for _ in range(rng.randrange(1, 3))]

    def respond():
        out = [CREATED] if rng.random() < 0.9 else []
        for _ in range(rng.randrange(0, 3)):
            item = f"i{next(n)}"
            if rng.random() < 0.6:
                t = text_()
                out += [added(item, "assistant", rng.random() < 0.5), audio(item, rng.choice([480, 4800, 48000])), words(item, t)]
                if rng.random() < 0.7:
                    out.append(silent(item))
                unwritten.append((say("assistant", t), item))
            else:
                c = f"c{next(n)}"
                calls.append(c)
                out += call(item, c, rng.choice(["quick", "slow", "later", "later", "nothing"]), '{"q": "z"}')
        if rng.random() < 0.8:
            out.append(done(rng.choice(["completed", "cancelled"]), usage=rng.choice([None, USAGE])))
        return out

    def hear():
        item = f"i{next(n)}"
        t = text_()
        return [STARTED, INTERRUPT, STOPPED, added(item, "user"), heard(item, t[:1], "updated" if who == "grok" else "delta"), heard(item, t), ["written", say("user", t), [item]]]

    def write():
        if not unwritten:
            return []
        m, item = unwritten.pop(0)
        return [["written", m, [item]]]

    def result():
        if not calls:
            return []
        return [["result", rng.choice(calls), rng.choice([1, "s", {"a": [1]}, None]), rng.choice(["partial", "final", "final"])]]

    actions = [
        (5, respond), (3, hear), (4, write), (5, result), (4, lambda: [CONTEXT]), (3, lambda: [["say", say("user", text_())], CONTEXT]),
        (3, lambda: [["apply"]]), (1, lambda: [["wait", rng.choice([10, 300, 1000])]]), (1, lambda: [INTERRUPT]), (1, lambda: [DONE]), (1, lambda: [CREATED]),
        (3, lambda: [append(some_messages(), rng.choice([True, False, None]), rng.random() < 0.3)]), (1, lambda: [STARTED]), (1, lambda: [mic(rng.choice([960, 5000]))]),
        (1, lambda: [frame("LLMMessagesUpdateFrame", messages=some_messages() + [say("user", "B.")], run_llm=rng.choice([True, None]))]),
        (1, lambda: [frame("LLMMessagesTransformFrame", keep_last=rng.randrange(0, 4), run_llm=rng.choice([True, None]))]), (1, lambda: [frame("BotStoppedSpeakingFrame", True)]),
        (1, lambda: [frame("UserStoppedSpeakingFrame")]),
        (0.5, lambda: [["reset"], *ready]), (0.5, lambda: list(ready)), (0.5, lambda: [frame("LLMSetToolsFrame", tools=rng.choice([[], ["quick"], ["slow", "later"]]))]),
        (0.5, lambda: [update(system_instruction=text_())]), (0.5, lambda: [update(session_properties=rng.choice([OFF[who], {}, {"instructions": "P."}]))]),
    ]
    if rng.random() < 0.8:
        steps += [["say", say(rng.choice(["system", "user", "developer"]), text_())], CONTEXT]
    for _ in range(rng.randrange(5, 16)):
        action = rng.choices([a for _, a in actions], [w for w, _ in actions])[0]
        for s in action():
            steps.append(s)
            if s[0] == "say":
                continue
            # Something may come between.
            if rng.random() < 0.08:
                steps += rng.choices([a for _, a in actions], [w for w, _ in actions])[0]()
    return steps


class VoiceWorld(World):
    def __init__(self, who):
        super().__init__(f"pipecat.services.{SERVICES[who][2]}.realtime.llm")
        self.who = who

    def delta(self, v):
        """Settings from JSON. Unlike `from_mapping`, it takes `session_properties` as JSON too."""
        cls, events, _ = SERVICES[self.who]
        v = copy.deepcopy(v)
        if "session_properties" in v:
            v["session_properties"] = events.SessionProperties(**v["session_properties"])
        return cls.Settings.from_mapping(v)

    def register(self, svc):
        super().register(svc)
        for name in HANDLERS[self.who]:
            svc.add_event_handler(name, self.listener(name))

    def listener(self, name):
        async def on_event(service, *args):
            # An item is told by its type, and an event by its own.
            told = [getattr(a, "value", None) or getattr(a, "type", a) for a in args]
            self.log.append(["event", name, *self.server.rename(told)])

        return on_event

    def take(self):
        events = [x[1:] for x in self.log if isinstance(x, list) and x[0] == "event"]
        sent, pushed = super().take()
        for x in sent:
            if isinstance(x, list) and x[0] == "connect":
                # Every connection to Inworld has a key of its own.
                x[1] = re.sub(r"(key=pipecat-realtime-)[^&]+", r"\1KEY", x[1])
        return [sent, pushed, events]

    async def play(self, svc, step):
        if step[0] == "force":
            await svc.force_message(step[1])
        elif step[0] == "delete":
            event = SERVICES[self.who][1].ConversationItemDeleteEvent(item_id=self.server.real(step[1]))
            await svc.send_client_event(event)
        else:
            await super().play(svc, step)


def record(who, case):
    w = VoiceWorld(who)
    if case.get("tools"):
        w.context.set_tools(schema(case["tools"]))

    def make():
        return SERVICES[who][0](api_key="key", settings=w.delta(case.get("settings", {})), **case.get("options", {}))

    return play(w, make, json.loads(json.dumps(case["script"])), refuse=case.get("refuse"), setup=case.get("setup"))


def random_cases(who, count, seed):
    rng = random.Random(seed)
    for i in range(count):
        case = {"name": f"random {seed}/{i}", "tools": rng.choice([[], ["quick", "slow", "later"]]), "script": random_script(rng, who)}
        if rng.random() < 0.3:
            case["settings"] = {"session_properties": OFF[who]}
        yield case


# Whole examples, to spoil

ITEM = {
    "id": "i", "object": "realtime.item", "type": "message", "status": "completed", "role": "user", "call_id": "c", "name": "n", "arguments": "{}", "output": "o",
    "content": [{"type": "input_audio", "text": "t", "audio": "a", "transcript": "w"}],
}
RESPONSE = {**response("completed", [ITEM]), "status_details": {"a": 1}, "usage": USAGE}
GROK_SESSION = {
    "id": "s", "object": "o", "model": "m", "instructions": "i", "voice": "rex", "turn_detection": {"type": "server_vad", "threshold": 0.5, "silence_duration_ms": 1, "prefix_padding_ms": 2, "idle_timeout_ms": 3},
    "audio": {
        "input": {"format": {"type": "audio/pcm", "rate": 16000}, "transcription": {"model": "m", "language_hint": "en", "keyterms": ["k"]}, "transport": "json"},
        "output": {"format": {"type": "audio/pcmu"}, "speed": 1.5, "transport": "binary"},
    },
    "tools": [
        {"type": "web_search"}, {"type": "x_search", "allowed_x_handles": ["h"]}, {"type": "file_search", "vector_store_ids": ["v"], "max_num_results": 3},
        {"type": "function", "name": "f", "description": "d", "parameters": {"p": None}, "strict": True}, {"type": "mcp", "server_url": "u", "headers": {"a": None}},
    ],
    "reasoning": {"effort": "high"}, "resumption": {"enabled": True}, "replace": {"a": "b"},
}
INWORLD_SESSION = {
    "type": "realtime", "model": "m", "instructions": "i", "temperature": 0.5, "output_modalities": ["audio", "text"],
    "audio": {
        "input": {
            "format": {"type": "audio/pcm", "rate": 24000}, "transcription": {"model": "m", "language": "en", "prompts": ["p"]}, "noise_reduction": {"type": "near_field"},
            "turn_detection": {"type": "semantic_vad", "eagerness": "low", "create_response": True, "interrupt_response": False, "threshold": 0.5, "prefix_padding_ms": 1, "silence_duration_ms": 2, "idle_timeout_ms": 3},
        },
        "output": {"format": {"type": "audio/pcma"}, "model": "m", "voice": "v", "speed": 1.0},
    },
    "max_output_tokens": 5, "tool_choice": "auto", "truncation": {"ratio": None}, "providerData": {"x": None},
    "tools": [{"type": "function", "name": "f", "description": "d", "parameters": {"p": None}, "strict": True}, {"type": "other", "x": None}],
    "text_generation_config": {
        "reasoning": {"effort": "HIGH", "maxTokens": 4, "exclude": True}, "temperature": 1, "topP": 0.5, "maxNewTokens": 6, "frequencyPenalty": 0.1, "presencePenalty": 0.2, "repetitionPenalty": 0.3,
        "stopSequences": ["s"], "seed": 7, "logitBias": [{"tokenId": "1", "biasValue": 0.5}],
    },
}


def whole_events(who):
    session = GROK_SESSION if who == "grok" else INWORLD_SESSION
    place = {"response_id": "r", "item_id": "i", "output_index": 0, "content_index": 0}
    kind = "conversation.item.input_audio_transcription."
    out = [
        {"type": "session.created", "session": session}, {"type": "session.updated", "session": session}, CONVERSATION[1], {"type": "ping", "timestamp": 1},
        {"type": "error", "error": {"type": "t", "code": "c", "message": "m", "param": "p", "event_id": "e"}}, {"type": "conversation.item.added", "previous_item_id": "p", "item": ITEM},
        {"type": kind + "completed", "item_id": "i", "content_index": 0, "transcript": "t"}, {"type": kind + "updated", "item_id": "i", "content_index": 0, "transcript": "t"},
        {"type": kind + "delta", "item_id": "i", "content_index": 0, "delta": "t"}, {"type": "input_audio_buffer.speech_started", "item_id": "i"}, {"type": "input_audio_buffer.speech_stopped", "item_id": "i"},
        {"type": "input_audio_buffer.committed", "previous_item_id": "p", "item_id": "i"}, {"type": "input_audio_buffer.cleared"}, {"type": "input_audio_buffer.timeout_triggered", "item_id": "i"},
        {"type": "input_audio_buffer.dtmf_event_received", "digit": "1"}, {"type": "conversation.item.deleted", "item_id": "i"},
        {"type": "conversation.item.truncated", "item_id": "i", "content_index": 0, "audio_end_ms": 1}, {"type": "response.created", "response": RESPONSE}, {"type": "response.done", "response": RESPONSE, "usage": USAGE},
        {"type": "response.output_item.added", "response_id": "r", "output_index": 0, "item": ITEM}, {"type": "response.output_item.done", "response_id": "r", "output_index": 0, "item": ITEM},
        {"type": "response.content_part.added", **place, "part": {"type": "audio", "transcript": "t"}}, {"type": "response.content_part.done", **place},
        {"type": "response.output_audio_transcript.done", "response_id": "r", "item_id": "i"}, {"type": "response.output_audio.done", "response_id": "r", "item_id": "i"},
        {"type": "response.function_call_arguments.delta", "response_id": "r", "item_id": "i", "call_id": "c", "delta": "{", "previous_item_id": "p"},
        {"type": "response.function_call_arguments.done", "call_id": "c", "name": "n", "arguments": "{}"},
        {"type": "mcp_list_tools.completed"}, {"type": "mcp_list_tools.in_progress"}, {"type": "mcp_list_tools.failed"}, {"type": "response.mcp_call_arguments.delta"}, {"type": "response.mcp_call_arguments.done"},
        {"type": "response.mcp_call.in_progress"}, {"type": "response.mcp_call.completed"}, {"type": "response.mcp_call.failed"}, {"type": "conversation.item.done", "item": ITEM},
    ]
    for t in ("response.output_text.delta", "response.text.delta", "response.output_audio.delta", "response.output_audio_transcript.delta"):
        out.append({"type": t, **place, "delta": "d"})
    return [{"event_id": "e", **e} for e in out]


ODD = [None, None, "", "x", "5", "true", "message", "audio/pcm", 0, 1, 7, 0.5, 5.0, -1, 8000, True, False, [], {}, ["x"], [1], {"type": "x"}, {"a": 1}, {"type": None}]


def paths(v, here=()):
    """Where something can be changed."""
    if isinstance(v, dict):
        for k, x in v.items():
            yield (*here, k)
            yield from paths(x, (*here, k))
    elif isinstance(v, list):
        for i, x in enumerate(v):
            yield (*here, i)
            yield from paths(x, (*here, i))


def spoil(rng, v, keep=()):
    v = copy.deepcopy(v)
    for _ in range(rng.choice([1, 1, 2])):
        at = [p for p in paths(v) if p != keep]
        if not at:
            break
        *way, last = rng.choice(at)
        there = v
        for k in way:
            there = there[k]
        if rng.random() < 0.35 and isinstance(there, dict):
            del there[last]
        else:
            there[last] = copy.deepcopy(rng.choice(ODD))
    return v


def verdict(who, event):
    try:
        got = SERVICES[who][1].parse_server_event(json.dumps(event))
    except Exception as e:
        return "Unknown" if "Unimplemented server event type" in str(e) else "Malformed"
    return "Unknown" if got is None else "Good"


def event_cases(who, each, rng):
    for e in whole_events(who):
        yield [who, e, verdict(who, e)]
        for _ in range(0 if verdict(who, e) == "Unknown" else each):
            x = spoil(rng, e, ("type",))
            yield [who, x, verdict(who, x)]


def sent_session(who, session):
    """What goes out for these session properties, or None if they are refused."""
    events = SERVICES[who][1]
    try:
        event = events.SessionUpdateEvent(session=events.SessionProperties(**session))
    except Exception:
        return None
    out = event.model_dump(exclude_none=True, by_alias=True)["session"]
    # Without a context, tools in the provider's format go as they are, and none are not sent.
    return json.loads(json.dumps(out))


def session_cases(who, count, rng):
    whole = GROK_SESSION if who == "grok" else INWORLD_SESSION
    for s in [{}, whole]:
        yield [who, s, sent_session(who, s)]
    for _ in range(count):
        # A field or two, so that most of what is not spoiled does not drown the rest.
        part_ = {k: whole[k] for k in rng.sample(sorted(whole), rng.choice([1, 2, 3]))}
        s = spoil(rng, part_)
        # Upstream guesses what a tool without a type is, and takes any for a web search. The port leaves it as it is.
        if isinstance(s.get("tools"), list) and any(isinstance(t, dict) and "type" not in t for t in s["tools"]):
            continue
        yield [who, s, sent_session(who, s)]
    if who == "inworld":
        s = python_names(whole)
        yield [who, s, sent_session(who, s)]


def python_names(v):
    """The same properties under the names they have in Python, which both classes take."""
    if isinstance(v, dict):
        return {re.sub("([A-Z])", lambda m: "_" + m[1].lower(), k): python_names(x) for k, x in v.items()}
    return [python_names(x) for x in v] if isinstance(v, list) else v


def lines(cases):
    return "[\n" + ",\n".join(json.dumps(c, ensure_ascii=False, separators=(",", ":")) for c in cases) + "\n]\n"


def main():
    if len(sys.argv) > 1:
        count, seed = int(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 0
        print(lines([{"service": w, **c, "want": record(w, c)} for w in SERVICES for c in random_cases(w, count, seed)]))
        return
    OUT.mkdir(parents=True, exist_ok=True)
    for w in SERVICES:
        cases = [{"name": k, **v} for k, v in scripted(w).items()] + list(random_cases(w, 12, 3))
        (OUT / f"{w}.json").write_text(lines([{"service": w, **c, "want": record(w, c)} for c in cases]))
    rng = random.Random(5)
    (OUT / "events.json").write_text(lines([c for w in SERVICES for c in event_cases(w, 5, rng)]))
    (OUT / "sessions.json").write_text(lines([c for w in SERVICES for c in session_cases(w, 130, rng)]))


if __name__ == "__main__":
    main()
