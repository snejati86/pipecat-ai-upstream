"""Records what upstream's Azure Voice Live service does, for `pipecat/azure/voice_live_oracle_tests.blood`.

Run with upstream's Python environment, from anywhere:  python azure_voice_live.py [random-cases [seed]]
With no arguments it writes `testdata/azure/voice_live.json`. With them it prints that many random cases.
`events` there says what the models make of an event as it is, and with one value of it another: "known", "unknown" or "fault".
Steps are as in `realtime_harness.py`. In an event from the server, "@request" stands for the id of the last
`response.create`. The scripted cases are named after the upstream tests they go through, from
`test_azure_voice_live_*.py`, or else after what they show.
"""

import json
import random
import sys
import warnings
from pathlib import Path

import realtime_harness
from realtime_harness import World, play, schema

from pipecat.services.azure.voice_live.events import SessionProperties, SessionUpdateEvent, parse_server_event
from pipecat.services.azure.voice_live.llm import AzureVoiceLiveLLMService

warnings.simplefilter("ignore")

MODULE = "pipecat.services.azure.voice_live.llm"
OUT = Path(__file__).parents[2] / "testdata" / "azure" / "voice_live.json"

READY = [["server", {"type": "session.created", "session": {}}], ["server", {"type": "session.updated", "session": {}}]]
UPDATED = READY[1]
USER = {"role": "user", "content": "Hi."}
TRANSCRIBED = {"input_audio_transcription": None}
OFF = {"turn_detection": None, **TRANSCRIBED}


class VoiceLiveServer(realtime_harness.Server):
    request = None

    def sent(self, event):
        if event["type"] == "response.create":
            self.request = event["event_id"]
        super().sent(event)

    def real(self, v):
        return self.request if v == "@request" else super().real(v)


realtime_harness.Server = VoiceLiveServer


def server(kind, **fields):
    return ["server", {"type": kind, **fields}]


def delta(kind, item, r, **fields):
    return server(kind, response_id=r, item_id=item, output_index=0, content_index=0, **fields)


def audio(item, n=4800, r="r"):
    return delta("response.audio.delta", item, r, delta=f"audio:{n}")


def words(item, text, r="r"):
    return delta("response.audio_transcript.delta", item, r, delta=text)


def text(item, t, r="r"):
    return delta("response.text.delta", item, r, delta=t)


def item(id, role=None, **fields):
    return {"id": id, "object": "realtime.item", "type": "message", **({"role": role} if role else {}), **fields}


def added(id, role=None, **fields):
    return server("response.output_item.added", response_id="r", output_index=0, item=item(id, role, **fields))


def made(id, role=None, **fields):
    return server("conversation.item.created", previous_item_id="", item=item(id, role, **fields))


def arguments(call_id, args, **fields):
    return server("response.function_call_arguments.done", response_id="r", item_id="f", output_index=0, call_id=call_id, arguments=args, **fields)


def call(id, call_id, name, args, named=True):
    return [added(id, type="function_call", call_id=call_id, name=name), arguments(call_id, args, **({"name": name} if named else {}))]


def created(r="r"):
    return server("response.created", response={"id": r})


def done(status="completed", r="r", **fields):
    return server("response.done", response={"id": r, "status": status, "status_details": None, "output": [], **fields})


CREATED, DONE = created(), done()
STARTED = server("input_audio_buffer.speech_started", audio_start_ms=0, item_id="u")
STOPPED = server("input_audio_buffer.speech_stopped", audio_end_ms=0, item_id="u")


def heard(item, transcript, partial=False):
    kind = "conversation.item.input_audio_transcription."
    if partial:
        return server(kind + "delta", item_id=item, content_index=0, delta=transcript)
    return server(kind + "completed", item_id=item, content_index=0, transcript=transcript)


def error(code, message, event_id=None, **x):
    return server("error", error={"type": "invalid", "code": code, "message": message, "event_id": event_id, **x})


def frame(name, up=False, **fields):
    return ["frame", name, fields, *(["up"] if up else [])]


INTERRUPT = frame("InterruptionFrame")
USER_STOPPED = frame("UserStoppedSpeakingFrame")
CONTEXT = ["context", "down"]
OPENING = [["say", USER], CONTEXT]
# A conversation whose first answer is over.
TALKING = [*READY, *OPENING, created("r0"), done(r="r0")]
USAGE = {
    "total_tokens": 9, "input_tokens": 6, "output_tokens": 3,
    "input_token_details": {"cached_tokens": 2, "text_tokens": 5, "audio_tokens": 1}, "output_token_details": {"audio_tokens": 2},
}


def append(messages, run_llm=None, up=False):
    return frame("LLMMessagesAppendFrame", up, messages=messages, run_llm=run_llm)


def say(role, content):
    return {"role": role, "content": content}


def props(**fields):
    return {"session_properties": {**TRANSCRIBED, **fields}}


def mic(n):
    return frame("InputAudioRawFrame", bytes=n)


def scripted():
    c = {}
    # test_azure_voice_live_frames.py
    c["audio deltas are bracketed by tts frames"] = dict(script=[*TALKING, CREATED, added("a", "assistant"), audio("a", 4), audio("a", 4), DONE])
    c["a second audio item stays in the open tts turn"] = dict(script=[*TALKING, CREATED, audio("a", 4), audio("b", 4), DONE])
    c["arguments of no call are for no call"] = dict(tools=["quick"], script=[
        *TALKING, CREATED, server("response.output_item.added", item={"id": "f", "type": "function_call", "call_id": "", "name": "quick"}),
        server("response.function_call_arguments.done", call_id=None, arguments="{}"), server("response.function_call_arguments.done", arguments="{}"), DONE,
    ])
    c["audio items in one response share one tts turn"] = dict(script=[*TALKING, CREATED, audio("a", 4), delta("response.audio.done", "a", "r"), audio("b", 4), delta("response.audio.done", "b", "r"), DONE])
    c["audio frames carry the configured output rate"] = dict(setup={"audio_out_sample_rate": 16000}, script=[*TALKING, audio("a", 3200), ["wait", 200], STARTED])
    c["an interruption reports a tts stop only when one started"] = dict(script=[*TALKING, CREATED, added("a", "assistant"), INTERRUPT, done("cancelled")])
    c["a server vad interruption closes the tts turn exactly once"] = dict(script=[*TALKING, CREATED, added("a", "assistant"), audio("a", 4), STARTED, INTERRUPT, done("cancelled")])
    for name, manual in [("provider", False), ("manual", True)]:
        given = {"settings": props(turn_detection=None)} if manual else {}
        c[f"an interruption cancels the response and drops what it still streams, {name} turns"] = dict(**given, script=[
            *TALKING, CREATED, added("a", "assistant"), audio("a", 4), INTERRUPT, audio("a", 4), words("a", "late"), text("a", "late"), done("cancelled"),
            created("r2"), audio("b", 4, "r2"), words("b", "new", "r2"),
        ])
        c[f"a manual interruption replays the speech onset after clearing, {name} turns"] = dict(**given, script=[*TALKING, mic(4800), INTERRUPT, mic(4800)])
    c["a response interrupted before it is announced is still dropped"] = dict(script=[*READY, *OPENING, INTERRUPT, CREATED, audio("a", 4), done("cancelled"), created("r2"), audio("b", 4, "r2")])
    c["an interruption with no response running sends no cancel"] = dict(script=[*TALKING, INTERRUPT])
    c["truncation never passes the audio received"] = dict(script=[*TALKING, CREATED, audio("a", 4800), ["wait", 5000], STARTED, audio("a", 48000), ["wait", 40], INTERRUPT])
    c["input transcription deltas accumulate then finalize"] = dict(script=[
        *READY, heard("u", "Hel", True), heard("u", "", True), heard("u", None, True), heard("u", "lo", True), heard("u", " Hello. "), heard("u", "  "), heard("v", "Bye", True), heard("v", ""), heard("w", "W", True),
    ])
    c["server vad speech events propose user turns"] = dict(script=[*READY, STARTED, ["wait", 300], STOPPED, ["wait", 80], CREATED, audio("a", 4), DONE])
    c["manual turn detection suppresses proposed turn frames"] = dict(settings=props(turn_detection=None), script=[*READY, STARTED, STOPPED])
    c["an error event is reported and the session continues"] = dict(script=[
        *READY, *[error(code, "m") for code in ["response_cancel_not_active", "conversation_already_has_active_response", "item_already_truncated", "item_delete_invalid_item_id", "item_create_invalid_previous_item_id", "invalid_value", None]],
        server("error", error={"message": None}), audio("a", 4),
    ])
    c["an assistant item opens the response only once"] = dict(script=[*TALKING, CREATED, added("a", "assistant"), made("a", "assistant"), made("b", "assistant"), DONE, DONE])
    c["caller audio streams before the first context"] = dict(script=[mic(960), *READY, mic(960)])
    c["a manual turn before the first context creates no response"] = dict(settings=props(turn_detection=False), script=[*READY, USER_STOPPED, *OPENING, CREATED, USER_STOPPED, DONE, CREATED, DONE, USER_STOPPED])
    c["a response asked for mid flight waits for response done"] = dict(script=[*TALKING, append([say("user", "A.")], True), ["apply"], CONTEXT, append([say("user", "B.")], True), ["apply"], CONTEXT, CREATED, DONE, CREATED, DONE])
    c["a response takes the session modalities"] = dict(settings=props(modalities=["text"], voice={"type": "azure-standard", "name": "v"}), script=[*READY, *OPENING, CREATED, added("a", "assistant"), text("a", "Hel"), text("a", ""), text("a", "lo."), DONE])
    c["a deferred response survives a failed response"] = dict(script=[*READY, *OPENING, CREATED, append([say("user", "A.")], True), done("failed", status_details={"type": "failed", "error": {"code": 1, "message": "it's bad"}}), CREATED, done("failed"), done("failed", status_details={})])
    c["a rejected response request frees the next one"] = dict(script=[*READY, *OPENING, error("invalid_value", "no", "@request"), append([say("user", "A.")], True)])
    c["a rejected response request releases the deferred response"] = dict(script=[*READY, *OPENING, append([say("user", "A.")], True), ["wait", 10], error("invalid_value", "no", "@request"), CREATED, DONE])
    c["other errors leave the response request running"] = dict(script=[
        *READY, *OPENING, error("invalid_value", "no", "other"), error("invalid_value", "no"), error("conversation_already_has_active_response", "no", "@request"),
        append([say("user", "A.")], True), CREATED, error("invalid_value", "late", "@request"), DONE,
    ])
    c["an interruption drops a deferred response"] = dict(script=[*READY, *OPENING, CREATED, append([say("user", "A.")], True), INTERRUPT, done("cancelled")])
    c["a failed transcription clears the interim text"] = dict(script=[
        *READY, heard("u", "Hel", True), server("conversation.item.input_audio_transcription.failed", item_id="u", content_index=0, error={"message": "too short"}), heard("v", "Hi", True),
        server("conversation.item.input_audio_transcription.failed", item_id="u"), server("conversation.item.input_audio_transcription.failed", item_id="u", error={"message": ""}),
    ])
    # test_azure_voice_live_service.py
    c["the default session"] = dict(script=[*READY, frame("EndFrame")])
    c["azure realtime is left to pick its own voice"] = dict(settings={"model": "azure-realtime"}, script=READY)
    c["azure realtime keeps a voice it is given"] = dict(settings={"model": "azure-realtime", **props(voice={"type": "azure-realtime-native", "name": "n"})}, script=READY)
    c["a model update is reported as unsupported"] = dict(script=[*READY, frame("LLMUpdateSettingsFrame", delta={"model": "gpt-4o"}), *OPENING, ["reset"]])
    for m in [["text"], ["audio"], ["text", "audio"], []]:
        c[f"a text only session update leaves out the voice, {m}"] = dict(settings=props(modalities=m, voice={"type": "openai", "name": "marin"}), script=READY)
    for rate in [8000, 16000, 24000, 44100]:
        c[f"output sample rate {rate}"] = dict(setup={"audio_in_sample_rate": 8000, "audio_out_sample_rate": rate}, script=[*READY, audio("a", 480)])
    c["g711 formats are replaced"] = dict(settings=props(input_audio_format="g711_ulaw", output_audio_format="g711_alaw"), script=READY)
    c["a session update keeps the audio formats"] = dict(setup={"audio_in_sample_rate": 8000, "audio_out_sample_rate": 16000}, script=[*READY, frame("LLMUpdateSettingsFrame", delta={"session_properties": {"modalities": ["text", "audio"]}})])
    c["a lost connection is reported once as permanent"] = dict(script=[*READY, *OPENING, ["close", 1011, "oops"], mic(10), INTERRUPT, CONTEXT, append([USER], True), ["reset"], *READY, frame("EndFrame")])
    c["a politely closed connection too"] = dict(script=[*READY, ["close", 1000, "bye"], mic(10)])
    c["a failed connect is reported as permanent"] = dict(refuse="refused", script=[mic(10), *OPENING, frame("EndFrame")])
    c["reset conversation before any context is a no op"] = dict(script=[*READY, ["reset"], *OPENING])
    c["reset conversation sends the history to the new session"] = dict(tools=["slow"], script=[
        *TALKING, ["written", say("assistant", "One."), ["a"]], ["reset"], *READY, created("r2"), append([say("user", "Two.")], True), done(r="r2"),
    ])
    c["a response asked for before the session is ready waits for it"] = dict(script=[["say", say("system", "Be nice.")], *OPENING, append([say("user", "More.")]), ["apply"], *READY, CREATED, DONE])
    c["a token and an endpoint with a query"] = dict(token=True, endpoint="wss://h.example/voice-live/realtime?x=1/", api_version="2025 é/~", settings={"model": "a b&c"}, script=READY)
    c["frames reach voice live and pass through"] = dict(script=[
        *READY, *OPENING, CREATED, DONE, mic(960), frame("UserStartedSpeakingFrame"), USER_STOPPED, frame("BotStoppedSpeakingFrame", True), frame("LLMSetToolsFrame", tools=["quick"]),
        frame("LLMSetToolsFrame", tools=[]), frame("ServiceSwitcherRequestMetadataFrame"), frame("CancelFrame"),
    ])
    c["response done reports cached and audio tokens"] = dict(script=[
        *TALKING, done(usage=USAGE), done(usage={"total_tokens": 0, "input_tokens": 3}), done(usage={"total_tokens": 5}), done(usage={"total_tokens": 5, "input_token_details": {"cached_tokens": None}}), done(usage=None),
        done(output=None), done(output=[item("a", "assistant")]),
    ])
    # test_azure_voice_live_text_turns.py
    c["a text user turn is sent and answered"] = dict(script=[*TALKING, append([say("user", "What time is it?")], True), CREATED, DONE])
    c["an appended message that does not ask to run gets no response"] = dict(script=[*TALKING, append([say("user", "Note.")], False), append([say("assistant", "Yes?")], None), append([say("developer", "D.")], None)])
    c["a server vad turn is not sent again"] = dict(script=[*TALKING, STARTED, STOPPED, made("u", "user"), CREATED, heard("u", "What?"), ["written", say("user", "What?"), ["u"]], CONTEXT, DONE])
    c["a tool result landing first leaves the server vad turn unsent"] = dict(tools=["slow"], script=[
        *TALKING, STARTED, STOPPED, made("u", "user"), CREATED, *call("f", "c1", "slow", "{}"), DONE, ["result", "c1", "x", "final"], heard("u", "Go."), ["written", say("user", "Go."), ["u"]], CONTEXT, CREATED, DONE,
    ])
    c["a manual turn is not sent again when its transcript lands"] = dict(settings=props(turn_detection=None), script=[*TALKING, mic(960), USER_STOPPED, made("u", "user"), CREATED, heard("u", "Go."), ["written", say("user", "Go."), ["u"]], CONTEXT, DONE])
    c["list content is flattened to text"] = dict(script=[*TALKING, append([say("user", [{"type": "text", "text": "What is"}, {"type": "text", "text": "the time?"}])], True)])
    # test_azure_voice_live_tools.py
    for named in [True, False]:
        c[f"a function call runs once its arguments are done, named {named}"] = dict(tools=["quick"], script=[*TALKING, CREATED, *call("f", "c1", "quick", '{"q": "é"}', named), DONE, CONTEXT, CREATED, DONE])
    c["arguments for an unannounced call run nothing"] = dict(script=[*TALKING, arguments("nope", "{}"), *call("f", "c1", "quick", "{"), arguments("c1", "{}"), arguments("c1", "{}"), *call("g", "c2", None, "{}", False)])
    c["a tool result is sent and answered"] = dict(tools=["slow", "nothing"], script=[
        *TALKING, CREATED, *call("f", "c1", "slow", "{}"), made("f", type="function_call", call_id="c1", name="slow"), DONE, ["result", "c1", {"n": 1}, "final"], CONTEXT, CREATED, DONE,
        CREATED, *call("g", "c2", "nothing", "{}"), CONTEXT, DONE, CREATED, *call("h", "c3", "missing", "{}"), CONTEXT, DONE,
    ])
    c["a cancelled call is answered as cancelled"] = dict(tools=["slow"], script=[*TALKING, CREATED, *call("f", "c1", "slow", "{}"), INTERRUPT, done("cancelled"), CONTEXT, *call("h", "c3", "brief", "{}"), ["wait", 1900], ["wait", 200], CONTEXT])
    c["a cancel for a call voice live is not waiting on sends nothing"] = dict(tools=["slow"], script=[*TALKING, CREATED, *call("f", "c1", "slow", "{}"), DONE, ["reset"], *READY, INTERRUPT, CONTEXT])
    c["an async tool final result is sent like a regular one"] = dict(tools=["later"], script=[
        *TALKING, CREATED, *call("f", "c1", "later", "{}"), DONE, ["written", say("assistant", "Ok."), ["a"]], ["written", say("user", "And?"), ["u"]], ["result", "c1", [1, None, 2.5], "final"], CONTEXT, CREATED, DONE,
    ])
    c["a result for a call still running at a reset goes in as a message"] = dict(tools=["later"], script=[*TALKING, CREATED, *call("f", "c1", "later", "{}"), DONE, ["reset"], *READY, CREATED, DONE, ["result", "c1", "x", "final"], CONTEXT, made("#5", "system")])
    c["an async tool intermediate result is dropped with an error"] = dict(tools=["later"], script=[*TALKING, CREATED, *call("f", "c1", "later", "{}"), DONE, ["result", "c1", {"n": 1}, "partial"], ["result", "c1", "x", "final"], CONTEXT])
    # What those leave out.
    c["edits"] = dict(script=[
        *READY, ["say", say("system", "S.")], *OPENING, CREATED, made("#1", "user"), DONE, ["written", say("assistant", "One."), ["a"]], ["written", say("user", "Two."), ["b", "c"]],
        append([say("developer", "Note."), say("assistant", "Three.")]), ["apply"],
        frame("LLMMessagesUpdateFrame", messages=[say("user", "First."), USER, say("user", "Two.")], run_llm=True), ["apply"], CONTEXT, CREATED, DONE,
        frame("LLMMessagesTransformFrame", keep_last=1, run_llm=False), ["apply"], frame("LLMMessagesUpdateFrame", messages=[], run_llm=None), ["apply"], CONTEXT,
    ])
    c["edits in place"] = c["edits"] | {"settings": {"model": "gpt-realtime"}}
    c["settings"] = dict(settings={"system_instruction": "Base.", "temperature": 0.7}, script=[
        *READY, frame("LLMUpdateSettingsFrame", delta={"system_instruction": "New."}), *OPENING, CREATED,
        frame("LLMUpdateSettingsFrame", delta=props(voice={"type": "openai", "name": "v"}, tool_choice="none", temperature=0.1)),
        frame("LLMUpdateSettingsFrame", delta={"temperature": 0.5}), frame("LLMUpdateSettingsFrame", delta={"temperature": 0.5}), frame("LLMUpdateSettingsFrame", delta={"top_p": 0.5}),
        frame("LLMUpdateSettingsFrame", delta=props(instructions="Inner.", model="gpt-x")), frame("LLMUpdateSettingsFrame", delta={"system_instruction": "Top.", **props(instructions="Inner.")}),
        frame("LLMUpdateSettingsFrame", delta={"instructions": "Flat.", "modalities": ["text"]}), frame("TTSMetadataFrame", speakers=["Ann", "Bob"]), frame("LLMUpdateSettingsFrame", delta={"system_instruction": None}),
    ])
    c["session properties"] = dict(settings={"session_properties": {
        "instructions": "Own.", "model": "gpt-realtime", "max_response_output_tokens": "inf", "tool_choice": "auto", "temperature": 0.9,
        "turn_detection": {"type": "server_vad", "threshold": 0.4, "end_of_utterance_detection": {"model": "semantic_detection_v1"}, "languages": ["en"]},
        "input_audio_transcription": {"model": "azure-speech", "phrase_list": ["a"], "custom_speech": {"en": "x"}}, "input_audio_noise_reduction": {}, "input_audio_echo_cancellation": {"channels": 2, "reference_source": "client"},
        "tools": [{"type": "function", "name": "f", "description": "d", "parameters": {}}],
    }}, script=[*READY, *OPENING, frame("LLMSetToolsFrame", tools=["quick"])])
    c["a context with a prompt"] = dict(settings={"system_instruction": "Base."}, tools=["quick"], script=[["say", say("system", "Mine.")], ["say", say("developer", "Dev.")], *OPENING, *READY])
    c["a history with calls"] = dict(script=[
        ["say", say("assistant", None) | {"tool_calls": [{"id": "x", "type": "function", "function": {"name": "f", "arguments": "{}"}}]}],
        ["say", {"role": "tool", "tool_call_id": "x", "content": "[1]"}], ["say", {"role": "tool", "tool_call_id": "y", "content": "IN_PROGRESS"}], ["say", say("assistant", "So.")], CONTEXT, *READY,
    ])
    c["preroll"] = dict(settings=props(turn_detection=False), script=[*READY, mic(30000), INTERRUPT, frame("SpeechControlParamsFrame", start_secs=0.2), mic(4800), INTERRUPT, frame("ServiceSwitcherRequestMetadataFrame")])
    c["paused"] = dict(options={"start_audio_paused": True}, script=[*READY, mic(100)])
    c["events that are not as they should be"] = dict(script=[
        *READY, server("surprise"), server("response.audio.delta", item_id="a", delta=None), server("response.done"), server("conversation.item.created", item={"type": "odd"}), server("conversation.item.created", item={"type": "message", "role": "tool"}),
        server("error", error={"code": 5}), server("error"), server("response.audio.delta", item_id="a", delta="audio:4"), server("response.text.delta", delta="x"), server("response.done", response={}),
    ])
    c["metrics off"] = dict(setup={"enable_metrics": False, "enable_usage_metrics": False}, script=[*TALKING, CREATED, audio("a"), done(usage=USAGE)])
    return c


def random_script(rng):
    """A conversation that goes roughly as real ones do, with events at odd moments."""
    steps = [] if rng.random() < 0.2 else list(READY)
    n = iter(range(1, 1000))
    calls = []
    unwritten = []

    def text_():
        return rng.choice(["A.", "B.", "C.", "Hi."]) if rng.random() < 0.5 else f"T{next(n)}."

    def some_messages():
        return [say(rng.choice(["user", "assistant", "developer", "system"]), text_()) for _ in range(rng.randrange(1, 3))]

    def respond():
        r = f"r{next(n)}"
        out = [created(r)] if rng.random() < 0.9 else []
        for _ in range(rng.randrange(0, 3)):
            i = f"i{next(n)}"
            if rng.random() < 0.6:
                t = text_()
                out += [added(i, "assistant"), made(i, "assistant"), audio(i, rng.choice([480, 4800, 48000]), r), words(i, t, r)]
                unwritten.append((say("assistant", t), i))
            else:
                c = f"c{next(n)}"
                calls.append(c)
                out += call(i, c, rng.choice(["quick", "slow", "later", "later", "nothing"]), '{"q": "z"}')
        if rng.random() < 0.8:
            out.append(done(rng.choice(["completed", "cancelled", "failed"]), r))
        return out

    def hear():
        i = f"i{next(n)}"
        t = text_()
        return [STARTED, INTERRUPT, STOPPED, made(i, "user"), heard(i, t), ["written", say("user", t), [i]]]

    def write():
        if not unwritten:
            return []
        m, i = unwritten.pop(0)
        return [["written", m, [i]]]

    def result():
        if not calls:
            return []
        return [["result", rng.choice(calls), rng.choice([1, "s", {"a": [1]}, None]), rng.choice(["partial", "final", "final"])]]

    actions = [
        (6, respond), (3, hear), (4, write), (5, result), (4, lambda: [CONTEXT]), (3, lambda: [["say", say("user", text_())], CONTEXT]),
        (3, lambda: [["apply"]]), (1, lambda: [["wait", rng.choice([10, 300, 1000])]]), (2, lambda: [INTERRUPT]), (1, lambda: [DONE]), (1, lambda: [CREATED]),
        (3, lambda: [append(some_messages(), rng.choice([True, False, None]), rng.random() < 0.3)]), (1, lambda: [STARTED]), (2, lambda: [mic(960), USER_STOPPED]),
        (1, lambda: [frame("LLMMessagesUpdateFrame", messages=some_messages() + [say("user", "B.")], run_llm=rng.choice([True, None]))]),
        (1, lambda: [frame("LLMMessagesTransformFrame", keep_last=rng.randrange(0, 4), run_llm=rng.choice([True, None]))]),
        (1, lambda: [error("invalid_value", "no", rng.choice(["@request", None]))]),
        (0.5, lambda: [["reset"], *READY]), (0.5, lambda: list(READY)), (0.5, lambda: [frame("LLMSetToolsFrame", tools=rng.choice([[], ["quick"], ["slow", "later"]]))]),
        (0.5, lambda: [frame("LLMUpdateSettingsFrame", delta={"system_instruction": text_()})]),
    ]
    if rng.random() < 0.8:
        steps += [["say", say(rng.choice(["system", "user", "developer"]), text_())], CONTEXT]
    for _ in range(rng.randrange(5, 14)):
        action = rng.choices([a for _, a in actions], [w for w, _ in actions])[0]
        for s in action():
            steps.append(s)
            if s[0] == "say":
                continue
            # Something may come between.
            if rng.random() < 0.08:
                steps += rng.choices([a for _, a in actions], [w for w, _ in actions])[0]()
    return steps


def settings(v):
    """Settings from JSON. Unlike `from_mapping`, it takes `session_properties` as JSON too."""
    v = json.loads(json.dumps(v))
    if "session_properties" in v:
        v["session_properties"] = SessionProperties(**v["session_properties"])
    return AzureVoiceLiveLLMService.Settings.from_mapping(v)


class VoiceLiveWorld(World):
    def delta(self, v):
        return settings(v)


async def token():
    return "token"


def record(case):
    w = VoiceLiveWorld(MODULE)
    if case.get("tools"):
        w.context.set_tools(schema(case["tools"]))

    def make():
        access = {"token_provider": token} if case.get("token") else {"api_key": "key"}
        extra = {k: case[k] for k in ("api_version",) if k in case}
        return AzureVoiceLiveLLMService(endpoint=case.get("endpoint", "https://h.example"), settings=settings(case.get("settings", {})), **access, **extra, **case.get("options", {}))

    return play(w, make, json.loads(json.dumps(case["script"])), refuse=case.get("refuse"), setup=case.get("setup"))


def random_cases(count, seed):
    rng = random.Random(seed)
    for i in range(count):
        case = {"name": f"random {seed}/{i}", "tools": rng.choice([[], ["quick", "slow", "later"]]), "script": random_script(rng)}
        if rng.random() < 0.3:
            case["settings"] = props(turn_detection=None)
        elif rng.random() < 0.3:
            case["settings"] = {"model": "gpt-realtime"}
        yield case


SESSIONS = [
    {"voice": v} for v in [
        {"name": "x"}, {"name": "x", "rate": "1.2"}, {"name": "x", "endpoint_id": "e"}, {"name": "x", "model": "DragonLatestNeural"}, {"type": "azure-standard", "name": "x", "odd": 1, "style": None},
        {"type": "azure-custom", "name": "x"}, {"type": "azure-custom", "name": "x", "endpoint_id": "e", "style": "s"}, {"type": "azure-personal", "name": "x", "model": "DragonLatestNeural"},
        {"type": "azure-realtime-native", "name": "x", "temperature": 0.5, "rate": "1"}, {"type": "new", "name": "x"}, {"foo": 1},
    ]
] + [{"turn_detection": t} for t in [None, False, True, {}, {"type": None, "threshold": 0.5}, {"type": "semantic_vad", "eagerness": "low", "odd": 1}, {"end_of_utterance_detection": {"timeout_ms": 5, "odd": 1}}]] + [
    {}, {"odd": 1, "temperature": None}, {"tools": []}, {"input_audio_transcription": {"model": "mai-transcribe-2.5", "odd": 1}}, {"input_audio_transcription": None},
    {"input_audio_noise_reduction": {}, "input_audio_echo_cancellation": {}}, {"modalities": []},
]


# One event of each kind upstream has a model for, but `response.audio.done`, which upstream reads and does nothing with.
AUDIO = {"response_id": "r", "item_id": "i", "output_index": 0, "content_index": 0, "delta": "d"}
EVENTS = [
    {"type": "error", "event_id": "e", "error": {"type": "t", "code": "c", "message": "m", "param": "p", "event_id": "x"}},
    {"type": "session.created", "session": {}},
    {"type": "session.updated", "session": {}},
    {"type": "conversation.item.created", "previous_item_id": "p", "item": {
        "id": "i", "object": "realtime.item", "type": "message", "status": "completed", "role": "user", "call_id": "c", "name": "n",
        "arguments": "{}", "output": "o", "content": [{"type": "input_text", "text": "x", "audio": None, "transcript": "t"}]}},
    {"type": "response.output_item.added", "response_id": "r", "output_index": 0, "item": {"id": "i", "type": "function_call"}},
    {"type": "conversation.item.input_audio_transcription.delta", "item_id": "i", "content_index": 0, "delta": "d"},
    {"type": "conversation.item.input_audio_transcription.completed", "item_id": "i", "content_index": 0, "transcript": "d"},
    {"type": "conversation.item.input_audio_transcription.failed", "item_id": "i", "content_index": 0, "error": {"message": "m"}},
    {"type": "input_audio_buffer.speech_started", "audio_start_ms": 1, "item_id": "i"},
    {"type": "input_audio_buffer.speech_stopped", "audio_end_ms": 1, "item_id": "i"},
    {"type": "response.created", "response": {"id": "r"}},
    {"type": "response.done", "response": {"id": "r"}},
    {"type": "response.text.delta", **AUDIO},
    {"type": "response.audio.delta", **AUDIO},
    {"type": "response.audio_transcript.delta", **AUDIO},
    {"type": "response.function_call_arguments.done", "response_id": "r", "item_id": "i", "output_index": 0, "call_id": "c", "name": "n", "arguments": "{}"},
    {"type": "session.avatar.connecting"},
]
OTHER_VALUES = [None, "s", 5, 1.5, 1.0, [], [1], {}, [{"type": "output_text"}], [{"type": "audio", "transcript": 5}]]


def paths(v, at=()):
    for key, inner in v.items() if isinstance(v, dict) else enumerate(v):
        yield (*at, key)
        if isinstance(inner, (dict, list)):
            yield from paths(inner, (*at, key))


def verdict(event):
    try:
        return "unknown" if parse_server_event(json.dumps(event)) is None else "known"
    except Exception:
        return "fault"


def judged(event):
    """The event, what upstream makes of it, and what of it with one value changed."""
    changed = []
    for path in paths(event):
        for value in OTHER_VALUES:
            other = json.loads(json.dumps(event))
            inner = other
            for key in path[:-1]:
                inner = inner[key]
            inner[path[-1]] = value
            changed.append([path, value, verdict(other)])
    return [event, verdict(event), changed]


def main():
    if len(sys.argv) > 1:
        cases = list(random_cases(int(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 0))
    else:
        cases = [{"name": k, **v} for k, v in scripted().items()] + list(random_cases(11, 7))
    lines = [json.dumps({**c, "want": record(c)}, ensure_ascii=False, separators=(",", ":")) for c in cases]
    sessions = [[s, SessionUpdateEvent(session=SessionProperties(**s)).model_dump(exclude_none=True)["session"]] for s in SESSIONS]
    out = '{"cases":[\n' + ",\n".join(lines) + '\n],"sessions":' + json.dumps(sessions) + ',"events":' + json.dumps([judged(e) for e in EVENTS], separators=(",", ":")) + "}\n"
    if len(sys.argv) > 1:
        print(out)
    else:
        OUT.write_text(out)


if __name__ == "__main__":
    main()
