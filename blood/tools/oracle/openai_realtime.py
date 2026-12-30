"""Records what upstream's OpenAI and Azure realtime services do, for `pipecat/openai_realtime/oracle_tests.blood`.

Run with upstream's Python environment, from anywhere:  python openai_realtime.py [random-cases [seed]]
With no arguments it writes `testdata/openai_realtime/realtime.json`. With them it prints that many random cases.
"""

import json
import random
import sys
import warnings
from pathlib import Path

from realtime_harness import World, play, schema

from pipecat.services.azure.realtime.llm import AzureRealtimeLLMService
from pipecat.services.openai.realtime.events import SessionProperties
from pipecat.services.openai.realtime.llm import OpenAIRealtimeLLMService

warnings.simplefilter("ignore")

MODULE = "pipecat.services.openai.realtime.llm"
OUT = Path(__file__).parents[2] / "testdata" / "openai_realtime"

READY = [["server", {"type": "session.created", "session": {}}], ["server", {"type": "session.updated", "session": {}}]]
USER = {"role": "user", "content": "Hi."}
OFF = {"audio": {"input": {"turn_detection": False}}}


def part(kind, item, **fields):
    return {"type": kind, "response_id": "r", "item_id": item, "output_index": 0, "content_index": 0, **fields}


def audio(item, n=4800, **x):
    return ["server", part("response.output_audio.delta", item, delta=f"audio:{n}", **x)]


def words(item, text):
    return ["server", part("response.output_audio_transcript.delta", item, delta=text)]


def text(item, delta):
    return ["server", part("response.output_text.delta", item, delta=delta)]


def added(item, role=None, **fields):
    whole = {"id": item, "type": "message", **({"role": role} if role else {}), **fields}
    return ["server", {"type": "conversation.item.added", "item": whole}]


def call(item, call_id, name, args):
    return [
        added(item, type="function_call", call_id=call_id, name=name),
        ["server", {"type": "response.function_call_arguments.done", "response_id": "r", "item_id": item, "output_index": 0, "call_id": call_id, "arguments": args}],
    ]


CREATED = ["server", {"type": "response.created", "response": {}}]


def done(status="completed", **fields):
    return ["server", {"type": "response.done", "response": {"status": status, **fields}}]


DONE = done()
STARTED = ["server", {"type": "input_audio_buffer.speech_started", "audio_start_ms": 0, "item_id": "u"}]
STOPPED = ["server", {"type": "input_audio_buffer.speech_stopped", "audio_end_ms": 0, "item_id": "u"}]


def heard(item, transcript, partial=False):
    if partial:
        return ["server", {"type": "conversation.item.input_audio_transcription.delta", "item_id": item, "content_index": 0, "delta": transcript}]
    return ["server", {"type": "conversation.item.input_audio_transcription.completed", "item_id": item, "content_index": 0, "transcript": transcript}]


def error(code, message, event_id=None, **x):
    return ["server", {"type": "error", "error": {"type": "invalid", "code": code, "message": message, "event_id": event_id, **x}}]


def frame(name, up=False, **fields):
    return ["frame", name, fields, *(["up"] if up else [])]


INTERRUPT = frame("InterruptionFrame")
CONTEXT = ["context", "down"]
OPENING = [["say", USER], CONTEXT]
USAGE = {
    "total_tokens": 9, "input_tokens": 6, "output_tokens": 3,
    "input_token_details": {"cached_tokens": 2, "audio_tokens": 1, "cached_tokens_details": {"audio_tokens": 1}},
    "output_token_details": {"audio_tokens": 2},
}


def append(messages, run_llm=None, up=False):
    return frame("LLMMessagesAppendFrame", up, messages=messages, run_llm=run_llm)


def say(role, content):
    return {"role": role, "content": content}


def scripted():
    c = {}
    c["an answer with audio"] = dict(script=[
        *READY, *OPENING, CREATED, added("a", "assistant"), ["wait", 120], audio("a"), words("a", "Hel"), audio("a"), words("a", "lo."), words("a", ""),
        ["wait", 30], done(usage=USAGE), ["written", say("assistant", "Hello."), ["a"]], frame("BotStoppedSpeakingFrame", True),
        STARTED, ["wait", 500], STOPPED, added("u", "user"), CREATED, heard("u", "Wh", True), heard("u", "What?"), ["written", say("user", "What?"), ["u"]],
        CONTEXT, added("b", "assistant"), audio("b", 48000), ["wait", 400], STARTED, INTERRUPT, done("cancelled"), done(usage={}), ["close", 1000, ""], frame("EndFrame"),
    ])
    c["the session comes up late"] = dict(script=[["say", say("system", "Be nice.")], *OPENING, append([say("user", "More.")]), ["apply"], *READY, CREATED, DONE])
    c["text"] = dict(settings={"session_properties": {"output_modalities": ["text"], **OFF}}, script=[
        *READY, *OPENING, CREATED, added("a", "assistant"), text("a", "Hel"), text("a", ""), text("a", "lo."), INTERRUPT, done("cancelled"),
        frame("LLMConfigureOutputFrame", skip_tts=True), ["say", USER], CONTEXT, text("b", "x"), DONE,
    ])
    c["the pipeline takes turns"] = dict(settings={"session_properties": OFF}, script=[
        *READY, *OPENING, CREATED, added("a", "assistant"), audio("a", 9600), DONE, frame("InputAudioRawFrame", bytes=30000), frame("InputAudioRawFrame", bytes=4801),
        ["wait", 100], INTERRUPT, frame("SpeechControlParamsFrame", start_secs=0.2), frame("InputAudioRawFrame", bytes=4800), frame("InputAudioRawFrame", bytes=48000), INTERRUPT,
        frame("UserStoppedSpeakingFrame"), CREATED, frame("ServiceSwitcherRequestMetadataFrame"), frame("CancelFrame"),
    ])
    c["fixed preroll"] = dict(settings={"session_properties": OFF}, options={"user_audio_preroll_secs": 0.1}, script=[
        *READY, frame("SpeechControlParamsFrame", start_secs=0.2), frame("InputAudioRawFrame", bytes=9600), INTERRUPT,
    ])
    c["pictures"] = dict(options={"video_frame_detail": "low"}, script=[
        *READY, frame("InputImageRawFrame"), ["wait", 900], frame("InputImageRawFrame"), ["wait", 100], frame("InputImageRawFrame"), added("#2", "user"), added("x", "user"),
    ])
    c["paused"] = dict(options={"start_audio_paused": True, "start_video_paused": True}, script=[*READY, frame("InputImageRawFrame"), frame("InputAudioRawFrame", bytes=100)])
    c["function calls"] = dict(tools=["quick", "slow", "later", "nothing"], script=[
        *READY, *OPENING, CREATED, *call("f", "c1", "quick", '{"q": "é"}'), DONE, CONTEXT, CREATED, *call("g", "c2", "slow", "{}"), *call("h", "c3", "later", '{"q": 1}'), DONE,
        ["result", "c3", {"n": 1}, "partial"], CONTEXT, ["result", "c2", "done", "final"], CONTEXT, CREATED, added("a", "assistant"), words("a", "Ok."), DONE,
        ["written", say("assistant", "Ok."), ["a"]], ["written", say("user", "And?"), ["u"]], ["result", "c3", [1, None, 2.5], "final"], CONTEXT, DONE,
        *call("i", "c4", "nothing", "{}"), CONTEXT, *call("j", "c5", "missing", "{}"), CONTEXT, *call("k", "c6", "quick", "{"), *call("k", "c1", "quick", "{}"),
        ["server", {"type": "response.function_call_arguments.done", "response_id": "r", "item_id": "z", "output_index": 0, "call_id": "nope", "arguments": "{}"}],
    ])
    c["interrupted calls"] = dict(tools=["slow", "later"], script=[
        *READY, *OPENING, CREATED, *call("f", "c1", "slow", "{}"), *call("g", "c2", "later", "{}"), DONE, INTERRUPT, CONTEXT, ["result", "c2", "x", "final"], CONTEXT,
        *call("h", "c3", "brief", "{}"), ["wait", 1900], ["wait", 200], CONTEXT,
        *call("i", "c4", "later", "{}"), frame("LLMCancelFunctionCallsFrame", tool_call_ids=["c4"]), CONTEXT, *call("j", "c5", "slow", "{}"), frame("CancelFrame"),
    ])
    c["a response is owed"] = dict(tools=["quick"], script=[
        *READY, *OPENING, CREATED, append([say("user", "A.")], True), ["apply"], CONTEXT, append([say("user", "B.")], True), ["apply"], CONTEXT, DONE, CREATED, DONE,
        append([say("user", "C.")], True), CREATED, append([say("user", "D.")], True), STARTED, DONE, DONE,
    ])
    c["edits"] = dict(script=[
        *READY, ["say", say("system", "S.")], *OPENING, CREATED, DONE, ["written", say("assistant", "One."), ["a"]], ["written", say("user", "Two."), ["b", "c"]],
        append([say("developer", "Note."), say("assistant", "Three.")]), ["apply"],
        frame("LLMMessagesUpdateFrame", messages=[say("user", "First."), USER, say("user", "Two.")], run_llm=True), ["apply"], CONTEXT, CREATED, DONE,
        frame("LLMMessagesTransformFrame", keep_last=1, run_llm=False), ["apply"], frame("LLMMessagesUpdateFrame", messages=[], run_llm=None), ["apply"],
        append([say("user", [{"type": "text", "text": "a"}, {"type": "text", "text": "b"}])], None, True), ["apply"], CONTEXT,
    ])
    c["settings"] = dict(settings={"system_instruction": "Base."}, script=[
        *READY, frame("LLMUpdateSettingsFrame", delta={"system_instruction": "New."}), *OPENING, CREATED,
        frame("LLMUpdateSettingsFrame", delta={"session_properties": {"audio": {"output": {"voice": "v", "speed": 1.5}}, "tool_choice": "none"}}),
        frame("LLMUpdateSettingsFrame", delta={"temperature": 0.5}), frame("LLMUpdateSettingsFrame", delta={"model": "gpt-realtime"}),
        frame("LLMUpdateSettingsFrame", delta={"session_properties": {"instructions": "Inner.", "model": "gpt-x", "reasoning": {"effort": "low"}}}),
        frame("TTSMetadataFrame", speakers=["Ann", "Bob"]), frame("LLMUpdateSettingsFrame", delta={"instructions": "Flat."}),
        frame("LLMSetToolsFrame", tools=["quick"]), frame("LLMSetToolsFrame", tools=[]), frame("LLMUpdateSettingsFrame", delta={"system_instruction": None}),
    ])
    c["session properties"] = dict(settings={"session_properties": {
        "instructions": "Own.", "model": "gpt-realtime-2", "reasoning": {"effort": "high"}, "max_output_tokens": "inf", "tracing": {"a": 1}, "truncation": {"retention_ratio": 0.8},
        "include": ["x"], "output_modalities": ["audio", "text"],
        "audio": {"input": {"format": {"type": "audio/pcmu"}, "transcription": {"model": "gpt-realtime-whisper", "prompt": "p", "language": "en"}, "noise_reduction": {"type": "near_field"}, "turn_detection": {"type": "semantic_vad", "eagerness": "low"}}, "output": {"format": {"type": "audio/pcm"}}},
    }}, script=[*READY, *OPENING])
    c["no reasoning"] = dict(settings={"model": "gpt-realtime", "session_properties": {"reasoning": {"effort": "low"}}}, script=[*READY, *OPENING])
    c["server vad"] = dict(settings={"audio": {"input": {"turn_detection": {}, "transcription": {}}}}, script=READY)
    c["a context with a prompt"] = dict(settings={"system_instruction": "Base."}, tools=["quick"], script=[["say", say("system", "Mine.")], ["say", say("developer", "Dev.")], *OPENING, *READY])
    c["a prompt is all there is"] = dict(script=[*READY, ["say", say("system", "Mine.")], CONTEXT, CREATED, DONE])
    c["a history with calls"] = dict(script=[
        ["say", say("assistant", None) | {"tool_calls": [{"id": "x", "type": "function", "function": {"name": "f", "arguments": "{}"}}]}],
        ["say", {"role": "tool", "tool_call_id": "x", "content": "[1]"}], ["say", say("assistant", "So.")], CONTEXT, *READY,
    ])
    c["harmless errors"] = dict(script=[
        *READY, error("response_cancel_not_active", "m"), error("conversation_already_has_active_response", "m"), error("item_delete_invalid_item_id", "m"),
        error("item_create_invalid_previous_item_id", "m"), *OPENING, error("bad", "it's \"bad\"", None, param="p"), CREATED, audio("a"),
    ])
    c["an error without a code"] = dict(script=[*READY, ["server", {"type": "error", "error": {"type": "t", "message": "it's bad"}}]])
    c["failed"] = dict(script=[*READY, *OPENING, CREATED, done("failed", status_details={"error": {"message": "Too much."}}), CONTEXT, done("failed"), done("failed", status_details={"error": {}})])
    c["the connection is lost"] = dict(script=[*READY, *OPENING, ["close", 1011, "oops"], frame("InputAudioRawFrame", bytes=10), CONTEXT, append([USER], True), ["reset"], *READY, frame("EndFrame")])
    c["closed politely"] = dict(script=[*READY, ["close", 1000, "bye"], frame("InputAudioRawFrame", bytes=10)])
    c["no connection"] = dict(refuse="refused", script=[frame("InputAudioRawFrame", bytes=10), *OPENING, frame("EndFrame")])
    c["reset"] = dict(tools=["slow"], script=[*READY, *OPENING, CREATED, *call("f", "c1", "slow", "{}"), ["written", say("assistant", "One."), ["a"]], ["reset"], *READY, ["result", "c1", 1, "final"], CONTEXT, CREATED, DONE, append([USER], True)])
    c["attached"] = dict(script=[*READY, ["say", USER], ["attach"], append([say("user", "Go.")], True), ["apply"], CONTEXT, CREATED, append([say("user", "On.")], False), ["apply"], CONTEXT])
    c["unknown events"] = dict(script=[["server", {"type": "surprise"}], ["server", {"type": "rate_limits.updated", "rate_limits": []}], *READY, audio("a"), audio("b"), ["wait", 30], audio("a", 10), INTERRUPT, DONE])
    c["azure"] = dict(service="azure", settings={"model": "deployment", "session_properties": {"instructions": "x"}}, script=[*READY, *OPENING, CREATED, INTERRUPT])
    c["azure preview"] = dict(service="azure", base_url="wss://h/openai/realtime?api-version=1&deployment=d", script=READY)
    c["metrics off"] = dict(setup={"enable_metrics": False, "enable_usage_metrics": False}, script=[*READY, *OPENING, CREATED, audio("a"), done(usage=USAGE)])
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
        out = [CREATED] if rng.random() < 0.9 else []
        for _ in range(rng.randrange(0, 3)):
            item = f"i{next(n)}"
            if rng.random() < 0.6:
                t = text_()
                out += [added(item, "assistant"), audio(item, rng.choice([480, 4800, 48000])), words(item, t)]
                unwritten.append((say("assistant", t), item))
            else:
                c = f"c{next(n)}"
                calls.append(c)
                out += call(item, c, rng.choice(["quick", "slow", "later", "later", "nothing"]), '{"q": "z"}')
        if rng.random() < 0.8:
            out.append(done(rng.choice(["completed", "cancelled"])))
        return out

    def hear():
        item = f"i{next(n)}"
        t = text_()
        return [STARTED, INTERRUPT, STOPPED, added(item, "user"), heard(item, t), ["written", say("user", t), [item]]]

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
        (3, lambda: [append(some_messages(), rng.choice([True, False, None]), rng.random() < 0.3)]), (1, lambda: [STARTED]),
        (1, lambda: [frame("LLMMessagesUpdateFrame", messages=some_messages() + [say("user", "B.")], run_llm=rng.choice([True, None]))]),
        (1, lambda: [frame("LLMMessagesTransformFrame", keep_last=rng.randrange(0, 4), run_llm=rng.choice([True, None]))]),
        (0.5, lambda: [["reset"], *READY]), (0.5, lambda: list(READY)), (0.5, lambda: [frame("LLMSetToolsFrame", tools=rng.choice([[], ["quick"], ["slow", "later"]]))]),
        (0.5, lambda: [frame("LLMUpdateSettingsFrame", delta={"system_instruction": text_()})]),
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


def settings(cls, v):
    """Settings from JSON. Unlike `from_mapping`, it takes `session_properties` as JSON too."""
    v = json.loads(json.dumps(v))
    if "session_properties" in v:
        v["session_properties"] = SessionProperties(**v["session_properties"])
    return cls.Settings.from_mapping(v)


class RealtimeWorld(World):
    def delta(self, v):
        return settings(OpenAIRealtimeLLMService, v)


def record(case):
    w = RealtimeWorld(MODULE)
    if case.get("tools"):
        w.context.set_tools(schema(case["tools"]))
    azure = case.get("service") == "azure"

    def make():
        cls = AzureRealtimeLLMService if azure else OpenAIRealtimeLLMService
        extra = {"base_url": case.get("base_url", "wss://h/openai/v1/realtime")} if azure else {}
        return cls(api_key="key", settings=settings(cls, case.get("settings", {})), **extra, **case.get("options", {}))

    return play(w, make, json.loads(json.dumps(case["script"])), refuse=case.get("refuse"), setup=case.get("setup"))


def random_cases(count, seed):
    rng = random.Random(seed)
    for i in range(count):
        case = {"name": f"random {seed}/{i}", "tools": rng.choice([[], ["quick", "slow", "later"]]), "script": random_script(rng)}
        if rng.random() < 0.3:
            case["settings"] = {"session_properties": OFF}
        yield case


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
        OUT.mkdir(parents=True, exist_ok=True)
        (OUT / "realtime.json").write_text(out)


if __name__ == "__main__":
    main()
