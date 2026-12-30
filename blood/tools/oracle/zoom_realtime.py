"""Records what upstream's Zoom Voice Agent service does, for `pipecat/realtime_meta/zoom_oracle_tests.blood`.

Run with upstream's Python environment, from anywhere:  python zoom_realtime.py [random-cases [seed]]
With no arguments it writes `testdata/realtime_meta/zoom.json`. With them it prints that many random cases.
Besides the steps of `realtime_harness.py` there are:

    ["refuse", null | message | [status, body]]   connecting fails like this from now on, or works again with null
    ["raw", text], ["binary"]                     a frame as it is
"""

import json
import random
import re
import sys
import warnings
from pathlib import Path
from unittest.mock import patch

from meta_realtime import ExactLoop, counted, written
from loguru import logger
from openai_realtime import CONTEXT, CREATED, DONE, INTERRUPT, OPENING, READY, STARTED, STOPPED, USAGE, USER, added, append, audio, call, done, error, frame, heard, random_script, say, settings, text, words
from realtime_harness import Connection, Server, World, play, schema
from websockets.datastructures import Headers
from websockets.exceptions import InvalidStatus
from websockets.http11 import Response

from pipecat import version
from pipecat.frames import frames as F
from pipecat.processors.frame_processor import FrameProcessor
from pipecat.services.zoom_ai.realtime import llm as zoom

warnings.simplefilter("ignore")
OUT = Path(__file__).parents[2] / "testdata" / "realtime_meta"
Service = zoom.ZoomAIRealtimeLLMService


def untraced(text):
    return re.sub(r"zoom_ai_community_pipecat_[-0-9a-z]+", "<id>", text).replace(version(), "<version>")


def zoom_settings(v):
    out = settings(Service, {k: x for k, x in v.items() if k != "extra"})
    out.extra.update(v.get("extra", {}))
    return out


class ZoomConnection(Connection):
    gone = False

    async def close(self):
        if not self.gone:
            self.gone = True
            await super().close()


class ZoomServer(Server):
    async def connect(self, uri, subprotocols, additional_headers, max_size):
        if isinstance(self.refuse, list):
            status, body = self.refuse
            raise InvalidStatus(Response(status, "", Headers(), body.encode()))
        if self.refuse:
            raise ConnectionRefusedError(self.refuse)
        assert subprotocols == ["voice-agent.zoom.v2"] and max_size is None
        self.connections.append(ZoomConnection(self, uri, {k: untraced(v) for k, v in additional_headers.items()}))
        return self.connections[-1]

    def give(self, message):
        c = self.connections[-1] if self.connections else None
        if c and not c.gone and not c.ended:
            c.queue.put_nowait(message)

    def sent(self, event):
        id_ = event.pop("event_id", None)
        if event["type"] == "response.create":
            event["event_id"] = id_
        self.log.append(self.rename(event))

    def receive(self, event):
        self.give(json.dumps(self.real({"event_id": "e", **event})))

    def end(self, code, reason):
        c = self.connections[-1] if self.connections else None
        if c and not c.gone and not c.ended:
            super().end(code, reason)


class ZoomWorld(World):
    forced = False

    def take(self):
        self.log[:] = [*counted([x for x in self.log if isinstance(x, dict) or x[0] in ("connect", "close")]), *[x for x in self.log if isinstance(x, list) and x[0] in ("up", "down")]]
        out = [[x for x in self.log if isinstance(x, dict) or x[0] not in ("up", "down")], [x for x in self.log if isinstance(x, list) and x[0] in ("up", "down")]]
        self.log.clear()
        return json.loads(json.dumps(out))

    def delta(self, v):
        return zoom_settings(v)

    def describe(self, f):
        if isinstance(f, F.ErrorFrame):
            return ["ErrorFrame", untraced(f.error), f.category.name, self.forced or f.category.is_permanent]
        return super().describe(f)

    def build_frame(self, name, x):
        if name == "InputAudioRawFrame":
            return F.InputAudioRawFrame(audio=bytes(x["bytes"]), sample_rate=x.get("rate", 16000), num_channels=1)
        return super().build_frame(name, x)

    async def play(self, svc, step):
        if step[0] == "refuse":
            self.server.refuse = step[1]
        elif step[0] == "raw":
            self.server.give(step[1])
        elif step[0] == "binary":
            self.server.give(b"{}")
        else:
            await super().play(svc, step)


def ev(kind, **fields):
    return ["server", {"type": kind, **fields}]


def spoke(id_="r"):
    return ev("response.output_audio.done", response_id=id_, item_id="a", output_index=0, content_index=0)


def fails(message=None, kind="invalid_request_error", **fields):
    return ev("error", error={"type": kind, **({} if message is None else {"message": message}), **fields})


def sound(n, rate=None):
    return frame("InputAudioRawFrame", bytes=n, **({"rate": rate} if rate else {}))


def update(**delta):
    return frame("LLMUpdateSettingsFrame", delta=delta)


HELLO, CONFIGURED = READY
FULL = {
    "system_instruction": "Own.", "provider": {"type": "openai", "model": "gpt", "headers": {"X-Api-Key": "k"}, "metadata": {"context_window": 5}, "surprise": 1},
    "listen": {"format": {"type": "pcm16", "rate": 8000}, "transcription": {"language": "en", "vocabulary": {"phrases": ["Pipecat"], "x": 1}}}, "speak": {"voice": "jenna", "format": {"rate": 8000}},
    "session_properties": {"tool_choice": "none", "max_output_tokens": 50, "reasoning": {"effort": "low"}, "audio": {"output": {"voice": "other"}}},
}
SESSION_24K = ev("session.updated", session={"speak": {"format": {"rate": 24000}}})


def scripted():
    c = {}
    c["an answer with audio"] = dict(script=[
        *READY, *OPENING, CREATED, added("a", "assistant"), ["wait", 120], audio("a", 3200), words("a", "Hel"), audio("a", 3201), audio("a", 3201), words("a", "lo."), spoke(), ["wait", 30], done(usage=USAGE),
        ["written", say("assistant", "Hello."), ["a"]], frame("BotStoppedSpeakingFrame", True), STARTED, ["wait", 500], STOPPED, added("u", "user"), CREATED, heard("u", "Wh", True), heard("u", "What?"),
        audio("b", 32000), ["wait", 400], STARTED, INTERRUPT, done("cancelled"), spoke(), done(usage={}), done(usage={"input_tokens": 1}), frame("EndFrame"), CREATED,
    ])
    c["everything set"] = dict(tools=["quick"], settings=FULL, script=[*READY, *OPENING, CREATED, DONE, update(system_instruction="New."), update(model="m2"), update(provider=None), update(listen={"transcription": {"language": "de"}}), update(speak={"voice": "x"}), update(temperature=1.0), update(speak=None)])
    c["text"] = dict(settings={"session_properties": {"output_modalities": ["text"]}, "speak": {"voice": "x"}}, script=[*READY, *OPENING, CREATED, added("a", "assistant"), text("a", "Hel"), INTERRUPT, done("cancelled"), update(system_instruction="B.")])
    c["the voice in the audio settings"] = dict(settings={"session_properties": {"audio": {"output": {"voice": "jenna"}}, "instructions": "Inner."}}, script=[*READY, update(speak={"voice": None}), update(speak={"format": {"rate": 8000}}), update(session_properties={"instructions": "Other."})])
    c["the user's own provider"] = dict(settings={"model": "claude", "provider": {"type": "anthropic", "headers": {"X-Api-Key": "k"}}}, script=READY)
    c["a provider and Zoom's model"] = dict(settings={"provider": {"type": "openai"}}, script=READY)
    c["no model"] = dict(settings={"model": None, "listen": {}, "speak": {}}, script=READY)
    c["extra"] = dict(settings={"extra": {"think": {"instructions": "E.", "more": {"a": 1}}, "listen": {"noise": True}, "x": [1]}, "y": 2}, script=[*READY, *OPENING, update(extra={"speak": {"voice": "e"}}), update(x=5), update(think={"b": 1}), update(speak={"voice": "f"}), update(extra={"listen": {}})])
    c["audio waits for the session"] = dict(script=[sound(3200), sound(90000), sound(7000), HELLO, sound(100), CONFIGURED, sound(40000), sound(0), sound(4800, 24000), sound(4800, 24000), frame("CancelFrame"), sound(10)])
    c["agent audio at 24 kHz"] = dict(script=[HELLO, SESSION_24K, CREATED, audio("a", 4801), audio("a", 4801), spoke(), DONE, CONFIGURED, audio("a", 1), spoke(), ev("response.output_audio.delta", item_id="a", response_id="r", output_index=0, content_index=0, delta=""), DONE])
    for name, rate in {"text": "24000", "a fraction": 24000.5}.items():
        c[f"the voice's rate as {name}"] = dict(script=[HELLO, ev("session.updated", session={"speak": {"format": {"rate": rate}}}), *OPENING, CREATED, added("a", "assistant"), audio("a", 4800), spoke(), DONE])
    c["function calls"] = dict(tools=["quick", "slow", "later", "nothing"], script=[
        *READY, *OPENING, CREATED, *call("f", "c1", "quick", '{"q": "é"}'), DONE, CONTEXT, CREATED, *call("g", "c2", "slow", ""), *call("h", "c3", "later", " "), DONE, ["result", "c3", {"n": 1}, "partial"], CONTEXT,
        ["result", "c2", "done", "final"], CONTEXT, DONE, ["written", say("user", "And?"), ["u"]], ["result", "c3", [1], "final"], CONTEXT, *call("i", "c4", "slow", "{}"), INTERRUPT, CONTEXT,
        ev("conversation.item.created", item={"id": "k", "type": "function_call", "call_id": "c5", "name": "quick"}), ev("response.function_call_arguments.done", response_id="r", item_id="k", output_index=0, call_id="c5", arguments="{}"),
        *call("l", "c6", "slow", "{}"), ["close", 1011, "x"], ["result", "c6", 1, "final"], ["wait", 500], *READY,
    ])
    c["envelopes and odd events"] = dict(script=[
        ["server", {"type": "x", "payload": {"type": "session.created", "session": {}}}], ["server", {"type": "x", "payload": CONFIGURED[1]}], ["binary"], ev("surprise"), ev("conversation.item.created", item={"id": "a", "type": "message", "role": "assistant"}),
        ["server", {"type": "error", "payload": 5}], ev("error", error=None), ev("error", error={"code": 7}), ev("error", error={"message": "m", "code": "c"}),
    ])
    c["harmless errors"] = dict(script=[*READY, fails("There is No Active Response"), fails("no"), fails("no", "server_error"), *OPENING, fails("Conversation already has an active response"), CREATED, fails("already has an active response"), DONE, CREATED, DONE])
    c["refused replies"] = dict(script=[
        *READY, *OPENING, ["server", {"type": "error", "event_id": "#2", "error": {"type": "t", "message": "no"}}], CONTEXT, append([say("user", "a")], True), fails("no", event_id="#4"), append([say("user", "b")], True),
        fails("invalid client event: response.x"), append([say("user", "b")], True), CREATED, fails("invalid client event: response.x"), DONE,
    ])
    c["refused settings"] = dict(script=[*OPENING, HELLO, sound(100), fails("unknown voice"), CONFIGURED, ["wait", 9000], sound(100), ["reset"], *READY])
    c["a refused update"] = dict(script=[*READY, update(speak={"voice": "z"}), fails("unknown voice"), HELLO, fails("unknown voice", "server_error"), sound(10)])
    c["a session ends in a reply"] = dict(tools=["later"], script=[
        ["say", say("system", "S.")], *READY, *OPENING, CREATED, added("a", "assistant"), audio("a", 3200), words("a", "One."), ["written", say("assistant", "One."), ["a"]], fails("time limit", "session_expired", fatal=True, retryable=True), sound(100), ["wait", 499], ["wait", 1],
        sound(200), *READY, CREATED, audio("b"), DONE, ["close", 1000, ""], ["wait", 400], ["wait", 200], *READY, append([say("user", "c")], True),
    ])
    c["a session ends between replies"] = dict(script=[*READY, *OPENING, CREATED, DONE, ["close", 1006, ""], CONTEXT, ["wait", 500], HELLO, CONFIGURED, CREATED, DONE, ["close", 1011, "again"], ["wait", 500], ["close", 1011, "again"], ["wait", 1000], HELLO, ["close", 1011, "again"], ["wait", 2000], *READY, ["close", 1001, "bye"], ["wait", 9000]])
    c["a session ends before any context"] = dict(script=[HELLO, ["close", 1011, "x"], ["wait", 500], *READY, *OPENING])
    c["reconnecting fails"] = dict(script=[*READY, ["refuse", "refused"], ["close", 1011, "x"], ["wait", 500], ["wait", 999], ["wait", 1], ["wait", 2000], ["wait", 9000]])
    c["reconnecting fails at first"] = dict(script=[*READY, *OPENING, ["refuse", [503, "{}"]], ["close", 1011, "x"], ["wait", 500], ["refuse", None], ["wait", 1000], *READY, CREATED, DONE])
    c["the end of a retry"] = dict(script=[*READY, ["close", 1011, "x"], frame("EndFrame"), ["wait", 9000]])
    c["a reset while waiting"] = dict(script=[*READY, *OPENING, ["close", 1011, "x"], ["reset"], *READY, ["wait", 9000]])
    c["terminal errors"] = dict(script=[*READY, *OPENING, CREATED, audio("a"), fails("over", fatal=True), ["wait", 9000], sound(10), ["reset"], *READY])
    c["a refused key"] = dict(script=[*READY, *OPENING, CREATED, fails("bad key", "invalid_connection_credentials"), ["wait", 9000]])
    c["a refused key without words"] = dict(script=[HELLO, fails(None, "invalid_connection_credentials", code="k")])
    c["a refused key that can be retried"] = dict(script=[HELLO, fails("x", "invalid_connection_credentials", retryable=True), ["refuse", "r"], ["wait", 9000]])
    for name, how in {"refused": [401, '{"message": "Bad token."}'], "refused without words": [429, "[]"], "refused with nothing": [500, ""], "unreachable": "no route", "forbidden": [403, '{"message": ""}']}.items():
        c[name] = dict(refuse=how, script=[sound(10), *OPENING, ["refuse", None], ["reset"], *READY])
    c["edits"] = dict(script=[
        *READY, ["say", say("system", "S.")], *OPENING, CREATED, DONE, ["written", say("assistant", "One."), ["a"]], ["written", say("user", "Two."), ["b", "c"]], append([say("developer", "Note.")]), ["apply"], ["close", 1011, "x"], ["wait", 500], *READY,
        frame("LLMMessagesUpdateFrame", messages=[say("user", "First."), USER, say("user", "Two.")], run_llm=True), ["apply"], CONTEXT, CREATED, DONE, frame("LLMMessagesTransformFrame", keep_last=1, run_llm=False), ["apply"],
        frame("ServiceSwitcherRequestMetadataFrame"), frame("LLMSetToolsFrame", tools=["quick"]), frame("TTSMetadataFrame", speakers=["Ann"]),
    ])
    c["failed"] = dict(script=[*READY, *OPENING, CREATED, done("failed"), CONTEXT, done("failed", status_details={"error": {"message": "Too much."}})])
    c["another rate"] = dict(setup={"audio_in_sample_rate": 24000}, script=[sound(100, 24000), *READY, sound(3200)])
    return c


def zoom_script(rng):
    """A conversation as with OpenAI's, with what only Zoom does thrown in."""
    steps = []
    # A turn an aggregator writes says nothing of the edits before it. The next context does.
    for s in (x for s in random_script(rng) for x in ([s, CONTEXT] if s == ["apply"] else [s])):
        steps.append(s)
        if rng.random() < 0.06:
            steps += rng.choice([
                [["close", rng.choice([1000, 1011]), "x"], ["wait", rng.choice([100, 500, 4000])], *READY], [["close", 1011, "y"], ["wait", 500]], [fails("time", fatal=True, retryable=True), ["wait", 2000], *READY],
                [fails("already has an active response")], [fails("no active response")], [fails("other")], [fails("invalid client event: response.x")], [fails("other", event_id="#3")], [sound(3200)], [sound(50000)], [spoke()],
                [["refuse", "r"], ["close", 1011, "z"], ["wait", 500], ["refuse", None], ["wait", 1000], *READY], [HELLO], [audio("z", 3201)], [update(speak={"voice": rng.choice("ab")})], [update(model="n")],
                [ev("conversation.item.created", item={"id": "#1", "type": "message", "role": "user"})],
            ])
    return steps


def record(case):
    w = ZoomWorld("pipecat.services.zoom_ai.realtime.llm")
    if case.get("tools"):
        w.context.set_tools(schema(case["tools"]))
    push = FrameProcessor.push_error

    async def noting(self, *args, force_treat_as_permanent=False, **kwargs):
        w.forced = force_treat_as_permanent
        await push(self, *args, force_treat_as_permanent=force_treat_as_permanent, **kwargs)

    def make():
        return Service(api_key="key", settings=zoom_settings(case.get("settings", {})))

    with patch("realtime_harness.Server", ZoomServer), patch("realtime_harness.VirtualLoop", ExactLoop), patch.object(FrameProcessor, "push_error", noting):
        return play(w, make, json.loads(json.dumps(case["script"])), refuse=case.get("refuse"), setup=case.get("setup"))


def crash_step(case):
    """The step in which upstream's receiving task dies of an exception, as when a reply is due without a context."""
    seen, crashes = [], []
    sink = logger.add(lambda m: crashes.append(len(seen)), level="ERROR", filter=lambda r: "_receive_task_handler unexpected exception" in r["message"])
    play_step = ZoomWorld.play

    async def counting(self, svc, step):
        seen.append(step)
        await play_step(self, svc, step)

    with patch.object(ZoomWorld, "play", counting):
        record(case)
    logger.remove(sink)
    return crashes[0] - 1 if crashes else None


def random_cases(count, seed):
    """Upstream hears nothing more after its receiving task crashed, so a script ends before that."""
    rng = random.Random(seed)
    for i in range(count):
        case = {"name": f"random {seed}/{i}", "tools": rng.choice([[], ["quick", "slow", "later"]]), "script": zoom_script(rng)}
        case["script"] = case["script"][:crash_step(case)]
        yield case


def main():
    if len(sys.argv) > 1:
        cases = list(random_cases(int(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 0))
    else:
        cases = [{"name": k, **v} for k, v in scripted().items()] + list(random_cases(12, 7))
    out = written([{**c, "want": record(c)} for c in cases])
    if len(sys.argv) > 1:
        print(out)
    else:
        (OUT / "zoom.json").write_text(out)


if __name__ == "__main__":
    main()
