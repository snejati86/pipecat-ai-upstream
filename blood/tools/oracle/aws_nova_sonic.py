"""Records what upstream's Nova Sonic service does, for `pipecat/aws/nova_sonic_tests.blood`.

    python -P tools/oracle/aws_nova_sonic.py testdata/aws [random-cases seed]

Steps are those of `realtime_harness.py` with these differences: "server" gives an event of the model's, "end" ends the
response stream, "error" breaks it with a message, and "trigger" calls `trigger_assistant_response`. A stream is logged
as `["connect", model]` and `["close"]`, and what goes out on it as the event it holds.
"""

import asyncio
import base64
import json
import random
import sys
import warnings
import zlib
from pathlib import Path
from types import SimpleNamespace

sys.path.append(str(Path(__file__).parent))

import realtime_harness as harness
from realtime_harness import F, World, pass_time, play, schema

from pipecat.services.aws.nova_sonic import llm as nova
from pipecat.services.aws.nova_sonic.session_continuation import SessionContinuationParams

warnings.simplefilter("ignore")
nova.websocket_connect = None  # The harness replaces it.


class Stream:
    def __init__(self, server):
        self.server = server
        self.queue = asyncio.Queue()
        self.dead = False
        self.input_stream = SimpleNamespace(send=self.send, close=self.close)

    async def send(self, chunk):
        if not self.dead:
            self.server.sent(json.loads(chunk.value.bytes_)["event"])

    async def close(self):
        if not self.dead:
            self.server.log.append(["close"])
        self.dead = True

    async def await_output(self):
        return None, self

    async def receive(self):
        event = await self.queue.get()
        if isinstance(event, Exception):
            self.dead = True
            raise event
        if event is None:
            self.dead = True
            return None
        payload = nova.BidirectionalOutputPayloadPart(bytes_=json.dumps({"event": event}).encode())
        return nova.InvokeModelWithBidirectionalStreamOutputChunk(value=payload)


from aws_sdk_bedrock_runtime.models import BidirectionalOutputPayloadPart

nova.BidirectionalOutputPayloadPart = BidirectionalOutputPayloadPart


class Server(harness.Server):
    connect = None

    def open(self, model):
        if self.refuse:
            raise Exception(self.refuse)
        self.log.append(["connect", model])
        self.connections.append(Stream(self))
        return self.connections[-1]

    def rename(self, v):
        if isinstance(v, dict) and set(v) == {"audioInput"}:
            sound = base64.b64decode(v["audioInput"]["content"])
            v["audioInput"]["content"] = f"audio:{len(sound)}" + (f":{zlib.crc32(sound)}" if any(sound) else "")
        return super().rename(v)

    def receive(self, event):
        self.current().queue.put_nowait(self.real(event) if event is not None else None)

    def current(self):
        return next(s for s in self.connections if s is self.world.svc._stream)


harness.Server = Server


class NovaWorld(World):
    def build_frame(self, name, x):
        if name == "InputAudioRawFrame":
            return F.InputAudioRawFrame(audio=bytes(x["bytes"]), sample_rate=16000, num_channels=1)
        return super().build_frame(name, x)

    def delta(self, v):
        return nova.AWSNovaSonicLLMService.Settings(**v)

    def describe(self, f):
        if type(f) is F.AggregatedTextFrame:
            return [type(f).__name__, f.text, f.append_to_context]
        return super().describe(f)

    async def play(self, svc, step):
        self.server.world = self
        kind = step[0]
        if kind == "end":
            stream = self.server.current()
            self.server.receive(None)
            stream.dead = True
        elif kind == "error":
            stream = self.server.current()
            stream.queue.put_nowait(Exception(step[1]))
            stream.dead = True
        elif kind == "reset":
            self.task = asyncio.create_task(svc.reset_conversation())
        elif kind == "trigger":
            self.task = asyncio.create_task(svc.trigger_assistant_response())
        else:
            await super().play(svc, step)
        if kind == "frame" and step[1] in ("EndFrame", "CancelFrame"):
            await harness.settle()
            await pass_time(1)  # Upstream holds the frame while it waits for AWS.


def record(case):
    w = NovaWorld("pipecat.services.aws.nova_sonic.llm")
    if case.get("tools"):
        w.context.set_tools(schema(case["tools"]))

    def make():
        class Service(nova.AWSNovaSonicLLMService):
            def create_client(self):
                async def invoke(request):
                    return w.server.open(request.model_id)

                return SimpleNamespace(invoke_model_with_bidirectional_stream=invoke)

            async def setup(self, setup):
                task = asyncio.create_task(super().setup(setup))
                await harness.settle()
                if not task.done():
                    await pass_time(1)  # Without a connection, upstream waits for AWS to close it.
                await task

            async def cleanup(self):
                """The harness is done, and no time passes any more for upstream to wait."""

        s = case.get("settings")
        params = case.get("continuation")
        own = case.get("own_tools")
        return Service(
            secret_access_key="s", access_key_id="k", region="us-east-1", tools=schema(own) if own else None,
            settings=Service.Settings(**s) if s else None, session_continuation=SessionContinuationParams(**params) if params else None,
        )

    return play(w, make, json.loads(json.dumps(case["script"])), refuse=case.get("refuse"))


def begin(kind, role, stage=None):
    fields = {"additionalModelFields": json.dumps({"generationStage": stage})} if stage else {}
    return ["server", {"contentStart": {"type": kind, "role": role, **fields}}]


def end(reason):
    return ["server", {"contentEnd": {"stopReason": reason}}]


def words(role, stage, text, reason="PARTIAL_TURN"):
    return [begin("TEXT", role, stage), ["server", {"textOutput": {"content": text}}], end(reason)]


def heard(text):
    return words("USER", "FINAL", text)


def spoken(reason="END_TURN", sizes=(480, 960)):
    return [begin("AUDIO", "ASSISTANT"), *[["server", {"audioOutput": {"content": f"audio:{n}"}}] for n in sizes], end(reason)]


def call(name, call_id, arguments):
    return [begin("TOOL", "TOOL"), ["server", {"toolUse": {"toolName": name, "toolUseId": call_id, "content": arguments}}], end("TOOL_USE")]


def usage(a, b, c, d):
    return ["server", {"usageEvent": {"details": {"delta": {"input": {"speechTokens": a, "textTokens": b}, "output": {"speechTokens": c, "textTokens": d}}}}}]


def frame(name, *way, **fields):
    return ["frame", name, fields, *way]


def say(role, content):
    return ["say", {"role": role, "content": content}]


CONTEXT = ["context", "down"]
AUDIO = frame("InputAudioRawFrame", bytes=640)
DONE = ["server", {"completionEnd": {}}]
START = [say("system", "Be brief."), say("user", "Hi."), CONTEXT]
OLD = {"transition_threshold_seconds": 5, "audio_start_timeout_seconds": 4, "audio_buffer_duration_seconds": 0.05}


def turn(*texts):
    out = []
    for i, t in enumerate(texts):
        out += [*words("ASSISTANT", "SPECULATIVE", t), *spoken("END_TURN" if i == len(texts) - 1 else "PARTIAL_TURN")]
    for i, t in enumerate(texts):
        out += words("ASSISTANT", "FINAL", t, "END_TURN" if i == len(texts) - 1 else "PARTIAL_TURN")
    return [*out, DONE]


def scripted():
    parts = [{"type": "text", "text": "One"}, {"type": "text", "text": "two é"}]
    history = [say("system", parts), say("user", parts), say("assistant", "Yes."), say("developer", "Now \"quote\"."), say("assistant", "Done.")]
    return {
        "a conversation": {"script": [*START, AUDIO, *turn("Hello.", "How are you?"), AUDIO, *heard("Fine,"), *heard("thanks."), *turn("Good."), usage(10, 5, 20, 7), usage(0, 0, 0, 0), frame("EndFrame")]},
        "history of the assistant's last": {"script": [*history, CONTEXT, AUDIO], "tools": ["quick"]},
        "own tools and instruction": {"own_tools": ["slow"], "settings": {"system_instruction": "Own."}, "script": [*START, CONTEXT]},
        "settings": {"settings": {"model": "amazon.nova-2-sonic-v1:0", "voice": "tiffany", "temperature": 0.1, "max_tokens": 9, "top_p": 1.0, "endpointing_sensitivity": "HIGH"}, "script": [CONTEXT]},
        "unsupported sensitivity": {"settings": {"model": "amazon.nova-sonic-v1:0", "endpointing_sensitivity": "HIGH"}, "script": [CONTEXT]},
        "audio before the context": {"script": [AUDIO, ["wait", 500], CONTEXT, AUDIO]},
        "interrupted in the text": {"script": [*START, *words("ASSISTANT", "SPECULATIVE", "Long."), begin("AUDIO", "ASSISTANT"), begin("TEXT", "ASSISTANT", "FINAL"), end("INTERRUPTED"), *heard("Stop."), *turn("Okay.")]},
        "interrupted in the audio": {"script": [*START, *words("ASSISTANT", "SPECULATIVE", "Long."), *spoken("INTERRUPTED"), *words("ASSISTANT", "FINAL", "Lo", "INTERRUPTED"), DONE]},
        "tools": {"tools": ["quick", "nothing", "slow"], "script": [*START, *heard("Do it."), *call("quick", "c1", '{"q": "é"}'), *call("nothing", "c2", "{}"), *call("slow", "c3", "{}"), ["result", "c3", {"a": [1, "é"]}, "final"], *turn("Done."), *call("slow", "c4", "{}"), frame("InterruptionFrame"), ["result", "c4", 1, "final"]]},
        "a tool that goes on": {"tools": ["later"], "script": [*START, *call("later", "c1", "{}"), ["result", "c1", {"half": 1}, "partial"], *heard("Hm?"), ["result", "c1", "whole", "final"]]},
        "a cancelled call": {"tools": ["slow", "brief"], "script": [*START, *call("slow", "c1", "{}"), frame("LLMCancelFunctionCallsFrame", tool_call_ids=["c1"]), *call("brief", "c2", "{}"), ["wait", 2500]]},
        "an unknown tool": {"script": [*START, *heard("Do it."), *call("other", "c1", "{}")[:2], ["wait", 999], AUDIO, ["wait", 1], AUDIO, *turn("Again.")]},
        "messages for the conversation": {"script": [*START, frame("LLMMessagesAppendFrame", messages=[{"role": "user", "content": parts}, {"role": "system", "content": "S"}], run_llm=True), ["apply"], frame("LLMMessagesAppendFrame", messages=[{"role": "developer", "content": "D"}], run_llm=False), ["apply"], frame("LLMMessagesAppendFrame", messages=[{"role": "assistant", "content": "A"}], run_llm=None), ["apply"], frame("LLMMessagesUpdateFrame", messages=[{"role": "user", "content": "New."}], run_llm=True), ["apply"], ["context", "up"]]},
        "messages before the conversation": {"script": [["attach"], frame("LLMMessagesAppendFrame", messages=[{"role": "user", "content": "First."}], run_llm=True), ["apply"], CONTEXT]},
        "the stream ends": {"script": [*START, *words("ASSISTANT", "SPECULATIVE", "Long."), ["end"], ["wait", 1000], *turn("Again."), ["error", "lost"], ["wait", 1000], AUDIO]},
        "the stream ends early": {"script": [["error", "refused"], ["wait", 100], *START, ["wait", 1000], AUDIO]},
        "no connection": {"refuse": "nobody there", "script": [*START, AUDIO]},
        "odd events": {"script": [*START, ["server", {"textOutput": {"content": "x"}}], end("END_TURN"), ["server", {"new": {}}], ["server", {"completionStart": {}}], begin("VIDEO", "ASSISTANT"), ["wait", 1000], begin("TEXT", "SOMEONE"), ["wait", 1000], ["server", {"contentStart": {"role": "USER"}}], ["wait", 1000], begin("TEXT", "ASSISTANT", "LAST"), ["wait", 1000]]},
        "reset": {"script": [["reset"], *START, *words("ASSISTANT", "SPECULATIVE", "Long."), ["reset"], AUDIO, ["wait", 1000], AUDIO, frame("CancelFrame")]},
        "new settings": {"script": [*START, frame("LLMUpdateSettingsFrame", delta={"voice": "amy", "temperature": 0.7}), ["reset"], ["wait", 1000]]},
        "trigger": {"settings": {"model": "amazon.nova-sonic-v1:0"}, "script": [say("user", "Hi."), CONTEXT, ["wait", 100], ["trigger"], AUDIO, ["wait", 200], ["trigger"], ["wait", 210], ["wait", 800], AUDIO, *heard("Ready "), *turn("Hello."), *heard("ready"), *turn("Yes.")]},
        "a trigger before the context": {"late_context": True, "settings": {"model": "amazon.nova-sonic-v1:0"}, "script": [["trigger"], ["wait", 100], CONTEXT, ["wait", 1300], *heard("Steady"), *turn("Hello.")]},
        "a trigger nobody needs": {"script": [*START, ["trigger"], ["wait", 100]]},
        "a new session at the end of a turn": {"tools": ["quick"], "continuation": OLD, "script": [*START, *turn("One."), ["wait", 5900], AUDIO, *heard("More."), *words("ASSISTANT", "SPECULATIVE", "Two."), begin("AUDIO", "ASSISTANT"), AUDIO, AUDIO, AUDIO, end("END_TURN"), *words("ASSISTANT", "FINAL", "Two.", "END_TURN"), AUDIO, *heard("Go on."), *turn("Three."), ["wait", 5900], *turn("Four.")]},
        "a new session after an interruption": {"continuation": OLD, "script": [*START, ["wait", 5900], *words("ASSISTANT", "SPECULATIVE", "Two."), begin("AUDIO", "ASSISTANT"), end("INTERRUPTED"), *words("ASSISTANT", "FINAL", "T", "INTERRUPTED"), *heard("Wait."), AUDIO]},
        "a new session as the user speaks": {"continuation": OLD, "script": [*START, ["wait", 5900], begin("AUDIO", "ASSISTANT"), begin("TEXT", "USER", "FINAL"), ["server", {"textOutput": {"content": "Hey"}}], end("PARTIAL_TURN")]},
        "a new session at the end of a completion": {"continuation": OLD, "script": [*START, ["wait", 5900], begin("AUDIO", "ASSISTANT"), end("END_TURN"), DONE, AUDIO]},
        "a next session that waits long": {"continuation": OLD, "script": [*START, ["wait", 5900], begin("AUDIO", "ASSISTANT"), ["wait", 29000], ["wait", 3000], DONE, AUDIO]},
        "no new sessions": {"continuation": {"enabled": False, "transition_threshold_seconds": 5}, "script": [*START, ["wait", 9000], *turn("Two.")]},
        "a session that ends during the transition": {"continuation": OLD, "script": [*START, ["wait", 5900], begin("AUDIO", "ASSISTANT"), ["error", "lost"], ["wait", 1000]]},
    }


def random_script(rng):
    def text_():
        return rng.choice(["Yes.", "No?", "One é two.", "  spaced ", ""])

    def reply():
        texts = [text_() or "x" for _ in range(rng.randrange(1, 4))]
        return turn(*texts)

    def broken_off():
        steps = turn(*[text_() or "x" for _ in range(rng.randrange(1, 3))])
        cut = steps[: rng.randrange(1, len(steps))]
        return cut + [*words("ASSISTANT", "FINAL", text_(), "INTERRUPTED"), DONE]

    n = iter(range(1, 99))
    actions = [
        (4, reply), (2, broken_off), (4, lambda: heard(text_())), (4, lambda: [AUDIO]), (3, lambda: [["wait", rng.choice([300, 1000, 2500, 5000])]]),
        (1, lambda: [usage(*[rng.randrange(0, 9) for _ in range(4)])]),
        (2, lambda: call(rng.choice(["quick", "slow", "later", "nothing"]), f"c{next(n)}", '{"q": 1}')),
        (1, lambda: [["result", f"c{rng.randrange(1, 4)}", {"r": 1}, rng.choice(["final", "partial"])]]),
        (1, lambda: [frame("InterruptionFrame")]), (1, lambda: [frame("LLMMessagesAppendFrame", messages=[{"role": rng.choice(["user", "system"]), "content": text_() or "x"}], run_llm=rng.choice([True, False, None])), ["apply"]]),
        (1, lambda: [["context", rng.choice(["up", "down"])]]), (0.7, lambda: [["error", "lost"], ["wait", 1000]]), (0.7, lambda: [["end"], ["wait", 1000]]),
    ]
    steps = [*START]
    for _ in range(rng.randrange(6, 14)):
        steps += rng.choices([a for _, a in actions], [w for w, _ in actions])[0]()
    return steps


def random_cases(count, seed):
    rng = random.Random(seed)
    for i in range(count):
        case = {"name": f"random {seed}/{i}", "tools": ["quick", "slow", "later", "nothing"], "script": random_script(rng)}
        if i % 2:
            # Upstream loses a session it is forced into, and repeats the history of one that broke. See STATUS.md.
            case["script"] = [s for s in case["script"] if s[0] not in ("error", "end")]
            case["continuation"] = {"transition_threshold_seconds": 3, "audio_start_timeout_seconds": 0, "audio_buffer_duration_seconds": 0.05}
        yield case


def main():
    cases = [{"name": k, **v} for k, v in scripted().items()] + list(random_cases(3, 3))
    out = Path(sys.argv[1]) / "nova_sonic.json"
    if len(sys.argv) > 2:
        cases = list(random_cases(int(sys.argv[2]), int(sys.argv[3])))
        out = Path(sys.argv[1]) / "nova_random.json"
    lines = []
    for c in cases:
        lines.append(json.dumps({**c, "want": record(c)}, ensure_ascii=False, separators=(",", ":")))
    out.write_text("[\n" + ",\n".join(lines) + "\n]\n")


if __name__ == "__main__":
    main()
