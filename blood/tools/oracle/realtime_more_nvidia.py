"""Records what upstream's NVIDIA Omni service sends and pushes, for `realtime_more/nvidia_tests.blood`.

The real service and the real client library run on the fake transport of `llm.py`. Besides the frames' steps of
`realtime_harness.py`:

    ["data", n, delta]      a piece of the answer to the n-th request, opening the response if need be
    ["event", n, object]    a whole event
    ["raw data", n, text]   anything
    ["done", n]             the end of the stream
    ["refuse", n, status, body]
    ["cut", n]              the connection is lost
    ["silence", n]          the read timeout passes, and the client gives up on the connection
    ["infer", options]      `run_multimodal_inference` on the context

Requests are recorded as ["post", url, body], with the WAV data of a data URL as its header and its runs of equal bytes.
The reply is added to the context as the assistant's aggregator would.
"""

import asyncio
import base64
import itertools
import json
import random
import re
from pathlib import Path
from unittest.mock import patch

import httpx2
import llm
import openai
import realtime_more_harness as h
from realtime_harness import F, pass_time, rounded
from pipecat.services.nvidia.omni import llm as omni
from pipecat.services.nvidia.omni.llm import NvidiaOmniLLMService

OUT = Path(__file__).parents[2] / "testdata/realtime_more/nvidia.json"
WAV = "data:audio/wav;base64,"


class OmniWorld(h.MoreWorld):
    def __init__(self, case):
        super().__init__("pipecat.services.nvidia.omni.llm")
        self.case = case
        self.transport = llm.Transport()
        self.told = 0
        self.reply = ""
        self.inferences = []

    def delta(self, d):
        return NvidiaOmniLLMService.Settings.from_mapping(d)

    def make(self):
        def client(**own):
            return openai.DefaultAsyncHttpxClient(**own, transport=self.transport)

        with patch.object(omni, "DefaultAsyncHttpxClient", client):
            svc = NvidiaOmniLLMService(api_key="k", settings=self.delta(self.case.get("settings", {})), **self.case.get("options", {}))
        svc._client._platform = "Linux"
        svc._client._client._trust_env = False
        return svc

    def register(self, svc):
        for name in ("quick", "nothing", "slow"):
            svc.register_function(name, self.handler)

    def patches(self):
        return [patch("random.random", lambda: 0.0), patch.object(openai._base_client, "random", lambda: 0.0)]

    def describe(self, f):
        if isinstance(f, F.LLMThoughtTextFrame):
            return ["LLMThoughtTextFrame", f.text]
        if isinstance(f, F.ErrorFrame):
            f.error = re.sub(r"Expecting property name.*", "The response stream holds an event that is not JSON", f.error)
        return super().describe(f)

    def describe_metric(self, d):
        if hasattr(d, "ttfat"):
            return ["TTFAT", rounded(d.ttfat), rounded(d.ttfb), rounded(d.thinking_time)]
        return super().describe_metric(d)

    def pushed(self, frame, way):
        super().pushed(frame, way)
        if way != "down":
            return
        if isinstance(frame, F.LLMTextFrame):
            self.reply += frame.text
        elif isinstance(frame, F.LLMFullResponseEndFrame) and self.reply:
            message, self.reply = {"role": "assistant", "content": self.reply}, ""
            # Upstream's next turn reads the shared context as it starts. This is the aggregator at its fastest.
            self.context.add_message(message)

    def take(self):
        for x in self.transport.exchanges[self.told :]:
            self.log.append(["post", str(x.request.url), self.wavs(json.loads(x.request.content))])
        self.told = len(self.transport.exchanges)
        # To keep the record small.
        return json.loads(json.dumps(super().take()).replace("nvidia/nemotron-3-nano-omni-30b-a3b-reasoning", "<model>"))

    def wavs(self, v):
        if isinstance(v, dict):
            return {k: self.wavs(x) for k, x in v.items()}
        if isinstance(v, list):
            return [self.wavs(x) for x in v]
        if isinstance(v, str) and v.startswith(WAV):
            data = base64.b64decode(v[len(WAV) :])
            if data[:4] == b"RIFF":
                runs = [f"{len(list(g))}x{k}" for k, g in itertools.groupby(data[44:])]
                return f"{data[:44].hex()} {' '.join(runs)}"
        return "<instruction>" if v == omni.DEFAULT_AUDIO_RESPONSE_INSTRUCTION else v

    def exchange(self, n, opens=True):
        if n >= len(self.transport.exchanges):
            return None
        x = self.transport.exchanges[n]
        if opens and not x.response.done():
            x.response.set_result(httpx2.Response(200, headers={"content-type": "text/event-stream"}, stream=x.body, extensions={"http_version": b"HTTP/2"}))
        return x

    def feed(self, n, text):
        if x := self.exchange(n):
            x.body.queue.put_nowait(text.encode())

    async def play(self, svc, step):
        kind, *x = step
        if kind == "data":
            self.feed(x[0], f"data: {json.dumps({'choices': [{'index': 0, 'delta': x[1]}]}, ensure_ascii=False)}\n\n")
        elif kind == "event":
            self.feed(x[0], f"data: {json.dumps(x[1])}\n\n")
        elif kind == "raw data":
            self.feed(x[0], x[1])
        elif kind == "done":
            self.feed(x[0], "data: [DONE]\n\n")
        elif kind == "refuse":
            if (e := self.exchange(x[0], opens=False)) and not e.response.done():
                e.response.set_result(httpx2.Response(x[1], json=x[2]))
        elif kind in ("cut", "silence"):
            if kind == "silence":
                await pass_time(120)
            if e := self.exchange(x[0], opens=False):
                error = httpx2.ReadError("reset") if kind == "cut" else httpx2.ReadTimeout("slow")
                e.body.queue.put_nowait(error) if e.response.done() else e.response.set_result(error)
        elif kind == "infer":
            self.inferences.append(asyncio.create_task(self.infer(x[0])))
        else:
            await super().play(svc, step)

    async def infer(self, options):
        async def text(t):
            self.log.append(["text", t])

        async def thought(t):
            self.log.append(["reasoning", t])

        try:
            r = await self.svc.run_multimodal_inference(self.context, on_text_delta=text, on_reasoning_delta=thought, **options)
            self.log.append(["result", r.text, r.reasoning, r.finish_reason])
        except Exception as e:
            self.log.append(["failed", str(e)])


def record(case):
    world = OmniWorld(case)
    world.context.set_tools(h.base.schema(case.get("tools", [])))
    return h.base.play(world, world.make, case["script"], setup=case.get("setup"))


RATE = 32000


def frame(name, **x):
    return ["frame", name, x]


def audio(n=RATE, fill=0, **x):
    return frame("InputAudioRawFrame", bytes=n, fill=fill, **x)


START = [frame("VADUserStartedSpeakingFrame"), frame("UserStartedSpeakingFrame")]
STOP = [frame("VADUserStoppedSpeakingFrame"), frame("UserStoppedSpeakingFrame")]
INTERRUPT = frame("InterruptionFrame")
RUN = frame("LLMRunFrame")


def speak(fill=1, n=RATE):
    return [*START, audio(n, fill), *STOP]


def say(text, role="user"):
    return ["say", {"role": role, "content": text}]


def typed(text="typed"):
    return [say(text), ["context", "down"]]


def content(n, *pieces):
    return [["data", n, {"content": t}] for t in pieces]


def answer(n, transcript="hi", reply="ok"):
    return [*content(n, f"<transcript>{transcript}</transcript>", f"<response>{reply}</response>"), ["done", n]]


def call(n, name="quick", id_="c1", arguments="{}"):
    return ["data", n, {"tool_calls": [{"index": 0, "id": id_, "type": "function", "function": {"name": name, "arguments": arguments}}]}]


def tool_result(id_="t1", result="sunny"):
    return {"role": "tool", "tool_call_id": id_, "content": result}


def tool_call(id_="t1"):
    return {"role": "assistant", "tool_calls": [{"id": id_, "type": "function", "function": {"name": "w", "arguments": "{}"}}]}


def file_message(mime, data="data:{};base64,AAAA", kind="file_base64"):
    url = data.format(mime)
    file = {"file_data": url, "filename": "f", "mime_type": mime} if kind == "file_base64" else {"url": url, "mime_type": mime}
    return {"role": "user", "content": [{"type": "text", "text": "look"}, {"type": kind, "file": file}]}


def split(n, text, size):
    return content(n, *[text[i : i + size] for i in range(0, len(text), size)])


def scripted():
    whole = " \n<transcript> hé wörld </transcript>\n <response>Hallö thére, <b>friend</b>!</response> more"
    usage = {"choices": [], "usage": {"prompt_tokens": 5, "completion_tokens": 3, "total_tokens": 8}}
    text_only = {"options": {"audio_input": False}}
    return {
        "a spoken turn": {"script": [*speak(), ["wait", 100], *content(0, "<transcript>hi there</transcript>"), say("hi there"), ["context", "down"], ["wait", 50], *content(0, "<response>", "hello, ", "you"), ["event", 0, usage], ["done", 0], *typed("more"), *content(1, "x"), ["done", 1], frame("EndFrame")]},
        "turns wait for one another": {"script": [*speak(1), *speak(2), *typed(), *answer(0, "one"), *answer(1, "two"), *answer(2), *speak(3), *answer(3, "three", "fine"), *speak(4), *answer(4)]},
        "history without a context": {"script": [*speak(1), *answer(0, "one", "first"), *speak(2), *answer(1, "two", "second"), RUN, *speak(3)]},
        "a failed turn blocks nothing": {"script": [*typed(), *speak(), ["refuse", 0, 401, {"error": {"message": "bad key"}}], *answer(1), *speak(2), ["refuse", 2, 400, {"error": {"message": "no"}}], *speak(3), ["cut", 3], ["wait", 600], *answer(4)]},
        "errors along the way": {"script": [*speak(), *content(0, "<transcript>a"), ["cut", 0], *speak(), *content(1, "<transcript>a</transcript><resp"), ["event", 1, {"error": {"message": "overload"}}], *speak(), *content(2, "abc"), ["silence", 2]]},
        "the server is silent": {"script": [*speak(), ["silence", 0], ["wait", 500], ["silence", 1], ["wait", 1000], ["silence", 2]]},
        "short speech": {"script": [*speak(1, 9598), *speak(1, 9600), *answer(0), *START, *STOP, frame("UserStoppedSpeakingFrame")]},
        "speech settings": {"settings": {"min_user_audio_secs": 1, "pre_speech_buffer_secs": 0.01, "audio_response_instruction": "Do."}, "script": [audio(200, 1), audio(300, 2), *speak(3, 31000), audio(100, 4), audio(300, 5), *speak(3, 31900), *answer(0), frame("LLMUpdateSettingsFrame", delta={"min_user_audio_secs": 0, "audio_response_instruction": None}), *speak(1, 2)]},
        "speech before it was noticed": {"script": [audio(3200, 1), audio(3200, 2), audio(3200, 3), *START, audio(9600, 4), *STOP, *answer(0), audio(8000, 5), *speak(6)]},
        "other rates": {"script": [audio(4000, 1, rate=8000), *START, audio(4800, 2, rate=8000), *STOP]},
        "a user's own audio": {"script": [*START, frame("UserAudioRawFrame", bytes=RATE, fill=9, user_id="u"), *STOP]},
        "a noise": {"script": [frame("VADUserStartedSpeakingFrame"), audio(RATE, 1), frame("VADUserStoppedSpeakingFrame"), *speak(2)]},
        "an interruption before the transcript": {"script": [*speak(1), *content(0, "<transcript>on"), *speak(2), *START, audio(3200, 3), INTERRUPT, audio(16000, 4), *STOP, *answer(1)]},
        "an interruption after the transcript": {"script": [*speak(1), *content(0, "<transcript>one</transcript><response>first pa"), *START, INTERRUPT, audio(RATE, 2), *STOP, *answer(1, "two"), *speak(3)]},
        "an interruption in silence": {"script": [*speak(1), *speak(2), audio(3200, 5), INTERRUPT, *speak(3), *answer(1)]},
        "an interruption while it thinks": {"script": [*speak(1), ["data", 0, {"reasoning_content": "hm"}], *START, INTERRUPT, audio(RATE, 2), *STOP]},
        "a tool": {"tools": ["quick"], "script": [*speak(), *content(0, "<transcript>weather?</transcript>"), call(0), ["done", 0], ["context", "down"], *content(1, "warm"), ["done", 1], say("weather?"), ["context", "down"]]},
        "a tool after its turn was written": {"tools": ["quick"], "script": [*speak(), *content(0, "<transcript>weather?</transcript>"), say("weather?"), ["context", "down"], call(0), ["done", 0], ["context", "down"], *content(1, "warm"), ["done", 1], ["context", "down"]]},
        "results": {"script": [say("w?"), ["say", tool_call()], ["say", tool_result(result="IN_PROGRESS")], ["context", "down"], ["say", tool_call("t2")], ["say", tool_result("t2")], ["context", "down"], *content(0, "a"), ["done", 0], ["context", "down"], ["say", tool_result("t2")], ["context", "down"], ["say", tool_result("t2", "cloudy")], ["context", "down"]]},
        "a running tool": {"script": [["say", tool_call()], ["say", tool_result("t0")], ["say", tool_result(result="IN_PROGRESS")], ["context", "down"], say("hm"), ["context", "down"]]},
        "roles": {"script": [say("be nice", "developer"), ["context", "down"], *content(0, "ok"), ["done", 0], ["context", "down"], say("", "user"), ["context", "down"], say("s", "system"), ["context", "down"]]},
        "a repeated transcript": {"script": [*speak(), *answer(0, "hi"), say("hi"), ["context", "down"], ["context", "down"], *content(1, "x"), ["done", 1], *speak(), *content(2, "<transcript>again</transcript>"), say("again"), say("and", "developer"), ["context", "down"], ["done", 2]]},
        "runs": {"script": [RUN, *typed(), RUN, *content(0, "a"), ["done", 0], *content(1, "b"), ["done", 1], RUN]},
        "the end waits": {"script": [*speak(1), *typed(), frame("EndFrame"), frame("LLMConfigureOutputFrame", skip_tts=True), *answer(0), ["wait", 10], *content(1, "bye"), ["done", 1]]},
        "the end is interrupted": {"script": [*speak(1), *speak(2), frame("EndFrame"), INTERRUPT]},
        "a cancel while the end waits": {"script": [*speak(1), frame("EndFrame"), frame("CancelFrame")]},
        "a cancel": {"script": [*speak(1), *speak(2), *content(0, "<transcript>a"), frame("CancelFrame")]},
        **{f"split by {n}": {"script": [*speak(), *split(0, whole, n), ["done", 0]]} for n in (2, 7)},
        "one piece": {"script": [*speak(), *content(0, whole, "after"), ["done", 0]]},
        "odd answers": {"script": [s for i, t in enumerate(["plain <b>", "<transcript>a</transcript>b </response>c", "<transcript>é < b </trans", "<transcript>a <b", "<transcript></transcript><response>r", "<trans", "  ", "<transcript>a</transcript><response>x</respo", "<transcript>a</transcript> <respo", "<think>t</think><transcript>a</transcript>r", "<transcript>a</transcript><respo", "<thi"]) for s in (*speak(), *split(i, t, 3), ["done", i])]},
        "it reasons": {"script": [*speak(), ["data", 0, {"reasoning_content": "th"}], ["wait", 20], ["data", 0, {"reasoning": "ink"}], ["wait", 20], *answer(0), frame("LLMConfigureOutputFrame", skip_tts=True), *typed(), ["data", 1, {"reasoning": "a"}], ["done", 1]]},
        "media": {
            "settings": {"system_instruction": "S"},
            "script": [s for i, m in enumerate([
                file_message("audio/wav"), file_message("video/mp4"), file_message("application/pdf"), file_message("image/png"),
                file_message("audio/mp3", kind="file_url"), file_message("video/webm", kind="file_url"),
                {"role": "user", "content": [{"type": "input_audio", "input_audio": {"data": "AAAA", "format": "mp3"}}, {"type": "input_audio", "input_audio": {"data": "AAAA"}}, {"type": "input_audio"}]},
            ]) for s in (["say", m], ["context", "down"], *content(i, "ok"), ["done", i])],
        },
        "a file it can't read": {"script": [["say", file_message("text/plain")], ["context", "down"], *speak(), ["refuse", 0, 422, {"error": {"message": "?"}}], ["say", file_message("image/png")], ["context", "down"], ["refuse", 1, 413, {"error": {"message": "big"}}], *speak(2)]},
        "a text LLM": {**text_only, "tools": ["quick"], "script": [*speak(), *typed(), ["frame", "InputTextRawFrame", {"text": "x"}], *content(0, "<transcript>a</transcript> b"), call(0), ["done", 0], ["context", "down"], RUN, *content(1, "x"), INTERRUPT, ["wait", 1], frame("EndFrame")]},
        "settings": {"settings": {"model": "m", "temperature": None, "max_tokens": 5, "max_completion_tokens": 6, "extra_body": {"a": 1}, "system_instruction": "S"}, "tools": ["quick"], "script": [*typed(), say("d", "developer"), ["infer", {}], ["infer", {"max_tokens": 9, "reasoning_budget": 4, "temperature": 0.1, "stream": True}], *speak()]},
        "inference": {
            "options": {"audio_input": False},
            "script": [
                ["say", file_message("audio/wav")],
                ["infer", {}], ["refuse", 0, 200, {"choices": [{"finish_reason": "stop", "message": {"content": " a ", "reasoning_content": " why "}}]}],
                ["infer", {}], ["refuse", 1, 200, {"choices": [{"message": {"content": [{"type": "text", "text": "a"}, {"type": "x"}, {"type": "text", "text": "b"}], "reasoning": "r"}}]}],
                ["infer", {}], ["refuse", 2, 200, {"choices": []}],
                ["infer", {}], ["refuse", 3, 400, {"error": {"message": "bad"}}],
                ["infer", {"stream": True}], ["data", 4, {"reasoning": "r1 "}], ["data", 4, {"reasoning_content": "r2 "}], ["data", 4, {"content": " t1"}], ["event", 4, {"choices": []}], ["event", 4, {"choices": [{"delta": {"content": " t2 "}, "finish_reason": "length"}]}], ["done", 4],
                ["infer", {"stream": True}], *content(5, "a"), ["event", 5, {"error": {"message": "overload"}}],
            ],
        },
    }


def random_cases(count, seed):
    """Talk, typing and interruptions against a server that answers in pieces of any size."""
    rng = random.Random(seed)
    for i in range(count):
        script, sent, queue, running = [], 0, [], None

        def enqueue(kind):
            queue.append(kind)

        for step in range(rng.randrange(6, 30)):
            if running is None and queue:
                running = {"kind": queue.pop(0), "n": sent, "left": None}
                sent += 1
            k = rng.random()
            if k < 0.2:
                script += speak(rng.randrange(1, 9), rng.choice([4000, 9600, RATE]))
                if script[-3][2]["bytes"] >= 9600:
                    enqueue("audio")
            elif k < 0.27:
                script += typed(f"typed {step}")
                enqueue("text")
            elif k < 0.33:
                script += [*START, INTERRUPT, audio(RATE, 9), *STOP] if rng.random() < 0.6 else [INTERRUPT]
                queue, running = (["audio"] if script[-1] != INTERRUPT else []), None
            elif k < 0.37:
                script.append(rng.choice([audio(1600, 7), ["wait", rng.randrange(1, 300)], frame("VADUserStartedSpeakingFrame"), frame("VADUserStoppedSpeakingFrame")]))
            elif running:
                if running["left"] is None:
                    heard = f"heard {step}"
                    running["heard"] = heard
                    text = rng.choice(["just this", f"<transcript>{heard}</transcript><response>rä {step}</response>", f"<transcript>{heard}</transcript> <response>r", f"<think>hm</think>\n<transcript>{heard}</transcript>oh", f"<transcript>{heard}"])
                    size = rng.choice([1, 4, 9, 50])
                    running["left"] = [text[j : j + size] for j in range(0, len(text), size)]
                if running["left"]:
                    for _ in range(rng.randrange(1, 12)):
                        if running["left"]:
                            script += content(running["n"], running["left"].pop(0))
                    if running["kind"] == "audio" and not running["left"] and rng.random() < 0.7:
                        script += [say(running["heard"]), ["context", "down"]]
                else:
                    script.append(["done", running["n"]] if rng.random() < 0.9 else ["raw data", running["n"], "data: {\n\n"])
                    running = None
        yield {"name": f"random {seed}/{i}", "script": script}


if __name__ == "__main__":
    h.main(OUT, scripted(), random_cases, record, 6)
