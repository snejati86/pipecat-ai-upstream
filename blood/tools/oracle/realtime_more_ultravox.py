"""Records what upstream's Ultravox service sends and pushes, for `realtime_more/ultravox_tests.blood`."""

import copy
import datetime
import random
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import realtime_more_harness as h
from realtime_harness import play, schema
from pipecat.services.ultravox import llm as u

OUT = Path(__file__).parents[2] / "testdata/realtime_more/ultravox.json"
AGENT = "7f0c9a4e-13a5-4f7e-9d38-0b9f4c1f2a11"


class Response:
    def __init__(self, status, body):
        self.status, self.body = status, body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        pass

    async def text(self):
        return self.body

    async def json(self):
        import json

        return json.loads(self.body)


class UltravoxWorld(h.MoreWorld):
    answer = [201, '{"joinUrl": "wss://ultravox.test/made"}']

    def patches(self):
        world = self

        class Session:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *_):
                pass

            def post(self, url, headers, json):
                world.log.append(["post", url, headers, copy.deepcopy(json)])
                return Response(*world.answer)

        return [patch.object(u, "websocket_client", SimpleNamespace(connect=self.connect)), patch.object(u, "aiohttp", SimpleNamespace(ClientSession=Session))]

    def delta(self, d):
        return u.UltravoxRealtimeLLMSettings.from_mapping(d)


JOIN = {"join_url": "wss://ultravox.test/call"}


def params(p):
    p = dict(p)
    if "max_duration" in p:
        p["max_duration"] = datetime.timedelta(seconds=p["max_duration"])
    if "join_url" in p:
        return u.JoinUrlInputParams(**p)
    return (u.AgentInputParams if "agent_id" in p else u.OneShotInputParams)(**p)


def record(case):
    w = UltravoxWorld("pipecat.services.ultravox.llm")
    w.answer = case.get("answer", UltravoxWorld.answer)

    def make():
        cls = u.UltravoxRealtimeLLMService
        tools = [h.base.FunctionSchema(name=t["name"], description=t["description"], properties=t["properties"], required=t["required"]) for t in case.get("one_shot_tools", [])]
        return cls(params=params(case["params"]), settings=cls.Settings.from_mapping(case.get("settings", {})), one_shot_selected_tools=tools or None)

    return play(w, make, copy.deepcopy(case["script"]), refuse=case.get("refuse"), setup=case.get("setup"))


def server(kind, **fields):
    return ["server", {"type": kind, **fields}]


def heard(text, **more):
    return server("transcript", role="user", text=text, **{"final": True, "medium": "voice", **more})


def said(**fields):
    return server("transcript", role="agent", **fields)


def invoke(name, id_, parameters=None):
    return server("client_tool_invocation", toolName=name, invocationId=id_, parameters=parameters if parameters is not None else {"q": name})


def state(s):
    return server("state", state=s)


def append(text, run_llm, role="user"):
    return ["frame", "LLMMessagesAppendFrame", {"messages": [{"role": role, "content": text}], "run_llm": run_llm}]


def update(messages, run_llm):
    return ["frame", "LLMMessagesUpdateFrame", {"messages": messages, "run_llm": run_llm}]


TOOLS = [
    {"name": "weather", "description": "Tells the weather.", "properties": {"city": {"type": "string", "description": "Where é"}, "unit": {"type": "string", "enum": ["c", "f"]}}, "required": ["city"]},
    {"name": "bye", "description": "Hangs up.", "properties": {}, "required": []},
]


def scripted():
    stop = lambda secs: ["frame", "VADUserStoppedSpeakingFrame", {"stop_secs": secs}]
    end = ["frame", "EndFrame", {}]
    return {
        "agent": {"params": {"api_key": "k", "agent_id": AGENT}, "script": [end]},
        "agent with everything": {
            "params": {"api_key": "k", "agent_id": AGENT.upper(), "template_context": {"name": "Zoë", "n": [1, 2.5]}, "metadata": {"a": "b"}, "output_medium": "text", "max_duration": 12.5, "extra": {"metadata": {"c": "d"}, "firstSpeaker": "x"}},
            "script": [["bytes", 960], end],
        },
        "one shot": {"params": {"api_key": "k"}, "script": [end]},
        "one shot with everything": {
            "params": {"api_key": "k", "system_prompt": "Be brief.", "temperature": 0.4, "model": "ultravox-v0.7", "voice": AGENT, "metadata": {"a": "b"}, "output_medium": "voice", "max_duration": 600, "extra": {"recordingEnabled": True, "temperature": 1}},
            "one_shot_tools": TOOLS, "script": [["frame", "CancelFrame", {}]],
        },
        "the api refuses": {"params": {"api_key": "k"}, "answer": [401, "no such key"], "script": [["frame", "InputTextRawFrame", {"text": "a"}], end]},
        "the api leaves the url out": {"params": {"api_key": "k"}, "answer": [201, "{}"], "script": []},
        "the api writes nonsense": {"params": {"api_key": "k"}, "answer": [201, "x"], "script": []},
        "the call refuses": {"params": JOIN, "refuse": "no", "script": [["frame", "InputAudioRawFrame", {"bytes": 640}], append("a", True), end]},
        "speech": {
            "params": JOIN,
            "script": [
                ["wait", 3000], ["frame", "InputAudioRawFrame", {"bytes": 1920, "rate": 48000}], ["frame", "UserAudioRawFrame", {"bytes": 960, "rate": 48000, "user_id": "ann"}],
                stop(0.2), ["wait", 40], heard("Hello."), ["wait", 100], state("thinking"), state("speaking"), ["bytes", 480], ["bytes", 0], said(medium="voice", delta="Hi"), said(medium="voice", delta=" there"),
                said(medium="voice", text="Hi there", final=True), ["wait", 500], ["bytes", 960], state("listening"), state("listening"), ["frame", "InputAudioRawFrame", {"bytes": 960, "rate": 48000}], heard("Bye."), end,
            ],
        },
        "resampled speech": {"params": JOIN, "script": [["frame", "InputAudioRawFrame", {"bytes": 640}]] * 6},
        "no detection delay": {"params": JOIN, "script": [stop(0.0), ["bytes", 4]]},
        "text answers": {
            "params": JOIN,
            "script": [stop(0.3), ["wait", 200], said(medium="text", delta="One"), said(medium="text", delta=" two"), state("speaking"), said(medium="text", text="", delta=None), said(medium="text", text="One two", final=True), said(medium="text", text="again", final=True), said(medium="text", text="Three"), state("idle")],
        },
        "an interruption": {
            "params": JOIN,
            "script": [["bytes", 480], server("playback_clear_buffer"), state("listening"), ["bytes", 480], ["frame", "InterruptionFrame", {}], state("listening")],
        },
        "odd messages": {
            "params": JOIN,
            "script": [heard("a", final=False), server("transcript", role="x"), server("transcript"), server("pong"), server("transcript", role="agent", medium="x", text="a"), said(medium="voice", text="Whole"), said(medium="voice"), ["raw", "nonsense"], ["raw", "[1]"], heard("b")],
        },
        "typed text": {"params": JOIN, "script": [["frame", "InputTextRawFrame", {"text": "Hé"}], heard("Hé"), ["frame", "InputTextRawFrame", {"text": ""}]]},
        "contexts and edits": {
            "params": JOIN,
            "script": [
                ["say", {"role": "system", "content": "Be nice."}], ["say", {"role": "user", "content": "Hi."}], ["context", "down"], append("Mind this.", False), heard("Mind this."), heard("Mind this."), append("Say this.", True, "developer"),
                append("I said.", True, "assistant"), append("", True), append("Undecided", None), update([{"role": "user", "content": "New"}], True), ["frame", "LLMMessagesTransformFrame", {"keep_last": 1, "run_llm": True}], ["context", "up"],
                ["frame", "LLMMessagesAppendFrame", {"messages": [{"role": "user", "content": [{"type": "text", "text": "a"}, {"type": "text", "text": "b"}]}, {"role": "user", "content": "c"}], "run_llm": True}],
            ],
        },
        "an update that only adds": {"params": JOIN, "script": [["say", {"role": "user", "content": "Hi."}], ["context", "down"], update([{"role": "user", "content": "Hi."}, {"role": "user", "content": "More."}], True), ["apply"], ["context", "down"]]},
        "functions": {
            "params": JOIN,
            "script": [
                ["context", "down"], invoke("quick", "c1"), invoke("nothing", "c2"), invoke("slow", "c3"), ["result", "c3", {"n": 1, "t": "é"}, "final"], heard('{"n": 1, "t": "é"}'),
                invoke("later", "c4"), ["result", "c4", {"p": 1}, "partial"], heard('[Async tool progress for tool_call_id=c4, still running] {"p": 1}'), ["result", "c4", "done", "final"], heard('[Async tool result for tool_call_id=c4] "done"'),
                invoke("missing", "c5"), invoke("brief", "c6"), ["wait", 2500], invoke("slow", "c7"), ["frame", "InterruptionFrame", {}], invoke("slow", "c8"), ["frame", "LLMCancelFunctionCallsFrame", {"tool_call_ids": ["c8"]}], invoke("later", "c4"), end,
            ],
        },
        "a function before any context": {"params": JOIN, "script": [invoke("slow", "c1"), ["result", "c1", 3, "final"], ["context", "down"]]},
        "settings": {
            "params": JOIN, "settings": {"output_medium": "voice"},
            "script": [["frame", "LLMUpdateSettingsFrame", {"delta": d}] for d in ({"output_medium": "text"}, {"output_medium": "text"}, {"output_medium": "Audio"}, {"output_medium": "VOICE"}, {"output_medium": "smoke"}, {"output_medium": None}, {"temperature": 0.3})],
        },
        "a lost call": {"params": JOIN, "script": [["bytes", 4], ["close", 1006, ""], ["frame", "InputAudioRawFrame", {"bytes": 960, "rate": 48000}], append("a", True), end]},
        "a finished call": {"params": JOIN, "script": [["close", 1000, "bye"], ["frame", "InputTextRawFrame", {"text": "a"}], ["frame", "CancelFrame", {}]]},
        "no metrics": {"params": JOIN, "setup": {"enable_metrics": False}, "script": [stop(0.2), ["bytes", 4], state("idle")]},
        "metadata again": {"params": JOIN, "script": [["frame", "ServiceSwitcherRequestMetadataFrame", {}], ["frame", "LLMConfigureOutputFrame", {"skip_tts": True}], said(medium="text", delta="a"), ["frame", "UserStartedSpeakingFrame", {}]]},
    }


def random_script(rng):
    calls, texts, steps = [], [], []
    for _ in range(rng.randrange(12, 40)):
        n = len(calls) + 1
        kind = rng.randrange(16)
        if kind == 0:
            steps.append(["wait", rng.choice([10, 250, 1200, 2500])])
        elif kind == 1:
            steps.append(["bytes", rng.choice([0, 320, 960])])
        elif kind == 2:
            steps.append(state(rng.choice(["speaking", "listening", "thinking"])))
        elif kind == 3:
            steps.append(heard(rng.choice(texts + ["Yes.", "No."])))
        elif kind == 4:
            steps.append(said(medium=rng.choice(["voice", "text"]), delta=rng.choice(["a", " b", None]), **rng.choice([{}, {"text": "ab"}, {"final": True}])))
        elif kind == 5:
            steps.append(server("playback_clear_buffer"))
        elif kind in (6, 7):
            calls.append(f"c{n}")
            steps.append(invoke(rng.choice(["quick", "nothing", "slow", "later", "later", "brief", "missing"]), f"c{n}"))
        elif kind in (8, 9) and calls:
            id_, partial = rng.choice(calls), rng.random() < 0.4
            steps.append(["result", id_, {"n": n}, "partial" if partial else "final"])
            texts.append(f'[Async tool result for tool_call_id={id_}] {{"n": {n}}}')
        elif kind == 10:
            steps.append(["frame", "InterruptionFrame", {}])
        elif kind == 11:
            texts.append(f"t{n}")
            steps.append(append(f"t{n}", rng.choice([True, False, None]), rng.choice(["user", "developer", "assistant"])))
        elif kind == 12:
            steps.append(["frame", "InputTextRawFrame", {"text": "Yes."}])
        elif kind == 13:
            steps.append(["frame", "VADUserStoppedSpeakingFrame", {"stop_secs": rng.choice([0.0, 0.2, 0.5])}])
        elif kind == 14:
            steps.append(["context", rng.choice(["up", "down"])])
        elif kind == 15:
            steps.append(["frame", "LLMUpdateSettingsFrame", {"delta": {"output_medium": rng.choice(["text", "voice"])}}])
    if rng.random() < 0.3:
        steps.append(["frame", rng.choice(["EndFrame", "CancelFrame"]), {}])
    return steps


def random_cases(count, seed):
    rng = random.Random(seed)
    for i in range(count):
        yield {"name": f"random {seed}/{i}", "params": JOIN, "script": random_script(rng)}


if __name__ == "__main__":
    h.main(OUT, scripted(), random_cases, record, 10)
