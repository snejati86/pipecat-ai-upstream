"""Record how upstream's paired context aggregators run random conversations of rarer frames and settings.

Run from blood/: python -W ignore tools/oracle/aggregators_wide.py > testdata/aggregators/wide.txt

It adds to aggregators.py: audio with a detector, strategies that extend a service's or all have to agree, wake
phrases, vision replies, spaces between frames, manual summaries, settings sent from either end, calls and contexts
with odd contents. Takes the number of cases for each configuration and a seed. See aggregators_lib.py for the format.
"""

import random
import sys

from aggregators import SPEECH, Conversation
from aggregators_lib import run_case
from turns_lib import ERRORS, run_virtual

ODD = ["", "  ", "Hey pipecat, are you there?", "ok bot", "√ fine", "one two three four", "don't", "e\u0301a", "\u00a0", "😀 yes", "stop.", "\n\n"]
TAGGED = ["<<warm>>", " hi there", "<<", "slow: ", ">>", " ok", "[[laugh]]", ",", "^^", "very", "[[react:", "x]]"]


def audio(first):
    return ["InputAudioRawFrame", {
        "audio": {"__type__": "bytes", "__data__": "AQA=" if first else "AAA="}, "sample_rate": 16000, "num_channels": 1}]


def call_message(i):
    return {"role": "assistant", "tool_calls": [{"id": i, "function": {"name": "look", "arguments": "{}"}, "type": "function"}]}


class Wide(Conversation):
    def text(self):
        return self.rng.choice(ODD) if self.rng.random() < 0.5 else super().text()

    def step(self):
        ways = [super().step] * 14 + [self.vision, self.settings, self.spaced, self.edges, self.quiet_time, self.summaries]
        if "vad" in self.config:
            ways += [self.audio] * 8
        if "stt" in self.config:
            ways += [self.stt_metadata]
        if self.config.get("expressive"):
            ways += [self.tagged] * 4
        return self.rng.choice(ways)()

    def user(self):
        where, frames = super().user()
        if "vad" in self.config and frames[0][0].startswith("VAD"):
            return self.audio()
        return where, frames

    def audio(self):
        r = self.rng.random()
        if r < 0.1:
            return "head", [["VADParamsUpdateFrame", {"params": {
                "__type__": "pipecat.audio.vad.vad_analyzer.VADParams",
                "__data__": {"confidence": 0.5, "start_secs": 0.1, "stop_secs": self.rng.choice([0.0, 0.3, 0.8]), "min_volume": 0.6}}}]]
        return "head", [audio(self.rng.random() < 0.6)]

    def vision(self):
        n = self.rng.randrange(3)
        said = [["VisionTextFrame", {"text": w}] for w in self.rng.sample(["A cat", " sits", " on", " <b>it</b>"], n)]
        ends = [["VisionFullResponseEndFrame", {}]] if self.rng.random() < 0.7 else []
        return "down", [["VisionFullResponseStartFrame", {}]] + said + ends

    def tagged(self):
        r = self.rng.random()
        if r < 0.1:
            return "down", [["ExpressionMetadataFrame", {"service_name": "tagger"}]]
        words = [["LLMTextFrame", {"text": self.rng.choice(TAGGED), "includes_inter_frame_spaces": True}]
                 for _ in range(self.rng.randrange(1, 9))]
        return "down", [["LLMFullResponseStartFrame", {}]] + words + [["LLMFullResponseEndFrame", {}]]

    def spaced(self):
        kind = self.rng.choice(["LLMTextFrame", "TextFrame", "TTSTextFrame", "AggregatedTextFrame", "LLMThoughtTextFrame"])
        given = {"text": self.rng.choice(ODD), "includes_inter_frame_spaces": self.rng.random() < 0.6}
        if kind in ("TTSTextFrame", "AggregatedTextFrame"):
            given["text_type"] = self.rng.choice(["word", "backchannel", "sentence"])
            given["raw_text"] = self.rng.choice([None, "", "raw"])
        return "down", [[kind, dict(given)] for _ in range(2)]

    def settings(self):
        """Tools, their choice and runs, wherever they come from."""
        where = self.rng.choice(["down", "tail", "head"])
        r = self.rng.random()
        if r < 0.5:
            return where, [["tools", {"names": self.rng.sample(["a", "b", "c", "look"], self.rng.randrange(4))}]]
        if r < 0.7:
            return where, [["LLMSetToolChoiceFrame", {"tool_choice": self.rng.choice(["auto", "none", "required"])}]]
        return where, [["LLMRunFrame", {}]]

    def quiet_time(self):
        r = self.rng.random()
        if r < 0.3:
            return "head", [["UserIdleTimeoutUpdateFrame", {"timeout": self.rng.choice([0.0, 0.8113])}]]
        if r < 0.5:
            return "head", [["UserWaitingTimeoutUpdateFrame", {"timeout": self.rng.choice([0.0, 1.1117])}]]
        work = f"w{self.rng.randrange(2)}"
        return self.rng.choice(["head", "up"]), [[
            self.rng.choice(["BackgroundWorkStartedFrame", "BackgroundWorkFinishedFrame"]), {"work_id": work}]]

    def summaries(self):
        if self.rng.random() < 0.5:
            return self.rng.choice(["down", "head"]), [["LLMSummarizeContextFrame", {}]]
        return "down", [["summary", {"fails": self.rng.random() < 0.2}]]

    def stt_metadata(self):
        return self.rng.choice(["up", "head"]), [["stt", {"strategies": self.rng.choice([None, *self.config["stt"]])}]]

    def edges(self):
        r = self.rng.randrange(8)
        if r == 0:
            return "tail", [[self.rng.choice(["UserStartedSpeakingFrame", "UserStoppedSpeakingFrame"]), {}]]
        if r == 1:
            return "down", [["LLMMarkerFrame", {"marker": self.rng.choice(["√", "", "√√"])}]]
        if r == 2:
            i = f"call{self.next_id()}"
            self.calls[i] = {"state": "running", "group": "", "sync": self.rng.random() < 0.5}
            begun = ["FunctionCallInProgressFrame", {
                "function_name": "look", "tool_call_id": i, "arguments": {"a": [1, None, True, "\u2028", 1e22]},
                "cancel_on_interruption": self.calls[i]["sync"], "group_id": ""}]
            return "down", [begun, begun] if self.rng.random() < 0.2 else [begun]
        if r == 3:
            running = [i for i, c in self.calls.items() if c["state"] == "running"]
            kept = [m for i in running for m in (call_message(i), {"role": "tool", "content": "IN_PROGRESS", "tool_call_id": i})]
            return self.rng.choice(["head", "down", "tail"]), [["LLMMessagesUpdateFrame", {
                "messages": [{"role": "system", "content": "new"}, *kept], **self.run_llm()}]]
        if r == 4:
            return "tail", [["image", {"append": self.rng.choice([None, False, True]), **self.run_llm()}]]
        if r == 5:
            return "down", [["UserFileRawFrame", {
                "file": "https://x/y.pdf", "type": "url", "filename": None, "format": self.rng.choice(["application/pdf", "text/plain", "image/png"]),
                "text": self.rng.choice(["", "see"]), "append_to_context": self.rng.choice([True, True, False]), **self.run_llm()}]]
        if r == 6:
            return "down", [["LLMThoughtEndFrame", {"signature": None}]]
        return "head", [["EagerEndOfTurnCancelFrame", {}]]


CONFIGS = [
    {**SPEECH, "vad": 1, "empty": {}, "idle": 1.2303},
    {"start": "vad", "stop": "turn:n", "vad": 1, "audio_idle": 0.4117, "stop_timeout": 1.7203, "empty": {}, "mutes": ["always", "call"]},
    {**SPEECH, "expressive": True, "announce": True, "empty": {"idle_prompt": "idle"}},
    {"start": "vad,trans", "stop": "speech:0.3:n,ext:0.5:w", "modes": "first,first", "stop_timeout": 1.7203, "proposes": True, "empty": {}},
    {"start": "vad,trans", "stop": "speech:0.3:n", "modes": "all,all", "stop_timeout": 1.7203, "waiting": 0.9107, "idle": 1.3303},
    {"start": "wake:2.0503:0", "stop": "speech:0.3:n", "stop_timeout": 1.7203, "empty": {}},
    {"start": "min:3:i,vad:q", "stop": "speech:0.3:w", "stop_timeout": 1.7203, "empty": {"max_consecutive_recoveries": 1}},
    {"start": "vad", "stop": "speech:0.3:n", "extends": "stop", "stt": ["external", "quiet"], "stop_timeout": 2.4401,
     "proposes": True, "empty": {}},
    {"start": "min:2:f", "stop": "speech:0.3:n", "extends": "start,stop", "stt": ["external", "eager"], "stop_timeout": 2.4401,
     "proposes": True, "expressive": True},
    {"stt": ["external", "quiet", "eager"], "proposes": True, "empty": {}, "stop_timeout": 1.7203},
    {**SPEECH, "hears": "realtime", "realtime": None, "expressive": True, "announce": False, "mutes": ["until"]},
    {**SPEECH, "hears": "audio_input", "realtime": None, "vad": 1, "summarize_at": 9},
    {"start": "ext", "stop": "eager:0.9:x", "stop_timeout": 1.7203, "proposes": True, "expressive": True, "empty": {}, "mutes": ["first"]},
]


def play(rng, config, count):
    talk = Wide(rng, config)
    steps, now = [], 0
    if not config.get("start"):
        steps.append((1, "head", [["STTMetadataFrame", {"service_name": "stt", "ttfs_p99_latency": 0.35}]]))
    if config.get("hears"):
        steps.append((3, *talk.metadata()))
    residues = list(range(4, 50))
    rng.shuffle(residues)
    for residue in residues[:count]:
        now = (now // 50 + rng.choice([1, 1, 2, 4, 9, 14, 30])) * 50 + residue
        steps.append((now, *talk.step()))
    if rng.random() < 0.3:
        steps.append((now + 47, "head", [[rng.choice(["EndFrame", "CancelFrame", "InterruptionFrame"]), {}]]))
    return run_virtual(lambda loop: run_case(loop, config, steps, tail_s=8))


def main():
    cases = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    rng = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 11)
    for _ in range(cases):
        for config in CONFIGS:
            print("\n".join(play(rng, config, 20)))
    if ERRORS:
        print("".join(ERRORS), file=sys.stderr)


if __name__ == "__main__":
    main()
