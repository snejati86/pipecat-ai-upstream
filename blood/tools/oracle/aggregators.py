"""Record how upstream's paired context aggregators run random conversations.

Run from blood/: python -W ignore tools/oracle/aggregators.py > testdata/aggregators/traces.txt

Takes the number of cases for each configuration and a seed as arguments. See aggregators_lib.py for the format.
"""

import random
import sys

from aggregators_lib import run_case
from turns_lib import ERRORS, run_virtual

TEXTS = ["hi", "Hello there.", "what's up?", " ", "tell me more", "你好", "stop"]
WORDS = ["Sure", " thing", ".", " Let me", " see", "\n", "one two", "é", " 好的", "<tone>warm</tone>", "√", "○ "]
PERCEPTION = [{
    "__type__": "pipecat.expressive.perception.PerceptionSignal",
    "__data__": {"name": "tone", "labels": [
        {"__type__": "tuple", "__data__": ["frustrated", 0.86]}, {"__type__": "tuple", "__data__": ["neutral", 0.1]}]},
}]


class Conversation:
    """Draws what happens next, keeping frames in an order real services could send them in."""

    def __init__(self, rng, config):
        self.rng = rng
        self.config = config
        self.vad = self.proposed = self.in_response = self.in_thought = False
        self.calls = {}
        self.count = 0

    def text(self):
        return self.rng.choice(TEXTS)

    def maybe(self, p, value, other=None):
        return value if self.rng.random() < p else other

    def run_llm(self):
        flag = self.rng.choice([None, True, True, False])
        return {} if flag is None else {"run_llm": flag}

    def messages(self):
        return [
            {"role": self.rng.choice(["user", "developer", "system", "assistant"]), "content": f"note {self.next_id()}"}
            for _ in range(self.rng.choice([1, 1, 2]))
        ]

    def next_id(self):
        self.count += 1
        return self.count

    def transcript(self):
        given = {"text": self.text(), "user_id": "u", "timestamp": "t"}
        if self.rng.random() < 0.3:
            given["finalized"] = True
        if self.rng.random() < 0.3:
            given["perception"] = PERCEPTION
        if self.rng.random() < 0.2:
            given["llm_provider_item_id"] = f"item{self.next_id()}"
        return ["TranscriptionFrame", given]

    def edit(self):
        way = self.rng.randrange(4)
        if way < 2:
            return ["LLMMessagesAppendFrame", {"messages": self.messages(), **self.run_llm()}]
        if way == 2:
            return ["LLMMessagesUpdateFrame", {"messages": self.messages(), **self.run_llm()}]
        way, arg = self.rng.choice([("keep", None), ("keep_last", 2), ("drop_role", "tool"), ("drop_role", "assistant"),
                                    ("replace", [{"role": "user", "content": "anew"}])])
        return ["transform", {"way": way, "arg": arg, **self.run_llm()}]

    def user(self):
        """What comes from the transport, the STT service and the application, above the user half."""
        r = self.rng.random()
        if r < 0.36:
            self.vad = not self.vad
            if self.vad:
                return "head", [["VADUserStartedSpeakingFrame", {"start_secs": 0.2}]]
            return "head", [["VADUserStoppedSpeakingFrame", {"stop_secs": 0.2}]]
        if r < 0.62:
            return self.heard(), [self.transcript() for _ in range(self.rng.choice([1, 1, 2]))]
        if r < 0.68:
            return self.heard(), [[self.rng.choice(["InterimTranscriptionFrame", "EagerTranscriptionFrame"]),
                                   {"text": self.text(), "user_id": "u", "timestamp": "t"}]]
        if r < 0.72:
            return "head", [["TranslationFrame", {"text": "hola", "user_id": "u", "timestamp": "t"}]]
        if r < 0.80:
            return "head", [self.edit() for _ in range(self.rng.choice([1, 1, 2]))]
        if r < 0.84:
            return "head", [["LLMRunFrame", {}]]
        if r < 0.88:
            return "head", [["tools", {"names": self.rng.sample(["a", "b", "c"], self.rng.randrange(4))}]]
        if r < 0.90:
            return "head", [["LLMSetToolChoiceFrame", {"tool_choice": self.rng.choice(["auto", "none"])}]]
        if r < 0.93:
            return "head", [["UserBackchannelFrame", {"text": "uh-huh", "user_id": "u", "timestamp": "t"}]]
        if r < 0.95:
            return "head", [["STTMetadataFrame", {"service_name": "stt", "ttfs_p99_latency": self.rng.choice([0.45, 1.5])}]]
        if r < 0.97:
            return "head", [["ClientConnectedFrame", {}]]
        return "head", [["TextFrame", {"text": "typed"}]]

    def heard(self):
        """A service that hears the user sends its transcripts up."""
        return "up" if self.config.get("hears") else "head"

    def proposal(self):
        self.proposed = not self.proposed
        frame = [f"ProposedUser{'Started' if self.proposed else 'Stopped'}SpeakingFrame", {}]
        if self.config.get("hears"):
            return self.rng.choice(["up", "down"]), [frame]
        return "head", [frame]

    def llm(self):
        """What the services between the halves push down."""
        r = self.rng.random()
        if not self.in_response and r < 0.5:
            self.in_response = True
            burst = [["LLMFullResponseStartFrame", {}]]
            while self.in_response and self.rng.random() < 0.8:
                burst += self.llm()[1]
            return "down", burst
        if self.in_response and r < 0.2:
            self.in_response = False
            return "down", [["LLMFullResponseEndFrame", {}]]
        if r < 0.55:
            kind = self.rng.choice(["LLMTextFrame", "LLMTextFrame", "TTSTextFrame", "AggregatedTextFrame", "TextFrame"])
            given = {"text": self.rng.choice(WORDS)}
            if kind in ("TTSTextFrame", "AggregatedTextFrame"):
                given["text_type"] = self.rng.choice(["word", "sentence", "backchannel"])
                given["raw_text"] = self.maybe(0.3, f"<b>{given['text']}</b>")
                given["will_be_spoken"] = self.maybe(0.5, True, False)
                if self.rng.random() < 0.3:
                    n = self.rng.choice([1, 2])
                    given["speaker"] = {
                        "__type__": "pipecat.frames.frames.TranscriptionSpeaker",
                        "__data__": {"label": f"s{n}", "number": n},
                    }
            if self.rng.random() < 0.15:
                given["append_to_context"] = False
            if self.rng.random() < 0.2:
                given["llm_provider_item_id"] = f"item{self.next_id()}"
            return "down", [[kind, given]]
        if r < 0.60:
            marker = self.rng.choice(["√", "○"])
            return "down", [["LLMMarkerFrame", {
                "marker": marker, "append_to_context_immediately": self.maybe(0.5, True, False)}]]
        if r < 0.63:
            return "down", [["LLMMarkerResponseFrame", {"raw": "x", "kind": self.rng.choice(["silent", "other"])}]]
        if r < 0.72:
            self.in_thought = not self.in_thought
            if self.in_thought:
                return "down", [["LLMThoughtStartFrame", {"append_to_context": True, "llm": "google"}
                                 if self.rng.random() < 0.6 else {}],
                                ["LLMThoughtTextFrame", {"text": "hmm"}], ["LLMThoughtTextFrame", {"text": " so"}]]
            return "down", [["LLMThoughtEndFrame", {"signature": self.maybe(0.5, "sig")}]]
        if r < 0.78:
            return "down", [["TTSStartedFrame", {"append_to_context": self.maybe(0.7, True, False)}]]
        if r < 0.80:
            return "down", [["LLMAssistantPushAggregationFrame", {}]]
        if r < 0.84:
            return "down", [["UserFileRawFrame", {
                "file": "YWJj", "type": "bytes", "filename": "a.pdf",
                "format": "application/pdf", "text": "see", "append_to_context": True, **self.run_llm()}]]
        if r < 0.88:
            return "down", [["AssistantImageRawFrame", {
                "image": {"__type__": "bytes", "__data__": "YWJj"}, "size": {"__type__": "tuple", "__data__": [1, 1]},
                "format": "RGB", "original_data": {"__type__": "bytes", "__data__": "eHl6"},
                "original_mime_type": "image/png"}]]
        return "down", [self.edit() for _ in range(self.rng.choice([1, 2, 3]))]

    def tools(self):
        """Function calls, in the order an LLM service runs them."""
        waiting = [i for i, c in self.calls.items() if c["state"] != "done"]
        if not waiting or self.rng.random() < 0.3:
            ids = [f"call{self.next_id()}" for _ in range(self.rng.choice([1, 1, 2, 3]))]
            group = self.maybe(0.7, f"g{self.count}")
            for i in ids:
                self.calls[i] = {"state": "announced", "group": group, "sync": self.rng.random() < 0.5}
            started = ["FunctionCallsStartedFrame", {"function_calls": [["look", i] for i in ids], "group_id": group}]
            begun = [self.begin(i) for i in ids if self.rng.random() < 0.8]
            return "down", [started] + begun
        if self.rng.random() < 0.2:
            # Alone: a system frame races with what comes along with it.
            return "down", [self.cancel(self.rng.choice(waiting))]
        return "down", [self.advance(i) for i in self.rng.sample(waiting, self.rng.randrange(1, len(waiting) + 1))]

    def cancel(self, i):
        call = self.calls[i]
        if call["state"] == "cancelled early":
            return self.begin(i)
        call["state"] = "done" if call["state"] == "running" else "cancelled early"
        return ["FunctionCallCancelFrame", {
            "function_name": "look", "tool_call_id": i, "run_llm": self.maybe(0.5, True, False)}]

    def begin(self, i):
        call = self.calls[i]
        call["state"] = "running" if call["state"] == "announced" else "done"
        return ["FunctionCallInProgressFrame", {
            "function_name": "look", "tool_call_id": i, "arguments": self.maybe(0.7, {"q": "é", "n": 1.5}, {}),
            "cancel_on_interruption": call["sync"], "group_id": call["group"]}]

    def advance(self, i):
        call = self.calls[i]
        if call["state"] == "cancelled early":
            return self.begin(i)
        if call["state"] == "announced":
            return self.begin(i)
        r = self.rng.random()
        if r < 0.15:
            image = {"call": i, "append": True, "text": self.maybe(0.5, "this")}
            return ["image", image]
        final = call["sync"] or r > 0.45
        if final:
            call["state"] = "done"
        result = {
            "function_name": "look" if r < 0.96 else "other", "tool_call_id": i, "arguments": {},
            "result": self.rng.choice([None, {"ok": True}, "sunny", 0, "", [1, "é"]]), **self.run_llm(),
        }
        if not final or self.rng.random() < 0.3:
            result["properties"] = {
                "__type__": "pipecat.frames.frames.FunctionCallResultProperties",
                "__data__": {"is_final": final, "run_llm": self.rng.choice([None, True, False])},
            }
        return ["FunctionCallResultFrame", result]

    def output(self):
        """What the transport's output sends up, and the application's edits from below."""
        r = self.rng.random()
        if r < 0.7:
            self.bot = not getattr(self, "bot", False)
            return "tail", [["BotStartedSpeakingFrame" if self.bot else "BotStoppedSpeakingFrame", {}]]
        if r < 0.8:
            return "tail", [["LLMRunFrame", {}]]
        if r < 0.9:
            return "tail", [["image", {"append": True, "text": self.maybe(0.5, "look"), **self.run_llm()}]]
        return "tail", [self.edit()]

    def metadata(self):
        return self.rng.choice(["up", "down"]), [["metadata", {
            "kind": self.config["hears"], "strategies": self.config.get("recommends")}]]

    def cut(self):
        """Words the user hears just as they interrupt: the interruption overtakes them."""
        said = [["TTSTextFrame", {"text": self.rng.choice(WORDS), "text_type": "word"}] for _ in range(self.rng.randrange(3))]
        self.in_response = False
        return "down", said + [["InterruptionFrame", {}]]

    def step(self):
        ways = [self.user] * 5 + [self.llm] * 4 + [self.tools] * 2 + [self.output] * 3 + [self.cut]
        if self.config.get("proposes") or self.config.get("hears"):
            ways += [self.proposal] * 4
        if self.config.get("hears"):
            ways += [self.metadata]
        if "summarize_at" in self.config:
            ways += [lambda: ("down", [["summary", {"fails": self.rng.random() < 0.2}]])] * 2
        if self.config.get("completes"):
            ways += [lambda: ("up", [["verdict", {"kind": self.rng.choice(["complete", "short", "long", None])}]])] * 6
        return self.rng.choice(ways)()


SPEECH = {"start": "vad,trans", "stop": "speech:0.6:w", "stop_timeout": 1.7203}
CONFIGS = [
    {**SPEECH, "empty": {}},
    {**SPEECH, "empty": {"interrupted_prompt": "cut", "idle_prompt": "idle", "max_consecutive_recoveries": 2},
     "mutes": ["always"], "announce": True, "idle": 1.2303},
    {"start": "vad:q,trans", "stop": "speech:0.4:n", "stop_timeout": 1.7203, "empty": {}, "mutes": ["call"], "waiting": 2.1101},
    {"start": "ext", "stop": "ext:0.5:w", "stop_timeout": 2.4401, "empty": {}, "proposes": True, "mutes": ["first"]},
    {**SPEECH, "expressive": True, "empty": {}, "messages": [{"role": "system", "content": "Be brief."}]},
    {"start": "ext", "stop": "eager:0.9:n", "stop_timeout": 1.7203, "proposes": True, "announce": True},
    {**SPEECH, "hears": "realtime", "realtime": None, "empty": {}},
    {**SPEECH, "hears": "realtime", "realtime": True, "empty": {}},
    {**SPEECH, "hears": "audio_input", "realtime": None},
    {"start": "ext", "stop": "ext:0.5:w", "stop_timeout": 2.4401, "hears": "realtime", "recommends": "external",
     "realtime": None, "expressive": True},
    {"hears": "realtime", "recommends": "external", "realtime": None, "empty": {}, "stop_timeout": 1.7203},
    {"hears": "audio_input", "recommends": "eager", "realtime": False, "empty": {}, "stop_timeout": 1.7203},
    {**SPEECH, "summarize_at": 6, "empty": {}, "mutes": ["until"]},
    {"start": "vad,trans", "stop": "speech:0.4:n,llm:1.2303:2.5101", "stop_timeout": 4.7203, "completes": True, "empty": {}},
    {"start": "ext", "stop": "eager:3.1:n,llm:1.2303:2.5101", "stop_timeout": 4.7203, "proposes": True, "completes": True},
]


def play(rng, config, count):
    talk = Conversation(rng, config)
    steps, now = [], 0
    if not config.get("start"):
        # Without the STT service's latency, the default analyzer's strategy ends a turn as soon as it starts.
        steps.append((1, "head", [["STTMetadataFrame", {"service_name": "stt", "ttfs_p99_latency": 0.35}]]))
    if config.get("hears"):
        steps.append((3, *talk.metadata()))
    residues = [r for r in range(4, 50)]
    rng.shuffle(residues)
    for residue in residues[:count]:
        now = (now // 50 + rng.choice([1, 1, 2, 4, 9, 14, 30])) * 50 + residue
        steps.append((now, *talk.step()))
    if rng.random() < 0.3:
        steps.append((now + 47, "head", [[rng.choice(["EndFrame", "CancelFrame", "InterruptionFrame"]), {}]]))
    return run_virtual(lambda loop: run_case(loop, config, steps, tail_s=8))


def main():
    cases = int(sys.argv[1]) if len(sys.argv) > 1 else 2
    rng = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 7)
    for _ in range(cases):
        for config in CONFIGS:
            print("\n".join(play(rng, config, 24)))
    if ERRORS:
        print("".join(ERRORS), file=sys.stderr)


if __name__ == "__main__":
    main()
