"""Record how upstream's UserTurnController runs scripted and random scenarios.

Run from blood/: python tools/oracle/turns_controller.py > testdata/turns/controller.txt

The output has a `case|start|stop|start_mode|stop_mode|timeout` line per case, then a `>ms|op|arg` line per
step and a `<ms|event` line per event, times in ms since the case started.
"""

import asyncio
import random
import sys

from turns_lib import ERRORS, run_virtual, settle

import pipecat.frames.frames as f
from pipecat.audio.turn.base_turn_analyzer import BaseTurnAnalyzer, EndOfTurnState
from pipecat.classifiers.base_classifier import BaseClassifier, ChoiceResult, ClassifierError
from pipecat.clocks.system_clock import SystemClock
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.frame_processor import FrameProcessorSetup
from pipecat.turns import user_start as us
from pipecat.turns import user_stop as up
from pipecat.turns.user_turn_completion import UserTurnCompletionConfig
from pipecat.turns.user_turn_controller import UserTurnController
from pipecat.turns.user_turn_strategies import (
    StrategyMode,
    UserTurnStrategies,
    UserTurnStrategiesParams,
)
from pipecat.utils.asyncio.task_manager import TaskManager, TaskManagerParams


class ScriptedAnalyzer(BaseTurnAnalyzer):
    """Audio's first byte scripts the verdicts: 1 ends the turn, 2 and 3 set the next analysis."""

    def __init__(self):
        super().__init__()
        self.verdict = EndOfTurnState.INCOMPLETE

    @property
    def speech_triggered(self):
        return False

    @property
    def params(self):
        return None

    def append_audio(self, buffer, is_speech):
        if buffer[0] in (2, 3):
            self.verdict = EndOfTurnState.COMPLETE if buffer[0] == 2 else EndOfTurnState.INCOMPLETE
        return EndOfTurnState.COMPLETE if buffer[0] == 1 else EndOfTurnState.INCOMPLETE

    async def analyze_end_of_turn(self):
        return self.verdict, None

    def clear(self):
        self.verdict = EndOfTurnState.INCOMPLETE


class ScriptedClassifier(BaseClassifier):
    """Answers when the scenario says so."""

    def __init__(self, log, unlog):
        super().__init__()
        self.log = log
        self.unlog = unlog
        self.pending = None

    async def choice(self, state, questions, **kwargs):
        line = self.log(f"classify {state['user']}")
        asked = asyncio.get_event_loop().time()
        self.pending = asyncio.get_event_loop().create_future()
        try:
            answer = await self.pending
        except asyncio.CancelledError:
            # Whether the task got to ask before it was cancelled is up to the event loop.
            if asyncio.get_event_loop().time() == asked:
                self.unlog(line)
            raise
        finally:
            self.pending = None
        if answer == "fail":
            raise ClassifierError("scripted")
        return {"turn": ChoiceResult(choice=answer, probabilities={answer: 1.0}, confidence=1.0)}

    def answer(self, choice):
        if self.pending and not self.pending.done():
            self.pending.set_result(choice)

    async def _run(self, *args, **kwargs):
        raise NotImplementedError


ScriptedClassifier.__abstractmethods__ = frozenset()


def make_start(spec):
    kind, *args = spec.split(":")
    if kind == "vad":
        return us.VADUserTurnStartStrategy(enable_interruptions=args != ["q"])
    if kind == "trans":
        return us.TranscriptionUserTurnStartStrategy(use_interim=args != ["f"])
    if kind == "ext":
        return us.ExternalUserTurnStartStrategy()
    if kind == "min":
        return us.MinWordsUserTurnStartStrategy(min_words=int(args[0]), use_interim=args[1] == "i")
    if kind == "wake":
        return us.WakePhraseUserTurnStartStrategy(
            phrases=["hey pipecat", "ok, bot!"], timeout=float(args[0]), single_activation=args[1] == "1"
        )
    raise ValueError(spec)


def make_stop(spec, classifier):
    kind, *a = spec.split(":")
    if kind == "speech":
        return up.SpeechTimeoutUserTurnStopStrategy(
            user_speech_timeout=float(a[0]), wait_for_transcript=a[1] == "w"
        )
    if kind == "turn":
        return up.TurnAnalyzerUserTurnStopStrategy(
            turn_analyzer=ScriptedAnalyzer(), wait_for_transcript=a[0] == "w"
        )
    if kind == "ext":
        return up.ExternalUserTurnStopStrategy(timeout=float(a[0]), wait_for_transcript=a[1] == "w")
    if kind == "eager":
        return up.EagerUserTurnStopStrategy(
            speculation_timeout=float(a[0]),
            match_policy=up.ExactMatch() if a[1] == "x" else None,
        )
    if kind == "cls":
        return up.ClassifierUserTurnStopStrategy(
            classifier=classifier,
            short_timeout=float(a[0]),
            long_timeout=float(a[1]),
            classification_timeout=float(a[2]),
        )
    if kind == "llm":
        return up.LLMTurnCompletionUserTurnStopStrategy(
            config=UserTurnCompletionConfig(
                incomplete_short_timeout=float(a[0]), incomplete_long_timeout=float(a[1])
            )
        )
    if kind == "extc":
        return up.ExternalUserTurnCompletionStopStrategy()
    raise ValueError(spec)


class Host:
    """Plays the user aggregator: it answers inferences with context frames."""

    def __init__(self, loop, config):
        self.loop = loop
        self.lines = []
        start, stop, start_mode, stop_mode, timeout = config
        self.classifier = ScriptedClassifier(self.log, self.unlog)
        self.c = UserTurnController(
            user_turn_strategies=self.strategies(start, stop),
            user_turn_strategies_params=UserTurnStrategiesParams(
                start_mode=StrategyMode(start_mode), stop_mode=StrategyMode(stop_mode)
            ),
            user_turn_stop_timeout=float(timeout),
        )
        for event in (
            "user_turn_started",
            "user_turn_inference_triggered",
            "user_turn_stopped",
            "user_turn_resumed",
            "user_turn_stop_timeout",
            "user_turn_speculation_cancelled",
            "reset_aggregation",
            "push_frame",
            "broadcast_frame",
        ):
            self.c.add_event_handler("on_" + event, getattr(self, event))
        self.unanswered = False
        self.context_id = None

    def strategies(self, start, stop):
        starts = [make_start(s) for s in start.split(",")]
        # The controller runs its strategies' handlers inline, but these events have none.
        for s in starts:
            for event in ("on_wake_phrase_detected", "on_wake_phrase_timeout"):
                if event in s._event_handlers:
                    s._event_handlers[event].is_sync = True
                    s.add_event_handler(event, self.wake)
        return UserTurnStrategies(
            start=starts, stop=[make_stop(s, self.classifier) for s in stop.split(",")]
        )

    def log(self, text):
        line = f"<{round(self.loop.now * 1000)}|{text}"
        self.lines.append(line)
        return line

    def unlog(self, line):
        del self.lines[len(self.lines) - 1 - self.lines[::-1].index(line)]

    async def wake(self, strategy, *phrase):
        self.log(f"wake {phrase[0]}" if phrase else "sleep")
        # The strategy reports a phrase from a task, which may run before or after its decision takes
        # effect. Record it where the strategy started the task.
        if phrase:
            line = self.lines.pop()
            step = max(i for i, x in enumerate(self.lines) if x.startswith(">"))
            self.lines.insert(step + 1, line)

    async def context(self, speculation):
        frame = f.LLMContextFrame(context=LLMContext([]), speculation=speculation)
        self.context_id = frame.id
        await self.c.process_frame(frame)

    async def user_turn_started(self, _, strategy, params):
        flags = f"{int(params.enable_interruptions)}{int(params.enable_user_speaking_frames)}"
        self.log(f"started {type(strategy).__name__} {flags}")

    async def user_turn_inference_triggered(self, _, strategy, speculation):
        what = f" [{speculation.text}]" if speculation else ""
        self.log(f"inference {type(strategy).__name__}{what}")
        if speculation:
            await self.context(True)
        elif self.unanswered:
            self.unanswered = False
            await self.context(False)

    async def user_turn_stopped(self, _, strategy, params):
        name = type(strategy).__name__ if strategy else "-"
        flags = f"{int(params.enable_user_speaking_frames)}{int(params.confirms_speculation)}"
        self.log(f"stopped {name} {flags}")
        if self.unanswered and not params.confirms_speculation:
            await self.context(False)
        self.unanswered = False

    async def user_turn_resumed(self, _, params):
        self.log(f"resumed {int(params.enable_interruptions)}{int(params.inference_triggered)}")

    async def user_turn_stop_timeout(self, _):
        self.log("timeout")

    async def user_turn_speculation_cancelled(self, _):
        self.log("cancelled")

    async def reset_aggregation(self, _, strategy):
        self.log(f"reset {type(strategy).__name__}")

    async def push_frame(self, _, frame, direction=None):
        detail = ""
        if isinstance(frame, f.LLMMessagesAppendFrame):
            detail = " " + frame.messages[0]["content"][:21]
        self.log(f"push {type(frame).__name__}{detail}")

    async def broadcast_frame(self, _, cls, **kwargs):
        self.log(f"broadcast {cls.__name__}")

    async def step(self, op, arg):
        if op == "answer":
            self.classifier.answer(arg)
            return
        if op == "update":
            start, stop = arg.split(";")
            await self.c.update_strategies(self.strategies(start, stop))
            return
        if op == "end":
            await self.c.stop()
            return
        if op in ("tr", "trf", "trs") and arg.strip():
            self.unanswered = True
        for frame in self.frames(op, arg):
            await self.c.process_frame(frame)

    def frames(self, op, arg):
        wall = 1000.0 + self.loop.now
        if op == "mark":
            kind, right = arg.split(",")
            id = self.context_id if right == "1" else -1
            out = [f.UserTurnCompletionFrame(kind=None if kind == "none" else kind, context_frame_id=id)]
            return out + ([f.UserTurnInferenceCompletedFrame()] if kind == "complete" else [])
        if op in ("tr", "trf", "trs"):
            t = f.TranscriptionFrame(arg, "u", "t", finalized=op == "trf")
            t.includes_inter_frame_spaces = op == "trs"
            return [t]
        if op == "vadlate":
            # A stop that reaches the controller some time after VAD made it.
            secs, late = map(float, arg.split(","))
            return [f.VADUserStoppedSpeakingFrame(stop_secs=secs, timestamp=wall - late)]
        return [
            {
                "vad+": lambda: f.VADUserStartedSpeakingFrame(start_secs=0.2, timestamp=wall),
                "vad-": lambda: f.VADUserStoppedSpeakingFrame(stop_secs=float(arg), timestamp=wall),
                "tri": lambda: f.InterimTranscriptionFrame(arg, "u", "t"),
                "fin": f.TranscriptionFinalizedFrame,
                "eager": lambda: f.EagerTranscriptionFrame(arg, "u", "t"),
                "cancel": f.UserTurnResponseCancelFrame,
                "prop+": f.ProposedUserStartedSpeakingFrame,
                "prop-": f.ProposedUserStoppedSpeakingFrame,
                "user+": f.UserStartedSpeakingFrame,
                "user-": f.UserStoppedSpeakingFrame,
                "userspk": f.UserSpeakingFrame,
                "bot+": f.BotStartedSpeakingFrame,
                "bot-": f.BotStoppedSpeakingFrame,
                "botspk": f.BotSpeakingFrame,
                "audio": lambda: f.InputAudioRawFrame(bytes([int(arg), 0]), 16000, 1),
                "uaudio": lambda: f.UserAudioRawFrame(bytes([int(arg), 0]), 16000, 1, user_id="u"),
                "eagercancel": f.EagerEndOfTurnCancelFrame,
                "stt": lambda: f.STTMetadataFrame(service_name="s", ttfs_p99_latency=float(arg)),
                "start": lambda: f.StartFrame(),
            }[op]()
        ]


async def run_case(loop, config, steps):
    host = Host(loop, config)
    manager = TaskManager()
    manager.setup(TaskManagerParams(loop=loop))
    await host.c.setup(
        FrameProcessorSetup(clock=SystemClock(), task_manager=manager, pipeline_worker=None)
    )
    await host.c.start()
    await settle()
    for at, op, arg in steps:
        await asyncio.sleep(at / 1000 - loop.now)
        host.lines.append(f">{at}|{op}|{arg}")
        await host.step(op, arg)
        await settle()
    await asyncio.sleep(40)
    await host.c.cleanup()
    return host.lines


TEXTS = ["hello", "Hello there.", "hey pipecat", "Hey, Pipecat what's up", "one two three four", "你好吗", "", "it's", "OK bot"]
PAIRS = [("hello there", "Hello there."), ("its fine", "It's fine!"), ("hello", "goodbye"), ("two parts here", "two parts here")]


# Typical runs of steps, so that random scenarios often get past a turn's first step.
RUNS = {
    "vad": [["vad+", "tr", "vad-"], ["vad+", "vad-", "trf"], ["vad+", "tri", "vad-", "tr", "fin"], ["tr", "trf"]],
    "prop+": [["prop+", "tri", "trf", "prop-"], ["prop+", "tr", "prop-", "tr"]],
    "eager": [["prop+", "eager=", "commit=", "prop-"], ["prop+", "eager=", "commit", "prop-"], ["prop+", "eager=", "prop-", "commit="]],
    "mark": [["mark"], ["trf", "mark"]],
    "answer": [["answer"], ["trf", "answer"]],
}


def random_steps(rng, ops, count):
    """Random steps. Each falls on its own residue modulo 50 ms, so timers never tie with another step's."""
    residues = rng.sample(range(1, 50), count)
    steps, now, speaking, queue, pair = [], 0, False, [], PAIRS[0]
    for residue in residues:
        gap = rng.choice([1, 1, 3, 8] if queue else [1, 1, 3, 8, 14, 30, 120])
        now = (now // 50 + gap) * 50 + residue
        if not queue and rng.random() < 0.5:
            for key in rng.sample(sorted(RUNS), len(RUNS)):
                if key in ops:
                    queue = list(rng.choice(RUNS[key]))
                    break
        op = queue.pop(0) if queue else rng.choice(ops)
        arg = ""
        if op in ("vad+", "vad-"):
            speaking = op == "vad+"
            arg = "" if speaking else "0.2"
        elif op == "eager=":
            pair = rng.choice(PAIRS)
            op, arg = "eager", pair[0]
        elif op == "commit=":
            op, arg = rng.choice(["tr", "trf"]), pair[1]
        elif op == "vad":
            op, speaking = ("vad-" if speaking else "vad+"), not speaking
            arg = rng.choice(["0.2", "0.2", "0.4"]) if op == "vad-" else ""
        elif op in ("tr", "trf", "trs", "tri"):
            arg = rng.choice(TEXTS)
        elif op == "eager":
            arg = rng.choice(PAIRS)[0]
        elif op == "commit":
            op, arg = rng.choice(["tr", "trf"]), rng.choice(PAIRS)[1]
        elif op == "audio":
            arg = rng.choice(["0", "1", "2", "2", "3"])
        elif op == "stt":
            arg = rng.choice(["0.35", "1.2", "0.1"])
        elif op == "mark":
            arg = rng.choice(["complete", "complete", "short", "long", "none"]) + rng.choice([",1", ",1", ",1", ",0"])
        elif op == "answer":
            arg = rng.choice(["complete", "short", "short", "long", "fail"])
        steps.append((now, op, arg))
    return steps


VAD = ["vad", "vad", "vad", "tr", "trf", "tri", "fin", "stt"]
CONFIGS = [
    # start, stop, extra ops
    (["vad,trans", "trans:f", "vad:q", "min:3:i,vad", "min:2:f"], ["speech:0.6:w", "speech:0.7:n"], VAD + ["bot+", "bot-"]),
    (["vad,trans"], ["turn:w", "turn:n", "turn:w,speech:0.6:w"], VAD + ["audio", "audio", "start"]),
    (["wake:3.4:0,vad,trans", "wake:2.6:1,vad", "wake:3.4:0"], ["speech:0.6:w"], VAD + ["userspk", "botspk", "tr"]),
    (["ext", "ext,trans"], ["ext:0.5:w", "ext:0.5:n"], ["prop+", "prop-", "prop-", "tr", "trf", "tri", "fin", "user+", "user-", "vad"]),
    (["ext"], ["eager:3.7:n", "eager:2.2:x", "eager:3.7:n,llm:2.1:3.3"], ["prop+", "prop-", "prop-", "eager", "eager", "commit", "commit", "cancel", "mark", "mark", "fin", "vad"]),
    (["vad,trans"], ["speech:0.6:w,llm:2.1:3.3", "turn:w,llm:1.3:6.1", "speech:0.6:w,extc", "llm:2.1:3.3"], VAD + ["mark", "mark", "mark", "cancel", "audio", "start"]),
    (["vad,trans"], ["cls:2.1:3.3:0.9", "speech:0.6:w,cls:2.1:6.2:0.9", "turn:w,cls:2.1:3.3:0.9"], VAD + ["answer", "answer", "answer", "audio"]),
    (["vad,trans", "ext,vad"], ["cls:2.1:3.3:0.9,llm:1.7:2.7", "ext:0.5:w,cls:2.1:3.3:0.9", "eager:3.7:n,cls:2.1:3.3:0.9,llm:1.7:2.7"], VAD + ["answer", "mark", "mark", "prop+", "prop-", "eager", "commit", "cancel"]),
]


def main():
    rng = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 20260)
    count = int(sys.argv[1]) if len(sys.argv) > 1 else 3
    out = []
    for starts, stops, ops in CONFIGS:
        for start in starts:
            for stop in stops:
                for start_mode in ("first", "all") if "," in start else ("first",):
                    for stop_mode in ("all", "first") if "," in stop else ("all",):
                        for _ in range(count):
                            config = (start, stop, start_mode, stop_mode, rng.choice(["4.25", "1.55"]))
                            steps = [(0, "stt", rng.choice(["0.35", "1.2"]))] + random_steps(rng, ops, 24)
                            out.append("case|" + "|".join(config))
                            out += run_virtual(lambda loop: run_case(loop, config, steps))
    if ERRORS:
        sys.exit("".join(ERRORS))
    print("\n".join(out))


if __name__ == "__main__":
    main()
