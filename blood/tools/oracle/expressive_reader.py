"""Record upstream's PerceptionReader under virtual time, for expressive/reader_recorded_tests.blood.

Run with the Python that has upstream installed:
    python expressive_reader.py [count] [seed]
Writes testdata/expressive/reader.json: random calls, with everything the reader asks and pushes.
"""

import asyncio
import json
import random
import sys
from itertools import groupby
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from loguru import logger

import pipecat.frames.frames as F
from pipecat.classifiers.base_classifier import (
    BaseClassifier,
    ChoiceQuestion,
    ChoiceResult,
    ClassifierError,
    ScoreQuestion,
    ScoreResult,
    YesNoQuestion,
    YesNoResult,
)
from pipecat.clocks.system_clock import SystemClock
from pipecat.expressive.perception import (
    PerceptionCapabilities,
    PerceptionSignal,
    PerceptionTerm,
    format_perception,
)
from pipecat.expressive.processors import perception_reader
from pipecat.expressive.processors.perception_reader import (
    PerceptionQuestion,
    PerceptionReader,
    PerceptionSource,
)
from pipecat.processors.frame_processor import FrameDirection, FrameProcessorSetup
from pipecat.utils.asyncio.task_manager import TaskManager

COUNT = int(sys.argv[1]) if len(sys.argv) > 1 else 45
SEED = int(sys.argv[2]) if len(sys.argv) > 2 else 1
OUT = Path(__file__).resolve().parents[2] / "testdata" / "expressive"
DOWN, UP = FrameDirection.DOWNSTREAM, FrameDirection.UPSTREAM
RATE = 100

logger.remove()


class VirtualLoop(asyncio.SelectorEventLoop):
    """A loop whose clock jumps to the next timer instead of waiting for it."""

    def __init__(self):
        super().__init__()
        self.now = 1000.0
        poll = self._selector.select

        def select(timeout=None):
            if timeout:
                self.now += timeout
            return poll(0)

        self._selector.select = select

    def time(self):
        return self.now


def runs(audio: bytes) -> str:
    return " ".join(f"{value}x{len(list(same))}" for value, same in groupby(audio))


class Fake(BaseClassifier):
    """Answers each request after its own delay, with a number of its own, or fails."""

    def __init__(self, index, spec, log):
        super().__init__(name=f"c{index}")
        self.index, self.spec, self.log, self.calls = index, spec, log, 0

    async def setup(self, task_manager):
        await super().setup(task_manager)
        await asyncio.sleep(self.spec["setup_ms"] / 1000)
        if self.spec["setup_fails"]:
            raise ClassifierError("no model")

    supports_audio = property(lambda self: self.spec["hears"])
    min_audio_secs = property(lambda self: self.spec["min"])
    max_audio_secs = property(lambda self: self.spec["max"])
    preferred_audio_secs = property(lambda self: self.spec["preferred"])

    async def _ask(self, state, questions, inputs=()):
        call, self.calls = self.calls, self.calls + 1
        clip = runs(inputs[0].audio) if inputs else ""
        self.log("ask", f"{self.index} {state.get('assistant')}/{state.get('user')} {clip}".strip())
        delays = self.spec["delays"]
        delay = delays[call % len(delays)]
        await asyncio.sleep(abs(delay) / 1000)
        if delay < 0:
            raise ClassifierError(f"down {call}")
        results = {}
        for name, question in questions.items():
            p = (call * 37 + self.index * 11) % 100 / 100
            if isinstance(question, ChoiceQuestion):
                results[name] = ChoiceResult(choice="a", probabilities={"a": p, "b": 0.5, "c": 1 - p}, confidence=1)
            elif isinstance(question, ScoreQuestion):
                results[name] = ScoreResult(score=p * 3, levels=[], confidence=1)
            else:
                results[name] = YesNoResult(probability=p)
        return results, None


QUESTIONS = {
    "choice": ChoiceQuestion(instructions="Which?", options={"a": None, "b": None, "c": None}),
    "yes": YesNoQuestion(instructions="Is it?"),
    "score": ScoreQuestion(instructions="How much?", levels=["low", "high"]),
}


def reading(frame):
    return format_perception(frame.perception) if frame.perception else "-"


def shown(frame):
    name = type(frame).__name__
    if isinstance(frame, F.TranscriptionFrame):
        return f"{name} {frame.text} {'final' if frame.finalized else 'more'} {reading(frame)}"
    if isinstance(frame, F.PerceptionFrame):
        return f"{name} {reading(frame)}"
    if isinstance(frame, F.PerceptionMetadataFrame):
        terms = [f"{t.name}:{t.description}:{','.join(t.labels)}" for t in frame.perception.signals]
        return f"{name} {'; '.join(terms)}"
    if isinstance(frame, F.STTMetadataFrame):
        return f"{name} {frame.ttfs_p99_latency:.3f}"
    if isinstance(frame, F.ErrorFrame):
        return f"{name} {frame.error.split(': ', 1)[1]}"
    return name


def source_spec(r, index, hears):
    kinds = r.sample(list(QUESTIONS), r.randint(1, 2))
    low = r.choice([0.0, 0.3, 1.0])
    spec = {
        "hears": hears, "min": low, "max": r.choice([None, None, 1.5, 4.0]) if hears else None,
        "preferred": r.choice([low, 2.0, 1.25]) if hears else low,
        "timeout": r.choice([None, None, 0.11013, 0.70017, 2.50019]),
        "delays": [r.choice([1, 1, 1, 1, -1]) * (r.choice([0, 13, 90, 400, 1700]) + r.randint(1, 60) + 0.37) for _ in range(r.randint(1, 5))],
        "setup_ms": r.choice([0, 0, 250]), "setup_fails": r.random() < 0.06,
        "questions": [
            {"name": f"s{index}{kind}", "kind": kind, "description": r.choice(["", "How."]), "max_labels": r.choice([1, 2, 2, 5])}
            for kind in kinds
        ],
    }  # fmt: skip
    if r.random() < 0.1:
        spec["questions"][0]["name"] = "tone"
    return spec


async def call(seed):
    r = random.Random(seed)
    ears = r.choice([[False], [True], [False, True], [True, False, True], [True, True], [False, False]])
    specs = [source_spec(r, i, hears) for i, hears in enumerate(ears)]
    if sum(q["name"] == "tone" for s in specs for q in s["questions"]) > 1:
        specs[-1]["questions"][0]["name"] = "other"
    if sum(q["name"] == "tone" for s in specs for q in s["questions"]) > 1:
        specs[0]["questions"][0]["name"] = "another"
    replace = r.random() < 0.2
    entries, base = [], asyncio.get_running_loop().time()

    def log(kind, text):
        ms = round((asyncio.get_running_loop().time() - base) * 1000, 3)
        entries.append((ms, kind, text))

    sources = [
        PerceptionSource(
            classifier=Fake(i, s, log),
            questions={q["name"]: PerceptionQuestion(question=QUESTIONS[q["kind"]], description=q["description"], max_labels=q["max_labels"]) for q in s["questions"]},
            timeout=s["timeout"],
        )
        for i, s in enumerate(specs)
    ]  # fmt: skip
    reader = PerceptionReader(sources=sources, replace_perception=replace, name="PerceptionReader")

    async def push(frame, direction=DOWN):
        log("down" if direction is DOWN else "up", shown(frame))

    reader.push_frame = push

    async def _skip(*args, **kwargs):
        pass

    worker = SimpleNamespace(app_resources=None, turn_tracking_observer=None)
    await reader.setup(FrameProcessorSetup(clock=SystemClock(), task_manager=TaskManager(), pipeline_worker=worker, audio_in_sample_rate=RATE))
    await reader.queue_frame(F.StartFrame(audio_in_sample_rate=RATE), DOWN)
    steps, speaking, value = [], False, 0
    for _ in range(r.randint(8, 34)):
        wait = r.choice([1, 7, 40, 150, 600, 2200]) + r.randint(0, 9)
        kind = r.choices(
            ["vad", "audio", "text", "interrupt", "mute", "unmute", "bot", "reply", "stt", "declared", "interim", "blank"],
            [8, 9, 6, 1.5, 0.5, 0.7, 1, 1.5, 0.6, 0.4, 0.5, 0.3],
        )[0]  # fmt: skip
        step = {"wait": wait, "kind": kind, "text": "", "n": 0.0, "read": ""}
        await asyncio.sleep(wait / 1000)
        if kind == "vad":
            speaking = not speaking
            step["kind"] = "start" if speaking else "stop"
            step["n"] = 0.0 if speaking else r.choice([0.0, 0.05041, 0.2003, 0.8007])
            frame = F.VADUserStartedSpeakingFrame() if speaking else F.VADUserStoppedSpeakingFrame(stop_secs=step["n"])
        elif kind == "audio":
            value, step["n"] = value % 250 + 1, float(r.choice([5, 40, 100, 180, 400]))
            step["text"] = str(value)
            frame = F.InputAudioRawFrame(audio=bytes([value]) * int(step["n"]) * 2, sample_rate=RATE, num_channels=1)
        elif kind == "text":
            step["text"], step["n"] = f"w{len(steps)}", float(r.random() < 0.4)
            frame = F.TranscriptionFrame(text=step["text"], user_id="", timestamp="", finalized=bool(step["n"]))
            if r.random() < 0.3:
                step["read"] = r.choice(["rate", "tone"])
                own = PerceptionSignal("rate", value=2.5) if step["read"] == "rate" else PerceptionSignal("tone", labels=[("b", 0.6), ("z", 0.4)])
                frame.perception = [own]
        elif kind == "reply":
            step["text"] = f"b{len(steps)}"
            frame = F.LLMContextAssistantTurnFrame(text=step["text"], timestamp="")
        elif kind == "stt":
            step["n"] = r.choice([0.0, 0.10023, 0.60029])
            frame = F.STTMetadataFrame(service_name="stt", ttfs_p99_latency=step["n"])
        elif kind == "declared":
            step["text"] = r.choice(["rate", "tone"])
            frame = F.PerceptionMetadataFrame(service_name="stt", perception=PerceptionCapabilities([PerceptionTerm(step["text"], "Before.", labels=["z"])]))
        elif kind == "interim":
            frame = F.InterimTranscriptionFrame(text="i", user_id="", timestamp="")
        elif kind == "blank":
            step["text"] = " "
            frame = F.TranscriptionFrame(text=" ", user_id="", timestamp="")
        else:
            frame = {
                "interrupt": F.InterruptionFrame, "mute": F.UserMuteStartedFrame,
                "unmute": F.UserMuteStoppedFrame, "bot": F.BotStoppedSpeakingFrame,
            }[kind]()  # fmt: skip
        steps.append(step)
        await reader.queue_frame(frame, DOWN)
    end = r.choice(["end", "end", "cancel", "settle"])
    steps.append({"wait": 3, "kind": end, "text": "", "n": 0.0, "read": ""})
    await asyncio.sleep(0.003)
    if end != "settle":
        await reader.queue_frame(F.EndFrame() if end == "end" else F.CancelFrame(), DOWN)
    # A reading that comes after the end of a pipeline goes nowhere: upstream has cleaned up by then.
    for _ in range(300):
        if any(text in ("EndFrame", "CancelFrame") for _, _, text in entries):
            break
        await asyncio.sleep(0.05)
    ended = next((i for i, e in enumerate(entries) if e[2] in ("EndFrame", "CancelFrame")), len(entries))
    kept = entries[: ended + 1]
    await reader.cleanup()
    return {
        "sources": specs, "replace": replace, "steps": steps, "usable": reader.is_usable,
        "log": [f"{int(ms)} {kind} {text}" for ms, kind, text in kept if not text.startswith("InputAudio")],
    }  # fmt: skip


def main():
    calls = []
    for i in range(COUNT):
        loop = VirtualLoop()
        clock = SimpleNamespace(monotonic=loop.time)
        with patch.object(perception_reader, "time", clock):
            calls.append(loop.run_until_complete(call(SEED * 1_000_003 + i)))
        loop.close()
    path = OUT / "reader.json"
    path.write_text(json.dumps(calls, separators=(",", ":")) + "\n")
    print(path.stat().st_size)


main()
