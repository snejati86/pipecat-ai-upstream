"""Record upstream's small processors under virtual time and odd input, for
pipecat/processors/oracle_timed_tests.blood.

Run with a Python that has upstream Pipecat installed, from the blood/ directory:

    python tools/oracle/processors_timed.py
"""

import asyncio
import json
import random
import struct
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pipecat.frames.frames as F
from pipecat.audio.dtmf.types import KeypadEntry
from pipecat.audio.recording.base_recording_storage import BaseRecordingStorage
from pipecat.clocks.system_clock import SystemClock
from pipecat.observers.turn_tracking_observer import TurnTrackingObserver
from pipecat.processors.aggregators.dtmf_aggregator import DTMFAggregator
from pipecat.processors.audio.audio_buffer_processor import AudioBufferProcessor
from pipecat.processors.frame_processor import FrameDirection, FrameProcessorSetup
from pipecat.processors.idle_frame_processor import IdleFrameProcessor
from pipecat.utils.asyncio.task_manager import TaskManager
from pipecat.utils.errors import ErrorCategory
from pipecat.utils.string import compile_phrase_pattern, match_endofsentence

OUT = Path(__file__).resolve().parents[2] / "testdata" / "processors"
DOWN = FrameDirection.DOWNSTREAM


class VirtualLoop(asyncio.SelectorEventLoop):
    """A loop whose clock jumps to the next timer instead of waiting for it."""

    def __init__(self):
        super().__init__()
        self.now = 0.0
        poll = self._selector.select

        def select(timeout=None):
            if timeout:
                self.now += timeout
            return poll(0)

        self._selector.select = select

    def time(self):
        return self.now


async def started(p, worker=None):
    """Set `p` up, and return the list its pushed frames go to."""
    pushed = []

    async def push(frame, direction=DOWN):
        pushed.append((direction, frame))

    p.push_frame = push
    worker = worker or SimpleNamespace(app_resources=None, turn_tracking_observer=None)
    await p.setup(FrameProcessorSetup(clock=SystemClock(), task_manager=TaskManager(), pipeline_worker=worker))
    await p.process_frame(F.StartFrame(), DOWN)
    await asyncio.sleep(0.001)
    pushed.clear()
    return pushed


def shown(pushed):
    """Class and text of the frames pushed each way."""
    down = [f"{type(f).__name__}:{getattr(f, 'text', '')}" for d, f in pushed if d is DOWN]
    up = [type(f).__name__ for d, f in pushed if d is not DOWN]
    return {"down": " ".join(down), "up": " ".join(up)}


async def dtmf(seed: int):
    """Random keys and pauses; keys also come after the end of the pipeline."""
    rng = random.Random(seed)
    p = DTMFAggregator(timeout=0.5)
    pushed = await started(p)
    steps = []
    plan = [rng.choice("0123*#") if rng.random() < 0.8 else "text" for _ in range(40)] + ["end", "7", "8", "end"]
    for key in plan:
        wait = rng.choice([3, 101, 307, 499, 701, 2003])
        await asyncio.sleep(wait / 1000)
        if key == "text":
            frame = F.TextFrame("t")
        elif key == "end":
            frame = F.EndFrame()
        else:
            frame = F.InputDTMFFrame(button=KeypadEntry(key))
        await p.process_frame(frame, DOWN)
        steps.append({"wait": wait, "key": key, **shown(pushed)})
        pushed.clear()
    await p.cleanup()
    return steps


async def idle(seed: int):
    """How often the callback runs in each pause between random frames."""
    rng = random.Random(seed)
    types = [F.TranscriptionFrame, F.UserStartedSpeakingFrame] if seed % 2 else None
    calls = []

    async def on_idle(_):
        calls.append(1)

    p = IdleFrameProcessor(callback=on_idle, timeout=0.5, types=types)
    await started(p)
    steps = []
    for _ in range(40):
        wait = rng.choice([3, 101, 307, 499, 701, 2003])
        await asyncio.sleep(wait / 1000)
        kind = rng.choice(["text", "transcription", "user on"])
        frame = {
            "text": F.TextFrame("t"),
            "transcription": F.TranscriptionFrame(text="t", user_id="", timestamp=""),
            "user on": F.UserStartedSpeakingFrame(),
        }[kind]
        steps.append({"wait": wait, "kind": kind, "calls": len(calls)})
        calls.clear()
        await p.process_frame(frame, DOWN)
    await p.cleanup()
    return {"typed": bool(types), "steps": steps}


async def turns(seed: int):
    """Turn audio with upstream's own turn timeout of 2.5 seconds."""
    rng = random.Random(seed)
    observer = TurnTrackingObserver()
    p = AudioBufferProcessor(sample_rate=100, enable_turn_audio=True, auto_start_recording=True)
    events = []

    @p.event_handler("on_user_turn_audio")
    async def on_user(_, t):
        events.append(f"user {t.turn_number} {t.audio.hex()}")

    @p.event_handler("on_bot_turn_audio")
    async def on_bot(_, t):
        events.append(f"bot {t.turn_number} {t.audio.hex()}")

    worker = SimpleNamespace(app_resources=None, turn_tracking_observer=observer)
    await started(p, worker)
    await observer.setup(p.task_manager)
    await observer.on_push_frame(SimpleNamespace(frame=F.StartFrame(), timestamp=0))
    kinds = {
        "user on": F.UserStartedSpeakingFrame,
        "user off": F.UserStoppedSpeakingFrame,
        "bot on": F.BotStartedSpeakingFrame,
        "bot off": F.BotStoppedSpeakingFrame,
        "record": F.AudioBufferStartRecordingFrame,
        "stop": F.AudioBufferStopRecordingFrame,
        "end": F.EndFrame,
    }
    loop = asyncio.get_running_loop()
    steps = []
    plan = rng.choices([*list(kinds)[:4], "user", "bot", "record", "stop"], [4, 4, 4, 6, 6, 6, 1, 0.5], k=120)
    with patch("pipecat.processors.audio.audio_buffer_processor.time") as clock:
        clock.monotonic.side_effect = loop.time
        for kind in [*plan, "end"]:
            wait = rng.choice([3, 3, 11, 101, 701, 1409, 2003, 2609])
            await asyncio.sleep(wait / 1000)
            step = {"wait": wait, "kind": kind}
            if kind in ("user", "bot"):
                audio = struct.pack("<2h", rng.randint(-32768, 32767), rng.randint(-32768, 32767))
                cls = F.InputAudioRawFrame if kind == "user" else F.OutputAudioRawFrame
                frame = cls(audio=audio, sample_rate=100, num_channels=1)
                step["a"] = audio.hex()
            else:
                frame = kinds[kind]()
            await observer.on_push_frame(SimpleNamespace(frame=frame, timestamp=0))
            for _ in range(5):
                await asyncio.sleep(0)
            await p.process_frame(frame, DOWN)
            for _ in range(5):
                await asyncio.sleep(0)
            step["events"] = " ".join(events)
            events.clear()
            steps.append(step)
    await observer.cleanup()
    await p.cleanup()
    return steps


class Fake(BaseRecordingStorage):
    """Logs what it is asked, and fails the operations whose number is in `failing`."""

    def __init__(self, failing):
        super().__init__()
        self.failing, self.count, self.log = failing, 0, []

        @self.event_handler("on_recording_stored")
        async def on_stored(_, location):
            self.log.append(f"stored:{location}")

        @self.event_handler("on_recording_error")
        async def on_error(_, error):
            self.log.append(f"error:{error}")

    async def _do(self, what):
        self.count += 1
        self.log.append(what)
        if self.count in self.failing:
            raise RuntimeError(str(self.count))

    async def _start(self, sample_rate, num_channels):
        await self._do(f"start:{sample_rate}/{num_channels}")

    async def _write(self, audio):
        await self._do(f"write:{len(audio)}")

    async def _finish(self):
        await self._do("finish")
        return f"at{self.count}"

    async def _abort(self):
        self.log.append("abort")


async def storage(seed: int):
    """Random recordings with random failures; calls also come out of order."""
    rng = random.Random(seed)
    failing = [n for n in range(1, 60) if rng.random() < 0.2]
    s = Fake(failing)
    await s.setup(TaskManager())
    calls = rng.choices(["start", "write", "stop"], [2, 5, 2], k=50)
    sizes = [rng.randrange(0, 9) for _ in calls]
    for call, n in zip(calls, sizes):
        if call == "start":
            await s.start_recording(n, 1)
        elif call == "write":
            await s.write_audio(bytes(n))
        else:
            await s.stop_recording()
        await asyncio.sleep(0.01)
    await s.cleanup()
    return {"failing": failing, "calls": [f"{c} {n}" for c, n in zip(calls, sizes)], "log": " ".join(s.log)}


def phrases():
    """Phrases next to marks, circled letters and Turkish i, and random ones."""
    cases = [
        ("नमस्ते", "नमस्ते दुनिया"), ("नमस्ते", "नमस्तेक"), ("शुरू", "अब शुरू करो"), ("दुनिया", "नमस्ते दुनिया!"),
        ("istanbul", "İSTANBUL"), ("ılık", "ILIK ilik"), ("hi", "HI hı hİ"), ("İ", "i"),
        ("cafe\u0301", "cafe\u0301 now"), ("cafe", "cafe\u0301"), ("ⓐ", "x ⓐ y"), ("a", "aⓐ"),
        ("שלום", "שָׁלוֹם שלום"), ("k", "\u212a"), ("s", "ſ"), ("ok", "ok٣ ok"), ("m²", "5 m² x"), ("a.b", "axb a.b"),
    ]
    rng = random.Random(3)
    pieces = ["a", "A", "ı", "İ", "i", " ", "  ", "_", "-", "你", "ก", "े", "क", "ⓐ", "\u0301", "½", "\x1f", "ß", "ẞ", "Σ", "ς", "."]
    while len(cases) < 400:
        phrase = "".join(rng.choices(pieces, k=rng.randint(1, 3)))
        text = "".join(rng.choices(pieces, k=rng.randint(0, 3))) + rng.choice([phrase, phrase.upper(), phrase.lower()])
        text += "".join(rng.choices(pieces, k=rng.randint(0, 3)))
        if phrase.strip():
            cases.append((phrase, text))
    out = []
    for phrase, text in cases:
        m = compile_phrase_pattern(phrase).search(text)
        out.append({"phrase": phrase, "text": text, "at": None if m is None else len(text[: m.start()].encode())})
    return out


def paragraphs():
    """Whether random texts hold a sentence, leaving out marks that need upstream's language rules."""
    rng = random.Random(4)
    pieces = ["Hello", "Dr", "1", "\n", "\n\n", "\r\n", " ", "\t", "。", "؟", "।", "'", "*", "(", "你好", "，", "\xa0", "\x1f"]
    out = []
    for _ in range(400):
        text = "".join(rng.choices(pieces, k=rng.randint(1, 7))) + rng.choice(["", "", ".", "! "])
        out.append({"text": text, "ends": match_endofsentence(text) > 0})
    return out


def descriptions():
    """`str(frame)` for the classes and values `processors.py` leaves out."""
    audio = {"audio": b"\x00" * 11, "sample_rate": 8000, "num_channels": 1}
    image = {"image": b"", "size": (1, 2), "format": None}
    said = {"text": "[x]", "user_id": "", "timestamp": ""}
    speaker = F.TranscriptionSpeaker(label="A", number=3)
    message = {"c": "\x00\x7f\xa0\xad\\", "q": "'\"", "n": -5, "l": [], "d": {"x": [{}]}, "f": False}
    named = [
        (F.SpeechOutputAudioRawFrame(**audio), 999),
        (F.AssistantImageRawFrame(**image), 1000),
        (F.URLImageRawFrame(**image), 3_599_999_999_999),
        (F.UserImageRawFrame(user_id="", **image), 360_000_000_000_000),
        (F.TTSTextFrame("a", "word"), 59_999_999_999),
        (F.VisionTextFrame("v"), 0),
        (F.InputFileRawFrame(file="f", type="url", filename=None, format="pdf"), 1),
        (F.UserFileRawFrame(file="f", type="bytes", filename="n", format="pdf", user_id="u", text="t"), None),
        (F.AggregatedTextFrame("g", "sentence"), None),
        (F.EagerTranscriptionFrame(speaker=speaker, **said), None),
        (F.TranscriptionFrame(speaker=speaker, **said), None),
        (F.OutputTransportMessageUrgentFrame(message=message), None),
        (F.OutputTransportMessageFrame(message=["a", 1]), None),
        (F.FatalErrorFrame(error="e"), None),
        (F.ErrorFrame(error="e", category=ErrorCategory.CONTENT_FILTERED), None),
        (F.EndWorkerFrame(), None),
        (F.EndTaskFrame(reason="r"), None),
        (F.CancelWorkerFrame(reason="r"), None),
        (F.CancelTaskFrame(), None),
        (F.UserImageRequestFrame(user_id="u", append_to_context=False, video_source="cam"), None),
        (F.LLMThoughtEndFrame(), None),
        (F.LLMThoughtStartFrame(), 5),
        (F.PipelineFlushFrame(returning=True), None),
    ]
    out = []
    for frame, pts in named:
        frame.name = f"{type(frame).__name__}#7"
        frame.pts = pts
        if isinstance(frame, F.PipelineFlushFrame):
            frame.flush_id = 3
            frame.origin = "o"
        out.append(str(frame))
    return out


def run(coroutine):
    with asyncio.Runner(loop_factory=VirtualLoop) as runner:
        return runner.run(coroutine)


def save(name, value):
    (OUT / name).write_text(json.dumps(value, ensure_ascii=False, separators=(",", ":")) + "\n")


save("odd_descriptions.json", descriptions())
save("odd_phrases.json", phrases())
save("paragraphs.json", paragraphs())
save("dtmf.json", [run(dtmf(s)) for s in range(6)])
save("idle.json", [run(idle(s)) for s in range(6)])
save("turns.json", [run(turns(s)) for s in range(8)])
save("storage.json", [run(storage(s)) for s in range(20)])
