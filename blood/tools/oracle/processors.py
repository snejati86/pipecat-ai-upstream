"""Record what upstream's small processors do, for pipecat/processors/oracle_tests.blood.

Run with a Python that has upstream Pipecat installed, from the blood/ directory:

    python tools/oracle/processors.py
"""

import asyncio
import json
import random
import struct
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pipecat.frames.frames as F
from pipecat.clocks.system_clock import SystemClock
from pipecat.audio.dtmf.types import KeypadEntry
from pipecat.observers.turn_tracking_observer import TurnTrackingObserver
from pipecat.processors.audio.audio_buffer_processor import AudioBufferProcessor
from pipecat.processors.filters.wake_check_filter import WakeCheckFilter
from pipecat.processors.frame_processor import FrameDirection, FrameProcessorSetup
from pipecat.transcriptions.language import Language
from pipecat.utils.asyncio.task_manager import TaskManager
from pipecat.utils.errors import ErrorCategory
from pipecat.utils.string import compile_phrase_pattern, match_endofsentence
from pipecat.utils.text.transforms.text_transform import apply_text_transform

OUT = Path(__file__).resolve().parents[2] / "testdata" / "processors"
DOWN = FrameDirection.DOWNSTREAM


def named(frame, **meta):
    frame.name = f"{type(frame).__name__}#7"
    for k, v in meta.items():
        setattr(frame, k, v)
    return frame


def descriptions():
    """`str(frame)` for one frame of each class with its own `__str__`, in the test's order."""
    audio = {"audio": b"\x00" * 640, "sample_rate": 16000, "num_channels": 2}
    image = {"image": b"xyz", "size": (640, 480), "format": "RGB"}
    said = {"text": "hi there", "user_id": "u1", "timestamp": "T"}
    message = {"a": [1, 2.5, None, True], "it's": 'say "x"\n', "é": {"k": "don't"}}
    pts = 3_723_004_005_006
    frames = [
        named(F.OutputAudioRawFrame(**audio), pts=pts, transport_destination="d"),
        named(F.TTSAudioRawFrame(**audio)),
        named(F.InputAudioRawFrame(**audio), transport_source="mic"),
        named(F.UserAudioRawFrame(user_id="u1", **audio)),
        named(F.OutputImageRawFrame(**image)),
        named(F.URLImageRawFrame(url="http://x", **image)),
        named(F.InputImageRawFrame(**image)),
        named(F.UserImageRawFrame(user_id="u1", text="look", append_to_context=True, **image)),
        named(F.SpriteFrame(images=[])),
        named(F.TextFrame("hello"), pts=1),
        named(F.LLMTextFrame("hello")),
        named(F.InputTextRawFrame("typed")),
        named(F.TranscriptionFrame(language="es", **said)),
        named(F.InterimTranscriptionFrame(**said)),
        named(F.TranscriptionFinalizedFrame(user_id="u1", timestamp="T")),
        named(F.TranslationFrame(**said)),
        named(F.UserBackchannelFrame(**said)),
        named(F.LLMThoughtStartFrame(append_to_context=True, llm="x")),
        named(F.LLMThoughtTextFrame(text="hm")),
        named(F.LLMThoughtEndFrame(signature="sig")),
        named(F.OutputTransportMessageFrame(message=message)),
        named(F.InputTransportMessageFrame(message={})),
        named(F.InputDTMFFrame(button=KeypadEntry.STAR)),
        named(F.OutputDTMFFrame(button=KeypadEntry.ONE)),
        named(F.OutputDTMFUrgentFrame(buttons=[KeypadEntry.ONE, KeypadEntry.POUND])),
        named(F.ErrorFrame(error="bad")),
        named(F.ErrorFrame(error="bad", category=ErrorCategory.UNKNOWN)),
        named(F.ErrorFrame(error="bad", fatal=True, category=ErrorCategory.RATE_LIMIT)),
        named(F.UserImageRequestFrame(user_id="u1", text="look")),
        named(F.PipelineFlushFrame()),
        named(F.CancelFrame()),
        named(F.EndFrame(reason="done")),
        named(F.StartFrame()),
        named(F.UserStartedSpeakingFrame()),
    ]
    for f in frames:
        if isinstance(f, F.PipelineFlushFrame):
            f.flush_id = 3
            f.origin = None
    return [str(f) for f in frames]


def phrases():
    cases = [
        ("hey pipecat", "Well, HEY   Pipecat hello"),
        ("hey pipecat", "heypipecat"),
        ("hey pipecat", "they pipecat"),
        ("hey pipecat", "hey pipecats"),
        ("Hey, Pipecat", "hey pipecat"),
        ("Hey, Pipecat", "é hey, pipecat!"),
        ("cat", "concat cat"),
        ("cat", "_cat cat9 cat"),
        ("小助手", "你好小助手今天天气怎么样"),
        ("ok 小助手", "ok小助手今"),
        ("ok 小助手", "book 小助手"),
        ("ÉCOLE", "l'école"),
        ("straße", "STRASSE straße"),
        ("Привет", "скажи привет!"),
        ("hey!", "hey! you"),
        ("hey!", "hey!you"),
        ("a\tb", "x a\u3000b"),
        ("สวัสดี", "พูดสวัสดีครับ"),
        ("cat", ""),
    ]
    out = []
    for phrase, text in cases:
        m = compile_phrase_pattern(phrase).search(text)
        at = None if m is None else len(text[: m.start()].encode())
        out.append({"phrase": phrase, "text": text, "at": at})
    return out


def sentence_ends():
    """Byte offsets from `match_endofsentence`, for texts without text after Latin punctuation."""
    texts = [
        "", "   ", "Hello", "Hello,", "Hello.", "Hello.  ", "Wait?! \n", "Dr.", "It is 29.9", "Hmm…", "one; ",
        "你好", "你好。", "你好。今天", "नमस्ते।", "नमस्ते। कैसे", "مرحبا؟", "Բարեւ։", "ok\u3000", "x ។ y",
    ]
    return [{"text": t, "end": len(t[: match_endofsentence(t)].encode())} for t in texts]


async def wake_check(seed: int):
    """A random conversation through `WakeCheckFilter`, on a mocked clock."""
    rng = random.Random(seed)
    words = ["hey", "pipecat", "Hey pipecat", " ", "what time", "ok", "bot", "ok bot now", "x"]
    f = WakeCheckFilter(["hey pipecat", " ", "ok bot"], keepalive_timeout=3)
    passed = []

    async def push(frame, direction=DOWN):
        passed.append(frame.text)

    f.push_frame = push
    steps = []
    now = 1000.0
    with patch("pipecat.processors.filters.wake_check_filter.time") as clock:
        for _ in range(60):
            now += rng.choice([0.0, 0.5, 1.0, 2.999, 3.0, 4.0])
            clock.time.return_value = now
            user, text = rng.choice(["a", "b"]), rng.choice(words) + rng.choice(["", " "])
            passed.clear()
            await f.process_frame(F.TranscriptionFrame(text=text, user_id=user, timestamp=""), DOWN)
            steps.append(
                {"ms": round(now * 1000), "user": user, "text": text, "passed": passed[0] if passed else None}
            )
    return steps


async def recording(seed: int):
    """A random call through `AudioBufferProcessor` and `TurnTrackingObserver`, on a mocked clock."""
    rng = random.Random(seed)
    options = {
        "num_channels": rng.choice([1, 2]),
        "buffer_size": rng.choice([0, 200, 1000]),
        "auto_start_recording": rng.random() < 0.7,
    }
    observer = TurnTrackingObserver(turn_end_timeout_secs=1000)
    p = AudioBufferProcessor(sample_rate=100, enable_turn_audio=True, **options)
    events = []

    def on(name, fn):
        async def handler(_, *args):
            events.append(fn(*args))

        p.add_event_handler(name, handler)

    on("on_recording_started", lambda: {"kind": "started"})
    on("on_recording_stopped", lambda: {"kind": "stopped"})
    on("on_audio_data", lambda a, r, c: {"kind": "audio", "a": a.hex()})
    on("on_track_audio_data", lambda u, b, r, c: {"kind": "tracks", "a": u.hex(), "b": b.hex()})
    on("on_user_turn_audio", lambda t: {"kind": f"user turn {t.turn_number}", "a": t.audio.hex()})
    on("on_bot_turn_audio", lambda t: {"kind": f"bot turn {t.turn_number}", "a": t.audio.hex()})
    on("on_user_turn_audio_data", lambda a, r, c: {"kind": "user run", "a": bytes(a).hex()})
    on("on_bot_turn_audio_data", lambda a, r, c: {"kind": "bot run", "a": bytes(a).hex()})

    async def push(frame, direction=DOWN):
        pass

    p.push_frame = push
    worker = SimpleNamespace(app_resources=None, turn_tracking_observer=observer)
    await p.setup(FrameProcessorSetup(clock=SystemClock(), task_manager=TaskManager(), pipeline_worker=worker))
    await observer.setup(p.task_manager)
    kinds = {
        "start": F.StartFrame,
        "record": F.AudioBufferStartRecordingFrame,
        "stop": F.AudioBufferStopRecordingFrame,
        "user on": F.UserStartedSpeakingFrame,
        "user off": F.UserStoppedSpeakingFrame,
        "bot on": F.BotStartedSpeakingFrame,
        "bot off": F.BotStoppedSpeakingFrame,
        "end": F.EndFrame,
    }
    steps = []
    ms = 0
    names = ["user on", "user off", "bot on", "bot off"]
    plan = ["start"]
    for _ in range(120):
        plan += rng.choices(["user", "bot", rng.choice(names), "record", "stop"], [8, 8, 4, 0.4, 0.4])
    plan.append("end")
    with patch("pipecat.processors.audio.audio_buffer_processor.time") as clock:
        for kind in plan:
            ms += rng.choice([0, 10, 20, 40, 150, 199, 230, 700])
            clock.monotonic.return_value = (ms * 1_000_000) / 1e9
            step = {"ms": ms, "kind": kind}
            if kind in ("user", "bot"):
                channels = rng.choice([1, 1, 2])
                n = rng.choice([0, 2, 4, 4, 10]) * channels
                audio = struct.pack(f"<{n}h", *(rng.choice([rng.randint(-32768, 32767), 9]) for _ in range(n)))
                cls = F.InputAudioRawFrame if kind == "user" else F.OutputAudioRawFrame
                frame = cls(audio=audio, sample_rate=100, num_channels=channels)
                step |= {"a": audio.hex(), "channels": channels}
            else:
                frame = kinds[kind]()
            events.clear()
            await observer.on_push_frame(SimpleNamespace(frame=frame, timestamp=ms))
            for _ in range(5):
                await asyncio.sleep(0)
            await p.process_frame(frame, DOWN)
            for _ in range(5):
                await asyncio.sleep(0)
            step["events"] = list(events)
            steps.append(step)
    await p.cleanup()
    return {**options, "steps": steps}


async def languages():
    """The language `apply_text_transform` gives a transform, for spellings of every code."""

    async def seen(text, text_type, language):
        return str(language)

    codes = [str(lang) for lang in Language]
    given = codes + [c.lower().replace("-", "_") for c in codes]
    given += ["", " ", "auto", " AUTO ", "xx-YY", "english", "EN", " en"]
    return [[g, await apply_text_transform(seen, "x", "sentence", g)] for g in given]


async def main():
    OUT.mkdir(parents=True, exist_ok=True)

    def save(name, value):
        (OUT / name).write_text(json.dumps(value, ensure_ascii=False, separators=(",", ":")) + "\n")

    save("descriptions.json", descriptions())
    save("phrases.json", phrases())
    save("sentence_ends.json", sentence_ends())
    save("languages.json", await languages())
    save("wake_check.json", [await wake_check(s) for s in range(6)])
    save("recordings.json", [await recording(s) for s in range(12)])


asyncio.run(main())
