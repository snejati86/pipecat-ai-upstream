#!/usr/bin/env python3
"""Record what upstream's BaseOutputTransport writes and pushes, and when, for random scripts.

usage: PYTHONPATH=<upstream checkout> <upstream python> tools/oracle/transports_output.py > testdata/transports/output.json

Covers what live_playout.py does not: mixers, filters, volume, DTMF, destinations, images, frames from
downstream, and what is pushed on. The writer paces the audio of each destination as the WebSocket transports do. Times are in
ms on a clock that jumps from timer to timer. A step is [time, kind, tag, arguments...]; a line of the
record is "time class tag" where tag is what tells the frame: the length and sum of audio, the number
of the step otherwise.
"""
import asyncio, itertools, json, random, sys, time

NOW = [0.0]


class VirtualLoop(asyncio.SelectorEventLoop):
    def __init__(self):
        super().__init__()
        inner = self._selector.select

        def select(timeout=None):
            if timeout:
                NOW[0] += timeout
            return inner(0)

        self._selector.select = select

    def time(self):
        return NOW[0]

    def run_in_executor(self, executor, func, *args):
        """Resize images at once, in this thread."""
        done = self.create_future()
        done.set_result(func(*args))
        return done



class Exact(float):
    """A time whose differences are free of noise, so that 200 ms are 200 ms."""

    def __sub__(self, other):
        return round(float(self) - float(other), 6)


time.monotonic = lambda: 1000.0 + NOW[0]
time.monotonic_ns = lambda: round((1000.0 + NOW[0]) * 1e9)
time.time = lambda: Exact(1000.0 + NOW[0])

from loguru import logger  # noqa: E402

logger.remove()
from pipecat.audio.dtmf.types import KeypadEntry  # noqa: E402
from pipecat.audio.filters.base_audio_filter import BaseAudioFilter  # noqa: E402
from pipecat.audio.mixers.base_audio_mixer import BaseAudioMixer  # noqa: E402
from pipecat.frames import frames as F  # noqa: E402
from pipecat.processors.frame_processor import FrameDirection  # noqa: E402
from pipecat.transports.base_output import BaseOutputTransport  # noqa: E402
from pipecat.transports.base_transport import TransportParams  # noqa: E402
from pipecat.utils.asyncio.task_manager import TaskManager  # noqa: E402
from tests.frame_processor_helpers import frame_processor_setup  # noqa: E402

RATE = 16000
SIZE, TONE = (2, 1), 16000


class OneUp(BaseAudioMixer):
    """Adds one to every byte while it is on."""

    on = True

    async def start(self, sample_rate):
        pass

    async def stop(self):
        pass

    async def process_frame(self, frame):
        self.on = frame.enable

    async def mix(self, audio):
        return bytes((b + 1) % 256 for b in audio) if self.on else audio


class Late(BaseAudioFilter):
    """Gives back the audio of the call before, while it is on."""

    on, held = True, b""

    async def start(self, sample_rate):
        pass

    async def stop(self):
        pass

    async def process_frame(self, frame):
        self.on = frame.enable

    async def filter(self, audio):
        if not self.on:
            return audio
        out, self.held = self.held, audio
        return out


def tag_of(frame):
    if isinstance(frame, F.OutputImageRawFrame):
        return str(frame.image[0])
    if isinstance(frame, F.OutputAudioRawFrame):
        # The tones are resampled, which the audio area answers for.
        return f"{len(frame.audio)}/{0 if len(frame.audio) == TONE else sum(frame.audio)}"
    return str(getattr(frame, "tag", ""))


class Output(BaseOutputTransport):
    def __init__(self, params, slow, refusing):
        super().__init__(params)
        self.slow, self.refusing = slow, refusing
        self.logs, self.due, self.interval, self.ended = {k: [] for k in ("written", "drawn", "down", "up")}, {}, 0, asyncio.Event()

    def note(self, log, frame):
        where = f"@{frame.transport_destination}" if frame.transport_destination else ""
        self.logs[log].append([NOW[0], f"{type(frame).__name__}{where} {tag_of(frame)}".strip()])

    async def start(self, frame):
        await super().start(frame)
        self.interval = self.audio_chunk_size / (self.sample_rate * 2)
        await self.set_transport_ready(frame)

    async def write_frame(self, frame):
        self.note("drawn" if isinstance(frame, F.OutputImageRawFrame) else "written", frame)
        if self.refusing and isinstance(frame, F.OutputAudioRawFrame):
            return False
        if self.slow and not isinstance(frame, F.OutputAudioRawFrame):
            await asyncio.sleep(0.033)
        # A tone takes no time, or an urgent one would vie with the audio for the pace.
        if isinstance(frame, F.OutputAudioRawFrame) and len(frame.audio) != TONE:
            due = self.due.get(frame.transport_destination, 0)
            wait = max(0, due - time.monotonic())
            await asyncio.sleep(wait)
            self.due[frame.transport_destination] = (due if wait else time.monotonic()) + self.interval
        return True

    async def push_frame(self, frame, direction=FrameDirection.DOWNSTREAM):
        self.note("down" if direction == FrameDirection.DOWNSTREAM else "up", frame)
        if isinstance(frame, F.EndFrame):
            self.ended.set()


AUDIO = {"plain": F.OutputAudioRawFrame, "tts": F.TTSAudioRawFrame, "speech": F.SpeechOutputAudioRawFrame}


def make(kind, tag, args, zero_ns):
    kind, _, dest = kind.partition("@")
    keep, kind = kind.endswith("!"), kind.rstrip("!")
    way = FrameDirection.UPSTREAM if kind.startswith("^") else FrameDirection.DOWNSTREAM
    kind = kind.lstrip("^")
    if kind in AUDIO:
        f = AUDIO[kind](audio=bytes([args[1]]) * args[0], sample_rate=RATE, num_channels=1)
    elif kind in ("image", "synced"):
        f = F.OutputImageRawFrame(image=bytes([tag, 0]), size=SIZE, format="L")
        f.sync_with_audio = kind == "synced"
    elif kind == "assistant":
        f = F.AssistantImageRawFrame(image=bytes([tag, 0]), size=SIZE, format="L")
    elif kind == "sprite":
        f = F.SpriteFrame(images=[F.OutputImageRawFrame(image=bytes([tag + i, 0]), size=SIZE, format="L") for i in range(args[0])])
    elif kind in ("dtmf", "urgent-dtmf"):
        f = (F.OutputDTMFFrame if kind == "dtmf" else F.OutputDTMFUrgentFrame)(buttons=[KeypadEntry(c) for c in args[0]])
    elif kind == "volume":
        f = F.VolumeFrame(volume=args[0])
    elif kind == "gain":
        f = F.VolumeGainFrame(gain=args[0])
    elif kind == "filter":
        f = F.FilterEnableFrame(enable=args[0])
    elif kind == "mixer":
        f = F.MixerEnableFrame(enable=args[0])
    else:
        f = {
            "text": lambda: F.TextFrame("t"), "timed": lambda: F.TextFrame("t"), "stopped": F.TTSStoppedFrame,
            "interrupt": F.InterruptionFrame, "end": F.EndFrame, "cancel": F.CancelFrame, "urgent": lambda: F.OutputTransportMessageUrgentFrame(message=1),
            "message": lambda: F.OutputTransportMessageFrame(message=1), "beat": lambda: F.HeartbeatFrame(timestamp=1), "speaking": F.UserStartedSpeakingFrame,
        }[kind]()
    if kind == "timed":
        f.pts = zero_ns + args[0] * 1_000_000
    if keep:
        f.interruptible = False
    f.tag = tag
    f.transport_destination = dest or None
    return f, way


async def play(case):
    has = case["has"]
    params = TransportParams(
        audio_out_enabled="silent" not in has, audio_out_mixer=OneUp() if "mixer" in has else None, audio_out_filter=Late() if "filter" in has else None,
        audio_out_destinations=["a"] if "a" in has else [], video_out_enabled=bool({"video", "live"} & set(has)), video_out_is_live="live" in has,
        video_out_width=SIZE[0], video_out_height=SIZE[1], video_out_framerate=7, audio_out_end_silence_secs=case["silence"])
    output = Output(params, "slow" in has, "refusing" in has)
    setup = frame_processor_setup(TaskManager(), audio_out_sample_rate=RATE)
    setup.clock.start()
    await output.setup(setup)
    zero, zero_ns = NOW[0], setup.clock.get_time()
    await output.queue_frame(F.StartFrame(audio_out_sample_rate=RATE))
    for at, kind, tag, *args in case["script"]:
        await asyncio.sleep(max(0, zero + at / 1000 - NOW[0]))
        frame, way = make(kind, tag, args, zero_ns)
        await output.queue_frame(frame, way)
    if case["script"][-1][1] == "cancel":
        await asyncio.sleep(1)
    else:
        await asyncio.wait_for(output.ended.wait(), 100)
    await output.cleanup()
    return {k: [f"{round((at - zero) * 1000)} {what}" for at, what in log] for k, log in output.logs.items()}


SYSTEM = ("interrupt", "urgent", "urgent-dtmf", "speaking")


def random_case(r):
    """Step i is i ms past a multiple of 20, so that no two events coincide, nor one with a chunk."""
    has = [h for h, p in (("mixer", 0.3), ("filter", 0.3), ("a", 0.3), ("silent", 0.05), ("slow", 0.3), ("refusing", 0.05)) if r.random() < p] + r.choice([[], [], ["video"], ["live"]])
    plain = ["plain", "tts", "tts", "tts", "speech", "stopped", "stopped", "text", "timed", "interrupt", "interrupt", "volume", "gain", "dtmf", "urgent-dtmf", "urgent",
             "message", "beat", "speaking", "^text", "^urgent", "^message", "^speaking", "^volume"]
    kinds = plain + ["filter", "filter"] * ("filter" in has) + ["mixer", "mixer"] * ("mixer" in has) + ["image", "synced", "assistant", "sprite"] * (3 if {"video", "live"} & set(has) else 13)
    if "slow" in has:
        # The port marks the bot's speech by when its frame is due, not by when it is written.
        kinds = [k for k in kinds if k not in ("tts", "speech")]
    script, at, last = [], 0, ""
    for i in range(1, r.randint(4, 14)):
        at += 20 * r.choice([1, 1, 2, 3, 8, 20, 160 if r.random() < 0.3 else 10])
        kind = r.choice(kinds)
        # Nor does a system frame wait there for the write of the one before.
        if "slow" in has and kind.lstrip("^") in SYSTEM and last.lstrip("^") in SYSTEM:
            at += 20
        last = kind
        args = {
            "volume": lambda: [r.choice([0.5, 0.0, 2.0, 1.0])], "gain": lambda: [r.choice([0.5, 1.0])], "^volume": lambda: [0.5], "filter": lambda: [r.random() < 0.5],
            "mixer": lambda: [r.random() < 0.5], "dtmf": lambda: [r.choice(["1", "2#"])], "urgent-dtmf": lambda: [r.choice(["1", "2#"])], "sprite": lambda: [r.randint(1, 3)],
            "timed": lambda: [max(1, at + 20 * r.choice([-5, 1, 4, 20, 100]) + 17)],
        }.get(kind, lambda: [2 * r.choice([1, 100, 640, 700, 1280, 3000, 9000]), r.choice([0, 5, 9])] if kind in AUDIO else [])()
        if kind not in ("interrupt", "speaking", "beat", "urgent", "urgent-dtmf", "volume", "gain", "filter", "mixer") and kind[0] != "^" and r.random() < 0.25:
            kind += "!"
        # The images of a sprite do not say which destination they are for.
        if "a" in has and kind.rstrip("!") != "sprite" and r.random() < 0.4:
            kind += r.choice(["@a", "@a", "@a", "@z"])
        script.append([at + i, kind, 10 * i, *args])
    script.append([at + 20 * r.choice([2, 10, 200]) + 15, r.choice(["end", "end", "end", "end", "cancel"]), 250])
    if "refusing" in has and "mixer" in has:
        # Upstream would then mix without a pause.
        has.remove("mixer")
    return {"has": has, "silence": r.choice([0, 1]), "script": script}


def main():
    r = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 13)
    out = []
    for _ in range(int(sys.argv[1]) if len(sys.argv) > 1 else 65):
        case = random_case(r)
        NOW[0] = 0.0
        loop = VirtualLoop()
        case |= loop.run_until_complete(play(case))
        loop.close()
        out.append(json.dumps(case, separators=(",", ":")))
    print("[" + ",\n".join(out) + "]")


main()
