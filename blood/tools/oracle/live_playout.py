#!/usr/bin/env python3
"""Record when upstream's WebSocket output transport writes each frame.

usage: PYTHONPATH=<upstream checkout> <upstream python> tools/oracle/live_playout.py > testdata/live/playout.json
       ... tools/oracle/live_playout.py fuzz > testdata/live/playout_fuzz.json

Runs the real transport on an event loop whose clock jumps straight to the next timer, so times are
exact. A script is a list of [time in ms, frame, arguments]; its record is a list of
[time in ms, frame class, audio length, sum of audio bytes].
"""
import asyncio, json, random, sys, time
from unittest.mock import MagicMock

NOW = [0.0]


class VirtualLoop(asyncio.SelectorEventLoop):
    def __init__(self):
        super().__init__()
        inner = self._selector.select

        def select(timeout=None):
            ready = inner(0)
            if not ready and timeout:
                NOW[0] += timeout
            return ready

        self._selector.select = select

    def time(self):
        return NOW[0]


time.monotonic = lambda: 1000.0 + NOW[0]
time.monotonic_ns = lambda: round((1000.0 + NOW[0]) * 1e9)
# A hair fast: a wait of exactly 200 ms then counts as 200 ms elapsed, whatever the rounding.
time.time = lambda: 1_000.0 + NOW[0] * 1.000001

from loguru import logger  # noqa: E402

logger.remove()
from pipecat.audio.utils import pcm_to_wav  # noqa: E402
from pipecat.frames import frames as F  # noqa: E402
from pipecat.processors.frame_processor import FrameDirection  # noqa: E402
from pipecat.serializers.base_serializer import FrameSerializer  # noqa: E402
from pipecat.transports.websocket import server  # noqa: E402
from pipecat.utils.asyncio.task_manager import TaskManager  # noqa: E402
from tests.frame_processor_helpers import frame_processor_setup  # noqa: E402

# 16 kHz mono in 40 ms chunks: 1280 bytes each. "tts 3200 7" is 100 ms of samples 0x0707.
SCRIPTS = {
    "chunks of one long frame": [[0, "plain", 6400, 1], [1000, "end"]],
    "speech comes in pieces and is padded at the end": [
        [0, "tts", 1000, 5], [10, "tts", 1000, 6], [20, "tts", 3000, 7], [25, "text"], [30, "stopped"], [35, "text"], [2000, "end"]],
    "a late frame restarts the pace": [[0, "tts", 2560, 5], [500, "tts", 2560, 6], [510, "stopped"], [900, "end"]],
    "the bot stops after three quiet seconds": [[0, "tts", 2560, 5], [5000, "tts", 1280, 5], [9000, "end"]],
    "speaking is repeated every 200 ms": [[0, "tts", 25600, 5], [1, "stopped"], [3000, "end"]],
    "an interruption drops what is queued": [
        [0, "tts", 12800, 5], [5, "text"], [100, "interrupt"], [300, "tts", 2560, 6], [310, "stopped"], [1000, "end"]],
    "uninterruptible audio survives": [
        [0, "tts", 5120, 5], [1, "tts!", 3000, 6], [2, "text"], [3, "text!"], [50, "interrupt"], [60, "stopped"], [1000, "end"]],
    "an interruption between turns": [[0, "text"], [10, "interrupt"], [20, "text"], [30, "end"]],
    "speech streams stop on silence": [
        [0, "speech", 5120, 5], [150, "speech", 25600, 0], [2000, "speech", 1280, 5], [2100, "end"]],
    "plain audio is not speech": [[0, "plain", 2560, 5], [100, "stopped"], [200, "end"]],
    "timed frames keep their time": [
        [0, "timed", 300], [1, "timed", 200], [2, "tts", 12800, 5], [10, "timed", 5], [1500, "timed", 1700], [1600, "end"]],
    "timed frames and an interruption": [[0, "timed", 300], [1, "timed!", 400], [100, "interrupt"], [150, "end"]],
    "the end waits for a timed frame": [[0, "timed", 5000], [10, "end"]],
    "the end comes while audio plays": [[0, "tts", 12800, 5], [10, "tts", 100, 6], [20, "end"]],
    "no client": [["disconnect"], [0, "tts", 12800, 5], [10, "stopped"], [500, "end"]],
    "no pacing": [["skip_pacing"], [0, "tts", 12800, 5], [10, "stopped"], [500, "end"]],
}


def random_script(r):
    """Up to eight random steps. Step i is i ms past a multiple of 10, so no two events coincide."""
    out, at = [["disconnect"]] if r.random() < 0.1 else [["skip_pacing"]] if r.random() < 0.1 else [], 0
    for i in range(1, r.randint(3, 8)):
        at += 10 * r.choice([1, 2, 5, 10, 30, 60, 320])
        mark = "!" if r.random() < 0.25 else ""
        kind = r.choice(["plain", "tts", "tts", "tts", "speech", "speech", "text", "stopped", "stopped", "timed", "interrupt"])
        step = [at + i, kind if kind in ("interrupt", "stopped") else kind + mark]
        if kind in ("plain", "tts", "speech"):
            step += [2 * r.choice([0, 1, 100, 640, 700, 1280, 3000, 9000]), r.choice([0, 0, 5]) if kind == "speech" else r.randint(1, 9)]
        elif kind == "timed":
            step.append(max(0, at + 10 * r.choice([-5, 1, 4, 20, 100])) + 9)
        out.append(step)
    return out + [[at + 10 * r.choice([1, 10, 400]) + 8, "end"]]


class Recorder(FrameSerializer):
    def __init__(self):
        super().__init__()
        self.log, self.zero = [], 0.0

    async def serialize(self, frame):
        audio = getattr(frame, "audio", b"")
        self.log.append([round((NOW[0] - self.zero) * 1000), type(frame).__name__, len(audio), sum(audio)])
        return ["x"]

    async def deserialize(self, data):
        return []


def make(kind, args, zero_ns):
    keep = kind.endswith("!")
    kind = kind.rstrip("!")
    classes = {"plain": F.OutputAudioRawFrame, "tts": F.TTSAudioRawFrame, "speech": F.SpeechOutputAudioRawFrame}
    if kind in classes:
        frame = classes[kind](audio=bytes([args[1]]) * args[0], sample_rate=16000, num_channels=1)
    elif kind == "text":
        frame = F.TextFrame("t")
    elif kind == "stopped":
        frame = F.TTSStoppedFrame()
    elif kind == "timed":
        frame = F.TextFrame("t")
        frame.pts = zero_ns + args[0] * 1_000_000
    elif kind == "interrupt":
        return F.InterruptionFrame()
    else:
        return F.EndFrame()
    if keep:
        frame.interruptible = False
    return frame


async def play(script):
    flags = {s[0] for s in script if isinstance(s[0], str)}
    recorder = Recorder()
    params = server.SingleClientWebsocketServerParams(
        serializer=recorder, audio_out_enabled=True, audio_out_skip_pacing="skip_pacing" in flags)
    transport = server.SingleClientWebsocketServerTransport(params)
    inp = MagicMock()

    async def release():
        pass

    inp.release_server = release
    transport.input = lambda: inp
    output = transport.output()
    setup = frame_processor_setup(TaskManager(), audio_out_sample_rate=16000)
    setup.clock.start()
    await output.setup(setup)
    if "disconnect" not in flags:
        connection = MagicMock()

        async def send(data):
            pass

        connection.send = send
        await output.set_client_connection(connection)
    done = asyncio.Event()

    async def pushed(frame, direction=FrameDirection.DOWNSTREAM):
        if isinstance(frame, F.EndFrame):
            done.set()

    output.push_frame = pushed
    await output.queue_frame(F.StartFrame(audio_out_sample_rate=16000))
    await asyncio.sleep(0.1)
    recorder.zero = NOW[0]
    recorder.log.clear()
    zero_ns = setup.clock.get_time()
    for step in script:
        if isinstance(step[0], str):
            continue
        at, kind, *args = step
        await asyncio.sleep(max(0, recorder.zero + at / 1000 - NOW[0]))
        await output.queue_frame(make(kind, args, zero_ns))
    await asyncio.wait_for(done.wait(), 60)
    log = list(recorder.log)
    await output.cleanup()
    return log


def main():
    out = []
    fuzz = sys.argv[1:] == ["fuzz"]
    r = random.Random(6)
    scripts = {f"random {i}": random_script(r) for i in range(200)} if fuzz else SCRIPTS
    for name, script in scripts.items():
        loop = VirtualLoop()
        out.append({"name": name, "script": script, "log": loop.run_until_complete(play(script))})
        loop.close()
    if fuzz:
        print('{"cases": [' + ",\n".join(json.dumps(c) for c in out) + "]}")
        return
    wavs = [{"pcm": len(b), "rate": r, "channels": c, "wav": pcm_to_wav(b, r, c).hex()}
            for b, r, c in [(bytes(range(10)), 16000, 1), (bytes(range(10)), 24000, 2), (bytes(range(7)), 8000, 1), (b"", 8000, 1)]]
    print(json.dumps({"cases": out, "wavs": wavs}))


main()
