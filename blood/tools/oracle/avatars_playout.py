"""Record when upstream sends what to its avatars into testdata/avatars/playout.json.

Run with upstream and its avatars' packages installed: python tools/oracle/avatars_playout.py
The providers are stand-ins and time is virtual, so that a run is quick and always the same. A scenario is a list of
steps `[ms, what, ...]`; what comes of it is a line for each message sent and each frame pushed, with ` *n` for `n` alike.
Utterances are named after the frames of audio they come from (`a1`), or in their order (`u1`).
"""

import asyncio
import base64
import json
import random
import selectors
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

NOW = [1000.0]
time.monotonic = lambda: NOW[0]
time.monotonic_ns = lambda: round(NOW[0] * 1e9)
time.time = lambda: 1_700_000_000 + NOW[0]

from loguru import logger

logger.remove()

from pipecat.clocks.system_clock import SystemClock
from pipecat.frames import frames as F
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor, FrameProcessorSetup
from pipecat.services.heygen.client import HeyGenClient
from pipecat.services.heygen.video import HeyGenVideoService
from pipecat.services.tavus.video import TavusVideoService
from pipecat.transports.heygen.transport import HeyGenParams, HeyGenTransport
from pipecat.transports.tavus.transport import TavusParams, TavusTransport
from pipecat.utils.asyncio.task_manager import TaskManager

OUT = Path(__file__).resolve().parents[2] / "testdata" / "avatars" / "playout.json"
DOWN, UP = FrameDirection.DOWNSTREAM, FrameDirection.UPSTREAM


class Jump(selectors.DefaultSelector):
    """Instead of waiting, moves the clock."""

    def select(self, timeout=None):
        ready = super().select(0)
        if not ready and timeout:
            NOW[0] += timeout
        return ready


class Loop(asyncio.SelectorEventLoop):
    def __init__(self):
        super().__init__(Jump())

    def time(self):
        return NOW[0]


class Side(FrameProcessor):
    def __init__(self, take):
        super().__init__()
        self.take = take

    async def queue_frame(self, frame, direction=DOWN, callback=None):
        self.take(frame)


def wave(samples: int) -> bytes:
    return b"".join((i * 7919 % 20011 - 10005).to_bytes(2, "little", signed=True) for i in range(samples))


class Log:
    def __init__(self):
        self.sent, self.pushed, self.names, self.utterances, self.from_ = [], [], {}, 0, NOW[0]

    def add(self, *what, to=None):
        lines = self.sent if to is None else to
        line = " ".join(str(w) for w in [round((NOW[0] - self.from_) * 1000), *what])
        if lines and lines[-1][0] == line:
            lines[-1][1] += 1
        else:
            lines.append([line, 1])

    def name(self, frame_id):
        if frame_id is None:
            return None
        if str(frame_id) not in self.names:
            self.utterances += 1
            self.names[str(frame_id)] = f"u{self.utterances}"
        return self.names[str(frame_id)]

    def message(self, m: dict):
        kind = m.get("event_type") or m["type"]
        if kind == "conversation.echo":
            p = m["properties"]
            self.add("done" if p["done"] else "echo", self.name(p["inference_id"]), len(base64.b64decode(p["audio"])))
        elif kind == "conversation.set_emotion":
            self.add("emotion", m["properties"]["emotion"])
        elif kind == "conversation.interrupt":
            self.add("interrupt")
        elif kind == "agent.speak":
            self.add("speak", self.name(m["event_id"]), len(base64.b64decode(m["audio"])))
        elif kind in ("agent.speak_end", "agent.interrupt"):
            self.add(kind[6:], self.name(m["event_id"]))
        else:
            self.add(kind)

    def frame(self, frame):
        if isinstance(frame, F.MetricsFrame):
            self.add("ttfb", round(frame.data[0].value * 1000), to=self.pushed)
        elif not isinstance(frame, (F.OutputTransportReadyFrame, F.StartFrame, F.BotConnectedFrame, F.OutputAudioRawFrame, F.BotSpeakingFrame)):
            self.add(type(frame).__name__, to=self.pushed)


def fake_heygen(log: Log):
    class Socket:
        async def send(self, text):
            log.message(json.loads(text))

        async def recv(self):
            await asyncio.Future()

        async def close(self):
            log.add("close")

    async def initialize(self):
        self._heyGen_session = SimpleNamespace(session_id="s", ws_url="ws://w", livekit_url="l", access_token="a", livekit_agent_token="b")

    async def nothing(self):
        pass

    async def connect(uri):
        return Socket()

    return [
        patch.object(HeyGenClient, "_initialize", initialize),
        patch.object(HeyGenClient, "_livekit_connect", nothing),
        patch("pipecat.services.heygen.client.websocket_connect", connect),
    ]


def fake_tavus(log: Log):
    class Daily:
        in_sample_rate, out_sample_rate = 16000, 24000

        def __init__(self, *args, **kwargs):
            pass

        async def send_message(self, frame):
            log.message(frame.message)

        async def nothing(self, *args):
            pass

        setup = join = leave = cleanup = nothing

    class Api:
        def __init__(self, *args):
            pass

        async def create_conversation(self, *args):
            return {"conversation_id": "c1", "conversation_url": "r"}

        async def end_conversation(self, *args):
            pass

    return [patch("pipecat.transports.tavus.transport.TavusApi", Api), patch("pipecat.transports.tavus.transport.DailyTransportClient", Daily)]


async def play(kind: str, steps: list) -> dict:
    log = Log()
    patches = fake_heygen(log) if kind.startswith("heygen") else fake_tavus(log)
    for p in patches:
        p.start()
    if kind == "heygen_video":
        p = HeyGenVideoService(api_key="k", session=MagicMock())
    elif kind == "tavus_video":
        p = TavusVideoService(api_key="k", replica_id="r", session=MagicMock())
    elif kind == "heygen_transport":
        p = HeyGenTransport(session=MagicMock(), api_key="k", params=HeyGenParams())
    else:
        params = TavusParams(audio_in_enabled=True, audio_out_enabled=True, audio_out_skip_pacing=kind == "tavus_transport")
        p = TavusTransport(bot_name="b", session=MagicMock(), api_key="k", replica_id="r", params=params)
    before, after = Side(lambda f: None), Side(log.frame)
    # Both ends of a transport end its session.
    chain = [p.input(), p.output()] if kind.startswith(("heygen_tr", "tavus_tr", "tavus_p")) else [p]
    p = chain[0]
    for a, b in zip([before, *chain], [*chain, after]):
        a.link(b)
    clock, tasks = SystemClock(), TaskManager()
    clock.start()
    for x in chain:
        await x.setup(FrameProcessorSetup(clock=clock, task_manager=tasks, pipeline_worker=SimpleNamespace(app_resources=None), enable_metrics=True))
    await p.queue_frame(F.StartFrame(audio_out_sample_rate=24000, enable_metrics=True))
    await asyncio.sleep(0.5)
    log.sent.clear()
    log.pushed.clear()
    log.from_ = NOW[0]
    sounds = 0
    for ms, what, *more in steps:
        await asyncio.sleep(max(0, log.from_ + ms / 1000 - NOW[0]))
        direction = DOWN
        if what == "audio" or what == "speech":
            frame = (F.TTSAudioRawFrame if what == "audio" else F.SpeechOutputAudioRawFrame)(wave(more[0]), more[1], 1)
            sounds += 1
            log.names[str(frame.id)] = f"a{sounds}"
        elif what == "word":
            frame = F.TTSTextFrame("word", "word", delivery=more[0])
            if more[1] is not None:
                frame.pts = clock.get_time() + more[1] * 1_000_000
        else:
            frame = {
                "user": F.UserStartedSpeakingFrame, "quiet": F.UserStoppedSpeakingFrame, "interrupt": F.InterruptionFrame,
                "started": F.TTSStartedFrame, "stopped": F.TTSStoppedFrame, "heard": F.BotStartedSpeakingFrame, "end": F.EndFrame, "cancel": F.CancelFrame,
            }[what]()
            if what == "heard":
                direction = UP
        await (p if direction == DOWN else chain[-1]).queue_frame(frame, direction)
    await asyncio.sleep(12)
    out = {k: "\n".join(line if n == 1 else f"{line} *{n}" for line, n in v) for k, v in (("sent", log.sent), ("pushed", log.pushed))}
    for x in chain:
        await x.cleanup()
    for x in patches:
        x.stop()
    return out


def scenario(rng: random.Random, kind: str) -> list:
    steps, at = [], 3
    video = kind.endswith("video")
    # HeyGen's resampler has the same total in both, but not the same pieces, so a recording has one rate.
    rate = 24000
    names = ["audio"] * 6 + ["stopped", "started", "interrupt"]
    if kind.startswith("heygen"):
        names += ["user", "quiet"]
    if video:
        names += ["heard"]
    if kind == "tavus_video":
        names += ["word", "word"]
    for _ in range(rng.randint(3, 12)):
        what = rng.choice(names)
        if what == "audio":
            size = rng.choice([1, 240, 960, 2400, 4800, 9600, 12000, 24000, 60000, 90000]) + rng.choice([0, 0, 7])
            steps.append([at, rng.choice(["audio", "audio", "speech"]) if video else "audio", size, rate])
        elif what == "word":
            steps.append([at, what, rng.choice([["excited"], ["sad"], ["slow", "angry"], []]), rng.choice([None, 0, 150, 700, -20])])
        else:
            steps.append([at, what])
        at += rng.choice([1, 1, 40, 100, 340, 360, 700, 1500, 4000])
    if rng.random() < 0.3:
        # How much of a transport's closing silence is sent depends on which of its ends is quicker.
        steps.append([at + 5, rng.choice(["end", "cancel"]) if video else "cancel"])
    return steps


def main():
    count = int(sys.argv[1]) if len(sys.argv) > 1 else 24
    out = []
    for kind in ["heygen_video", "tavus_video", "heygen_transport", "tavus_transport", "tavus_paced"]:
        rng = random.Random(kind)
        for i in range(count):
            steps = scenario(rng, kind)
            if kind == "heygen_video" and i == 0:
                # What is left over once the head start is used up.
                steps = [[0, "audio", 24000 * 5, 24000]]
            loop = Loop()
            asyncio.set_event_loop(loop)
            out.append({"kind": kind, "steps": steps, **loop.run_until_complete(play(kind, steps))})
            loop.close()
    lines = ",\n".join(json.dumps(x, separators=(",", ":")) for x in out)
    (OUT if len(sys.argv) < 3 else Path(sys.argv[2])).write_text(f"[\n{lines}\n]\n")


main()
