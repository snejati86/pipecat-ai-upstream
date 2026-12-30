#!/usr/bin/env python3
"""Records how upstream's FrameProcessor queues, blocks, pauses and interrupts frames.

Usage: python tools/oracle/kernel.py > testdata/kernel/queues.json
       python tools/oracle/kernel.py bursts > testdata/kernel/bursts.json
(a Python with upstream pipecat installed). `pipecat/kernel_oracle_tests.blood` replays every scenario.

One processor handles text frames named by what it does with them: `h*` blocks until a release, `q*` queues a frame at
its own input, `p*` pauses the processor, `b*` broadcasts an interruption, `c*` queues a frame and then does so, and any
other passes through. A scenario is a list of steps, each with the frames that came out in the step. The steps of a
burst, which are joined by commas, come at once: the processor sees none of them before the last is there.
"""

import asyncio
import json
import random
import sys

from loguru import logger

logger.remove()

from pipecat.clocks.system_clock import SystemClock
from pipecat.frames import frames as F
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor, FrameProcessorSetup
from pipecat.utils.asyncio.task_manager import TaskManager


class Worker(FrameProcessor):
    def __init__(self):
        super().__init__()
        self.gate = asyncio.Event()
        self.holding = False

    async def process_frame(self, frame, direction):
        await super().process_frame(frame, direction)
        if isinstance(frame, F.TextFrame):
            # Let a frame queued by the one before reach the queue.
            for _ in range(5):
                await asyncio.sleep(0)
            kind = frame.text[0]
            if kind == "h":
                self.holding = True
                try:
                    await self.gate.wait()
                finally:
                    self.holding = False
                    self.gate.clear()
            elif kind == "q":
                await self.queue_frame(F.TextFrame(f"x{frame.text[1:]}"))
            elif kind == "p":
                await self.pause_processing_frames()
            elif kind == "b":
                await self.broadcast_interruption()
            elif kind == "c":
                await self.queue_frame(F.TextFrame(f"x{frame.text[1:]}"))
                await self.broadcast_interruption()
        await self.push_frame(frame, direction)


async def take(p, step):
    if step == "release":
        if p.holding:
            p.gate.set()
    elif step == "interrupt":
        await p.queue_frame(F.InterruptionFrame())
    elif step == "pause":
        await p.queue_frame(F.FrameProcessorPauseUrgentFrame(processor=p))
    elif step == "resume":
        await p.queue_frame(F.FrameProcessorResumeUrgentFrame(processor=p))
    elif step == "system":
        await p.queue_frame(F.UserStartedSpeakingFrame())
    else:
        frame = F.TextFrame(step.rstrip("!"))
        frame.interruptible = not step.endswith("!")
        await p.queue_frame(frame)


async def play(steps):
    p = Worker()
    out = []

    async def push(frame, direction=FrameDirection.DOWNSTREAM):
        name = frame.text if isinstance(frame, F.TextFrame) else type(frame).__name__
        out.append(("" if direction == FrameDirection.DOWNSTREAM else "^") + name)

    p.push_frame = push
    await p.setup(FrameProcessorSetup(clock=SystemClock(), task_manager=TaskManager(), pipeline_worker=None))
    await p.queue_frame(F.StartFrame())
    record = []
    for step in ["start"] + steps:
        if step != "start":
            for part in step.split(","):
                await take(p, part)
        for _ in range(300):
            await asyncio.sleep(0)
        record.append([step, list(out)])
        out.clear()
    await p.cleanup()
    return record


def one_step(rng, i, kinds):
    if rng.random() < 0.55:
        return f"{rng.choice(kinds)}{i}" + ("!" if rng.random() < 0.35 else "")
    return rng.choice(["release", "release", "interrupt", "interrupt", "pause", "resume", "system"])


async def main():
    scenarios = []
    if "bursts" in sys.argv:
        rng = random.Random(11)
        for _ in range(300):
            steps = []
            for i in range(rng.randint(3, 9)):
                burst = [one_step(rng, f"{i}{chr(97 + n)}", "hhtttttqcb") for n in range(rng.choice([1, 2, 2, 3, 4]))]
                # Whether a release finds the frame in progress is a matter of when the processor gets to it.
                steps.append(",".join(s for s in burst if s != "release") if len(burst) > 1 else burst[0])
            scenarios.append(await play([s for s in steps if s]))
    else:
        rng = random.Random(7)
        for _ in range(300):
            steps = [one_step(rng, i, "hhhttttqqpb") for i in range(rng.randint(6, 16))]
            scenarios.append(await play(steps))
    sys.stdout.write("[" + ",\n".join(json.dumps(s, separators=(",", ":")) for s in scenarios) + "]\n")


asyncio.run(main())
