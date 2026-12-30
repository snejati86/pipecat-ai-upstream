#!/usr/bin/env python3
"""Records how upstream's FrameProcessor queues, blocks, pauses and interrupts frames.

Usage: python tools/oracle/kernel.py > testdata/kernel/queues.json
(a Python with upstream pipecat installed). `pipecat/kernel_oracle_tests.blood` replays every scenario.

One processor handles text frames named by what it does with them: `h*` blocks until a release, `q*` queues a frame at
its own input, `p*` pauses the processor, `b*` broadcasts an interruption, and any other passes through. A scenario is
a list of steps, each with the frames that came out in the step.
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
        await self.push_frame(frame, direction)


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
        if step == "start":
            pass
        elif step == "release":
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
        for _ in range(300):
            await asyncio.sleep(0)
        record.append([step, list(out)])
        out.clear()
    await p.cleanup()
    return record


async def main():
    rng = random.Random(7)
    scenarios = []
    for _ in range(300):
        steps = []
        for i in range(rng.randint(6, 16)):
            r = rng.random()
            if r < 0.55:
                kind = rng.choice("hhhttttqqpb")
                steps.append(f"{kind}{i}" + ("!" if rng.random() < 0.35 else ""))
            else:
                steps.append(rng.choice(["release", "release", "interrupt", "interrupt", "pause", "resume", "system"]))
        scenarios.append(await play(steps))
    sys.stdout.write("[" + ",\n".join(json.dumps(s, separators=(",", ":")) for s in scenarios) + "]\n")


asyncio.run(main())
