#!/usr/bin/env python3
"""Records how upstream's FrameProcessor queues, blocks, pauses and interrupts frames.

Usage: python tools/oracle/kernel.py > testdata/kernel/queues.json
       python tools/oracle/kernel.py bursts > testdata/kernel/bursts.json
       python tools/oracle/kernel.py chains > testdata/kernel/chains.json
(a Python with upstream pipecat installed). `pipecat/kernel_oracle_tests.blood` replays every scenario.

One processor handles text frames named by what it does with them: `h*` blocks until a release, `q*` queues a frame at
its own input, `p*` pauses the processor, `b*` broadcasts an interruption, `c*` queues a frame and then does so, and any
other passes through. A scenario is a list of steps, each with the frames that came out in the step. The steps of a
burst, which are joined by commas, come at once: the processor sees none of them before the last is there.

A chain's scenario is the number of processors, the steps, and the different outcomes that upstream came to in 20 runs
and more in which the processors take their time by chance; each says what came out in every step, sorted. A digit after the
letter says which of the processors does so. A step that starts with `^` comes from the far end and goes upstream. `end` and
`cancel` are an `EndFrame` and a `CancelFrame`, and `release2` releases processor 2.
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


SCHEDULES = 20


class Worker(FrameProcessor):
    def __init__(self, number=None, pace=lambda: 5):
        super().__init__()
        self.number, self.pace = number, pace
        self.gate = asyncio.Event()
        self.busy = 0
        self.holding = False

    async def process_frame(self, frame, direction):
        self.busy += 1
        await super().process_frame(frame, direction)
        if isinstance(frame, F.TextFrame):
            # Let a frame queued by the one before reach the queue.
            for _ in range(self.pace()):
                await asyncio.sleep(0)
            kind = frame.text[0] if self.number is None or frame.text[1] == str(self.number) else "t"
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


class Edge(FrameProcessor):
    """Notes what comes to an end of a chain."""

    def __init__(self, out, mark):
        super().__init__()
        self.out, self.mark = out, mark

    async def queue_frame(self, frame, direction=FrameDirection.DOWNSTREAM, callback=None):
        self.out.append(self.mark + (frame.text if isinstance(frame, F.TextFrame) else type(frame).__name__))


async def play_chain(count, steps, pace):
    workers, out = [Worker(i, pace) for i in range(count)], []
    line = [Edge(out, "^"), *workers, Edge(out, "")]
    for a, b in zip(line, line[1:]):
        a.link(b)
    for p in workers:
        await p.setup(FrameProcessorSetup(clock=SystemClock(), task_manager=TaskManager(), pipeline_worker=None))
    record = []
    for step in ["start"] + steps:
        name = step.lstrip("^")
        at, direction = (workers[-1], FrameDirection.UPSTREAM) if step.startswith("^") else (workers[0], FrameDirection.DOWNSTREAM)
        if name.startswith("release"):
            p = workers[int(name[-1])]
            if p.holding:
                p.gate.set()
        elif name[:-1] in ("pause", "resume"):
            kind = F.FrameProcessorPauseUrgentFrame if name[0] == "p" else F.FrameProcessorResumeUrgentFrame
            await at.queue_frame(kind(processor=workers[int(name[-1])]), direction)
        elif name in ("start", "end", "cancel", "interrupt", "system"):
            kinds = {"start": F.StartFrame, "end": F.EndFrame, "cancel": F.CancelFrame, "interrupt": F.InterruptionFrame, "system": F.UserStartedSpeakingFrame}
            await at.queue_frame(kinds[name](), direction)
        else:
            frame = F.TextFrame(name.rstrip("!"))
            frame.interruptible = not name.endswith("!")
            await at.queue_frame(frame, direction)
        # Until nobody has had anything to do for longer than the slowest takes.
        quiet, seen = 0, None
        while quiet < 90:
            now = (len(out), sum(p.busy for p in workers))
            quiet, seen = quiet + 1 if now == seen else 0, now
            await asyncio.sleep(0)
        record.append(" ".join(sorted(out)))
        out.clear()
    for p in workers:
        await p.cleanup()
    return record


def chain_step(rng, i, count):
    up = "^" if rng.random() < 0.25 else ""
    if rng.random() < 0.55:
        return f"{up}{rng.choice('hhhtttqpbc')}{rng.randrange(count)}{i}" + ("!" if rng.random() < 0.35 else "")
    n = rng.randrange(count)
    return rng.choice([f"release{n}", f"release{n}", f"release{n}", f"{up}interrupt", f"{up}interrupt", f"{up}pause{n}", f"{up}resume{n}", f"{up}resume{n}", f"{up}system"])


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
    elif "chains" in sys.argv:
        rng = random.Random(13)
        for _ in range(200):
            count = rng.randint(2, 4)
            steps = [chain_step(rng, i, count) for i in range(rng.randint(6, 18))]
            if rng.random() < 0.6:
                steps.insert(rng.randrange(len(steps)), rng.choice(["end", "end", "cancel"]))
            # In the end everybody lets go.
            steps += [f"{what}{n}" for what in ("resume", "release", "release", "release") for n in range(count)]
            # What comes first where several processors are busy at once is a matter of chance. Every outcome seen counts.
            outcomes, schedule, new = [], 0, 0
            while schedule - new < SCHEDULES and schedule < 200:
                chance = random.Random(schedule)
                outcome = await play_chain(count, steps, (lambda: chance.choice([5, 5, 6, 9, 20, 60])) if schedule else (lambda: 5))
                schedule += 1
                if outcome not in outcomes:
                    outcomes.append(outcome)
                    new = schedule * 2  # The more there are, the longer it takes to see them all.
            scenarios.append([count, " ".join(steps), outcomes])
    else:
        rng = random.Random(7)
        for _ in range(300):
            steps = [one_step(rng, i, "hhhttttqqpb") for i in range(rng.randint(6, 16))]
            scenarios.append(await play(steps))
    sys.stdout.write("[" + ",\n".join(json.dumps(s, separators=(",", ":")) for s in scenarios) + "]\n")


asyncio.run(main())
