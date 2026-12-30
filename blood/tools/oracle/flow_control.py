#!/usr/bin/env python3
"""Record what upstream's parallel pipelines, switchers and worker do with random scenarios.

    python tools/oracle/flow_control.py > testdata/flow_control/scenarios.json

Each scenario is a topology of simple processors, a worker configuration and timed operations. The
asyncio loop runs in virtual time, so the recorded times are exact. Run with upstream installed.
"""

import asyncio
import json
import random
import selectors
import sys

from loguru import logger

from pipecat.frames.frames import (
    CancelWorkerFrame, EndFrame, EndWorkerFrame, ErrorFrame, Frame, InterruptionFrame, LLMContextFrame,
    LLMFullResponseEndFrame, LLMFullResponseStartFrame, LLMTextFrame, LLMUpdateSettingsFrame,
    ManuallySwitchServiceFrame, ServiceMetadataFrame, StartFrame, StopFrame, TextFrame, UserSpeakingFrame,
)
from pipecat.pipeline.llm_switcher import LLMSwitcher
from pipecat.pipeline.parallel_pipeline import ParallelPipeline
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.service_switcher import (
    ServiceSwitcher, ServiceSwitcherStrategyFailover, ServiceSwitcherStrategyManual,
)
from pipecat.pipeline.sync_parallel_pipeline import FrameOrder, SyncParallelPipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker, ProcessorUnusablePolicy
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.services.llm_service import LLMService
from pipecat.services.settings import LLMSettings
from pipecat.utils.asyncio.task_manager import TaskManager
from pipecat.workers.base_worker import WorkerParams

logger.remove()


class VirtualSelector(selectors.DefaultSelector):
    """Skips every wait, and counts the time it skipped."""

    now = 0.0

    def select(self, timeout=None):
        ready = super().select(0)
        if not ready and timeout:
            self.now += timeout
        return ready


class VirtualLoop(asyncio.SelectorEventLoop):
    def __init__(self):
        self.virtual = VirtualSelector()
        super().__init__(self.virtual)

    def time(self):
        return self.virtual.now


class Behaviour:
    """What a scenario's processor does with a text frame, `delay` ms after it arrives."""

    async def act(self, frame, direction):
        mode, delay = self.mode, self.delay
        if mode == "greet" and isinstance(frame, StartFrame):
            await self.push_frame(frame, direction)
            await self.push_frame(TextFrame(f"{self.name}:start"))
            return
        if mode == "llm" and isinstance(frame, LLMContextFrame):
            await self.push_frame(LLMFullResponseStartFrame())
            if self.fails:
                await self.push_error("lost", force_treat_as_permanent=True)
                await asyncio.sleep(delay / 1000)
            else:
                await self.push_frame(LLMTextFrame(self.name))
            await self.push_frame(LLMFullResponseEndFrame())
            return
        if type(frame) is not TextFrame or mode == "llm":
            await self.push_frame(frame, direction)
            return
        if delay:
            await asyncio.sleep(delay / 1000)
        if mode == "drop":
            return
        if mode == "tag":
            await self.push_frame(TextFrame(f"{self.name}({frame.text})"), direction)
            return
        if mode == "echo" and direction == FrameDirection.DOWNSTREAM:
            await self.push_frame(TextFrame(f"{self.name}^{frame.text}"), FrameDirection.UPSTREAM)
        if mode == "fail":
            await self.push_error("broken", force_treat_as_permanent=True)
        if mode == "hiccup":
            await self.push_error("hiccup")
        await self.push_frame(frame, direction)


class Actor(Behaviour, FrameProcessor):
    def __init__(self, spec):
        super().__init__(name=spec["name"])
        self.mode, self.delay, self.fails = spec["mode"], spec["delay"], spec["fails"]

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        await super().process_frame(frame, direction)
        await self.act(frame, direction)


class LLMActor(Behaviour, LLMService):
    def __init__(self, spec):
        names = ("system_instruction temperature max_tokens top_p top_k frequency_penalty presence_penalty seed "
                 "filter_incomplete_user_turns user_turn_completion_config").split()
        super().__init__(name=spec["name"], settings=LLMSettings(model="m", **dict.fromkeys(names)))
        self.mode, self.delay, self.fails = spec["mode"], spec["delay"], spec["fails"]

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        await super().process_frame(frame, direction)
        await self.act(frame, direction)

    async def push_frame(self, frame, direction=FrameDirection.DOWNSTREAM):
        # LLMService announces itself at start, which the scenarios leave out.
        if isinstance(frame, ServiceMetadataFrame) and type(frame) is not ServiceMetadataFrame:
            return
        await super().push_frame(frame, direction)


def build(sc):
    a = [(LLMActor if sc["topology"] == "llm3" else Actor)(s) for s in sc["actors"]]
    strategy = ServiceSwitcherStrategyFailover if sc["failover"] else ServiceSwitcherStrategyManual
    order = FrameOrder.PIPELINE if sc["pipeline_order"] else FrameOrder.ARRIVAL
    match sc["topology"]:
        case "chain":
            return a, a
        case "parallel2":
            return a, [ParallelPipeline([a[0]], [a[1], a[2]])]
        case "parallel3":
            return a, [ParallelPipeline([a[0]], [a[1]], [a[2]])]
        case "sync2":
            return a, [SyncParallelPipeline([a[0]], [a[1], a[2]], frame_order=order)]
        case "switcher3":
            return a, [ServiceSwitcher(a, strategy)]
        case "nested":
            return a, [ParallelPipeline([ServiceSwitcher(a[:2], strategy)], [a[2]])]
        case "llm3":
            return a, [LLMSwitcher(a, strategy, retry_on_failover=True)]


def describe(frame):
    detail = ""
    if isinstance(frame, TextFrame):
        detail = frame.text
    elif isinstance(frame, ErrorFrame):
        usable = "usable" if frame.processor.is_usable else "unusable"
        name = frame.processor.name.split("#")[0]
        detail = f"{name} {usable}: {frame.error}"
    elif isinstance(frame, ServiceMetadataFrame):
        detail = frame.service_name
    elif isinstance(frame, (EndFrame,)) or type(frame).__name__ == "CancelFrame":
        detail = frame.reason or ""
    return f"{type(frame).__name__}:{detail}"


async def run(sc):
    actors, processors = build(sc)
    by_name = {p.name: p for p in actors}
    trace = []
    loop = asyncio.get_running_loop()
    cfg = sc["config"]
    worker = PipelineWorker(
        Pipeline(processors),
        name="w",
        enable_rtvi=False,
        enable_turn_tracking=False,
        params=PipelineParams(
            enable_metrics=False,
            enable_usage_metrics=False,
            enable_heartbeats=cfg["heartbeats"],
            heartbeats_period_secs=0.04053,
            heartbeats_monitor_secs=0.05517,
        ),
        idle_timeout_secs=cfg["idle_ms"] / 1000 if cfg["idle_ms"] else None,
        cancel_on_idle_timeout=cfg["cancel_on_idle"],
        cancel_runner_on_idle_timeout=False,
        idle_timeout_frames=(TextFrame,),
        cancel_timeout_secs=0.5,
        processor_unusable_policy=ProcessorUnusablePolicy(cfg["policy"]),
    )

    def note(what):
        trace.append([round(loop.time() * 100_000), what])

    def on(event, fmt):
        async def handler(_worker, *args):
            note(fmt(*args))

        worker.add_event_handler(event, handler)

    on("on_pipeline_started", lambda f: "started")
    on("on_pipeline_finished", lambda f: f"finished {describe(f)}")
    on("on_pipeline_timeout", lambda f: f"timeout {type(f).__name__}")
    on("on_pipeline_error", lambda f: f"error {describe(f)}")
    on("on_idle_timeout", lambda: "idle")
    on("on_heartbeat_timeout", lambda: "heartbeat missed")
    on("on_pipeline_flushed", lambda f: "flushed")
    on("on_frame_reached_upstream", lambda f: f"up {describe(f)}")
    on("on_frame_reached_downstream", lambda f: f"down {describe(f)}")
    watched = (
        TextFrame, UserSpeakingFrame, InterruptionFrame, ErrorFrame, ServiceMetadataFrame, EndFrame, StopFrame,
        LLMUpdateSettingsFrame, ManuallySwitchServiceFrame, LLMFullResponseStartFrame, LLMFullResponseEndFrame,
        StartFrame,
    )
    worker.set_reached_upstream_filter(watched)
    worker.set_reached_downstream_filter(watched)

    async def drive():
        for op in sc["ops"]:
            await asyncio.sleep(op["at"] / 1000 - loop.time())
            direction = FrameDirection.UPSTREAM if op["up"] else FrameDirection.DOWNSTREAM
            kind, arg = op["kind"], op["arg"]
            if kind == "cancel":
                await worker.cancel(reason="op")
                continue
            if kind == "flush":
                asyncio.create_task(worker.flush_pipeline(timeout=5.0))
                continue
            await worker.queue_frame(
                {
                    "text": lambda: TextFrame(arg),
                    "system": lambda: UserSpeakingFrame(),
                    "interrupt": lambda: InterruptionFrame(),
                    "switch": lambda: ManuallySwitchServiceFrame(service=by_name[arg]),
                    "metadata": lambda: ServiceMetadataFrame(service_name=arg),
                    "update": lambda: LLMUpdateSettingsFrame(delta=LLMSettings(), reach_inactive_services=arg == "all"),
                    "context": lambda: LLMContextFrame(context=LLMContext(messages=[{"role": "user", "content": arg}])),
                    "end": lambda: EndFrame(),
                    "stop": lambda: StopFrame(),
                    "end_worker": lambda: EndWorkerFrame(reason="up"),
                    "cancel_worker": lambda: CancelWorkerFrame(reason="up"),
                }[kind](),
                direction,
            )

    driver = asyncio.create_task(drive())
    await worker.run(WorkerParams(task_manager=TaskManager()))
    await asyncio.sleep(0)
    note("over")
    driver.cancel()
    return trace


MODES = ["pass", "pass", "drop", "tag", "echo", "greet", "hiccup"]
# No sum of these meets another at the same instant: what happens then is up to the event loop.
DELAYS = [0, 0, 3.11, 7.23, 13.47, 26.79]


def scenario(rng, topology):
    switching = topology in ("switcher3", "nested")
    llm = topology == "llm3"
    modes = ["llm"] if llm else MODES + (["fail", "fail"] if switching or topology == "chain" else [])
    # Nor do two processors finish at the same instant.
    delays = [round(d + i * 0.17, 2) for i, d in enumerate(rng.choices(DELAYS, k=3))]
    actors = [
        {"name": f"p{i}", "mode": rng.choice(modes), "delay": delays[i], "fails": llm and i < 2 and rng.random() < 0.6}
        for i in range(3)
    ]
    kinds = ["text"] * 6 + ["system", "interrupt"]
    if switching:
        kinds += ["switch", "switch", "metadata", "update"]
    if llm:
        kinds = ["context"] * 4 + ["interrupt", "switch", "text"]
    if topology == "chain":
        kinds += ["flush", "flush"]
    ops, at = [], 0
    for n in range(rng.randint(3, 8)):
        at += rng.choice([10, 10, 20, 50]) if n else 10
        kind = rng.choice(kinds)
        arg = f"t{n}"
        if kind == "switch":
            arg = f"p{rng.randrange(2 if topology == 'nested' else 3)}"
        if kind == "update":
            arg = rng.choice(["all", "active"])
        up = kind in ("text", "metadata", "context") and rng.random() < 0.2
        ops.append({"at": at, "kind": kind, "arg": arg, "up": up})
    last = rng.choice(["end", "end", "end", "stop", "cancel", "end_worker", "cancel_worker"])
    ops.append({"at": at + rng.choice([10, 100]), "kind": last, "arg": "", "up": last.endswith("_worker") and rng.random() < 0.7})
    worker_options = topology == "chain"
    return {
        "topology": topology,
        "actors": actors,
        "failover": rng.random() < 0.7,
        "pipeline_order": rng.random() < 0.5,
        "config": {
            "heartbeats": worker_options and rng.random() < 0.5,
            "idle_ms": rng.choice([0, 31.19, 64.37]) if worker_options else 0,
            "cancel_on_idle": rng.random() < 0.5,
            "policy": rng.choice(["continue", "end", "cancel"]) if worker_options else "continue",
        },
        "ops": ops,
    }


def main():
    out = []
    rng = random.Random(20260716)
    per = int(sys.argv[1]) if len(sys.argv) > 1 else 60
    for topology in ("chain", "parallel2", "parallel3", "sync2", "switcher3", "nested", "llm3"):
        for _ in range(per):
            sc = scenario(rng, topology)
            loop = VirtualLoop()
            asyncio.set_event_loop(loop)
            sc["trace"] = loop.run_until_complete(asyncio.wait_for(run(sc), 60))
            loop.close()
            out.append(sc)
    print("[" + ",\n".join(json.dumps(s, separators=(",", ":")) for s in out) + "]")


if __name__ == "__main__":
    main()
