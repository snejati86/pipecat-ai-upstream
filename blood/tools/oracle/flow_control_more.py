#!/usr/bin/env python3
"""A second set of recorded scenarios: nested compounds, longer branches first, frames pushed outside
processing, rejected credentials, fatal errors, short flushes, blocked starts, early cancels.

    python tools/oracle/flow_control_more.py [N] [SEED] > testdata/flow_control/scenarios_more.json

Same format as `flow_control.py`, whose processors and virtual clock it extends.
"""

import asyncio
import json
import random
import re
import sys

import flow_control as base
from flow_control import Behaviour, VirtualLoop

from pipecat.frames.frames import (
    CancelFrame, CancelTaskFrame, CancelWorkerFrame, EndFrame, EndTaskFrame, EndWorkerFrame, ErrorFrame, InterruptionFrame,
    InterruptionWorkerFrame, LLMContextFrame, LLMFullResponseEndFrame, LLMFullResponseStartFrame, LLMTextFrame,
    LLMUpdateSettingsFrame, ManuallySwitchServiceFrame, ServiceMetadataFrame, StartFrame,
    StopFrame, StopWorkerFrame, TextFrame, UserSpeakingFrame, VolumeFrame,
)
from pipecat.pipeline.llm_switcher import LLMSwitcher
from pipecat.pipeline.parallel_pipeline import ParallelPipeline as Par
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.service_switcher import (
    ServiceSwitcher, ServiceSwitcherStrategyFailover, ServiceSwitcherStrategyManual,
)
from pipecat.pipeline.sync_parallel_pipeline import FrameOrder, SyncParallelPipeline as Sync
from pipecat.pipeline.worker import PipelineParams, PipelineWorker, ProcessorUnusablePolicy
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.settings import LLMSettings
from pipecat.utils.asyncio.task_manager import TaskManager
from pipecat.utils.errors import ErrorCategory
from pipecat.workers.base_worker import WorkerParams

old_act = Behaviour.act


async def act(self, frame, direction):
    """The modes `flow_control.py` doesn't have."""
    mode, delay = self.mode, self.delay
    if mode == "eat_start" and isinstance(frame, StartFrame):
        return
    if type(frame) is TextFrame and mode in ("late", "reject", "fatal"):
        if mode == "late":
            # Passed on at once, and followed by another from a task of its own.
            await self.push_frame(frame, direction)

            async def later():
                await asyncio.sleep(delay / 1000)
                await self.push_frame(TextFrame(f"{self.name}+{frame.text}"), direction)

            self.create_task(later())
            return
        if delay:
            await asyncio.sleep(delay / 1000)
        if mode == "reject":
            await self.push_error("bad key", category=ErrorCategory.AUTHENTICATION)
        else:
            await self.push_error("dead", fatal=True)
        await self.push_frame(frame, direction)
        return
    await old_act(self, frame, direction)


Behaviour.act = act


def build(sc):
    llm = sc["topology"].startswith("llm")
    a = [(base.LLMActor if llm else base.Actor)(s) for s in sc["actors"]]
    strategy = ServiceSwitcherStrategyFailover if sc["failover"] else ServiceSwitcherStrategyManual
    order = FrameOrder.PIPELINE if sc["pipeline_order"] else FrameOrder.ARRIVAL
    match sc["topology"]:
        case "long_first":
            p = [Par([a[0], a[1]], [a[2]])]
        case "par_in_sync":
            p = [Sync([Par([a[0]], [a[1]])], [a[2]], frame_order=order)]
        case "sync_in_par":
            p = [Par([Sync([a[0]], [a[1]], frame_order=order)], [a[2]])]
        case "after_switcher":
            p = [ServiceSwitcher(a[:2], strategy), a[2]]
        case "switch_in_switch":
            p = [ServiceSwitcher([ServiceSwitcher(a[:2], strategy), a[2]], strategy)]
        case "switch_in_sync":
            p = [Sync([ServiceSwitcher(a[:2], strategy)], [a[2]], frame_order=order)]
        case "llm_plain":
            p = [LLMSwitcher(a, strategy, retry_on_failover=False)]
        case "llm_first":
            p = [LLMSwitcher(a[:2], strategy, retry_on_failover=True), a[2]]
    return a, p


async def run(sc):
    actors, processors = build(sc)
    by_name = {p.name: p for p in actors}
    trace = sc["trace"]
    loop = asyncio.get_running_loop()
    cfg = sc["config"]
    worker = PipelineWorker(
        Pipeline(processors), name="w", enable_rtvi=False, enable_turn_tracking=False,
        params=PipelineParams(
            enable_metrics=False, enable_usage_metrics=False, enable_heartbeats=cfg["heartbeats"],
            heartbeats_period_secs=0.04053, heartbeats_monitor_secs=0.05517,
        ),
        idle_timeout_secs=cfg["idle_ms"] / 1000 if cfg["idle_ms"] else None,
        cancel_on_idle_timeout=cfg["cancel_on_idle"], cancel_runner_on_idle_timeout=False,
        idle_timeout_frames=(TextFrame,), cancel_timeout_secs=0.5, start_timeout_secs=0.03333,
        processor_unusable_policy=ProcessorUnusablePolicy(cfg["policy"]),
    )

    def note(what):
        trace.append([round(loop.time() * 100_000), what])

    def on(event, fmt):
        async def handler(_worker, *args):
            note(fmt(*args))

        worker.add_event_handler(event, handler)

    def describe(frame):
        return re.sub(r"#[0-9]+", "", base.describe(frame))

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
        StartFrame, VolumeFrame,
    )
    worker.set_reached_upstream_filter(watched)
    worker.set_reached_downstream_filter(watched)

    async def flush(ms):
        if not await worker.flush_pipeline(timeout=ms / 1000):
            note("gave up")

    async def do(op):
        direction = FrameDirection.UPSTREAM if op["up"] else FrameDirection.DOWNSTREAM
        kind, arg = op["kind"], op["arg"]
        if kind == "cancel":
            return await worker.cancel(reason="op")
        if kind == "flush":
            asyncio.create_task(flush(float(arg)))
            return
        make = {
            "text": lambda: TextFrame(arg),
            "llm_text": lambda: LLMTextFrame(arg),
            "keep": lambda: VolumeFrame(volume=1.0),
            "system": lambda: UserSpeakingFrame(),
            "interrupt": lambda: InterruptionFrame(),
            "switch": lambda: ManuallySwitchServiceFrame(service=by_name[arg]),
            "metadata": lambda: ServiceMetadataFrame(service_name=arg),
            "update": lambda: LLMUpdateSettingsFrame(delta=LLMSettings(), reach_inactive_services=arg == "all"),
            "update_for": lambda: LLMUpdateSettingsFrame(delta=LLMSettings(), service=by_name[arg]),
            "context": lambda: LLMContextFrame(context=LLMContext(messages=[{"role": "user", "content": arg}])),
            "end": lambda: EndFrame(reason=arg),
            "stop": lambda: StopFrame(),
            "raw_cancel": lambda: CancelFrame(reason=arg),
            "end_worker": lambda: EndWorkerFrame(reason="up"),
            "end_task": lambda: EndTaskFrame(reason="up"),
            "stop_worker": lambda: StopWorkerFrame(),
            "cancel_worker": lambda: CancelWorkerFrame(reason="up"),
            "cancel_task": lambda: CancelTaskFrame(reason="up"),
            "interrupt_worker": lambda: InterruptionWorkerFrame(),
        }
        await worker.queue_frame(make[kind](), direction)

    for op in sc["early"]:
        await do(op)

    async def drive():
        for op in sc["ops"]:
            await asyncio.sleep(op["at"] / 1000 - loop.time())
            await do(op)

    driver = asyncio.create_task(drive())
    await worker.run(WorkerParams(task_manager=TaskManager()))
    await asyncio.sleep(0)
    driver.cancel()


TOPOLOGIES = (
    "long_first", "par_in_sync", "sync_in_par", "after_switcher", "switch_in_switch", "switch_in_sync",
    "llm_plain", "llm_first",
)


def odd_delay(rng):
    """Up to 30 ms, and never a whole number of them: operations happen on whole milliseconds."""
    return rng.randrange(30) + rng.randint(11, 89) / 100


def scenario(rng, topology):
    llm = topology.startswith("llm")
    switching = "switch" in topology
    modes = ["llm"] if llm else (
        ["pass"] * 3 + ["drop", "tag", "echo", "greet", "hiccup", "late", "late"]
        + (["fail", "reject", "reject"] if switching else ["reject", "fatal"])
    )
    if not llm and rng.random() < 0.04:
        modes = ["eat_start"]
    # In a parallel inside a sync parallel, the first branch done decides what makes the round.
    delays = [0 if topology != "par_in_sync" and rng.random() < 0.3 else odd_delay(rng) for _ in range(3)]
    actors = [
        {"name": f"p{i}", "mode": rng.choice(modes), "delay": delays[i], "fails": llm and rng.random() < 0.5}
        for i in range(3)
    ]
    # What a "late" processor pushes on its own mustn't meet anything else at one instant,
    # nor must an error, or the end of a response that failed.
    for a in actors:
        if a["mode"] in ("late", "llm", "hiccup", "fail", "reject", "fatal") and not a["delay"]:
            a["delay"] = odd_delay(rng)
    kinds = ["text"] * 6 + ["llm_text", "keep", "system", "interrupt", "interrupt", "interrupt_worker", "flush"]
    if switching:
        kinds += ["switch", "switch", "metadata", "update", "update_for"]
    if llm:
        kinds = ["context"] * 5 + ["interrupt", "interrupt", "switch", "switch", "llm_text", "flush"]
    service = lambda: f"p{rng.randrange(3)}"

    def op(at, n, kind):
        arg = f"t{n}"
        if kind in ("switch", "update_for"):
            arg = service()
        if kind == "metadata":
            arg = rng.choice([service(), "other"])
        if kind == "update":
            arg = rng.choice(["all", "active"])
        if kind == "flush":
            arg = str(round(rng.uniform(2, 60), 2))
        up = kind in ("text", "metadata", "context", "keep", "switch", "update", "interrupt_worker") and rng.random() < 0.25
        return {"at": at, "kind": kind, "arg": arg, "up": up}

    # Queued before `run`. One at most, and nothing for it to race against at that instant.
    heartbeats = rng.random() < 0.2
    alone = not heartbeats and not any(a["mode"] in ("late", "greet") for a in actors)
    early = [op(0, 90, rng.choice(["text", kinds[0]]))] if alone and rng.random() < 0.6 else []
    if rng.random() < 0.03:
        early.append({"at": 0, "kind": "cancel", "arg": "", "up": False})
    ops, at = [], 0
    for n in range(rng.randint(3, 9)):
        at += rng.choice([10, 10, 20, 50]) if n else 10
        ops.append(op(at, n, rng.choice(kinds)))
    last = rng.choice(["end", "end", "end", "stop", "cancel", "raw_cancel", "end_worker", "end_task", "stop_worker",
                       "cancel_worker", "cancel_task"])
    up = last.endswith(("_worker", "_task")) and rng.random() < 0.5
    ops.append({"at": at + rng.choice([10, 100]), "kind": last, "arg": "bye", "up": up})
    if rng.random() < 0.2:
        ops.append(op(ops[-1]["at"] + 10, 99, rng.choice(["text", "interrupt"])))
        ops.append({"at": ops[-1]["at"] + 10, "kind": "cancel", "arg": "", "up": False})
    return {
        "topology": topology, "actors": actors, "failover": rng.random() < 0.7, "pipeline_order": rng.random() < 0.5,
        "config": {
            "heartbeats": heartbeats,
            "idle_ms": rng.choice([0, 0, 31.19, 64.37]),
            "cancel_on_idle": rng.random() < 0.5,
            "policy": rng.choice(["continue", "continue", "end", "cancel"]),
        },
        "early": early, "ops": ops,
    }


async def record(sc):
    """Fill in the trace. Some pipelines never finish: those are watched for a minute."""
    task = asyncio.create_task(run(sc))
    _, pending = await asyncio.wait([task], timeout=60)
    sc["hangs"] = bool(pending)


def main():
    out = []
    per = int(sys.argv[1]) if len(sys.argv) > 1 else 40
    rng = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 77001)
    for topology in TOPOLOGIES:
        for _ in range(per):
            sc = scenario(rng, topology)
            loop = VirtualLoop()
            asyncio.set_event_loop(loop)
            sc["trace"] = []
            loop.run_until_complete(record(sc))
            out.append(sc)
    sys.stderr.close()  # Loops with a pipeline left hanging complain when they go.
    print("[" + ",\n".join(json.dumps(s, separators=(",", ":")) for s in out) + "]")


if __name__ == "__main__":
    main()
