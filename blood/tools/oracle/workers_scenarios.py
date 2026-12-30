#!/usr/bin/env python3
"""Runs worker scenarios through upstream Pipecat and records what every worker saw and sent.

Usage: python tools/oracle/workers_scenarios.py > testdata/workers/scenarios.json
(a Python with upstream pipecat installed). `pipecat/workers/scenario_tests.blood` replays them.

Time is virtual: the event loop jumps to its next timer when it runs out of work.
"""

import asyncio
import json
import re
import selectors
import sys

from loguru import logger

logger.remove()

from pipecat.bus import AsyncQueueBus
from pipecat.bus.messages import *
from pipecat.pipeline.job_context import JobError, JobGroupError, JobGroupParams, JobParams, JobStatus
from pipecat.pipeline.job_decorator import job
from pipecat.workers import base_worker
from pipecat.workers.base_worker import BaseWorker, WorkerActivationArgs
from pipecat.workers.runner import WorkerRunner


class VirtualSelector(selectors.DefaultSelector):
    now = 0.0

    def select(self, timeout=None):
        if timeout is None:
            raise RuntimeError("deadlock")
        VirtualSelector.now += max(timeout, 0)
        return super().select(0)


class VirtualLoop(asyncio.SelectorEventLoop):
    def __init__(self):
        super().__init__(VirtualSelector())

    def time(self):
        return VirtualSelector.now


class FakeTime:
    @staticmethod
    def time():
        return 1000.0


base_worker.time = FakeTime

job_ids = {}


def jid(job_id):
    return job_ids.setdefault(job_id, f"j{len(job_ids) + 1}")


def show(v):
    return "-" if v is None else json.dumps(v, separators=(",", ":"))


class Script(BaseWorker):
    """A worker whose jobs do what their name says."""

    def __init__(self, name, active=True):
        super().__init__(name, active=active)
        self.log = []

    async def on_activated(self, args):
        self.log.append(f"activated {show(args)}")

    async def on_deactivated(self):
        self.log.append("deactivated")

    async def on_worker_ready(self, data):
        self.log.append(f"ready {data.worker_name}")

    async def on_worker_failed(self, data):
        self.log.append(f"failed {data.worker_name} {data.error}")

    async def on_job_request(self, m):
        self.log.append(f"request {jid(m.job_id)} {m.job_name or '-'} {show(m.payload)}")

    @job(name="echo")
    async def echo(self, m):
        self.log.append(f"echo {jid(m.job_id)}")
        await self.send_job_response(m.job_id, m.payload)

    @job(name="urgent")
    async def urgent(self, m):
        await self.send_job_update(m.job_id, {"p": 1}, urgent=True)
        await self.send_job_response(m.job_id, {"by": self.name}, urgent=True)

    @job(name="raise")
    async def raises(self, m):
        raise ValueError("boom")

    @job(name="decline")
    async def decline(self, m):
        await self.send_job_response(m.job_id, {"why": "no"}, status=JobStatus.FAILED)

    @job(name="stream")
    async def stream(self, m):
        await self.send_job_update(m.job_id, {"n": 0})
        await self.send_job_stream_start(m.job_id, {"s": 1})
        await self.send_job_stream_data(m.job_id, {"d": 1})
        await self.send_job_stream_data(m.job_id)
        await self.send_job_stream_end(m.job_id, {"e": 1})

    async def work(self, m):
        self.log.append(f"begin {jid(m.job_id)}")
        try:
            await asyncio.sleep(1.25 if self.name == "c" else 1.0)
        except asyncio.CancelledError:
            self.log.append(f"stopped {jid(m.job_id)}")
            raise
        self.log.append(f"finish {jid(m.job_id)}")
        await self.send_job_response(m.job_id, {"by": self.name})

    @job(name="work")
    async def work_together(self, m):
        await self.work(m)

    @job(name="work_in_turn", sequential=True)
    async def work_in_turn(self, m):
        await self.work(m)

    async def on_job_response(self, m):
        self.log.append(f"response {jid(m.job_id)} {m.source} {m.status} {show(m.response)}")

    async def on_job_error(self, m):
        self.log.append(f"error {jid(m.job_id)} {m.source}")

    async def on_job_update(self, m):
        self.log.append(f"update {jid(m.job_id)} {m.source} {show(m.update)}")

    async def on_job_update_requested(self, m):
        self.log.append(f"update_requested {jid(m.job_id)}")

    async def on_job_group_created(self, g):
        self.log.append(f"created {jid(g.job_id)} {','.join(g.worker_names)}")

    async def on_job_completed(self, r):
        self.log.append(f"completed {jid(r.job_id)} {show(r.responses)}")

    async def on_job_stream_start(self, m):
        self.log.append(f"stream_start {jid(m.job_id)} {show(m.data)}")

    async def on_job_stream_data(self, m):
        self.log.append(f"stream_data {jid(m.job_id)} {show(m.data)}")

    async def on_job_stream_end(self, m):
        self.log.append(f"stream_end {jid(m.job_id)} {show(m.data)}")

    async def on_job_cancelled(self, m):
        self.log.append(f"cancelled {jid(m.job_id)} {m.reason}")


class RecordingBus(AsyncQueueBus):
    def __init__(self):
        super().__init__()
        self.sent = {}

    async def send(self, m):
        text = type(m).__name__
        if m.target:
            text += f" to={m.target}"
        if getattr(m, "job_id", None):
            text += f" job={jid(m.job_id)}"
        if getattr(m, "reason", None):
            text += f" reason={m.reason}"
        if getattr(m, "error", None):
            text += f" error={m.error}"
        if isinstance(m, BusWorkerRegistryMessage):
            text += " " + ",".join(
                f"{w.name}:{w.parent or '-'}:{'on' if w.active else 'off'}" for w in m.workers
            )
        self.sent.setdefault(m.source, []).append(text)
        await super().send(m)


async def play(steps):
    job_ids.clear()
    bus = RecordingBus()
    runner = WorkerRunner(name="runner", bus=bus, handle_sigint=False)
    workers = {}
    contexts = []
    running = None
    groups = []

    async def context(w, targets, params, fail_after):
        try:
            async with w.job_group(*targets, params=params) as g:
                groups.append(g.job_id)
                if fail_after is not None:
                    await asyncio.sleep(fail_after)
                    raise ValueError("caller failed")
                async for e in g:
                    w.log.append(f"event {jid(g.job_id)} {e.type} {e.worker_name} {show(e.data)}")
            w.log.append(f"context done {show(g.responses)}")
        except JobGroupError as e:
            w.log.append(f"context error {e}")
        except ValueError as e:
            w.log.append(f"context left: {e}")

    for step in steps:
        op, *a = step
        if op == "add":
            worker = Script(a[0], active=a[1])
            workers.setdefault(a[0], worker)
            await runner.add_workers(worker)
        elif op == "add_child":
            workers[a[1]] = Script(a[1], active=a[2])
            await workers[a[0]].add_workers(workers[a[1]])
        elif op == "run":
            running = asyncio.ensure_future(runner.run(auto_end=a[0]))
        elif op == "watch":
            await workers[a[0]].watch_workers(a[1])
        elif op == "activate":
            await workers[a[0]].activate_worker(
                a[1], args=WorkerActivationArgs(metadata=a[2]) if a[2] else None, deactivate_self=a[3]
            )
        elif op == "deactivate":
            await workers[a[0]].deactivate_worker(a[1])
        elif op in ("request", "context", "context_fail"):
            params = JobGroupParams(name=a[2], payload=a[3], timeout=a[4], cancel_on_error=a[5])
            w = workers[a[0]]
            if op == "request":

                async def request(w=w, targets=a[1], params=params):
                    try:
                        groups.append(await w.request_job_group(*targets, params=params))
                    except JobGroupError as e:
                        w.log.append(f"request error {e}")

                contexts.append(asyncio.ensure_future(request()))
            else:
                contexts.append(
                    asyncio.ensure_future(
                        context(w, a[1], params, 0.5 if op == "context_fail" else None)
                    )
                )
        elif op == "cancel_group":
            await workers[a[0]].cancel_job_group(groups[a[1]], reason=a[2])
        elif op == "request_update":
            await workers[a[0]].request_job_update(groups[a[1]], a[2])
        elif op == "report_error":
            await workers[a[0]].send_bus_error_message(a[1])
        elif op == "end":
            await workers[a[0]].end(reason=a[1])
        elif op == "cancel":
            await workers[a[0]].cancel(reason=a[1])
        elif op == "end_worker":
            await bus.send(BusEndWorkerMessage(source="outside", target=a[0], reason=a[1]))
        elif op == "cancel_worker":
            await bus.send(BusCancelWorkerMessage(source="outside", target=a[0], reason=a[1]))
        elif op == "advance":
            await asyncio.sleep(a[0])
        else:
            raise ValueError(op)
        if op != "advance":
            await asyncio.sleep(0.001)
    done = running is not None and running.done()
    out = {
        "steps": steps,
        "logs": {n: list(w.log) for n, w in workers.items()},
        "sent": {source: list(texts) for source, texts in bus.sent.items()},
        "finished": done,
        "active": {n: w.active for n, w in workers.items()},
    }
    for t in contexts + ([running] if running else []):
        t.cancel()
    await asyncio.gather(*contexts, *([running] if running else []), return_exceptions=True)
    return out


RUN = [["add", "a", True], ["add", "b", True], ["run", False]]
RUN3 = [["add", "a", True], ["add", "b", True], ["add", "c", True], ["run", False]]
GO = ["advance", 5.0]


def ask(names, job_name, payload=None, timeout=None, cancel_on_error=True, op="request"):
    return [op, "a", names, job_name, payload, timeout, cancel_on_error]


SCENARIOS = {
    "start and end": RUN + [["end", "a", "bye"], GO],
    "cancel the session": RUN + [["cancel", "a", "stop"], GO],
    "auto end when roots finish": [
        ["add", "a", True], ["add", "b", True], ["run", True],
        ["end_worker", "a", "x"], ["end_worker", "b", None], GO,
    ],
    "no auto end": RUN + [["end_worker", "a", None], ["end_worker", "b", None], GO],
    "inactive worker": [
        ["add", "a", True], ["add", "b", False], ["run", False],
        ask(["b"], "echo", {"x": 1}), ["activate", "a", "b", {"m": 1}, False],
        ask(["b"], "echo", {"x": 2}), ["deactivate", "a", "b"], ask(["b"], "echo", {"x": 3}), GO,
    ],
    "hand off": [
        ["add", "a", True], ["add", "b", False], ["run", False],
        ["activate", "a", "b", None, True], ["activate", "b", "a", {"k": [1]}, True], GO,
    ],
    "activation before start": [
        ["add", "a", False], ["run", False], ["add", "b", True], ["activate", "b", "a", None, False], GO,
    ],
    "children end with their parent": RUN + [
        ["add_child", "a", "c1", True], ["add_child", "a", "c2", False], ["add_child", "c1", "g", True],
        ["report_error", "c1", "oops"], ["report_error", "b", "root oops"],
        ["end_worker", "a", "done"], GO,
    ],
    "children are cancelled with their parent": RUN + [
        ["add_child", "a", "c1", True], ["add_child", "c1", "g", True], ["cancel_worker", "a", "why"], GO,
    ],
    "cancel reaches children on session cancel": RUN + [["add_child", "b", "c1", True], ["cancel", "b", None], GO],
    "echo": RUN + [ask(["b"], "echo", {"x": 1}), GO],
    "null response": RUN + [ask(["b"], "echo"), GO],
    "unrouted job": RUN + [ask(["b"], "other", {"x": 1}), ask(["b"], None), GO, ["end_worker", "b", None], GO],
    "group": RUN3 + [ask(["b", "c"], "echo", {"x": 1}), GO],
    "group with one worker left": RUN3 + [ask(["b", "c"], "work", timeout=0.5), GO],
    "urgent": RUN + [ask(["b"], "urgent"), GO],
    "raise": RUN + [ask(["b"], "raise"), GO],
    "raise cancels the group": RUN3 + [ask(["b", "c"], "raise"), GO],
    "decline without cancel": RUN3 + [ask(["b", "c"], "decline", cancel_on_error=False), GO],
    "stream": RUN + [ask(["b"], "stream"), GO],
    "context stream": RUN + [ask(["b"], "stream", op="context"), GO],
    "context error": RUN + [ask(["b"], "raise", op="context"), GO],
    "context timeout": RUN + [ask(["b"], "work", timeout=0.25, op="context"), GO],
    "context left with an error": RUN + [ask(["b"], "work", op="context_fail"), GO],
    "context done": RUN3 + [ask(["b", "c"], "work", timeout=3.0, op="context"), GO],
    "context cancelled with no reason": RUN + [
        ask(["b"], "work", op="context"), ["cancel_group", "a", 0, None], GO,
    ],
    "context cancelled with a reason": RUN + [
        ask(["b"], "work", op="context"), ["cancel_group", "a", 0, "enough"], GO,
    ],
    "in parallel": RUN + [ask(["b"], "work"), ask(["b"], "work"), ask(["b"], "work"), GO],
    "in turn": RUN + [ask(["b"], "work_in_turn"), ask(["b"], "work_in_turn"), ask(["b"], "work_in_turn"), GO],
    "in turn, holder cancelled": RUN + [
        ask(["b"], "work_in_turn"), ask(["b"], "work_in_turn"), ["advance", 0.5],
        ["cancel_group", "a", 0, "x"], GO,
    ],
    "in turn, waiter cancelled": RUN + [
        ask(["b"], "work_in_turn"), ask(["b"], "work_in_turn"), ask(["b"], "work_in_turn"),
        ["cancel_group", "a", 1, "x"], GO,
    ],
    "update requested": RUN + [
        ask(["b"], "work"), ["request_update", "a", 0, "b"], GO, ["request_update", "a", 0, "b"], GO,
    ],
    "worker stops with jobs": RUN + [
        ask(["b"], "work"), ask(["b"], "work_in_turn"), ask(["b"], "work_in_turn"), ["advance", 0.5],
        ["end_worker", "b", None], GO,
    ],
    "requester stops": RUN + [ask(["b"], "work"), ["end_worker", "a", None], GO],
    "wait for a worker": RUN + [
        ask(["c"], "echo", {"x": 1}, op="context"), ["advance", 0.5], ["add", "c", True], GO,
    ],
    "worker never comes": RUN + [ask(["b", "c"], "echo", timeout=0.5), GO],
    "timeout covers the wait": RUN + [
        ask(["c"], "work", timeout=1.5, op="context"), ["advance", 1.0], ["add", "c", True], GO,
    ],
    "watch": RUN + [["watch", "a", "b"], ["watch", "a", "b"], ["watch", "a", "z"], ["add", "z", True], GO],
    "session cancelled with jobs": RUN + [ask(["b"], "work"), ask(["b"], "other"), ["cancel", "b", "x"], GO],
    "session ended with jobs": RUN + [ask(["b"], "work", op="context"), ["end", "a", "x"], GO],
    "parent ends while children work": RUN + [
        ["add_child", "b", "c", True], ["add_child", "b", "d", True],
        ask(["c", "d"], "work", op="context"), ask(["b"], "work_in_turn"), ["end_worker", "b", "x"],
        ask(["b", "c"], "echo", {"x": 2}), GO,
    ],
    "activate twice": RUN + [
        ["activate", "a", "b", {"n": 1}, False], ["activate", "a", "b", None, False],
        ["deactivate", "a", "b"], ["deactivate", "a", "b"], ["activate", "a", "b", {"n": 2}, False], GO,
    ],
    "three generations are cancelled": RUN + [
        ["add_child", "b", "c", True], ["add_child", "c", "d", False], ["add_child", "d", "e", True],
        ["report_error", "e", "bad"], ["cancel", "c", "stop"], GO,
    ],
    "zero timeout after waiting": RUN + [
        ask(["c"], "work", timeout=0.5, op="context"), ["advance", 0.25], ["add", "c", False], GO,
    ],
    "a stopped worker still answers": RUN + [["end_worker", "b", None], ask(["b"], "echo", {"x": 1}), GO],
    "events before the wait ends": RUN + [ask(["b", "z"], "echo", op="context"), GO, ["end_worker", "a", None], GO],
    "same name twice": RUN + [["add", "b", True], GO],
}


def main():
    out = {}
    for name, steps in SCENARIOS.items():
        VirtualSelector.now = 0.0
        loop = VirtualLoop()
        asyncio.set_event_loop(loop)
        out[name] = loop.run_until_complete(asyncio.wait_for(play(steps), 1000))
        loop.close()
    json.dump(out, sys.stdout, indent=1)
    print()


main()
