# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause

"""Serve named jobs through Pipecat's official 1.18 worker and a supplied bus."""

import asyncio
import sys

from pipecat.bus.messages import BusJobUpdateRequestMessage
from pipecat.pipeline.job_context import JobStatus
from pipecat.pipeline.job_decorator import job
from pipecat.workers.base_worker import BaseWorker
from pipecat.workers.runner import WorkerRunner


class Responder(BaseWorker):
    def __init__(self):
        super().__init__(name="py-worker")
        self.progress_requests = {}

    @job(name="echo")
    async def echo(self, message):
        await self.send_job_response(message.job_id, message.payload)

    @job(name="fail")
    async def fail(self, message):
        await self.send_job_response(message.job_id, {"error": "rejected"}, status=JobStatus.FAILED)

    @job(name="error")
    async def error(self, message):
        await self.send_job_response(message.job_id, {"error": "broken"}, status=JobStatus.ERROR)

    @job(name="cancelled")
    async def cancelled(self, message):
        await self.send_job_response(message.job_id, None, status=JobStatus.CANCELLED)

    @job(name="progress")
    async def progress(self, message):
        assert (message.source, message.target) == ("rs-worker", self.name)
        requests = self.progress_requests[message.job_id] = asyncio.Queue()
        try:
            await self.send_job_update(message.job_id, {"phase": "started"})
            await requests.get()
            await self.send_job_update(message.job_id, None, urgent=True)
            await requests.get()
            await self.send_job_response(message.job_id, {"done": True})
        finally:
            self.progress_requests.pop(message.job_id, None)

    async def on_job_update_requested(self, message):
        assert type(message) is BusJobUpdateRequestMessage
        assert (message.source, message.target) == ("rs-worker", self.name)
        self.progress_requests[message.job_id].put_nowait(message)

    @job(name="hang")
    async def hang(self, message):
        assert (message.source, message.target) == ("rs-worker", self.name)
        print(f"START {message.job_id}", flush=True)
        await asyncio.Future()

    async def on_job_cancelled(self, message):
        # BaseWorker has already cancelled and awaited the handler. Its normal
        # cancellation path sends the addressed CANCELLED response after this hook.
        assert (message.source, message.target) == ("rs-worker", self.name)
        print(f"CANCEL {message.job_id}", flush=True)


async def run_responder(bus):
    runner = WorkerRunner(name="py-runner", bus=bus, handle_sigint=False)
    worker = Responder()
    await runner.add_workers(worker)
    ready = asyncio.Event()
    remote = asyncio.get_running_loop().create_future()

    @runner.event_handler("on_ready")
    async def started(_runner):
        ready.set()

    async def discovered(data):
        if not remote.done():
            remote.set_result(data)

    await runner.registry.watch("rs-worker", discovered)
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(runner.run())
        try:
            async with asyncio.timeout(20):
                await ready.wait()
                info = await remote
                assert (info.worker_name, info.runner) == ("rs-worker", "rs-runner")
            print("READY", flush=True)
            line = await asyncio.to_thread(sys.stdin.readline)
            if line and line.strip() != "QUIT":
                raise ValueError(f"unexpected command {line.strip()!r}")
        finally:
            # An isolated backend can exclude the sender from its fanout.
            # End our local fixture worker directly; the runner then auto-ends.
            await worker.stop()
