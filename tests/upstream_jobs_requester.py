# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause

"""Exercise an official Pipecat worker against a native named job handler."""

import asyncio

from pipecat.bus.messages import BusJobUpdateMessage, BusJobUpdateUrgentMessage
from pipecat.pipeline.job_context import JobError, JobGroupError, JobParams, JobStatus
from pipecat.workers.base_worker import BaseWorker
from pipecat.workers.runner import WorkerRunner

NATIVE = "rs-worker"


class Requester(BaseWorker):
    def __init__(self):
        super().__init__(name="py-worker")
        self.responses = asyncio.Queue()
        self.updates = asyncio.Queue()

    async def on_job_update(self, message):
        self.updates.put_nowait(message)

    async def on_job_response(self, message):
        await self.responses.put(message)

    async def response(self, job_id, expected):
        message = await self.responses.get()
        assert (message.source, message.target, message.job_id) == (NATIVE, self.name, job_id)
        assert message.status == expected, (message.status, expected)
        return message.response


async def exercise_progress(worker):
    job_id = await worker.request_job(NATIVE, params=JobParams(name="progress", timeout=7))
    for cls, payload in [(BusJobUpdateMessage, {"phase": "started"}), (BusJobUpdateUrgentMessage, None)]:
        update = await worker.updates.get()
        assert type(update) is cls, (type(update), cls)
        assert (update.source, update.target, update.job_id) == (NATIVE, worker.name, job_id)
        assert update.update == payload
        await worker.request_job_update(job_id, NATIVE)
    assert await worker.response(job_id, JobStatus.COMPLETED) == {"done": True}


async def exercise(worker, check_fail, check_progress):
    params = JobParams(name="echo", payload={"value": 42}, timeout=5)
    async with worker.job(NATIVE, params=params) as echo:
        pass
    assert echo.response == params.payload
    assert await worker.response(echo.job_id, JobStatus.COMPLETED) == params.payload

    if check_fail:
        params = JobParams(name="fail", payload={}, timeout=5)
        try:
            async with worker.job(NATIVE, params=params) as fail:
                pass
        except JobError:
            pass
        else:
            raise AssertionError("expected the Rust job error to fail the Python job context")
        detail = await worker.response(fail.job_id, JobStatus.ERROR)
        assert detail == {"error": "native failure"}, detail

    if check_progress:
        await exercise_progress(worker)

    params = JobParams(name="hang", payload={"marker": "python-timeout"}, timeout=0.75)
    job_id = await worker.request_job(NATIVE, params=params)
    group = worker.job_groups[job_id]
    try:
        await group.wait()
    except JobGroupError as error:
        assert str(error) == "timeout", str(error)
    else:
        raise AssertionError("the hanging job completed before the Python timeout")
    # The local timer removes the group, then the native handler's cancellation
    # acknowledgment arrives separately through BaseWorker.on_job_response.
    await worker.response(job_id, JobStatus.CANCELLED)


async def run_jobs(bus, check_fail=True, check_progress=True, *, after_jobs=None):
    runner = WorkerRunner(name="py-runner", bus=bus, handle_sigint=False)
    worker = Requester()
    await runner.add_workers(worker)
    ready = asyncio.Event()
    remote = asyncio.get_running_loop().create_future()

    @runner.event_handler("on_ready")
    async def on_ready(_runner):
        ready.set()

    async def discovered(data):
        if not remote.done():
            remote.set_result(data)

    await runner.registry.watch(NATIVE, discovered)
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(runner.run())
        try:
            await ready.wait()
            print("READY", flush=True)
            discovered = await remote
            assert (discovered.worker_name, discovered.runner) == (NATIVE, "rs-runner")
            await exercise(worker, check_fail, check_progress)
            if after_jobs is not None:
                await after_jobs(worker)
        finally:
            # Auto-end after stopping the local worker even on a non-echoing bus.
            await worker.stop()
