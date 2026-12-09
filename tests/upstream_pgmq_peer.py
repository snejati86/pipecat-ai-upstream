# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause

"""Run Pipecat's official worker on a PostgreSQL database with PGMQ installed."""

import asyncio
import os
import sys
from importlib.metadata import version

from pgmq.async_queue import PGMQueue
from pipecat.bus.messages import BusFrameMessage
from pipecat.bus.network.pgmq import PgmqBus
from pipecat.frames.frames import (
    LLMFullResponseEndFrame, LLMFullResponseStartFrame, LLMTextFrame, TextFrame,
)
from pipecat.processors.frame_processor import FrameDirection
from pipecat.workers.base_worker import BaseWorker
from pipecat.workers.runner import WorkerRunner


class EchoWorker(BaseWorker):
    async def start(self):
        self.part = 0
        await super().start()
        print("READY", flush=True)

    async def on_bus_message(self, msg):
        if not isinstance(msg, BusFrameMessage):
            await super().on_bus_message(msg)
            return
        if msg.target != self.name:
            return
        assert msg.source == "rs-worker"
        assert self.registry.get(msg.source) is not None
        assert msg.direction is FrameDirection.UPSTREAM
        frame = msg.frame
        if type(frame) is TextFrame:
            if frame.text == "finish":
                assert self.part == 3
                await self.stop()
                return
            assert frame.text == "from Rust"
            assert frame.skip_tts is True and frame.append_to_context is False
            assert frame.metadata == {"from": "rust"}
            frame.text = "from Python"
        else:
            assert type(frame) is (LLMFullResponseStartFrame, LLMTextFrame, LLMFullResponseEndFrame)[self.part]
            assert frame.pts == 8000 + self.part
            assert frame.metadata == {"part": self.part}
            assert frame.skip_tts is (True, False, None)[self.part]
            if isinstance(frame, LLMTextFrame):
                assert frame.text == "answer"
                assert frame.append_to_context is False
                assert frame.includes_inter_frame_spaces is False
            self.part += 1
        await self.send_bus_message(BusFrameMessage(
            source=self.name, target=msg.source, frame=msg.frame,
            direction=FrameDirection.DOWNSTREAM,
        ))


async def run_worker(bus):
    if "--respond" in sys.argv[2:]:
        from upstream_jobs_responder import run_responder

        await run_responder(bus)
        return
    if "--jobs" in sys.argv[2:]:
        from pipecat.pipeline.job_context import JobParams, JobStatus
        from upstream_jobs_requester import NATIVE, run_jobs

        async def wait_for_native_shutdown(worker):
            job_id = await worker.request_job(NATIVE, params=JobParams(name="until_shutdown"))
            assert await worker.response(job_id, JobStatus.CANCELLED) is None

        await asyncio.wait_for(run_jobs(bus, after_jobs=wait_for_native_shutdown), timeout=30)
        print("PASS", flush=True)
        return
    runner = WorkerRunner(bus=bus, name="py-runner", handle_sigint=False)
    await runner.add_workers(EchoWorker(name="py-worker"))
    await asyncio.wait_for(runner.run(), timeout=25)


async def main():
    if version("pipecat-ai") != "1.18.0":
        raise RuntimeError("requires pipecat-ai[pgmq]==1.18.0")
    connection = dict(host=os.environ["PGHOST"], port=int(os.environ["PGPORT"]),
                      database=os.environ["PGDATABASE"], password=os.environ.get("PGPASSWORD", ""))
    if "--isolated" in sys.argv[2:]:
        import asyncpg
        from pipecat.bus.network.pgmq_backends import IsolatedPgmqBackend

        async with asyncpg.create_pool(**connection, user=os.environ["PGUSER"], min_size=2, max_size=3) as pool:
            await run_worker(PgmqBus(backend=IsolatedPgmqBackend(pool), channel=sys.argv[1], max_poll_seconds=1))
        return

    pg = PGMQueue(**connection, username=os.environ["PGUSER"], pool_size=3)
    await pg.init(init_extension=False)
    try:
        await run_worker(PgmqBus(pgmq=pg, channel=sys.argv[1], max_poll_seconds=1))
    finally:
        await pg.pool.close()


if __name__ == "__main__":
    asyncio.run(main())
