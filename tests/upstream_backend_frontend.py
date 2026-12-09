# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause

"""Use Pipecat's official frontend session to make requests of a native backend."""

import argparse
import asyncio
from importlib.metadata import version

from redis.asyncio import Redis
from pipecat.bus.network.redis import RedisBus
from pipecat.workers.base_worker import BaseWorker
from pipecat.workers.llm.backend_llm_worker import BackendIdle, BackendOutput, _BackendSession
from pipecat.workers.runner import WorkerRunner


async def exercise(url, channel):
    if version("pipecat-ai") != "1.18.0":
        raise RuntimeError("requires pipecat-ai[redis]==1.18.0")
    async with Redis.from_url(url) as redis:
        runner = WorkerRunner(name="py-runner", bus=RedisBus(redis=redis, channel=channel),
                              handle_sigint=False)
        frontend = BaseWorker(name="py-frontend")
        await runner.add_workers(frontend)
        remote = asyncio.get_running_loop().create_future()

        async def on_remote(data):
            if not remote.done():
                remote.set_result(data)

        await runner.registry.watch("rs-backend", on_remote)
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(runner.run())
            try:
                async with asyncio.timeout(20):
                    ready = await remote
                    assert (ready.runner, ready.worker_name) == ("rs-runner", "rs-backend")
                    async with _BackendSession(frontend, "rs-backend", timeout_secs=5) as session:
                        # __anext__ reads the initial attached update and keeps polling
                        # until there is a public event for the frontend.
                        pending = tasks.create_task(anext(session))
                        while not session.capabilities:
                            if pending.done():
                                raise AssertionError(f"stream ended before attach: {pending.result()}")
                            await asyncio.sleep(0.01)
                        assert session.capabilities == {"steering": False, "progress": True}
                        for index, text in enumerate(("first question", "follow-up")):
                            assert await session.send(text) == "idle"
                            output = await pending if index == 0 else await anext(session)
                            assert isinstance(output, BackendOutput)
                            assert (output.text, output.is_thought, output.prefers_spoken) == (
                                f"native {text}", False, True
                            )
                            assert isinstance(await anext(session), BackendIdle)
            finally:
                await runner.end()
    print("PASS", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("redis_url")
    parser.add_argument("channel")
    args = parser.parse_args()
    asyncio.run(exercise(args.redis_url, args.channel))
