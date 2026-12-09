# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause

"""Run a Pipecat 1.18.0 worker that dispatches real jobs to a Redis-connected Rust worker."""

import argparse
import asyncio
from importlib.metadata import version

from redis.asyncio import Redis

from pipecat.bus.network.redis import RedisBus

from upstream_jobs_requester import run_jobs


async def main(url, channel, check_fail, check_progress):
    if version("pipecat-ai") != "1.18.0":
        raise RuntimeError("requires pipecat-ai[redis]==1.18.0")
    async with Redis.from_url(url) as client:
        bus = RedisBus(redis=client, channel=channel)
        await run_jobs(bus, check_fail, check_progress)
    print("PASS", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("redis_url")
    parser.add_argument("channel")
    parser.add_argument("--check-fail", action="store_true")
    parser.add_argument("--check-progress", action="store_true")
    args = parser.parse_args()
    asyncio.run(asyncio.wait_for(main(args.redis_url, args.channel, args.check_fail, args.check_progress), 25))
