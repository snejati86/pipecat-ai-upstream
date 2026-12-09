# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause

"""Run the official named-job responder on Redis."""

import argparse
import asyncio
from importlib.metadata import version

from redis.asyncio import Redis
from pipecat.bus.network.redis import RedisBus

from upstream_jobs_responder import run_responder


async def serve(url, channel):
    if version("pipecat-ai") != "1.18.0":
        raise RuntimeError("requires pipecat-ai[redis]==1.18.0")
    async with Redis.from_url(url) as redis:
        await run_responder(RedisBus(redis=redis, channel=channel))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("redis_url")
    parser.add_argument("channel")
    args = parser.parse_args()
    asyncio.run(serve(args.redis_url, args.channel))
