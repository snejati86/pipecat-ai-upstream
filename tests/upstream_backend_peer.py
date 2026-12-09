# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause
"""Serve the official Pipecat backend LLM worker on a test Redis channel."""

import argparse
import asyncio
import json
import sys
from importlib.metadata import version

from aiohttp import web
from redis.asyncio import Redis
from pipecat.bus.network.redis import RedisBus
from pipecat.services.openai.llm import OpenAILLMService
from pipecat.workers.llm.backend_llm_worker import BackendLLMWorker
from pipecat.workers.runner import WorkerRunner


async def serve(redis_url, channel):
    if version("pipecat-ai") != "1.18.0":
        raise RuntimeError("requires pipecat-ai[redis]==1.18.0")
    release = asyncio.Event()

    async def complete(request):
        body = await request.json()
        assert body["model"] == "local-backend" and body["stream"]
        last_user = next(m for m in reversed(body["messages"]) if m["role"] == "user")
        if last_user["content"] == "hold":
            print("HOLDING", flush=True)
            await asyncio.wait_for(release.wait(), 15)
        chunk = {
            "id": "chatcmpl-local", "created": 1, "model": "local-backend",
            "object": "chat.completion.chunk",
            "choices": [{"index": 0, "delta": {"content": ">>backend reply"}, "finish_reason": None}],
        }
        return web.Response(
            content_type="text/event-stream",
            text=f"data: {json.dumps(chunk)}\n\ndata: [DONE]\n\n",
        )

    app = web.Application()
    app.router.add_post("/v1/chat/completions", complete)
    http = web.AppRunner(app)
    await http.setup()
    try:
        site = web.TCPSite(http, "127.0.0.1", 0)
        await site.start()
        host, port = http.addresses[0]
        llm = OpenAILLMService(
            base_url=f"http://{host}:{port}/v1", api_key="loopback-only",
            settings=OpenAILLMService.Settings(model="local-backend"),
        )
        backend = BackendLLMWorker(name="py-backend", llm=llm)
        @backend.event_handler("on_job_cancelled")
        async def on_job_cancelled(_worker, _message):
            print("DETACHED", flush=True)

        async with Redis.from_url(redis_url) as redis:
            runner = WorkerRunner(name="py-runner", bus=RedisBus(redis=redis, channel=channel),
                                  handle_sigint=False)
            await runner.add_workers(backend)
            ready = asyncio.Event()

            @runner.event_handler("on_ready")
            async def on_ready(_runner):
                ready.set()

            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(runner.run())
                try:
                    await asyncio.wait_for(ready.wait(), 15)
                    print("READY", flush=True)
                    while True:
                        line = await asyncio.to_thread(sys.stdin.readline)
                        if not line or line.strip() == "QUIT":
                            break
                        if line.strip() != "RELEASE":
                            raise ValueError(f"unexpected fixture command: {line!r}")
                        release.set()
                finally:
                    release.set()
                    await runner.end()
    finally:
        await http.cleanup()


if __name__ == "__main__":
    args = argparse.ArgumentParser()
    args.add_argument("redis_url")
    args.add_argument("channel")
    options = args.parse_args()
    asyncio.run(serve(options.redis_url, options.channel))
