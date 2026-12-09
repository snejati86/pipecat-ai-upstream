# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause
"""Run Pipecat's official worker WebSocket proxy client against a local Rust server."""

import argparse
import asyncio
from importlib.metadata import version

from pipecat.bus.local import AsyncQueueBus
from pipecat.bus.messages import BusFrameMessage, BusWorkerRegistryMessage
from pipecat.frames.frames import (
    LLMFullResponseEndFrame,
    LLMFullResponseStartFrame,
    LLMTextFrame,
    TextFrame,
)
from pipecat.processors.frame_processor import FrameDirection
from pipecat.workers.base_worker import BaseWorker
from pipecat.workers.proxy.websocket.client import WebSocketProxyClient
from pipecat.workers.runner import WorkerRunner


class LocalWorker(BaseWorker):
    def __init__(self):
        super().__init__(name="py-worker")
        self.remote_registry = asyncio.Queue()
        self.incoming = asyncio.Queue()

    async def on_bus_message(self, message):
        await super().on_bus_message(message)
        if isinstance(message, BusWorkerRegistryMessage) and message.source == "rs-proxy":
            self.remote_registry.put_nowait(message)
        if isinstance(message, BusFrameMessage) and message.target == self.name:
            self.incoming.put_nowait(message)


async def exchange_llm_response(worker):
    frames = [
        LLMFullResponseStartFrame(),
        LLMTextFrame("First"),
        LLMTextFrame(" token"),
        LLMFullResponseEndFrame(),
    ]
    frames[0].skip_tts = True
    frames[1].skip_tts = False
    frames[1].append_to_context = False
    frames[1].includes_inter_frame_spaces = False
    frames[2].skip_tts = True
    frames[2].append_to_context = True
    frames[2].includes_inter_frame_spaces = True
    frames[3].skip_tts = None
    for position, frame in enumerate(frames):
        frame.pts = 250_000_000 + position * 1_000_000
        frame.metadata["stream"] = {"sequence": position, "origin": "python"}
        await worker.send_bus_message(BusFrameMessage(
            source=worker.name, target="rs-worker", frame=frame,
            direction=FrameDirection.DOWNSTREAM,
        ))

    for expected in frames:
        message = await worker.incoming.get()
        assert (message.source, message.target, message.direction, message.bridge) == (
            "rs-worker", worker.name, FrameDirection.UPSTREAM, None)
        actual = message.frame
        assert type(actual) is type(expected), (actual, expected)
        assert actual.pts == expected.pts
        assert actual.metadata == expected.metadata
        assert actual.skip_tts is expected.skip_tts
        if isinstance(expected, LLMTextFrame):
            assert actual.text == expected.text
            assert actual.append_to_context is expected.append_to_context
            assert actual.includes_inter_frame_spaces is expected.includes_inter_frame_spaces


async def exercise(url):
    if version("pipecat-ai") != "1.18.0":
        raise RuntimeError("requires pipecat-ai==1.18.0")
    worker = LocalWorker()
    proxy = WebSocketProxyClient("py-proxy", url=url, remote_worker_name="rs-worker",
                                 local_worker_name=worker.name, active=False)
    runner = WorkerRunner(name="py-runner", bus=AsyncQueueBus(), handle_sigint=False)
    await runner.add_workers(worker, proxy)
    ready, connected = asyncio.Event(), asyncio.Event()

    @runner.event_handler("on_ready")
    async def on_ready(_):
        ready.set()

    @proxy.event_handler("on_connected")
    async def on_connected(_proxy, websocket):
        connected.set()

    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(runner.run())
        try:
            await ready.wait()
            assert not proxy.active and not connected.is_set()
            await worker.activate_worker(proxy.name)
            await connected.wait()
            registry = await worker.remote_registry.get()
            assert (registry.runner, registry.target) == ("rs-runner", None)
            assert [(entry.name, entry.active, entry.bridged) for entry in registry.workers] == [
                ("rs-worker", False, False)]
            frame = TextFrame("proxy ping")
            frame.skip_tts = True
            frame.includes_inter_frame_spaces = True
            frame.append_to_context = False
            frame.metadata["probe"] = 37
            await worker.send_bus_message(BusFrameMessage(source=worker.name, target="rs-worker",
                                                          frame=frame, direction=FrameDirection.DOWNSTREAM))
            response = await worker.incoming.get()
            assert (response.source, response.target, response.direction, response.bridge) == (
                "rs-worker", worker.name, FrameDirection.UPSTREAM, None)
            assert type(response.frame) is TextFrame
            assert response.frame.text == "proxy pong"
            assert response.frame.skip_tts is True
            assert response.frame.includes_inter_frame_spaces is True
            assert response.frame.append_to_context is False
            assert response.frame.metadata == {"probe": 37}
            await exchange_llm_response(worker)
        finally:
            await runner.end()
    print("PASS", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("url")
    asyncio.run(asyncio.wait_for(exercise(parser.parse_args().url), 25))
