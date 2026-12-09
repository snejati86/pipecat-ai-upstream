# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause

"""Exchange worker snapshots and addressed TextFrames over a running Redis server."""

import argparse
import asyncio
from collections import deque
from importlib.metadata import version

from redis.asyncio import Redis

from pipecat.bus.messages import BusFrameMessage, BusWorkerRegistryMessage
from pipecat.bus.network.redis import RedisBus
from pipecat.bus.subscriber import BusSubscriber
from pipecat.frames.frames import (
    LLMFullResponseEndFrame, LLMFullResponseStartFrame, LLMTextFrame, TextFrame,
)
from pipecat.processors.frame_processor import FrameDirection
from pipecat.registry.registry import WorkerRegistry
from pipecat.registry.types import WorkerReadyData, WorkerRegistryEntry
from pipecat.utils.asyncio.task_manager import TaskManager


class Inbox(BusSubscriber):
    name = "py-worker"

    def __init__(self):
        self.messages = asyncio.Queue()

    async def on_bus_message(self, message):
        self.messages.put_nowait(message)


async def exchange(url, channel):
    if version("pipecat-ai") != "1.18.0":
        raise RuntimeError("requires pipecat-ai[redis]==1.18.0")
    async with Redis.from_url(url) as client:
        bus = RedisBus(redis=client, channel=channel)
        inbox = Inbox()
        registry = WorkerRegistry("py-runner")
        await bus.setup(TaskManager())
        await bus.subscribe(inbox)
        await bus.start()

        async def announce():
            await bus.send(BusWorkerRegistryMessage(
                source="py-runner", runner="py-runner",
                workers=[WorkerRegistryEntry(inbox.name, active=True, bridged=True)],
            ))

        async def send_frame(frame):
            await bus.send(BusFrameMessage(
                source=inbox.name, target="rs-worker", frame=frame,
                direction=FrameDirection.DOWNSTREAM,
            ))

        try:
            await announce()
            subscribed = False
            seen_runner = False
            pending = deque()
            while True:
                message = await inbox.messages.get()
                if isinstance(message, BusWorkerRegistryMessage):
                    if message.runner == "py-runner" and not subscribed:
                        subscribed = True
                        print("READY", flush=True)
                    if (message.source, message.runner) != ("rs-runner", "rs-runner"):
                        continue
                    if not seen_runner:
                        seen_runner = True
                        await announce()
                    for worker in message.workers:
                        if worker.name == "rs-worker" and await registry.register(
                            WorkerReadyData(worker.name, message.runner)
                        ):
                            frame = TextFrame("from Python")
                            frame.skip_tts = True
                            frame.append_to_context = False
                            frame.includes_inter_frame_spaces = True
                            await send_frame(frame)
                elif isinstance(message, BusFrameMessage) and message.target == inbox.name:
                    assert message.source == "rs-worker"
                    assert message.direction == FrameDirection.UPSTREAM
                    assert registry.get(message.source) is not None
                    actual = message.frame
                    if not pending:
                        assert type(actual) is TextFrame
                        assert actual.text == "echo from Python"
                        assert actual.skip_tts is True
                        assert actual.append_to_context is False
                        assert actual.includes_inter_frame_spaces is True
                        pending.extend([
                            LLMFullResponseStartFrame(), LLMTextFrame("streamed answer"),
                            LLMFullResponseEndFrame(),
                        ])
                        for index, frame in enumerate(pending):
                            frame.pts = 3500 + index
                            frame.metadata["part"] = index
                            frame.skip_tts = (None, False, True)[index]
                            if isinstance(frame, LLMTextFrame):
                                frame.append_to_context = False
                                frame.includes_inter_frame_spaces = False
                            await send_frame(frame)
                        continue
                    expected = pending.popleft()
                    assert type(actual) is type(expected)
                    assert actual.pts == expected.pts
                    assert actual.metadata == expected.metadata
                    assert actual.skip_tts is expected.skip_tts
                    if isinstance(expected, LLMTextFrame):
                        assert actual.text == expected.text
                        assert actual.append_to_context is False
                        assert actual.includes_inter_frame_spaces is False
                    if not pending:
                        await send_frame(TextFrame("confirmed"))
                        return
        finally:
            await bus.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("url")
    parser.add_argument("channel")
    args = parser.parse_args()
    asyncio.run(asyncio.wait_for(exchange(args.url, args.channel), 20))
