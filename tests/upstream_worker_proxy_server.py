# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause
"""Exercise two native worker proxy activations against Pipecat's WebSocketProxyServer."""

import asyncio
import socket
from importlib.metadata import version

import uvicorn
from pipecat.bus.local import AsyncQueueBus
from pipecat.bus.messages import BusFrameMessage
from pipecat.frames.frames import (
    LLMFullResponseEndFrame,
    LLMFullResponseStartFrame,
    LLMTextFrame,
    TextFrame,
)
from pipecat.processors.frame_processor import FrameDirection
from pipecat.workers.base_worker import BaseWorker
from pipecat.workers.proxy.websocket.server import WebSocketProxyServer
from pipecat.workers.runner import WorkerRunner
from starlette.applications import Starlette
from starlette.routing import WebSocketRoute


class LocalWorker(BaseWorker):
    def __init__(self):
        super().__init__(name="py-worker")
        self.incoming = asyncio.Queue()

    async def on_bus_message(self, message):
        await super().on_bus_message(message)
        if isinstance(message, BusFrameMessage) and message.target == self.name:
            self.incoming.put_nowait(message)


async def exchange(websocket, sequence):
    assert websocket.headers.get("x-proxy-test") == "activation"
    await websocket.accept()
    worker = LocalWorker()
    proxy = WebSocketProxyServer(
        "py-proxy", websocket=websocket, worker_name=worker.name, remote_worker_name="rs-worker"
    )
    runner = WorkerRunner(name="py-runner", bus=AsyncQueueBus(), handle_sigint=False)
    await runner.add_workers(worker, proxy)
    disconnected = asyncio.Event()

    @proxy.event_handler("on_client_disconnected")
    async def on_disconnected(_proxy, _socket):
        disconnected.set()

    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(runner.run())
        try:
            message = await worker.incoming.get()
            assert (message.source, message.target, message.direction, message.bridge) == (
                "rs-worker", worker.name, FrameDirection.DOWNSTREAM, None
            )
            frame = message.frame
            assert type(frame) is TextFrame and frame.text == f"proxy ping {sequence}"
            assert frame.skip_tts is True and frame.append_to_context is False
            assert frame.includes_inter_frame_spaces is True and frame.metadata == {"probe": sequence}
            frame.text = f"proxy pong {sequence}"
            await worker.send_bus_message(BusFrameMessage(
                source=worker.name, target=message.source, frame=frame, direction=FrameDirection.UPSTREAM
            ))
            if sequence == 2:
                for position, expected in enumerate(
                    (LLMFullResponseStartFrame, LLMTextFrame, LLMFullResponseEndFrame)
                ):
                    message = await worker.incoming.get()
                    assert (message.source, message.target, message.direction, message.bridge) == (
                        "rs-worker", worker.name, FrameDirection.DOWNSTREAM, None
                    )
                    frame = message.frame
                    assert type(frame) is expected and frame.metadata == {"position": position}
                    if expected is LLMTextFrame:
                        assert frame.text == " native token"
                        assert frame.skip_tts is True and frame.append_to_context is False
                    else:
                        assert frame.skip_tts is None
                    frame.metadata["reply"] = worker.name
                    await worker.send_bus_message(BusFrameMessage(
                        source=worker.name, target=message.source, frame=frame,
                        direction=FrameDirection.UPSTREAM,
                    ))
            await disconnected.wait()
        finally:
            await runner.end()


async def main():
    if version("pipecat-ai") != "1.18.0":
        raise RuntimeError("requires pipecat-ai==1.18.0")
    done = asyncio.get_running_loop().create_future()
    accepted = 0

    async def endpoint(websocket):
        nonlocal accepted
        accepted += 1
        sequence = accepted
        try:
            assert sequence <= 2, "unexpected third connection"
            await asyncio.wait_for(exchange(websocket, sequence), 15)
            print(f"CLOSED {sequence}", flush=True)
            if sequence == 2:
                done.set_result(None)
        except Exception as error:
            if not done.done():
                done.set_exception(error)
            raise

    app = Starlette(routes=[WebSocketRoute("/worker", endpoint)])
    config = uvicorn.Config(app, log_level="warning", lifespan="off", timeout_graceful_shutdown=2)
    server = uvicorn.Server(config)
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(server.serve(sockets=[listener]))
            try:
                print(f"READY ws://127.0.0.1:{listener.getsockname()[1]}/worker", flush=True)
                await asyncio.wait_for(done, 35)
            finally:
                server.should_exit = True
    print("PASS", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
