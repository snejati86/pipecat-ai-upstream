# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause

"""Exercise the official Pipecat 1.18.0 RTVI UI models over WebSocket."""

import asyncio
import base64
import math
import struct
import sys
from importlib.metadata import version

import aiohttp
from pipecat.audio.utils import calculate_audio_volume
from pipecat.frames.frames import InputTransportMessageFrame, OutputTransportMessageFrame
from pipecat.processors.frameworks.rtvi.models import (
    BotReady,
    BotAudioLevelMessage,
    FlowNodeEnteredMessage,
    Message,
    PROTOCOL_VERSION,
    RawAudioData,
    UICancelJobGroupData,
    UICancelJobGroupMessage,
    UICommandMessage,
    UIEventData,
    UIEventMessage,
    UIJobGroupMessage,
    UISnapshotData,
    UISnapshotMessage,
    UserAudioLevelMessage,
)
from pipecat.serializers.protobuf import ProtobufFrameSerializer


async def run(url):
    assert version("pipecat-ai") == "1.18.0"
    codec = ProtobufFrameSerializer()
    async with aiohttp.ClientSession() as session, session.ws_connect(url) as ws:
        async def send(message):
            payload = message.model_dump(exclude_none=True)
            await ws.send_bytes(await codec.serialize(OutputTransportMessageFrame(message=payload)))

        async def read(kind):
            async with asyncio.timeout(5):
                while True:
                    frame = await codec.deserialize(await ws.receive_bytes())
                    if isinstance(frame, InputTransportMessageFrame) and frame.message["type"] == kind:
                        return frame.message

        async def command(name):
            event = UICommandMessage.model_validate(await read("ui-command"))
            assert event.data.command == name
            return event.data.payload

        async def job_event(kind):
            event = UIJobGroupMessage.model_validate(await read("ui-job-group"))
            assert event.data.kind == kind
            return event.data

        await send(Message(type="client-ready", id="ready", data={"version": PROTOCOL_VERSION}))
        assert BotReady.model_validate(await read("bot-ready")).id == "ready"

        await send(Message(type="ui-snapshot", id="bad-tree", data={
            "tree": {"root": {"ref": "root", "role": "main", "children": [{"ref": "missing-role"}]},
                     "captured_at": 1},
        }))
        assert (await read("error-response"))["id"] == "bad-tree"

        tree = {"root": {"ref": "root", "role": "main", "children": [
            {"ref": "input", "role": "textbox", "state": ["focused"], "platform": "web"}
        ]}, "captured_at": 123, "selection": {"ref": "input", "text": "hello", "direction": "forward"},
            "viewport": {"width": 640}}
        await send(UISnapshotMessage(id="snapshot-1", data=UISnapshotData.model_validate({"tree": tree})))
        assert await command("snapshot") == {"request": "snapshot-1", "tree": tree}

        await send(UIEventMessage(id="click-1", data=UIEventData(event="render", payload={"format": "png"})))
        assert await command("ack") == {"request": "click-1", "event": "render", "payload": {"format": "png"}}
        flow = FlowNodeEnteredMessage.model_validate(await read("flow-node-entered"))
        assert flow.data.node == "rendering.active" and flow.data.previous_node == "idle"
        assert flow.data.parent == "rendering" and flow.data.metadata == {"mode": "render"}
        started = await job_event("group_started")
        assert started.workers == ["renderer"] and started.cancellable and started.at > 0
        assert started.label == "Rendering"
        update = await job_event("job_update")
        assert update.job_id == started.job_id and update.worker_name == "renderer" and update.data == {"fraction": 0.25}

        await send(UICancelJobGroupMessage(id="wrong", data=UICancelJobGroupData(job_id="unrelated")))
        assert await command("cancellation") == {"request": "wrong", "accepted": False, "reason": None}
        await send(UICancelJobGroupMessage(id="stop", data=UICancelJobGroupData(job_id=started.job_id, reason="User stop")))
        assert await command("cancellation") == {"request": "stop", "accepted": True, "reason": "User stop"}
        completed = await job_event("job_completed")
        assert completed.job_id == started.job_id and completed.status == "cancelled"
        assert (await job_event("group_completed")).job_id == started.job_id

        rate = 16000
        samples = [round(8192 * math.sin(2 * math.pi * 440 * i / rate)) for i in range(6400)]
        pcm = struct.pack(f"<{len(samples)}h", *samples)
        await send(Message(type="raw-audio", id="audio", data=RawAudioData(
            base64Audio=base64.b64encode(pcm).decode(), sampleRate=rate, numChannels=1,
        ).model_dump()))
        expected = calculate_audio_volume(pcm, rate)
        user = UserAudioLevelMessage.model_validate(await read("user-audio-level"))
        bot = BotAudioLevelMessage.model_validate(await read("bot-audio-level"))
        assert math.isclose(user.data.value, expected, abs_tol=0.001), (user.data.value, expected)
        assert math.isclose(bot.data.value, expected, abs_tol=0.001), (bot.data.value, expected)

        await send(Message(type="disconnect-bot", id="exit", data={}))
        await ws.receive()


if __name__ == "__main__":
    asyncio.run(run(sys.argv[1]))
