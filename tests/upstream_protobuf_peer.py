# Copyright (c) 2024-2026, Daily
# SPDX-License-Identifier: BSD-2-Clause

"""Python peer for the optional live_python_peer Cargo integration test."""

import asyncio
import sys
from base64 import b64encode
from importlib.metadata import version

import aiohttp
from pipecat.frames.frames import (
    InputAudioRawFrame,
    InputTransportMessageFrame,
    OutputAudioRawFrame,
    OutputTransportMessageFrame,
    TranscriptionFrame,
)
from pipecat.processors.frameworks.rtvi.models import (
    BotOutputMessage,
    BotReady,
    BotStartedSpeakingMessage,
    BotStoppedSpeakingMessage,
    ErrorResponse,
    LLMFunctionCallStoppedMessage,
    Message,
    MetricsMessageData,
    PROTOCOL_VERSION,
    ServerResponse,
    UserInputMessage,
    UserTranscriptionMessage,
)
from pipecat.serializers.protobuf import ProtobufFrameSerializer


async def main(url):
    assert version("pipecat-ai") == "1.18.0"
    codec = ProtobufFrameSerializer()
    audio = OutputAudioRawFrame(
        audio=bytes.fromhex("ff ff 00 40"), sample_rate=16000, num_channels=1
    )
    async with aiohttp.ClientSession() as session, session.ws_connect(url) as ws:
        async def send(message_type, identifier, data=None):
            message = Message(label="rtvi-ai", type=message_type, id=identifier, data=data)
            await ws.send_bytes(
                await codec.serialize(OutputTransportMessageFrame(message=message.model_dump()))
            )

        async def receive():
            frame = await codec.deserialize(await ws.receive_bytes())
            assert isinstance(frame, InputTransportMessageFrame)
            return frame.message

        await send("client-ready", "ready", {"version": PROTOCOL_VERSION})
        ready = BotReady.model_validate(await receive())
        assert ready.id == "ready" and ready.data.version == PROTOCOL_VERSION

        await ws.send_bytes(await codec.serialize(audio))
        assert await receive() == {"peak": 16384}

        await send(
            "raw-audio",
            "raw",
            {"sampleRate": 16000, "numChannels": 1, "base64Audio": b64encode(b"\x00\x08").decode()},
        )
        assert await receive() == {"peak": 2048}

        assert ready.data.capabilities.audio_in and ready.data.capabilities.metrics is True

        speech = TranscriptionFrame("howdy", "speaker-1", "2026-01-01T00:00:00Z")
        await ws.send_bytes(await codec.serialize(speech))
        user = UserInputMessage.model_validate(await receive())
        assert user.data.final and user.data.input_type == "transcription"
        assert user.data.user_id == speech.user_id and user.data.text == speech.text
        transcript = UserTranscriptionMessage.model_validate(await receive())
        assert transcript.data.timestamp == speech.timestamp
        echoed = await codec.deserialize(await ws.receive_bytes())
        assert isinstance(echoed, TranscriptionFrame) and echoed.text == speech.text

        await send("client-message", "ask", {"t": "ping", "d": "hello"})
        answer = ServerResponse.model_validate(await receive())
        assert answer.id == "ask" and answer.data.t == "ping" and answer.data.d == {"echo": "hello"}

        await send("dtmf", "bad-key", {"buttons": ["1", "X"]})
        assert ErrorResponse.model_validate(await receive()).id == "bad-key"
        await send("dtmf", "keys", {"buttons": ["*", "2", "#"]})
        assert [await receive() for _ in range(3)] == [
            {"button": "*"}, {"button": "2"}, {"button": "#"}
        ]

        await send("send-text", "chat", {"content": "hello", "options": {"run_immediately": False}})
        messages = {msg["type"]: msg for msg in [await receive(), await receive()]}
        chat = UserInputMessage.model_validate(messages["user-input"])
        assert chat.data.text == "hello" and chat.data.input_type == "chat"
        assert chat.data.msg_id == "chat" and chat.data.final
        output = BotOutputMessage.model_validate(messages["bot-output"])
        assert output.data.text == "Heard hello" and output.data.output_type == "sentence"
        assert output.data.spoken_status == "new" and output.data.will_be_spoken is False

        await send("llm-function-call-result", "result", {
            "function_name": "lookup", "tool_call_id": "call-42", "arguments": {}, "result": "ok",
        })
        stopped = LLMFunctionCallStoppedMessage.model_validate(await receive())
        assert stopped.data.tool_call_id == "call-42" and not stopped.data.cancelled

        await send("client-message", "tone", {"t": "beep"})
        # Audio and the correlated system response can reach the writer on different queues.
        controls = []
        received_audio = False
        while len(controls) < 3:
            frame = await codec.deserialize(await ws.receive_bytes())
            if isinstance(frame, InputAudioRawFrame):
                assert frame.audio == bytes.fromhex("00 40")
                received_audio = True
                continue
            assert isinstance(frame, InputTransportMessageFrame)
            controls.append(frame.message)
        assert received_audio
        by_type = {control["type"]: control for control in controls}
        assert ServerResponse.model_validate(by_type["server-response"]).id == "tone"
        BotStartedSpeakingMessage.model_validate(by_type["bot-started-speaking"])
        BotStoppedSpeakingMessage.model_validate(by_type["bot-stopped-speaking"])

        await send("client-message", "metrics", {"t": "measure"})
        messages = {msg["type"]: msg for msg in [await receive(), await receive()]}
        metrics = MetricsMessageData.model_validate(messages["metrics"]["data"])
        assert metrics.ttfb[0].processor == "Meter" and metrics.ttfb[0].value == 0.25
        assert ServerResponse.model_validate(messages["server-response"]).id == "metrics"

        await send("client-message", "progress", {"t": "progress"})
        messages = [await receive() for _ in range(4)]
        segments = [BotOutputMessage.model_validate(m).data for m in messages if m["type"] == "bot-output"]
        assert [s.spoken_status for s in segments] == ["new", "in-progress", "completed"]
        assert len({s.segment_id for s in segments}) == 1
        assert segments[1].spoken_progress.accumulated_text == "Hello"
        assert segments[1].spoken_progress.remaining_text == " world"
        assert segments[1].delivery == ["warm"]
        assert segments[2].spoken_progress.remaining_text == ""

        await send("unsupported", "unknown")
        assert ErrorResponse.model_validate(await receive()).id == "unknown"

        await send("disconnect-bot", "bye")
        assert (await ws.receive()).type == aiohttp.WSMsgType.CLOSE


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
