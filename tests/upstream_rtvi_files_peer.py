# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause

"""Send official Pipecat 1.18.0 RTVI file models through the real wire codec."""

import asyncio
import sys
from importlib.metadata import version

import aiohttp
from pipecat.frames.frames import InputTransportMessageFrame, OutputTransportMessageFrame
from pipecat.processors.frameworks.rtvi.models import BotReady, Message, PROTOCOL_VERSION, SendFileData
from pipecat.serializers.protobuf import ProtobufFrameSerializer

PNG = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC"


PDF = "JVBERi0xLjQKMSAwIG9iago8PCAvVHlwZSAvQ2F0YWxvZyAvUGFnZXMgMiAwIFIgPj4KZW5kb2JqCjIgMCBvYmoKPDwgL1R5cGUgL1BhZ2VzIC9LaWRzIFszIDAgUl0gL0NvdW50IDEgPj4KZW5kb2JqCjMgMCBvYmoKPDwgL1R5cGUgL1BhZ2UgL1BhcmVudCAyIDAgUiAvTWVkaWFCb3ggWzAgMCAxMCAxMF0gPj4KZW5kb2JqCnhyZWYKMCA0CjAwMDAwMDAwMDAgNjU1MzUgZiAKMDAwMDAwMDAwOSAwMDAwMCBuIAowMDAwMDAwMDU4IDAwMDAwIG4gCjAwMDAwMDAxMTUgMDAwMDAgbiAKdHJhaWxlcgo8PCAvU2l6ZSA0IC9Sb290IDEgMCBSID4+CnN0YXJ0eHJlZgoxODQKJSVFT0YK"


async def run(url, ref_url):
    assert version("pipecat-ai") == "1.18.0"
    codec = ProtobufFrameSerializer()
    async with aiohttp.ClientSession() as session, session.ws_connect(url) as ws:
        async def send(kind, id, data):
            message = Message(type=kind, label="rtvi-ai", id=id, data=data)
            await ws.send_bytes(await codec.serialize(OutputTransportMessageFrame(message=message.model_dump())))

        async def read():
            while True:
                frame = await codec.deserialize(await ws.receive_bytes())
                if isinstance(frame, InputTransportMessageFrame):
                    return frame.message

        await send("client-ready", "ready", {"version": PROTOCOL_VERSION})
        assert BotReady.model_validate(await read()).id == "ready"

        async def app_message(field):
            while True:
                message = await read()
                if field in message:
                    return message

        reference = SendFileData.model_validate({
            "content": "unresolved", "file": {"format": "application/pdf", "name": "ref.pdf",
                "source": {"type": "url", "url": ref_url}},
            "options": {"run_immediately": False, "custom_options": {"citations": True}},
        })
        await send("send-file", "ref", reference.model_dump(exclude_none=True))
        assert await app_message("file") == {
            "file": "ref", "kind": "url", "source": ref_url, "mime": "application/pdf",
            "name": "ref.pdf", "options": {"citations": True}, "run": False,
        }

        document = SendFileData.model_validate({
            "content": "Read the agenda.", "file": {"format": "application/pdf", "name": "agenda.pdf",
                "source": {"type": "bytes", "bytes": PDF}},
            "options": {"run_immediately": False},
        })
        await send("send-file", "pdf", document.model_dump(exclude_none=True))
        assert await app_message("file") == {
            "file": "pdf", "kind": "bytes", "source": "data:application/pdf;base64," + PDF,
            "mime": "application/pdf", "name": "agenda.pdf", "options": None, "run": False,
        }
        for id, text, immediate in [("one", "first", False), ("two", "second", True)]:
            data = SendFileData.model_validate({
                "content": text, "file": {"format": "image/png", "source": {
                    "type": "bytes", "width": 1, "height": 1,
                    "bytes": PNG if not immediate else "data:image/png;base64," + PNG,
                }},
                "options": {"audio_response": False, "run_immediately": immediate},
            })
            await send("send-file", id, data.model_dump(exclude_none=True))
            assert await app_message("image") == {"image": id, "size": [1, 1], "run": immediate}
        assert await app_message("model") == {"model": "image received", "skip_tts": True}
        assert await app_message("done") == {"done": True}
        await send("disconnect-bot", "exit", {})
        while True:
            message = await ws.receive()
            if message.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED):
                break
            if message.type == aiohttp.WSMsgType.ERROR:
                raise RuntimeError(f"RTVI WebSocket failed during close: {ws.exception()}")


if __name__ == "__main__":
    asyncio.run(run(sys.argv[1], sys.argv[2]))
