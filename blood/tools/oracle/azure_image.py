"""Record what upstream's Azure image service asks for and pushes into testdata/azure/image.json.

Run with upstream installed: python tools/oracle/azure_image.py
Every case has the service's `settings`, the `answers` to its requests in turn as [status, headers, body or base64, whether
it is base64], the last of which is repeated, the `requests` as [method, url, headers, body], the seconds it `slept`, and the
`frames`. No network is used.
"""

import asyncio
import base64
import io
import json
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch

from PIL import Image

from pipecat.frames.frames import ErrorFrame, TextFrame, URLImageRawFrame
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.azure.image import AzureImageGenServiceREST

OUT = Path(__file__).resolve().parents[2] / "testdata" / "azure" / "image.json"
WHERE = [202, {"operation-location": "https://res.example/operations/1"}, "{}", False]


def state(status, **more):
    return [200, {}, json.dumps({"status": status, **more}), False]


def picture(mode):
    out = io.BytesIO()
    Image.frombytes("RGBA", (2, 2), bytes(range(16))).convert(mode).save(out, "PNG")
    return [200, {}, base64.b64encode(out.getvalue()).decode(), True]


def done(url="https://images.example/a.png"):
    return state("succeeded", result={"data": [{"url": url}]})


CASES = [
    ({}, [WHERE, state("notRunning"), state("running"), done(), picture("RGB")]),
    ({"image_size": "512x512", "model": "m"}, [WHERE, done(), picture("RGBA")]),
    ({}, [WHERE, done(), picture("L")]),
    ({}, [WHERE, state("failed")]),
    ({}, [WHERE, done("")]),
    ({}, [WHERE, done(None)]),
    ({}, [WHERE, state("succeeded")]),
    ({}, [WHERE, state("succeeded", result={"data": []})]),
    ({}, [WHERE, [404, {}, "{}", False]]),
    ({}, [[429, {}, "slow down", False]]),
    ({}, [WHERE, done(), [404, {}, "no", False]]),
]


class Response:
    def __init__(self, answer):
        self.status, self.headers, text, binary = answer
        self.body = base64.b64decode(text) if binary else text.encode()
        self.content = self

    async def json(self):
        return json.loads(self.body)

    async def read(self):
        return self.body


class Call:
    """A request, awaited or entered."""

    def __init__(self, response):
        self.response = response

    def __await__(self):
        yield from ()
        return self.response

    async def __aenter__(self):
        return self.response

    async def __aexit__(self, *error):
        pass


async def case(settings, answers):
    requests, frames, slept = [], [], []
    left = list(answers)

    class Session:
        def ask(self, method, url, headers=None, json=None):
            requests.append([method, url, headers, json])
            return Call(Response(left.pop(0) if len(left) > 1 else left[0]))

        def post(self, url, **kwargs):
            return self.ask("POST", url, **kwargs)

        def get(self, url, **kwargs):
            return self.ask("GET", url, **kwargs)

    async def sleep(secs):
        slept.append(secs)

    service = AzureImageGenServiceREST(api_key="key", endpoint="https://res.example/", aiohttp_session=Session(), settings=AzureImageGenServiceREST.Settings(**settings))

    async def push_frame(frame, direction=FrameDirection.DOWNSTREAM):
        if isinstance(frame, URLImageRawFrame):
            frames.append(["image", frame.url, list(frame.size), frame.format, sha256(frame.image).hexdigest()])
        elif not isinstance(frame, ErrorFrame):
            frames.append([type(frame).__name__])

    async def push_error_frame(frame):
        frames.append(["error", frame.error])

    service.push_frame, service.push_error_frame = push_frame, push_error_frame
    with patch("pipecat.services.azure.image.asyncio.sleep", sleep):
        try:
            await service.process_frame(TextFrame("a red square"), FrameDirection.DOWNSTREAM)
        except Exception as e:
            # What the base processor does with it.
            frames.append(["error", "Error processing frame: " + str(e).split(" <")[0]])
    # The many times it asks for nothing are not all written down.
    return {"settings": settings, "answers": answers, "requests": requests[:5], "count": len(requests), "slept": sum(slept), "frames": frames}


async def main():
    OUT.write_text("[\n" + ",\n".join([json.dumps(await case(*c)) for c in CASES]) + "\n]\n")


asyncio.run(main())
