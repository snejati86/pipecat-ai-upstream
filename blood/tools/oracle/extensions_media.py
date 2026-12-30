"""Record what upstream's image services and Mem0 service send and make of the answers.

    python -I tools/oracle/extensions_media.py testdata/extensions/media.json DIR_WITH_MEM0

`images`: the settings of an `OpenAIImageGenService` or a `FalImageGenService`, the `answers` its requests get in turn as
`[status, body, base64]`, the `requests`, and the frames that a text frame leads to, in the order they were pushed.
`mem0`: a `Mem0MemoryService` that gets context frames, all of one context if it `grows` (`messages` leaves out the memories), with the client of mem0ai 2.2.1, whose telemetry headers are left out.
"""

import asyncio
import base64
import hashlib
import importlib.abc
import importlib.machinery
import io
import json
import os
import sys
import tempfile
from unittest.mock import MagicMock

import httpx2
from openai import AsyncOpenAI
from PIL import Image

from pipecat.frames import frames as F
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.services.fal.image import FalImageGenService
from pipecat.services.openai.image import OpenAIImageGenService
from pipecat.tests.utils import SleepFrame, run_test

os.environ["MEM0_TELEMETRY"] = "False"
os.environ["MEM0_DIR"] = tempfile.mkdtemp()


class Missing(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    """Stands in for the packages of mem0ai that its cloud client does not need."""

    def find_spec(self, name, path, target=None):
        if name.startswith(("pipecat", "mem0", "_", "openai")):
            return None
        return importlib.machinery.ModuleSpec(name, self, is_package=True)

    def create_module(self, spec):
        made = MagicMock(name=spec.name)
        made.__path__ = []
        return made

    def exec_module(self, module):
        pass


sys.modules["httpx"] = httpx2
sys.path.insert(0, sys.argv[2])
sys.meta_path.append(Missing())
import mem0.client.main as mem0_client  # noqa: E402

import pipecat.services.mem0.memory as memory_module  # noqa: E402


def picture(mode, format="PNG", size=(5, 3)):
    image = Image.new("RGBA", size)
    image.putdata([(40 * x + 7, 80 * y + 3, 200 - 30 * x, 255 - 50 * y) for y in range(size[1]) for x in range(size[0])])
    if mode == "P":
        image = image.convert("RGB").quantize(8)
    buffer = io.BytesIO()
    image.convert(mode).save(buffer, format)
    return buffer.getvalue()


def b64(data):
    return base64.b64encode(data).decode()


URL = "https://images.example/a.png"
RGB, RGBA = picture("RGB"), picture("RGBA")


def images(*data):
    return [200, json.dumps({"created": 0, "data": list(data)}), False]


def hosted(data):
    return [200, b64(data), True]


def found(url=URL):
    return [200, json.dumps({"images": [{"url": url}]}), False]


CASES = [
    ["openai", {}, [images({"b64_json": b64(RGB)})]],
    ["openai", {}, [images({"b64_json": b64(RGBA)})]],
    ["openai", {}, [images({"b64_json": b64(picture("L"))})]],
    ["openai", {}, [images({"b64_json": b64(picture("P"))})]],
    ["openai", {"quality": "low", "moderation": "low", "complexity": "low", "image_size": "1024x1536", "model": "gpt-image-1"}, [images({"url": URL}), hosted(RGB)]],
    ["openai", {}, [images({"b64_json": "\n".join(b64(RGB)[i : i + 64] for i in range(0, len(b64(RGB)), 64))})]],
    ["openai", {"complexity": "high"}, [images({})]],
    ["openai", {}, [images()]],
    ["openai", {}, [[200, "{}", False]]],
    ["openai", {}, [[400, '{"error": {"message": "No.", "code": "moderation_blocked"}}', False]]],
    ["openai", {}, [[401, '{"error": {"message": "Bad key."}}', False]]],
    ["fal", {}, [found(), hosted(RGB)]],
    ["fal", {"seed": 7, "num_inference_steps": 4, "num_images": 2, "image_size": {"width": 512, "height": 256}, "expand_prompt": True}, [found(), hosted(RGBA)]],
    ["fal", {"enable_safety_checker": False, "format": "jpeg", "negative_prompt": "blur", "guidance_scale": 3.5, "model": "fal-ai/x"}, [found(), hosted(picture("L"))]],
    ["fal", {}, [found(""), hosted(RGB)]],
    ["fal", {}, [found(None)]],
    ["fal", {}, [[200, "{}", False]]],
    ["fal", {}, [[200, '{"images": []}', False]]],
    ["fal", {}, [[200, '{"detail": "x"}', False]]],
    ["fal", {}, [[422, '{"detail": "Bad prompt"}', False]]],
    ["fal", {}, [[503, "", False]]],
]


def raw(answer):
    status, body, encoded = answer
    return base64.b64decode(body) if encoded else body.encode()


class Response:
    def __init__(self, answer):
        self.status = answer[0]
        self.data = raw(answer)
        self.content = self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def read(self):
        return self.data

    async def text(self):
        return self.data.decode()

    async def json(self):
        return json.loads(self.data)


class Session:
    """The aiohttp session of the services."""

    def __init__(self, answers, requests):
        self.answers, self.requests = answers, requests

    def post(self, url, json, headers):
        self.requests.append(["POST", url, headers["Authorization"], json])
        return Response(self.answers.pop(0))

    def get(self, url):
        self.requests.append(["GET", url, None, None])
        return Response(self.answers.pop(0))


def told(frame):
    if isinstance(frame, F.ErrorFrame):
        return ["error", frame.error, frame.category.value if frame.category else None]
    if isinstance(frame, F.URLImageRawFrame):
        return ["image", frame.url, list(frame.size), frame.format, hashlib.sha256(frame.image).hexdigest()]
    return [type(frame).__name__]


async def image_case(kind, settings, answers):
    requests = []
    left = list(answers)
    session = Session(left, requests)
    if kind == "openai":
        cls = OpenAIImageGenService
        service = cls(api_key="key", aiohttp_session=session, settings=cls.Settings(**settings))

        def respond(request):
            requests.append([request.method, str(request.url), request.headers["authorization"], json.loads(request.content)])
            answer = left.pop(0)
            return httpx2.Response(answer[0], content=raw(answer), headers={"content-type": "application/json"})

        client = httpx2.AsyncClient(transport=httpx2.MockTransport(respond))
        service._client = AsyncOpenAI(api_key="key", http_client=client)
    else:
        cls = FalImageGenService
        service = cls(key="key", aiohttp_session=session, settings=cls.Settings(**settings))
    down, up = await run_test(service, frames_to_send=[F.TextFrame("a red square"), SleepFrame(0.05)])
    frames = [told(f) for f in down + up if not isinstance(f, (F.StartFrame, F.EndFrame))]
    return {"service": kind, "settings": settings, "answers": answers, "requests": requests, "frames": frames}


def user(text):
    return {"role": "user", "content": text}


def bot(text):
    return {"role": "assistant", "content": text}


TOOL = [{"role": "assistant", "tool_calls": [{"id": "c", "type": "function", "function": {"name": "f", "arguments": "{}"}}]}, {"role": "tool", "content": "x", "tool_call_id": "c"}]
PARTS = {"role": "user", "content": [{"type": "text", "text": "Look."}]}
SOME = [200, {"results": [{"memory": "User likes coffee"}, {"memory": "User is in Lisbon", "score": 0.4}]}]
NONE = [200, {"results": []}]
OWNER = {"user_id": "u1"}

MEMORIES = [
    [OWNER, {}, NONE, [[user("hello")]]],
    [OWNER, {}, SOME, [[user("hello")]]],
    [{"user_id": "u1", "agent_id": "a", "run_id": "r"}, {"search_limit": 3, "search_threshold": 0.5}, SOME, [[{"role": "system", "content": "Hi."}, user(" hello "), bot("yes"), *TOOL]]],
    [{"agent_id": "a"}, {"add_as_system_message": False, "position": 0, "system_prompt": "Known:\n"}, SOME, [[user("hello"), bot("é"), user("and?")]]],
    [{"run_id": "r"}, {"position": 9}, SOME, [[user("a")], [bot("b")], [user("c")]], "grows"],
    [OWNER, {}, SOME, [[{"role": "system", "content": "Hi."}, user("a")], TOOL, [bot("b"), user("c")], []], "grows"],
    [OWNER, {"add_as_system_message": False, "position": 2}, SOME, [[user("a")], TOOL, [bot("b"), user("c")]], "grows"],
    [OWNER, {"position": -4}, [200, [{"memory": "bare"}, {"id": 1}, {"memory": None}]], [[user("a"), bot("b")]]],
    [OWNER, {}, SOME, [[bot("b")], [], [user("")], [user("  ")], [PARTS], [user("a"), PARTS]]],
    [OWNER, {}, [500, {"error": "x"}], [[user("a")]]],
    [OWNER, {}, [200, {"results": None}], [[user("a")]]],
    [OWNER, {}, [200, {}], [[user("a")]]],
]


async def memory_case(owner, params, answer, contexts, grows=None):
    requests = []

    def respond(request):
        if request.url.path == "/v1/ping/":
            return httpx2.Response(200, json={"status": "ok", "org_id": "o", "project_id": "p", "user_email": "e"})
        requests.append([request.method, str(request.url), request.headers["authorization"], json.loads(request.content)])
        return httpx2.Response(answer[0], json=answer[1])

    made = httpx2.Client
    httpx2.Client = lambda **kwargs: made(transport=httpx2.MockTransport(respond), **kwargs)
    cls = memory_module.Mem0MemoryService
    memory_module.MemoryClient = mem0_client.MemoryClient
    service = cls(api_key="key", **owner, params=cls.InputParams(**params))
    httpx2.Client = made
    steps = []
    context = LLMContext()
    for i, messages in enumerate(contexts):
        requests.clear()
        if grows:
            context.add_messages(json.loads(json.dumps(messages)))
            messages = [m for added in contexts[: i + 1] for m in added]
        else:
            context = LLMContext(messages=json.loads(json.dumps(messages)))
        await run_once(service, context)
        # The search and the storage run in other threads, in this order.
        steps.append({"messages": messages, "after": list(context.get_messages()), "requests": list(requests)})
    listed = await service.get_memories()
    return {"owner": owner, "params": params, "answer": answer, "steps": steps, "listing": requests[-1], "listed": listed}


async def run_once(service, context):
    """Hand the service one context frame, without a pipeline."""
    tasks = []
    service.create_task = lambda coroutine, name=None: tasks.append(asyncio.ensure_future(coroutine))
    pushed = []

    async def push_frame(frame, direction=None):
        pushed.append(frame)

    async def nothing(*args):
        pass

    service.push_frame = push_frame
    base = memory_module.FrameProcessor.process_frame
    memory_module.FrameProcessor.process_frame = nothing
    await service.process_frame(F.LLMContextFrame(context=context), memory_module.FrameDirection.DOWNSTREAM)
    memory_module.FrameProcessor.process_frame = base
    assert [type(f) for f in pushed] == [F.LLMContextFrame]
    await asyncio.gather(*tasks)


async def main():
    out = {"images": [await image_case(*c) for c in CASES], "mem0": [await memory_case(*c) for c in MEMORIES]}
    with open(sys.argv[1], "w") as f:
        lines = [f'"{k}": [\n' + ",\n".join(json.dumps(x, ensure_ascii=False) for x in v) + "\n]" for k, v in out.items()]
        f.write("{\n" + ",\n".join(lines) + "\n}\n")


asyncio.run(main())
