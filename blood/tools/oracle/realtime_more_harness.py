"""`realtime_harness.py` for services whose connection and requests are not OpenAI's.

Used by `realtime_more_ultravox.py`, `realtime_more_omnio.py` and `realtime_more_nvidia.py`. More steps:

    ["bytes", n]                n bytes of silence from the provider, as a binary message
    ["raw", text]               a message as it is

What the service sends is recorded as a parsed message, `["bytes", n]`, `["connect", url]`, `["post", url, headers, body]`
or `["close"]`.
"""

import asyncio
import contextlib
import copy
import json
import sys
from types import SimpleNamespace
from unittest.mock import patch

import realtime_harness as base
from realtime_harness import EPOCH, F, FrameDirection, FrameProcessorSetup, Neighbour, SystemClock, TaskManager, World, settle


class Connection:
    def __init__(self, world, url):
        self.world = world
        self.queue = asyncio.Queue()
        self.ended = None
        world.log.append(["connect", url])

    async def send(self, message):
        if self.ended:
            raise self.ended
        self.world.log.append(["bytes", len(message)] if isinstance(message, bytes) else self.world.message(json.loads(message)))

    async def close(self, code=1000, reason=""):
        if not self.ended:
            self.world.log.append(["close"])
            self.ended = base.ConnectionClosedOK(None, None)
        self.queue.put_nowait(None)

    def __aiter__(self):
        return self

    async def __anext__(self):
        message = await self.queue.get()
        if message is None:
            raise StopAsyncIteration
        if isinstance(message, Exception):
            raise message
        return message


class MoreWorld(World):
    refuse = None
    # The rate of the audio frames from upstream of the service.
    input_rate = 16000

    async def connect(self, url, **kwargs):
        if self.refuse:
            raise Exception(self.refuse)
        self.connection = Connection(self, url)
        return self.connection

    def message(self, v):
        """A message the service sent, as recorded."""
        return v

    def describe(self, f):
        name = type(f).__name__
        if isinstance(f, F.TranscriptionFrame):
            return [name, f.text, f.user_id, f.timestamp[11:23]]
        if isinstance(f, F.LLMServiceMetadataFrame):
            s = f.user_turn_strategies
            return [name, str(f.kind.value), None if s is None else s.enable_interruptions]
        if isinstance(f, F.ErrorFrame):
            return [name, f.error, str(f.category.value), f.processor.is_usable]
        return super().describe(f)

    def describe_metric(self, d):
        out = super().describe_metric(d)
        # A nameless model is none here.
        return [out[0], out[1], out[2] or None] if isinstance(out, list) else out

    def build_frame(self, name, x):
        if name in ("InputAudioRawFrame", "UserAudioRawFrame"):
            more = {"user_id": x["user_id"]} if "user_id" in x else {}
            return getattr(F, name)(audio=bytes([x.get("fill", 0)]) * x["bytes"], sample_rate=x.get("rate", self.input_rate), num_channels=1, **more)
        if name in ("VADUserStartedSpeakingFrame", "VADUserStoppedSpeakingFrame"):
            return getattr(F, name)(timestamp=EPOCH + asyncio.get_running_loop().now, **x)
        return super().build_frame(name, x)

    def patches(self):
        return []

    async def play(self, svc, step):
        if step[0] == "server":
            self.connection.queue.put_nowait(json.dumps(step[1]))
        elif step[0] == "raw":
            self.connection.queue.put_nowait(step[1])
        elif step[0] == "bytes":
            self.connection.queue.put_nowait(bytes(step[1]))
        elif step[0] == "close":
            c = self.connection
            # 1006 is no close at all.
            close = None if step[1] == 1006 else base.Close(step[1], step[2])
            ok = step[1] in base.OK_CLOSE_CODES
            c.ended = (base.ConnectionClosedOK if ok else base.ConnectionClosedError)(close, close, True if close else None)
            c.queue.put_nowait(None if ok else c.ended)
        else:
            await super().play(svc, step)

    def take(self):
        ways = ("up", "down")
        frames = [x for x in self.log if isinstance(x, list) and x[0] in ways]
        out = [[x for x in self.log if not (isinstance(x, list) and x[0] in ways)], frames]
        self.log.clear()
        return json.loads(json.dumps(out))

    async def run(self, make, script, refuse=None, setup=None):
        self.refuse = refuse
        loop = asyncio.get_running_loop()
        with contextlib.ExitStack() as stack:
            for p in [
                patch("time.time", lambda: EPOCH + loop.now),
                patch("pipecat.utils.time.datetime", base.FakeDatetime),
                *self.patches(),
            ]:
                stack.enter_context(p)
            svc = self.svc = make()
            self.register(svc)
            svc._prev, svc._next = Neighbour(self, "up"), Neighbour(self, "down")
            manager = TaskManager()
            clock = SystemClock()
            clock.start()
            params = {"enable_metrics": True, "enable_usage_metrics": True, **(setup or {})}
            await svc.setup(FrameProcessorSetup(clock=clock, task_manager=manager, pipeline_worker=SimpleNamespace(app_resources=None, worker_runner=None, bus=None), **params))
            await settle()
            await svc.queue_frame(F.StartFrame(), FrameDirection.DOWNSTREAM)
            await settle()
            out = [self.take()]
            for step in script:
                await self.play(svc, step)
                await settle()
                out.append(self.take())
            await svc.cleanup()
            for t in asyncio.all_tasks():
                if t is not asyncio.current_task():
                    t.cancel()
            await settle()
        return out


def write(path, cases, record):
    lines = [json.dumps({**c, "want": record(c)}, ensure_ascii=False, separators=(",", ":")) for c in cases]
    out = "[\n" + ",\n".join(lines) + "\n]\n"
    if path is None:
        print(out)
    else:
        path.write_text(out)


def main(path, scripted, random_cases, record, count, seed=7):
    """With a number of cases and a seed, print that many random ones."""
    if len(sys.argv) > 1:
        write(None, random_cases(int(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 0), record)
    else:
        write(path, [{"name": k, **v} for k, v in scripted.items()] + list(random_cases(count, seed)), record)
