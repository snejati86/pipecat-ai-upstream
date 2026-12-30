#!/usr/bin/env python3
"""Records whole sessions of upstream's `BackendLLMWorker` with a frontend attached, driven at random.

Usage: python tools/oracle/llm_workers_sessions.py > testdata/llm_workers/sessions.json
(a Python with upstream pipecat installed). `pipecat/llm_workers/sessions_tests.blood` replays them.

Each step is what was done, what the frontend then heard, what each run of the model that began was asked, and whether
the backend had work left.

A session's recording stops short of a run whose context gained messages while it waited for the model. Upstream passes
the context itself, so that run sees them; in Blood a frame holds the context as it was, and they get a run of their own.
"""

import asyncio
import json
import random
import sys

from loguru import logger

logger.remove()

from pipecat.frames.frames import LLMContextFrame, LLMFullResponseEndFrame, LLMFullResponseStartFrame, LLMTextFrame
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.services.llm_service import FunctionCallFromLLM, FunctionCallParams, LLMService
from pipecat.services.settings import LLMSettings
from pipecat.workers.base_worker import BaseWorker
from pipecat.workers.llm import BackendLLMWorker, tool
from pipecat.workers.llm.backend_llm_worker import BackendError, BackendIdle, BackendOutput, _BackendSession
from pipecat.workers.runner import WorkerRunner

SETTLE_SECS = 0.02
rng = random.Random(41)


class SteeredLLM(LLMService):
    """Answers each context when, and with what, the script says."""

    def __init__(self):
        blank = dict.fromkeys(
            ("system_instruction", "temperature", "max_tokens", "top_p", "top_k", "frequency_penalty", "presence_penalty", "seed", "user_turn_completion_config")
        )
        super().__init__(settings=LLMSettings(model="m", filter_incomplete_user_turns=False, **blank))
        self.asked = []
        self.answer = None
        self.lengths = {}
        self.grew = False

    async def queue_frame(self, frame, *args, **kwargs):
        if isinstance(frame, LLMContextFrame):
            self.lengths[frame.id] = len(frame.context.messages)
        await super().queue_frame(frame, *args, **kwargs)

    async def process_frame(self, frame, direction):
        await super().process_frame(frame, direction)
        if not isinstance(frame, LLMContextFrame):
            await self.push_frame(frame, direction)
            return
        self.grew |= len(frame.context.messages) != self.lengths[frame.id]
        self.asked.append([m["content"] for m in frame.context.get_messages() if m["role"] == "user"])
        answer = self.answer = asyncio.get_running_loop().create_future()
        await self.push_frame(LLMFullResponseStartFrame())
        try:
            text, calls = await answer
        finally:
            if self.answer is answer:
                self.answer = None
        if text == "error":
            await self.push_error(error_msg="refused")
        elif text:
            await self.push_frame(LLMTextFrame(text))
        if calls:
            await self.run_function_calls(
                [FunctionCallFromLLM(context=frame.context, tool_call_id=i, function_name=n, arguments={}) for i, n in calls]
            )
        # An interrupted response has no end here, as in upstream's own tests. Its services push one, which upstream's
        # worker counts for the run after it.
        await self.push_frame(LLMFullResponseEndFrame())


class Bench(BackendLLMWorker):
    def __init__(self, **kwargs):
        self.open_calls = {}
        super().__init__(**kwargs)

    @tool
    async def quick(self, params: FunctionCallParams):
        """d"""
        await params.result_callback({"temp": 62})

    @tool
    async def broken(self, params: FunctionCallParams):
        """d"""
        raise RuntimeError("the tool broke")

    async def _held(self, params):
        done = self.open_calls[params.tool_call_id] = asyncio.get_running_loop().create_future()
        try:
            await done
        finally:
            self.open_calls.pop(params.tool_call_id, None)
        await params.result_callback({"found": True})

    @tool
    async def slow(self, params: FunctionCallParams):
        """d"""
        await self._held(params)

    @tool(cancel_on_interruption=False)
    async def background(self, params: FunctionCallParams):
        """d"""
        await self._held(params)


def shown(event):
    if isinstance(event, BackendOutput):
        return f"{'thought' if event.is_thought else 'spoken' if event.prefers_spoken else 'note'}: {event.text}"
    if isinstance(event, BackendIdle):
        return "idle"
    if isinstance(event, BackendError):
        return "error"
    return f"{event.phase} {event.function_name} {event.tool_call_id}"


TEXTS = [">> Done.", "Looking.", "", "A note.\n>> And news.", "  ", ">>", "x >> y"]


async def session(length):
    llm = SteeredLLM()
    backend = Bench(llm=llm, name="backend", context=LLMContext([{"role": "system", "content": "s"}]))
    front = BaseWorker("requester")
    runner = WorkerRunner(handle_sigint=False)
    await runner.add_workers(front, backend)
    heard, steps, state = [], [], {"session": None, "reader": None}
    running = asyncio.create_task(runner.run())
    await asyncio.sleep(0.1)

    async def read(s):
        try:
            async for event in s:
                heard.append(shown(event))
        except Exception as e:
            heard.append(f"failed: {e}")

    async def record(*did):
        await asyncio.sleep(SETTLE_SECS)
        if llm.grew:
            return
        steps.append([list(did), list(heard), [list(a) for a in llm.asked], backend.working])
        heard.clear()
        llm.asked.clear()

    async def open_session():
        s = state["session"] = _BackendSession(front, "backend")
        await s.__aenter__()
        state["reader"] = asyncio.create_task(read(s))

    async def send(text):
        try:
            heard.append("answered " + await state["session"].send(text))
        except Exception as e:
            heard.append(f"refused: {e}")

    await open_session()
    await record("open")
    requests = calls = 0
    for _ in range(length):
        if llm.grew:
            print("cut short", file=sys.stderr)
            break
        acts = ["send"] * 3 + ["finish"] * (3 if backend.open_calls else 0) + ["answer"] * (6 if llm.answer else 0) + ["reopen"]
        act = rng.choice(acts)
        if act == "send":
            requests += 1
            await send(f"r{requests}")
            await record("send", f"r{requests}")
        elif act == "finish":
            call_id = rng.choice(sorted(backend.open_calls))
            backend.open_calls[call_id].set_result(None)
            await record("finish", call_id)
        elif act == "answer":
            text, chosen = rng.choice(TEXTS), []
            if rng.random() < 0.08:
                text = "error"
            elif rng.random() < 0.55:
                for _ in range(rng.randint(1, 3)):
                    calls += 1
                    chosen.append([f"c{calls}", rng.choice(["quick", "slow", "background", "broken"])])
            llm.answer.set_result((text, chosen))
            await record("answer", text, chosen)
        elif rng.random() < 0.5:
            await state["session"].close()
            await state["reader"]
            await record("close")
            await open_session()
            await record("open")
        else:
            # A new session that sends a message before the backend has got over the old one.
            requests += 1
            await state["session"].close()
            await state["reader"]
            await open_session()
            await send(f"r{requests}")
            await record("restart", f"r{requests}")
    await runner.cancel()
    await running
    return steps


async def main():
    out = [await session(rng.randint(4, 14)) for _ in range(int(sys.argv[1]) if len(sys.argv) > 1 else 120)]
    json.dump(out, sys.stdout, ensure_ascii=False, separators=(",", ":"))


asyncio.run(main())
