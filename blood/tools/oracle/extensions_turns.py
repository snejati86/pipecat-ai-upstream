"""Record what upstream's turn completion and wait reassurance extensions make of a service's responses.

    python -I tools/oracle/extensions_turns.py testdata/extensions/turns.json

Each entry has whether wait reassurance is attached beside turn completion, the `pieces` the service streams, whether the
response is `interrupted` rather than ended, and what went `down` and `up`, briefly.
"""

import asyncio
import json
import sys

from pipecat.frames import frames as F
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.services.llm_service import LLMService
from pipecat.services.settings import LLMSettings
from pipecat.tests.utils import SleepFrame, run_test
from pipecat.turns.user_stop.llm_turn_completion.llm_extension import LLMTurnCompletionLLMExtension
from pipecat.turns.wait_reassurance.llm_extension import WaitReassuranceLLMExtension

CASES = [
    [False, ["●", " Hello", " there"], False],
    [False, ["● Hello there"], False],
    [False, ["◐", " go on"], False],
    [False, ["○"], False],
    [False, ["Hello ", "there"], False],
    [False, ["Well, ", "◐ go on", " please"], False],
    [False, ["Hello"], True],
    [True, ["● ∅"], False],
    [True, ["∅"], False],
    [True, ["●", " Still at it."], False],
    [True, ["∅"], True],
    [True, ["Hello there"], True],
]


def told(frames):
    out = []
    for f in frames:
        if isinstance(f, F.LLMTextFrame):
            out.append(f"text:{f.text}")
        elif isinstance(f, F.LLMMarkerFrame):
            out.append(f"marker:{f.marker}")
        elif isinstance(f, F.LLMMarkerResponseFrame):
            out.append(f"report:{f.kind or '-'}")
        elif isinstance(f, F.UserTurnInferenceCompletedFrame):
            out.append("completed")
        elif isinstance(f, F.LLMFullResponseStartFrame):
            out.append("start")
        elif isinstance(f, F.LLMFullResponseEndFrame):
            out.append("end")
    return " ".join(out)


class Service(LLMService):
    def __init__(self, **kwargs):
        fields = ("system_instruction", "temperature", "max_tokens", "top_p", "top_k", "frequency_penalty", "presence_penalty", "seed")
        off = ("filter_incomplete_user_turns", "user_turn_completion_config")
        super().__init__(settings=LLMSettings(model="m", extensions=[], **dict.fromkeys(fields + off)), **kwargs)

    async def process_frame(self, frame, direction):
        await super().process_frame(frame, direction)
        if not isinstance(frame, F.LLMContextFrame):
            return await self.push_frame(frame, direction)
        # As the services do.
        await self.push_frame(F.LLMFullResponseStartFrame())
        try:
            for piece in self.pieces:
                await self.push_frame(F.LLMTextFrame(piece))
            if self.waits:
                await asyncio.sleep(30)
        finally:
            await self.push_frame(F.LLMFullResponseEndFrame())


async def main():
    out = []
    for waits, pieces, interrupted in CASES:
        service = Service()
        if waits:
            service.add_extension(WaitReassuranceLLMExtension())
        service.pieces, service.waits = pieces, interrupted
        frames = [F.LLMUpdateSettingsFrame(delta=LLMSettings(extensions=[LLMTurnCompletionLLMExtension]))]
        frames.append(F.LLMContextFrame(context=LLMContext(messages=[])))
        if interrupted:
            frames += [SleepFrame(sleep=0.05), F.InterruptionFrame()]
        down, up = await run_test(service, frames_to_send=frames)
        out.append({"waits": waits, "pieces": pieces, "interrupted": interrupted, "down": told(down), "up": told(up)})
    json.dump({"cases": out}, open(sys.argv[1], "w"), ensure_ascii=False, separators=(",", ":"))


asyncio.run(main())
