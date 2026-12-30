"""Record what upstream's `IVRProcessor` pushes for scripted LLM output.

    python -I tools/oracle/extensions_ivr.py testdata/extensions/ivr.json

The file holds the prompts, and `scripts`: lists of [step, lines], where a line describes a frame the processor pushed
or an event it raised in answer to the step.
"""

import asyncio
import json
import random
import sys

from pipecat.clocks.system_clock import SystemClock
from pipecat.extensions.ivr.ivr_navigator import IVRNavigator, IVRProcessor
from pipecat.frames.frames import (
    AggregatedTextFrame,
    EndFrame,
    InterruptionFrame,
    LLMFullResponseEndFrame,
    LLMFullResponseStartFrame,
    LLMMessagesUpdateFrame,
    LLMTextFrame,
    OutputDTMFUrgentFrame,
    StartFrame,
    TextFrame,
    VADParamsUpdateFrame,
)
from pipecat.processors.frame_processor import FrameDirection

rng = random.Random(3)

PIECES = [
    "<dtmf>1</dtmf>", "<dtmf>#</dtmf>", "<dtmf>12</dtmf>", "<dtmf>x</dtmf>", "<dtmf> 3 </dtmf>", "<dtmf></dtmf>",
    "<mode>ivr</mode>", "<mode>conversation</mode>", "<mode>other</mode>", "<ivr>detected</ivr>", "<ivr>completed</ivr>",
    "<ivr>stuck</ivr>", "<ivr>wait</ivr>", "<ivr>lost</ivr>", "Yes. ", "I need billing", ". ", "John Smith.", " Hello there! How",
    "<dtmf>", "</dtmf>", "<ivr>", "1", "< 3", "Say it: ",
]


def describe(frame, direction):
    head = f"{'down' if direction == FrameDirection.DOWNSTREAM else 'up'} {type(frame).__name__}"
    if isinstance(frame, AggregatedTextFrame):
        return f"{head} {frame.aggregated_by} {frame.text}"
    if isinstance(frame, TextFrame):
        return f"{head} {frame.skip_tts} {frame.text}"
    if isinstance(frame, OutputDTMFUrgentFrame):
        return f"{head} {frame.button.value}"
    if isinstance(frame, LLMMessagesUpdateFrame):
        said = " / ".join(f"{m['role']}: {m['content']}" for m in frame.messages)
        return f"{head} {frame.run_llm} {said}"
    if isinstance(frame, VADParamsUpdateFrame):
        return f"{head} {frame.params.stop_secs}"
    return head


async def run(steps):
    processor = IVRProcessor(classifier_prompt="CLASSIFY", ivr_prompt="NAVIGATE")
    lines = []

    async def push_frame(frame, direction=FrameDirection.DOWNSTREAM):
        lines.append(describe(frame, direction))

    async def call_event_handler(name, *args):
        if name == "on_conversation_detected":
            lines.append("conversation " + " / ".join(m["content"] for m in args[0]))
        elif name == "on_ivr_status_changed":
            lines.append(f"status {args[0].value}")

    async def nothing(*args, **kwargs):
        pass

    processor.push_frame = push_frame
    processor._call_event_handler = call_event_handler
    # The base class's handling needs a running pipeline and pushes nothing.
    processor._FrameProcessor__start = nothing
    processor._FrameProcessor__cancel = nothing
    processor._start_interruption = nothing
    out = []
    for step in steps:
        lines.clear()
        kind, text = step
        frame = {
            "start": lambda: StartFrame(),
            "text": lambda: LLMTextFrame(text),
            "begin": lambda: LLMFullResponseStartFrame(),
            "finish": lambda: LLMFullResponseEndFrame(),
            "interrupt": lambda: InterruptionFrame(),
            "end": lambda: EndFrame(),
            "save": lambda: None,
        }[kind]()
        if kind == "save":
            processor.update_saved_messages([{"role": "user", "content": t} for t in text.split("|") if t])
        else:
            await processor.process_frame(frame, FrameDirection.DOWNSTREAM)
        # Upstream raises status and conversation events from tasks; recorded here in place.
        out.append([step, list(lines)])
    return out


def script():
    steps = [["start", ""]]
    for _ in range(rng.randint(1, 3)):
        if rng.random() < 0.6:
            steps.append(["save", "|".join(["sys", "one", "two"][: rng.randint(0, 3)])])
        steps.append(["begin", ""])
        text = "".join(rng.choice(PIECES) for _ in range(rng.randint(1, 5)))
        while text:
            n = rng.choice([1, 3, 7, 40])
            steps.append(["text", text[:n]])
            text = text[n:]
        steps.append([rng.choice(["finish", "finish", "finish", "interrupt"]), ""])
    steps.append(["end", ""])
    return steps


async def main():
    scripts = [await run(script()) for _ in range(120)]
    data = {
        "classifier_prompt": IVRNavigator.CLASSIFIER_PROMPT,
        "navigation_prompt": IVRNavigator.IVR_NAVIGATION_BASE,
        "scripts": scripts,
    }
    json.dump(data, open(sys.argv[1], "w"), ensure_ascii=False, separators=(",", ":"))


asyncio.run(main())
