"""Record what upstream Pipecat does with context inputs, as expected values for context/oracle_tests.blood.

Usage: python tools/oracle/context.py > testdata/context/cases.json
Run it with an interpreter that has upstream Pipecat (see PORTING.md) installed.
"""

import asyncio
import base64
import copy
import dataclasses
import json
import random
import sys
from enum import Enum
from typing import Any, Literal, Optional, TypedDict

from loguru import logger
from PIL import Image

logger.remove()

from pipecat.adapters.llm.schemas.direct_function import DirectFunctionWrapper
from pipecat.adapters.llm.schemas.function_schema import FunctionSchema
from pipecat.adapters.llm.schemas.tools_schema import AdapterType, ToolsSchema
from pipecat.adapters.llm.services.open_ai_adapter import OpenAILLMAdapter
from pipecat.frames.frames import (
    InputAudioRawFrame,
    InterruptionFrame,
    LLMContextSummaryResultFrame,
    LLMFullResponseStartFrame,
    LLMSummarizeContextFrame,
)
from pipecat.processors.aggregators import async_tool_messages as atm
from pipecat.processors.aggregators.llm_context import (
    LLMContext,
    LLMSpecificMessage,
    standard_message_text,
)
from pipecat.processors.aggregators.llm_context_realtime_patch import LLMContextRealtimePatch
from pipecat.processors.aggregators.llm_context_summarizer import LLMContextSummarizer
from pipecat.utils.context.llm_context_summarization import (
    DEFAULT_SUMMARIZATION_PROMPT,
    LLMAutoContextSummarizationConfig,
    LLMContextSummarizationUtil,
    LLMContextSummaryConfig,
)

rng = random.Random(7)
WORDS = ["hello", "wörld", "日本語 text", "a longer piece of text to count", "", "x" * 130, 'quo"te\n', "é" * 101]


def wire(messages):
    """Write specific messages the way the port represents them."""
    return [
        {"llm": m.llm, "message": m.message} if isinstance(m, LLMSpecificMessage) else m
        for m in messages
    ]


def pcm(n):
    return bytes(rng.randrange(256) for _ in range(n))


async def audio_part(size, rate, channels):
    frame = InputAudioRawFrame(audio=pcm(size), sample_rate=rate, num_channels=channels)
    return (await LLMContext.create_audio_message(audio_frames=[frame]))["content"][1]


async def part():
    k = rng.randrange(9)
    if k <= 2:
        return {"type": "text", "text": rng.choice(WORDS)}
    if k == 3:
        return {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}
    if k == 4:
        return {"type": "image_url", "image_url": {"url": "https://example.com/a.png"}}
    if k == 5:
        return await audio_part(rng.randrange(1, 40), rng.choice([8, 16]), rng.choice([1, 2]))
    if k == 6:
        data = rng.choice(["AAAA", "UklGRg", "UklGRiQAAABXQVZF", "!!", "=", "é"])
        return {"type": "input_audio", "input_audio": {"data": data, "format": "wav"}, "audio": "zz"}
    mime = rng.choice(["image/png", "application/pdf"])
    if k == 7:
        return {"type": "file_base64", "file": {"file_data": "data:x;base64,AAAA", "filename": "f", "mime_type": mime}}
    return {"type": "file_url", "file": {"url": "https://example.com/f", "mime_type": "image/gif"}}


async def message(ids):
    k = rng.randrange(14)
    if k <= 3:
        return {"role": rng.choice(["user", "assistant", "developer", "system"]), "content": rng.choice(WORDS)}
    if k <= 5:
        return {"role": "user", "content": [await part() for _ in range(rng.randrange(4))]}
    if k <= 7:
        calls = []
        for _ in range(rng.randrange(1, 3)):
            ids.append(f"call_{len(ids)}")
            calls.append({"id": ids[-1], "type": "function", "function": {"name": "get_x", "arguments": '{"a": 1}'}})
        return {"role": "assistant", "content": None, "tool_calls": calls}
    if k == 8:
        llm = rng.choice(["openai", "google"])
        return LLMSpecificMessage(llm=llm, message={"role": "developer", "content": [rng.choice(WORDS), 3]})
    if k == 9:
        return {"role": "user", "mime_type": "image/jpeg", "data": "abcd", "content": "pic"}
    target = rng.choice(ids) if ids else "call_none"
    if k == 10:
        return atm.build_started_message(target)
    if k == 11:
        return rng.choice([atm.build_final_result_message(target, '"é"'), atm.build_cancelled_message(target)])
    content = rng.choice(["IN_PROGRESS", '{"ok": true}', "COMPLETED"])
    return {"role": "tool", "content": content, "tool_call_id": target}


async def conversation(limit=14):
    ids = []
    out = [{"role": "system", "content": "Be brief."}] if rng.random() < 0.5 else []
    return out + [await message(ids) for _ in range(rng.randrange(limit))]


async def contexts():
    cases = []
    for _ in range(60):
        messages = await conversation()
        context = LLMContext(messages=copy.deepcopy(messages))
        keep = rng.randrange(6)
        found = LLMContextSummarizationUtil.get_messages_to_summarize(context, keep)
        case = {
            "messages": wire(messages),
            "keep": keep,
            "tokens": LLMContextSummarizationUtil.estimate_context_tokens(context),
            "selected": wire(found.messages),
            "last_index": found.last_summarized_index,
            "transcript": LLMContextSummarizationUtil.format_messages_for_summary(messages),
            "truncated": wire(context.get_messages(truncate_large_values=True)),
            "texts": [standard_message_text(m) for m in messages],
            "pending": [
                not isinstance(m, LLMSpecificMessage) and atm.is_pending_tool_message(m) for m in messages
            ],
        }
        system = rng.choice([None, "", "Be kind."])
        convert = rng.random() < 0.5
        case["system_instruction"], case["convert"] = system, convert
        params = await OpenAILLMAdapter().get_llm_invocation_params(
            context, system_instruction=system, convert_developer_to_user=convert
        )
        case["openai"] = params["messages"]
        case["removed"] = context.remove_invalid_file_message()
        case["after_removal"] = wire(context.messages)
        cases.append(case)
    return cases


def patches():
    cases = []
    for _ in range(200):
        def msgs(n):
            return [{"role": "user", "content": rng.choice("abcd")} for _ in range(n)]

        old = msgs(rng.randrange(7))
        new = copy.deepcopy([m for m in old if rng.random() < 0.7])
        for m in msgs(rng.randrange(3)):
            new.insert(rng.randrange(len(new) + 1), m)
        patch = LLMContextRealtimePatch.from_diff(old, new)
        patch.appends = msgs(rng.randrange(2))
        late = msgs(rng.randrange(3))
        # Messages lost before the patch applies. Only the end, where a position still names the same object.
        kept = old[: len(old) - rng.randrange(3)] if old and rng.random() < 0.3 else list(old)
        result = kept + late if len(kept) == len(old) else kept
        case = {"old": old, "new": new, "before": copy.deepcopy(result), "appends": patch.appends}
        case["removals"] = patch.removals
        case["insertions"] = [{"after": i.after, "messages": i.messages} for i in patch.insertions]
        case = copy.deepcopy(case)
        patch.apply(result)
        case["result"] = result
        cases.append(case)
    return cases


def async_messages():
    built = [
        atm.build_started_message("id1"),
        atm.build_intermediate_result_message("id\u00e9", '{"x": "\u00e9\\n\\"q"}'),
        atm.build_final_result_message("id3", "COMPLETED"),
        atm.build_cancelled_message("id4"),
    ]
    odd = [
        '{"type": "async_tool", "tool_call_id": "a", "status": "running", "description": 3, "result": 4}',
        '{"type": "async_tool", "tool_call_id": "a", "status": "finished"}',
        '{"type": "async_tool", "tool_call_id": "a", "status": "finished", "result": ""}',
        '{"type": "async_tool", "tool_call_id": 1, "status": "finished"}',
        '{"type": "async_tool", "tool_call_id": "a", "status": "done"}',
        '{"type": "other", "tool_call_id": "a", "status": "running"}',
        "[1]", "{", "IN_PROGRESS", "",
    ]
    inputs = built + [{"role": r, "content": c} for c in odd for r in ("tool", "developer", "user")]
    out = []
    for m in inputs:
        p = atm.parse_message(m)
        out.append({"message": m, "parsed": dataclasses.asdict(p) if p else None, "pending": atm.is_pending_tool_message(m)})
    return {"built": built, "parsed": out, "instructions": atm.ASYNC_TOOL_INSTRUCTIONS}


class Color(Enum):
    RED = "red"
    BLUE = "blue"


class Place(TypedDict):
    city: str
    zip: int


class Loose(TypedDict, total=False):
    note: str


async def everything(
    params, a: str, b: int, c: float, d: bool, e: list[int], f: dict[str, float], g: Place, h: Any,
    i: Literal["x", 2], j: Color, k: Optional[str] = None, l: list | None = None, m: Loose | dict = {}, n: Literal[1, 2] = 1,
):
    """Does everything.

    Args:
        a: The first one.
        k: An optional one.
    """


def tools():
    wrapped = DirectFunctionWrapper(everything).to_function_schema()
    plain = FunctionSchema("plain", "Says hi.", {"who": {"type": "string"}}, ["who"])
    schema = ToolsSchema(
        standard_tools=[plain, wrapped],
        custom_tools={AdapterType.OPENAI: [{"type": "web_search"}], AdapterType.GEMINI: [{"google_search": {}}]},
    )
    adapter = OpenAILLMAdapter()
    adapter.builtin_tools["stop"] = FunctionSchema("stop", "Stops.", {}, [])
    return {
        "converted": adapter.from_standard_tools(schema),
        "builtin_only": adapter.from_standard_tools(None),
        "gemini_only": OpenAILLMAdapter().from_standard_tools(
            ToolsSchema(standard_tools=[], custom_tools={AdapterType.GEMINI: [{"google_search": {}}]})
        ),
    }


def loose_base64():
    cases = []
    for _ in range(400):
        n = rng.randrange(10)
        s = "".join(rng.choice("QUJDeHl6MDEy+/==!\n -") for _ in range(n)) + rng.choice(["", "=", "=="])
        try:
            out = list(base64.b64decode(s))
        except ValueError:
            out = None
        cases.append({"input": s, "output": out})
    return cases


async def audio():
    cases = []
    for sizes, rate, channels in [([4], 16000, 1), ([3, 6], 8000, 2), ([0], 24000, 1), ([5], 44100, 1)]:
        frames = [InputAudioRawFrame(audio=pcm(n), sample_rate=rate, num_channels=channels) for n in sizes]
        cases.append({
            "frames": [list(f.audio) for f in frames], "rate": rate, "channels": channels,
            "message": await LLMContext.create_audio_message(audio_frames=frames),
        })
    return cases


def pixels():
    """What Pillow makes of raw pixels before writing them as a JPEG."""
    cases = []
    for mode, bands in [("L", 1), ("RGB", 3), ("RGBA", 4), ("RGBX", 4), ("CMYK", 4)]:
        raw = pcm(200 * bands)
        rgb = Image.frombytes(mode, (20, 10), raw).convert("RGB").tobytes()
        cases.append({"mode": mode, "raw": base64.b64encode(raw).decode(), "rgb": base64.b64encode(rgb).decode()})
    return cases


async def summarizers():
    """Drive a summarizer through random frames, recording what it asks for and what it leaves."""
    cases = []
    for _ in range(80):
        config = {
            "max_context_tokens": rng.choice([None, 60, 200]),
            "max_unsummarized_messages": rng.choice([3, 6]),
            "target_context_tokens": rng.choice([100, 6000]),
            "min_messages_after_summary": rng.randrange(4),
            "prompt": DEFAULT_SUMMARIZATION_PROMPT,
        }
        auto = LLMAutoContextSummarizationConfig(
            max_context_tokens=config["max_context_tokens"],
            max_unsummarized_messages=config["max_unsummarized_messages"],
            summary_config=LLMContextSummaryConfig(
                target_context_tokens=config["target_context_tokens"],
                min_messages_after_summary=config["min_messages_after_summary"],
                summary_message_template="<{summary}> {{ok}}",
            ),
        )
        context = LLMContext(messages=[{"role": "system", "content": "S"}] if rng.random() < 0.5 else None)
        summarizer = LLMContextSummarizer(context=context, config=auto, auto_trigger=rng.random() < 0.9)
        seen, applied = [], []

        @summarizer.event_handler("on_request_summarization")
        async def on_request(_, frame):
            seen.append(frame)

        handle = summarizer._call_event_handler

        async def call(name, *args):
            if name == "on_summary_applied":
                applied.append(dataclasses.asdict(args[0]))
            await handle(name, *args)

        summarizer._call_event_handler = call
        initial, steps, requests = copy.deepcopy(context.messages), [], 0
        for n in range(rng.randrange(8, 30)):
            seen.clear()
            applied.clear()
            op = rng.choice(["add"] * 8 + ["start"] * 4 + ["result"] * 5 + ["interrupt", "manual", "manual", "clear", "error"])
            step = {"op": op}
            if op == "add":
                text = f"message {n} " + "z" * rng.randrange(60)
                context.add_message({"role": rng.choice(["user", "assistant"]), "content": text})
                step["message"] = context.messages[-1]
            elif op == "start":
                await summarizer.process_frame(LLMFullResponseStartFrame())
            elif op == "interrupt":
                await summarizer.process_frame(InterruptionFrame())
            elif op == "manual":
                keep = rng.choice([None, 0, 2])
                step["keep"] = keep
                override = None if keep is None else LLMContextSummaryConfig(min_messages_after_summary=keep)
                await summarizer.process_frame(LLMSummarizeContextFrame(config=override))
            elif op == "clear":
                context.set_messages([])
            else:
                # Answer the last request, or a made-up one.
                step["stale"] = rng.random() < 0.2
                count = len(context.messages)
                step["index"] = count // 2 if rng.random() < 0.7 else rng.randrange(-1, count + 1)
                known = None if step["stale"] or not requests else last_id
                await summarizer.process_frame(LLMContextSummaryResultFrame(
                    request_id=known or "stale", summary=f"sum {n}", last_summarized_index=step["index"],
                    error="boom" if op == "error" else None,
                ))
                step["summary"] = f"sum {n}"
            step["request"] = None
            if seen:
                requests += 1
                last_id = seen[0].request_id
                assert seen[0].summarization_prompt == config["prompt"]
                step["request"] = {
                    "keep": seen[0].min_messages_to_keep, "target": seen[0].target_context_tokens,
                    "timeout": seen[0].summarization_timeout,
                }
            step["applied"] = applied[0] if applied else None
            step["count"] = len(context.messages)
            if op in ("result", "error"):
                step["context"] = copy.deepcopy(context.messages)
            steps.append(step)
        cases.append({"config": config, "auto": summarizer._auto_trigger, "initial": initial, "steps": steps})
    return cases


async def main():
    json.dump(
        {
            "contexts": await contexts(),
            "patches": patches(),
            "async": async_messages(),
            "tools": tools(),
            "base64": loose_base64(),
            "pixels": pixels(),
            "audio": await audio(),
            "summarizers": await summarizers(),
            "dumps": [
                {"value": v, "plain": json.dumps(v, ensure_ascii=False), "ascii": json.dumps(v), "str": str(v)}
                for v in [None, True, 5, 1.5, [], {}, {"a": [1, None, "é\u007f\u0001\t'\\"], "b'": {}}, ["it's", 'a"b', "a'\"", "\u00ad\x85"]]
            ],
        },
        sys.stdout, ensure_ascii=True, separators=(",", ":"), sort_keys=False,
    )


asyncio.run(main())
