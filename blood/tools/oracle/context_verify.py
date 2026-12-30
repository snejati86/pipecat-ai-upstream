"""Record upstream's results for awkward context inputs, as expected values for context/verify_tests.blood.

Usage: python tools/oracle/context_verify.py > testdata/context/verify.json
Run it with an interpreter that has upstream Pipecat (see PORTING.md) installed.
"""

import asyncio
import base64
import copy
import json
import random
import struct
import sys

from loguru import logger

logger.remove()

from pipecat.adapters.llm.base_llm_adapter import LLMContextConversionError
from pipecat.adapters.llm.services.open_ai_adapter import OpenAILLMAdapter
from pipecat.processors.aggregators.llm_context import LLMContext, LLMSpecificMessage
from pipecat.processors.aggregators.llm_context_realtime_patch import LLMContextRealtimePatch
from pipecat.utils.context.llm_context_summarization import LLMContextSummarizationUtil as Util
from pipecat.utils.file_resolver import FileResolver
from pipecat.utils.security.ssrf import UrlReachability

rng = random.Random(20261230)

ODD = [
    None, "", " ", "plain", 0, 0.0, 7, -3, 2.5, 1e16, 1e-7, 0.00001, 123456789012345678901234567890, True, False, [], {}, {"a": 1, "b": [None, 1.0]},
    {"zwj": "\U0001f468\u200d\U0001f469", "sp": "a\u3000b\u2028c", "bom": "\ufeff", "pua": "\ue000"}, "\U0001f600" * 101,
    ["str", 1, None, {"type": "text"}, {"type": "text", "text": "t"}],
]


def wav(byte_rate, prefix=b"", size=200):
    fmt = b"fmt " + struct.pack("<IHHIIHH", 16, 1, 1, 8000, byte_rate, 2, 16)
    return b"RIFF" + struct.pack("<I", 36 + size) + b"WAVE" + prefix + fmt + b"data" + struct.pack("<I", size) + bytes(size)


def chunk(name, size):
    return name + struct.pack("<I", size) + bytes(size + size % 2)


def audio_data():
    raw = wav(rng.choice([0, 1, 7, 100, 16000]), rng.choice([b"", chunk(b"LIST", 5), chunk(b"JUNK", 700), chunk(b"JUNK", 900)]), rng.randrange(1, 900))
    raw = rng.choice([raw, raw, raw[: rng.randrange(60)], raw.replace(b"WAVE", b"AVI ")])
    text = base64.b64encode(raw).decode()
    k = rng.randrange(8)
    if k == 0:
        return text + "\n"
    if k == 1:
        return text[:-1] + "=\n"
    if k == 2:
        at = rng.randrange(len(text) + 1)
        return text[:at] + rng.choice(["\n", " ", "=", "==", "é", "A"]) + text[at:]
    if k == 3 and len(text) > 1023:
        return text[:1022] + "\n" + "é" + text[1023:]
    return text


def part():
    return rng.choice([
        lambda: {"type": "text", "text": rng.choice(["", "x", "some words " * rng.randrange(9)])},
        lambda: {"type": "input_audio", "input_audio": {"data": audio_data(), "format": "wav"}},
        lambda: {"type": "input_audio", "input_audio": rng.choice([None, "x", {"data": 4}, {}])},
        lambda: {"type": "input_audio"},
        lambda: {"type": "audio", "audio": "AAAA"},
        lambda: {"type": "image", "source": 1},
        lambda: {"type": "file_base64"},
        lambda: {"type": "file_base64", "file": {"file_data": "zz", "_raw_bytes": 1, "k": 2}},
        lambda: {"type": "image_url", "image_url": {"url": rng.choice(["data:image/png;base64,QQ==", "data:text/plain,x"])}},
    ])()


def message(ids):
    k = rng.randrange(8)
    if k == 0:
        return {"role": rng.choice(["user", "developer", "tool"]), "content": rng.choice(ODD)}
    if k == 1:
        return {"content": "no role", "tool_call_id": None}
    if k == 2:
        ids.append(rng.choice(["a", "b", "c", "d", ""]))
        call = rng.choice([
            {"id": ids[-1], "function": {"name": "f", "arguments": rng.choice(["{}", ""])}},
            {"id": ids[-1]}, {"id": ids[-1], "function": None}, {"id": ids[-1], "function": {}}, "x", None,
        ])
        return {"role": rng.choice(["assistant", "assistant", "user"]), "tool_calls": rng.choice([[call], [call, call], None, []])}
    if k == 3:
        return {"role": "tool", "content": rng.choice(["IN_PROGRESS", "r", "", None]), "tool_call_id": rng.choice(ids or ["a"])}
    if k == 4:
        body = {
            "type": "async_tool", "status": rng.choice(["running", "finished"]), "tool_call_id": rng.choice(ids or ["a"]),
            "description": "", "result": rng.choice([None, "x"]),
        }
        return {"role": rng.choice(["tool", "developer"]), "content": json.dumps(body)}
    if k == 5:
        return LLMSpecificMessage(llm="openai", message=rng.choice([{"role": "system", "content": "s" * 101}, {"role": "assistant", "x": ["é" * 100]}]))
    return {"role": rng.choice(["user", "assistant", "system"]), "content": [part() for _ in range(rng.randrange(4))]}


def wire(messages):
    return [{"llm": m.llm, "message": m.message} if isinstance(m, LLMSpecificMessage) else m for m in messages]


def attempt(f):
    """The result of `f`, or the marker of an input upstream crashes on."""
    try:
        return f()
    except Exception:
        return "crash"


def contexts():
    cases = []
    for _ in range(400):
        ids = []
        messages = [message(ids) for _ in range(rng.randrange(1, 9))]
        context = LLMContext(messages=messages)
        keep = rng.randrange(4)
        found = Util.get_messages_to_summarize(context, keep)
        cases.append(copy.deepcopy({
            "messages": wire(messages),
            "keep": keep,
            "last_index": found.last_summarized_index,
            "tokens": attempt(lambda: Util.estimate_context_tokens(context)),
            "transcript": attempt(lambda: Util.format_messages_for_summary(messages)),
            "truncated": attempt(lambda: wire(context.get_messages(truncate_large_values=True))),
            "removed": context.remove_invalid_file_message(),
            "after": wire(context.messages),
        }))
    return cases


def numbers():
    texts = ["1e5", "1E5", "1.10", "-0", "-0.0", "0", "1e-7", "0.00001", "0.0001", "1e15", "1e16", "123456789012345678", "1.5e300", "1e400", "-1e400",
             "123456789012345678901234567890", "5.0", "100.0", "12e-1", "1234567.125", "2e-05", "9.999e22"]
    texts += [repr(rng.uniform(-1, 1) * 10 ** rng.randrange(-12, 24)) for _ in range(60)]
    texts += ['{"a":1,"b":2,"a":3}', '["\\b\\f\\u001f\\u007f\\u0080\\u2028\U0001f600/"]', '{"\\u200d":"\\u202e\\ufeff\\ue000\\u2003\\u00a0"}']
    return [{"text": t, "plain": json.dumps(json.loads(t), ensure_ascii=False), "ascii": json.dumps(json.loads(t)), "str": str(json.loads(t))} for t in texts]


def equal():
    values = [None, True, False, 0, 1, 1.0, 0.0, "", "1", [], {}, [1], [True], {"a": 1}, {"a": 1.0}, {"b": 2, "a": 1}, {"a": 1, "b": 2}, 2**63, 2**63 + 1,
              2**64, 10**30, 10**30 + 1, 2**53, 2**53 + 1, float(2**53), float(2**53 + 2), -0.0, 2.5]
    return {"values": values, "equal": [[a == b for b in values] for a in values]}


def strip():
    pads = ["", " ", "\n", "\x0b", "\x1c", "\x85", "\u00a0", "\u1680", "\u2003", "\u200b", "\u2029", "\u202f", "\u205f", "\u3000", "\ufeff"]
    texts = [rng.choice(pads) + rng.choice(pads) + core + rng.choice(pads) for core in ("a", "é b", "") for _ in range(40)]
    return [{"text": t, "strip": t.strip()} for t in texts]


def patches():
    """New lists made of the same objects as the old one: dropped, moved, repeated, and mixed with copies."""
    cases = []
    for _ in range(300):
        old = [{"role": "user", "content": rng.choice("abc")} for _ in range(rng.randrange(7))]
        new = [m for m in old if rng.random() < 0.7]
        for _ in range(rng.randrange(4)):
            pick = rng.choice(old) if old else {"role": "user", "content": "z"}
            pick = rng.choice([pick, copy.deepcopy(pick), {"role": "user", "content": rng.choice("abz")}])
            new.insert(rng.randrange(len(new) + 1), pick)
        if rng.random() < 0.3:
            rng.shuffle(new)
        patch = LLMContextRealtimePatch.from_diff(old, new)
        patch.appends = [{"role": "user", "content": "end"}][: rng.randrange(2)]
        late = [{"role": "user", "content": rng.choice("abc")} for _ in range(rng.randrange(3))]
        case = copy.deepcopy({"old": old, "new": new, "before": old + late, "appends": patch.appends})
        result = old + late
        patch.apply(result)
        case["result"] = result
        cases.append(json.loads(json.dumps(case)))
    return cases


def systems():
    cases = []
    contents = ["ctx", "", None, [], [{"type": "text", "text": "a"}, {"type": "image_url"}, {"type": "text"}, {"type": "text", "text": "b"}]]
    for _ in range(80):
        first = {"role": rng.choice(["system", "system", "user"]), "content": rng.choice(contents)}
        if rng.random() < 0.1:
            del first["content"]
        messages = [first, {"role": "user", "content": "hi"}, {"role": "system", "content": "mid"}][: rng.randrange(4)]
        own, discard = rng.choice([None, "", "own"]), rng.random() < 0.5
        adapter = OpenAILLMAdapter()
        case = {"messages": copy.deepcopy(messages), "own": own, "discard": discard}
        case["extracted"] = adapter._extract_initial_system(messages, system_instruction=own)
        case["resolved"] = adapter._resolve_system_instruction(case["extracted"], own, discard_context_system=discard)
        case["left"] = messages
        case["warnings"] = adapter._warned_system_instruction + adapter._warned_context_system_message
        cases.append(case)
    return cases


async def files():
    """Conversion with a resolver whose caches are already filled, so nothing touches the network."""
    cases = []
    urls = ["https://e.com/a", "http://10.0.0.1/a", "pipecat:1", "data:image/png;base64,QQ==", "data:text/plain,x", "gs://b/o"]
    mimes = ["image/png", "application/pdf", "text/plain"]
    for _ in range(200):
        items, stored, reach = [], {}, {}
        # One type for each URL: upstream's cache would send a URL's second type under its first.
        types = {url: rng.choice(mimes) for url in urls}
        for _ in range(rng.randrange(1, 4)):
            url = rng.choice(urls)
            file = {"url": url, "mime_type": types[url], "filename": "n"}
            if rng.random() < 0.2:
                del file[rng.choice(list(file))]
            items.append({"type": "file_url", "file": file})
            if url.startswith("http"):
                reach[url] = rng.choice(list(UrlReachability))
            if not url.startswith("data:") and (rng.random() < 0.7 or reach.get(url) not in (UrlReachability.BLOCKED, None)):
                stored[url] = b"abc"
        context = LLMContext(messages=[{"role": "user", "content": items}])
        resolver = FileResolver(allowed_url_networks=[])
        resolver._bytes_cache.update(stored)
        resolver._reachability_cache.update(reach)
        adapter = OpenAILLMAdapter()
        adapter.file_resolver = resolver
        case = {"items": items, "stored": list(stored), "reach": {u: r.name for u, r in reach.items()}, "sent": None, "error": None}
        try:
            case["sent"] = (await adapter.get_llm_invocation_params(context, convert_developer_to_user=False))["messages"]
        except LLMContextConversionError as e:
            case["error"] = str(e)
        cases.append(case)
    return cases


json.dump(
    {
        "contexts": contexts(), "numbers": numbers(), "equal": equal(), "strip": strip(), "patches": patches(),
        "systems": systems(), "files": asyncio.run(files()),
    },
    sys.stdout, ensure_ascii=True, separators=(",", ":"),
)
