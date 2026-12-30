"""Record what upstream's LLM adapters make of the same random contexts, for `pipecat/adapters_tests.blood`.

    python -P tools/oracle/adapters.py testdata/adapters/contexts.json [seed count]

Each case has a context and, for every adapter, its part of a request, or the word "error" where upstream refuses it.
"""

import asyncio
import base64
import dataclasses
import io
import json
import random
import sys
import warnings

from loguru import logger
from PIL import Image

from pipecat.adapters.llm.base_llm_adapter import LLMContextConversionError
from pipecat.adapters.llm.schemas.function_schema import FunctionSchema
from pipecat.adapters.llm.schemas.tools_schema import ToolsSchema
from pipecat.adapters.llm.services.anthropic_adapter import AnthropicLLMAdapter
from pipecat.adapters.llm.services.aws_nova_sonic_adapter import AWSNovaSonicLLMAdapter
from pipecat.adapters.llm.services.bedrock_adapter import AWSBedrockLLMAdapter
from pipecat.adapters.llm.services.deepseek_adapter import DeepSeekLLMAdapter
from pipecat.adapters.llm.services.gemini_adapter import GeminiLLMAdapter, GeminiVertexLLMAdapter
from pipecat.adapters.llm.services.gemini_interactions_adapter import GeminiInteractionsLLMAdapter
from pipecat.adapters.llm.services.gemini_live_adapter import GeminiLiveLLMAdapter
from pipecat.adapters.llm.services.meta_realtime_adapter import MetaRealtimeLLMAdapter
from pipecat.adapters.llm.services.mistral_adapter import MistralLLMAdapter
from pipecat.adapters.llm.services.open_ai_adapter import OpenAILLMAdapter
from pipecat.adapters.llm.services.open_ai_live_adapter import OpenAILiveLLMAdapter
from pipecat.adapters.llm.services.open_ai_responses_adapter import OpenAIResponsesLLMAdapter
from pipecat.adapters.llm.services.perplexity_adapter import PerplexityLLMAdapter
from pipecat.adapters.llm.services.soniox_omnio_adapter import SonioxOmnioLLMAdapter
from pipecat.processors.aggregators import async_tool_messages
from pipecat.processors.aggregators.llm_context import LLMContext, LLMSpecificMessage, NOT_GIVEN

logger.remove()
warnings.filterwarnings("ignore")


def pixel(kind):
    out = io.BytesIO()
    Image.new("RGB", (1, 1), (9, 8, 7)).save(out, kind)
    return base64.b64encode(out.getvalue()).decode()


PNG, PDF, SOUND = pixel("PNG"), base64.b64encode(b"%PDF-1.4 x").decode(), base64.b64encode(b"RIFFxxxxWAVE").decode()
TEXTS = ["Hi.", "", " ", "Größe 👋", 'a "b"\n c', "What is it?", "null", "{}"]
NAMES = ["look_up", "end_call"]
SPECIFIC = {
    "google": [
        {"type": "thought_signature", "signature": "c2ln", "bookmark": {"text": "Hi."}},
        {"type": "thought_signature", "signature": "c2ln", "bookmark": {"function_call": "c1"}},
        {"role": "user", "parts": [{"text": "own"}]},
    ],
    "anthropic": [
        {"type": "thinking", "text": "hm", "signature": "s"},
        {"role": "user", "content": "own"},
        {"role": "assistant", "content": [{"type": "text", "text": "own"}]},
    ],
    "aws": [{"type": "thinking", "text": "hm", "signature": "s"}, {"role": "user", "content": [{"text": "own"}]}],
    "openai": [{"role": "user", "content": "own"}],
    "openai_responses": [{"type": "reasoning", "id": "r1", "summary": [], "encrypted_content": "x"}, {"role": "user", "content": "own"}],
    "soniox-omnio": [{"type": "event", "source": "x", "content": "own"}],
}
TOOLS = [
    FunctionSchema("look_up", "Look it up", {"q": {"type": "string", "description": "What"}, "n": {"type": "integer", "minimum": 1}}, ["q"]),
    FunctionSchema("end_call", "", {}, []),
    FunctionSchema("pick", "Pick", {"c": {"type": "string", "enum": ["a", "b"]}, "o": {"type": "object", "properties": {"x": {"type": ["number", "null"]}}}}, []),
]


def part(rng):
    roll = rng.random()
    if roll < 0.6:
        return {"type": "text", "text": rng.choice(TEXTS)}
    if roll < 0.75:
        return {"type": "image_url", "image_url": {"url": f"data:image/png;base64,{PNG}"}}
    if roll < 0.83:
        return {"type": "input_audio", "input_audio": {"data": SOUND, "format": "wav"}}
    if roll < 0.93:
        return {"type": "file_base64", "file": {"file_data": PDF, "filename": rng.choice(["a_b (1).pdf", ""]), "mime_type": "application/pdf"}}
    return {"type": "file_base64", "file": {"file_data": PNG, "filename": "p.png", "mime_type": "image/png"}}


def content(rng, plain=0.6):
    if rng.random() < plain:
        return rng.choice(TEXTS)
    return [part(rng) for _ in range(rng.choice([0, 1, 1, 2, 3]))]


def messages(rng):
    out, calls = [], 0
    if rng.random() < 0.4:
        out.append({"role": rng.choice(["system", "developer"]), "content": rng.choice(["Be brief.", "", [{"type": "text", "text": "A"}, {"type": "text", "text": "B"}]])})
    for _ in range(rng.choice([0, 1, 2, 3, 4, 6, 8])):
        roll = rng.random()
        if roll < 0.35:
            out.append({"role": "user", "content": content(rng)})
        elif roll < 0.5:
            out.append({"role": "assistant", "content": rng.choice(TEXTS) if rng.random() < 0.8 else [{"type": "text", "text": rng.choice(TEXTS)}]})
        elif roll < 0.6:
            out.append({"role": rng.choice(["system", "developer"]), "content": rng.choice(TEXTS)})
        elif roll < 0.7:
            llm = rng.choice(list(SPECIFIC))
            out.append(LLMSpecificMessage(llm=llm, message=rng.choice(SPECIFIC[llm])))
        else:
            ids = []
            for _ in range(rng.choice([1, 1, 1, 2, 3])):
                calls += 1
                ids.append(f"c{calls}")
            call = {
                "role": "assistant",
                "tool_calls": [
                    {"id": i, "type": "function", "function": {"name": rng.choice(NAMES), "arguments": rng.choice(["{}", '{"q": "x y", "n": 2}'])}} for i in ids
                ],
            }
            if rng.random() < 0.3:
                call["content"] = rng.choice(TEXTS)
            out.append(call)
            for i in ids:
                roll = rng.random()
                if roll < 0.1:
                    continue
                if roll < 0.25:
                    out.append(async_tool_messages.build_started_message(i))
                    if rng.random() < 0.6:
                        out.append(async_tool_messages.build_final_result_message(i, '{"ok": 1}'))
                    continue
                out.append(
                    {
                        "role": "tool",
                        "tool_call_id": i,
                        "content": rng.choice(['{"ok": true}', "IN_PROGRESS", "CANCELLED", "COMPLETED", "plain", "[1, 2]", "", '"s"', "3"]),
                    }
                )
    return out


def as_sent(value):
    """Gemini's messages as the SDK's request has them, which leaves the names within some parts as they are."""
    if isinstance(value, dict):
        return {
            k: {{"mimeType": "mime_type", "fileUri": "file_uri"}.get(n, n): x for n, x in v.items()} if k in ("inlineData", "fileData") else as_sent(v)
            for k, v in value.items()
        }
    return [as_sent(v) for v in value] if isinstance(value, list) else value


def plain(value):
    if hasattr(value, "model_dump"):
        return plain(value.model_dump(mode="json", by_alias=True, exclude_none=True))
    if dataclasses.is_dataclass(value):
        return plain(dataclasses.asdict(value))
    if isinstance(value, dict):
        return {k: plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    if isinstance(value, bytes):
        return base64.b64encode(value).decode()
    if hasattr(value, "value"):
        return value.value
    return value if value is None or isinstance(value, (str, int, float, bool)) else None


ADAPTERS = {
    "openai": (OpenAILLMAdapter, {"convert_developer_to_user": False}),
    "deepseek": (DeepSeekLLMAdapter, {"convert_developer_to_user": True}),
    "mistral": (MistralLLMAdapter, {"convert_developer_to_user": True}),
    "perplexity": (PerplexityLLMAdapter, {"convert_developer_to_user": True}),
    "responses": (OpenAIResponsesLLMAdapter, {}),
    "anthropic": (AnthropicLLMAdapter, {"enable_prompt_caching": True, "ensure_last_message_is_user": True}),
    "bedrock": (AWSBedrockLLMAdapter, {"ensure_last_message_is_user": True}),
    "gemini": (GeminiLLMAdapter, {"ensure_last_message_is_user": True}),
    "vertex": (GeminiVertexLLMAdapter, {}),
    "interactions": (GeminiInteractionsLLMAdapter, {}),
    "gemini_live": (GeminiLiveLLMAdapter, {}),
    "nova": (AWSNovaSonicLLMAdapter, {}),
    "live": (OpenAILiveLLMAdapter, {}),
    "meta": (MetaRealtimeLLMAdapter, {}),
    "omnio": (SonioxOmnioLLMAdapter, {}),
}


async def main():
    seed, count = (int(a) for a in sys.argv[2:4]) if len(sys.argv) > 3 else (1, 40)
    cases = []
    for i in range(count):
        rng = random.Random(seed * 100_000 + i)
        given = messages(rng)
        tools = rng.sample(TOOLS, rng.choice([0, 1, 3]))
        own = rng.choice([None, None, "", "Own."])
        case = {
            "messages": [{"llm": m.llm, "message": m.message} if isinstance(m, LLMSpecificMessage) else m for m in given],
            "tools": [t.name for t in tools],
            "own": own,
            "want": {},
        }
        for name, (cls, options) in ADAPTERS.items():
            context = LLMContext(json.loads(json.dumps(given, default=lambda m: {"__own": [m.llm, m.message]}), object_hook=specific), ToolsSchema(tools) if tools else NOT_GIVEN)
            try:
                params = plain(dict(await cls().get_llm_invocation_params(context, system_instruction=own, **options)))
                if name in ("gemini", "vertex", "gemini_live"):
                    params["messages"] = as_sent(params["messages"])
                case["want"][name] = params
            except LLMContextConversionError:
                case["want"][name] = "error"
            except (AttributeError, IndexError, KeyError, TypeError, ValueError) as e:
                case["want"][name] = f"crash: {type(e).__name__}: {e}"
        cases.append(case)
    text = json.dumps({"tools": {t.name: {"description": t.description, "properties": t.properties, "required": t.required} for t in TOOLS}, "cases": cases}, ensure_ascii=False)
    open(sys.argv[1], "w").write(text + "\n")


def specific(o):
    return LLMSpecificMessage(llm=o["__own"][0], message=o["__own"][1]) if "__own" in o else o


asyncio.run(main())
