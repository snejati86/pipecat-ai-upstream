"""Record what upstream's HeyGen voices send and push into testdata/avatars/heygen_tts.json.

Run with upstream installed: python tools/oracle/heygen_tts.py [scenario-name-prefix]
The scenarios and their notation are those of tts.py, which this uses.
"""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import tts
from tts import END, INTERRUPT, asyncio, b64, do, say

from pipecat.services.heygen.tts import HeyGenHttpTTSService, HeyGenTTSService
from pipecat.services.tts_service import TextAggregationMode

OUT = Path(__file__).resolve().parents[2] / "testdata" / "avatars" / "heygen_tts.json"


def make(world, provider: str, config: dict):
    options = dict(config.get("options", {}))
    common = {"name": "tts"}
    if config.get("token"):
        common["text_aggregation_mode"] = TextAggregationMode.TOKEN
    if "sample_rate" in config:
        common["sample_rate"] = config["sample_rate"]
    if "stop_frame_timeout" in config:
        common["stop_frame_timeout_s"] = config["stop_frame_timeout"]
    if provider == "heygen_http":
        return HeyGenHttpTTSService(api_key="key", settings=HeyGenHttpTTSService.Settings(**config.get("settings", {})), aiohttp_session=Session(world), **options, **common)
    return HeyGenTTSService(api_key="key", settings=HeyGenTTSService.Settings(**config.get("settings", {})), **options, **common)


class Response(tts.Response):
    async def text(self, errors="strict"):
        return (await self.read()).decode(errors=errors)


class Session(tts.Session):
    @tts.asynccontextmanager
    async def post(self, url, json=None, headers=None):
        events = self.world.request("POST", url, headers, json)
        head = await events.get()
        if isinstance(head, Exception):
            raise head
        yield Response(head, events)


tts.make = make


def alignment(text: str, step: int = 50) -> dict:
    return {"chars": list(text), "charStartTimesMs": [i * step for i in range(len(text))]}


def audio(count: int, text: str | None = None, context: str = "$c1$", step: int = 50) -> dict:
    return tts.server(audio=b64(count), alignment=alignment(text, step) if text else None, contextId=context, isFinal=None)


def final(context: str = "$c1$") -> dict:
    return tts.server(contextId=context, isFinal=True)


def error(code: str, message: str = "No.", **more) -> dict:
    return tts.server(message=message, error={"code": code, "message": message, **more})


def scenarios() -> list:
    ws, http = "heygen", "heygen_http"
    out = [
        ("one turn with words", ws, {"metrics": True, "settings": {"language": "en-US"}}, [*say("Hello from HeyGen."), audio(4800, "Hello from "), audio(2400, "HeyGen. "), final()]),
        ("last word without a space", ws, {}, [do("speak", text="Hello there."), audio(4800, "Hello there."), final()]),
        ("word times count audio with no alignment", ws, {}, [do("speak", text="One two."), audio(2400, "One "), audio(24000), audio(2400, "two. "), final()]),
        ("a word cut by a message", ws, {}, [do("speak", text="Hello there."), audio(2400, "Hel"), audio(2400, "lo  the"), audio(2400, "re. "), final()]),
        ("two sentences", ws, {}, [do("llm_start"), do("llm", text="First one. "), do("llm", text="Second"), audio(2400, "First one. "), do("llm", text=" one."), do("llm_end"), audio(2400, "Second one. "), final()]),
        ("a turn waits for the one before", ws, {}, [do("speak", text="One."), do("speak", text="Two."), audio(2400, "One. "), final(), do("bot_started"), do("bot_stopped"), audio(2400, "Two. ", "$c2$"), final("$c2$"), do("bot_started"), do("bot_stopped")]),
        ("no context after its final message", ws, {}, [do("llm_start"), do("llm", text="First sentence. "), do("llm", text="Next one."), audio(1200, "First sentence. "), final(), do("llm", text=" And the last."), do("llm_end"), final("$c2$"), final("$c3$")]),
        ("interrupted", ws, {"token": True, "metrics": True}, [do("llm_start"), do("llm", text="Still speaking"), audio(2400, "Still "), INTERRUPT, audio(2400, "speaking"), final(), *say("Next."), audio(1200, "Next. ", "$c3$"), final("$c3$")]),
        ("interrupted after the turn", ws, {}, [*say("All said."), audio(2400, "All said. "), INTERRUPT, final()]),
        ("a turn without text", ws, {}, say()),
        ("keepalives", ws, {"token": True, "stop_frame_timeout": 60}, [do("wait", secs=10.1), do("llm_start"), do("llm", text="Hello there. "), do("wait", secs=10.0), do("llm_end"), do("wait", secs=10.0), final()]),
        ("settings reconnect", ws, {}, [do("update", delta={"voice": "other-voice"}), do("update", delta={"voice": "other-voice"}), *say("Hi."), audio(1200, "Hi. "), final()]),
        ("settings in a turn", ws, {}, [do("llm_start"), do("llm", text="One here. "), do("llm", text="Two"), do("update", delta={"expressiveness_boost": 0.5}), do("llm", text=" here."), do("llm_end")]),
        ("Chinese", ws, {"settings": {"language": "zh"}}, [do("speak", text="你好。"), audio(4800, "你好。"), final()]),
        ("Japanese in parts", ws, {"settings": {"language": "ja-JP"}}, [do("speak", text="はい、どうぞ。"), audio(2400, "はい、"), audio(2400, "どうぞ。"), final()]),
        ("an odd rate", ws, {"sample_rate": 11025, "resampled": True}, [do("speak", text="Hello."), audio(2400, "Hello. "), final()]),
        ("32 kHz", ws, {"rate": 32000}, [do("speak", text="Hello."), audio(3200, "Hello. "), audio(3200, "x "), final()]),
        ("URL options", ws, {"options": {"enable_logging": False, "enable_ssml_parsing": True, "end_user_id": "user 42/é~*", "url": "wss://api.eu.heygen.com//"}, "settings": {"apply_text_normalization": "off", "expressiveness_boost": 0.5, "model": "a&b"}}, []),
        ("a whole boost", ws, {"options": {"enable_ssml_parsing": False, "end_user_id": ""}, "settings": {"expressiveness_boost": 1.0}}, []),
        ("a language it does not speak", ws, {"settings": {"language": "no"}}, []),
        ("refused capacity", ws, {}, [do("speak", text="Lost."), error("rate_limit_exceeded", "Free Turbo capacity is full.", request_id="req-123"), do("drop"), do("speak", text="Spoken."), audio(1200, "Spoken. ", "$c2$"), final("$c2$")]),
        ("out of credit", ws, {}, [do("speak", text="Lost."), error("insufficient_credit"), do("speak", text="More.")]),
        ("other errors", ws, {}, [error("voice_gone", "Gone", request_id=None), tts.server(error={"reason": "odd"}), tts.server(error={}, contextId="nobody", isFinal=True), do("speak", text="Fine."), audio(1200, "Fine. "), final()]),
        ("dropped in a turn", ws, {}, [do("llm_start"), do("llm", text="One here. "), audio(1200, "One "), do("drop"), do("llm", text="Two here."), do("llm_end"), audio(1200, "Two here. ", "$c2$"), final("$c2$")]),
        ("no connection", ws, {"refusal": "refused"}, [do("speak", text="Lost."), do("wait", secs=3.2), do("refuse"), do("speak", text="Found."), audio(1200, "Found. ", "$c2$"), final("$c2$")]),
        ("the end", ws, {}, [*say("Bye."), audio(1200, "Bye. "), final(), END]),
        ("http one sentence", http, {"metrics": True}, [do("speak", text="Hello from HeyGen."), do("head", status=200), do("data", b64=b64(101)), do("data", b64=b64(2000)), do("done")]),
        ("http a sample cut in two", http, {}, [do("speak", text="Hi."), do("head", status=200), do("data", b64="AAEC"), do("data", b64="AwQFBg=="), do("done")]),
        ("http two sentences", http, {}, [*say("One. ", "Two."), do("head", status=200), do("data", b64=b64(100)), do("done"), do("head", status=200), do("data", b64=b64(50)), do("done")]),
        ("http settings", http, {"rate": 16000, "options": {"base_url": "https://eu.heygen.com/"}, "settings": {"voice": "v", "model": "m", "language": "pt-BR", "apply_text_normalization": "on", "expressiveness_boost": 0.25, "speed": 1.5, "pitch_shift": -2.0, "pitch_variance": 0.0, "seed": 7}}, [do("speak", text="Hi."), do("head", status=200), do("data", b64=b64(10)), do("done")]),
        ("http 32 kHz is resampled", http, {"rate": 32000, "resampled": True, "settings": {"language": "no"}}, [do("speak", text="Hei."), do("head", status=200), do("data", b64=b64(2400)), do("done")]),
        ("http refused", http, {"metrics": True}, [do("speak", text="Hi."), do("head", status=429), do("data", text='{"error":{"code":"rate_limit_exceeded","message":"Request limit reached.","request_id":"req-9"}}'), do("done"), do("speak", text="Hm."), do("head", status=500), do("data", text="é" * 501), do("done")]),
        ("http failed", http, {}, [do("speak", text="Hi."), do("fail", message="broken pipe")]),
        ("http interrupted", http, {}, [do("speak", text="Hi there."), do("head", status=200), do("data", b64=b64(100)), INTERRUPT, do("speak", text="Again."), do("head", status=200), do("data", b64=b64(30)), do("done")]),
        ("http settings change", http, {}, [do("update", delta={"voice": "w", "speed": 1.2}), do("speak", text="Hi."), do("head", status=200), do("data", b64=b64(30)), do("done")]),
    ]
    return out


async def main():
    only = sys.argv[1] if len(sys.argv) > 1 else ""
    recorded = []
    for name, provider, config, steps in scenarios():
        if name.startswith(only):
            recorded.append({"name": name, "provider": provider, "config": config, "steps": await tts.play(provider, config, steps)})
    if only:
        for r in recorded:
            for s in r["steps"]:
                print({k: v for k, v in s.items() if k not in ("out", "b64")}, *s["out"], sep="\n      ")
        return
    text = "[\n" + ",\n".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) for r in recorded) + "\n]\n"
    OUT.write_text(text)
    print(len(recorded), len(text))


asyncio.run(main())
