"""Record more of what upstream's speech-to-text code does, for pipecat/stt/verify_tests.blood.

Where stt.py records chosen cases, this records random scripts, hostile messages and provider responses.
Run with a Python that has upstream Pipecat installed, from any directory:

    python tools/oracle/stt_verify.py

The only connections are to a server this script starts on localhost.
"""

import asyncio
import json
import random
import sys
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlencode

import aiohttp
import openai
from aiohttp import web

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
import stt

from pipecat.frames.frames import ErrorFrame
from pipecat.services.deepgram.stt import DeepgramSegmentedSTTService
from pipecat.services.groq.stt import GroqSTTService
from pipecat.services.openai.stt import OpenAISTTService
from pipecat.services.stt_service import STTService


def queries() -> dict:
    text = "a*b~c d+e/f'g(h)!\"%\u00e9\u3000\U0001f600.-_"
    nova = [
        {"keyterm": [text, ""], "model": "nova-3-medical", "language": "pt-BR"},
        {"utterance_end_ms": 0, "extra": {"a": 1.0, "b": 0.5, "c": [True, 2, "x"], "d e": "f g", "g": 1e-7, "h": 1e16}},
        {"extra": {"diarize": True}},
        {"model": "nova-2", "extra": {"punctuate": False}},
        {"language": None, "keyterm": []},
    ]
    flux = [
        {"keyterm": [text], "redact": text, "eot_threshold": 1.0, "eager_eot_threshold": 0.30, "eot_timeout_ms": 500},
        {"model": "flux-general-multi", "language_hints": ["ES", "es-MX", "de-DE", "pt"]},
    ]
    segmented = [
        {"diarize": True, "diarize_model": None, "keyterm": [text]},
        {"extra": {"tag": "t", "diarize_model": "v9", "summarize": "v2"}},
        {"detect_language": True, "language": "en-US"},
    ]
    return {
        "nova": [{"settings": s, "query": urlencode(stt.nova(json.loads(json.dumps(s)))._query_params())} for s in nova],
        "flux": [{"settings": s, "query": stt.flux(json.loads(json.dumps(s)))._build_query_string()} for s in flux],
        "segmented": [{"settings": s, "query": urlencode(stt.segmented(json.loads(json.dumps(s)))._query_params())} for s in segmented],
    }


def runs() -> list:
    rng = random.Random(7)
    pieces = ["a", "ab", "b", "\u00e9", "\u65e5\u672c", "\U0001f600", "a.", ","]
    gaps = ["", " ", "\u3000", "\u00a0", " \u2003", "\n", "\x1c", "\x85", "\u200b"]
    cases = []
    for _ in range(150):
        words = [(rng.choice(pieces), str(rng.randrange(3))) for _ in range(rng.randrange(1, 7))]
        transcript = rng.choice(gaps) + "".join(w + rng.choice(gaps) for w, _ in words)
        if rng.random() < 0.2:
            words.append((rng.choice(pieces), rng.choice(["0", None])))
        cases.append((transcript, words))
    return [
        {"transcript": t, "words": [list(w) for w in ws], "runs": [list(r) for r in STTService._speaker_runs(t, ws)]}
        for t, ws in cases
    ]


def random_scripts(rng) -> list:
    keyterms = [["one"], ["two", "three"], [], None, "four"]
    texts = ["", "hello", " \u3000", "Hi. Hello."]
    words = [
        [{"word": "hi", "punctuated_word": "Hi.", "speaker": 1}, {"word": "hello", "punctuated_word": "Hello.", "speaker": 0}],
        [{"word": "Hi.", "speaker": None}],
        [{"word": "Hello.", "punctuated_word": None, "speaker": "A"}],
        [],
    ]

    def nova_step():
        kind = rng.randrange(12)
        if kind < 6:
            extra = {}
            if rng.random() < 0.6:
                extra["words"] = rng.choice(words)
            if rng.random() < 0.3:
                extra["languages"] = rng.choice([["es"], [], ["de", "en"]])
            return ["message", stt.results(rng.choice(texts), rng.random() < 0.7, rng.random() < 0.4, **extra)]
        if kind == 6:
            return ["start", 0]
        if kind == 7:
            return ["stop", 0]
        if kind == 8:
            return ["message", {"type": "ConfigureSuccess"}]
        if kind == 9:
            return ["message", {"type": "ConfigureFailure", "code": rng.choice(["A", "B"])}]
        return ["settings", {"keyterm": rng.choice(keyterms)} if kind == 10 else {"speaker_format": rng.choice([None, "{speaker}> {text}"])}]

    def flux_step():
        kind = rng.randrange(14)
        if kind < 8:
            event = rng.choice(["StartOfTurn", "Update", "Update", "EagerEndOfTurn", "TurnResumed", "EndOfTurn", "EndOfTurn"])
            extra = {}
            if rng.random() < 0.5:
                extra["words"] = rng.choice([[], [{"confidence": 0.9}], [{"confidence": 0.1}, {"confidence": None}, {"word": "x"}]])
            if rng.random() < 0.4:
                extra["languages"] = rng.choice([["es"], [], ["fr"]])
            if rng.random() < 0.4:
                extra["trigger"] = rng.choice(["manual", "model", None])
            return ["message", stt.turn(event, rng.choice(texts), **extra)]
        if kind == 8:
            return ["start", 0]
        if kind == 9:
            return ["stop", 0]
        if kind == 10:
            return ["message", {"type": rng.choice(["ConfigureSuccess", "ConfigureFailure"])}]
        return [
            "settings",
            rng.choice(
                [
                    {"eot_threshold": rng.choice([0.5, 0.7, 0.9])},
                    {"keyterm": rng.choice([["a"], [], ["b", "c"]]), "numerals": rng.random() < 0.5},
                    {"language_hints": rng.choice([["en"], ["es", "fr"], []])},
                    {"min_confidence": rng.choice([0.5, None, 0.0])},
                    {"redact_usage": True, "eager_eot_threshold": rng.choice([0.3, 0.4])},
                    {"language": "es"},
                ]
            ),
        ]

    cases = []
    for i in range(60):
        cases.append(("nova", {"diarize": rng.random() < 0.6}, {}, [nova_step() for _ in range(20)]))
        options = [{}, {"enable_eager_end_of_turn": True}, {"vad_force_turn_endpoint": True}][i % 3]
        cases.append(("flux", {"model": ["flux-general-en", "flux-general-multi"][i % 2]}, options, [flux_step() for _ in range(25)]))
    return cases


async def scripts() -> list:
    recorded = []
    for name, settings, options, steps in random_scripts(random.Random(11)):
        make = stt.nova if name == "nova" else stt.flux
        copy = json.loads(json.dumps(steps))
        out = await stt.play(make(dict(settings), **options), steps)
        recorded.append({"service": name, "settings": settings, "options": options, "steps": copy, "out": out})
    return recorded


HOSTILE = [
    [], 1, "x", None, {}, {"type": None}, {"type": 3}, {"type": "Results"}, {"type": "Results", "channel": []},
    {"type": "Results", "channel": {"alternatives": [{}]}}, {"type": "Results", "is_final": True, "channel": {}},
    {"type": "Results", "is_final": 1, "channel": {"alternatives": [{"transcript": "one"}]}},
    {"type": "Results", "is_final": "", "channel": {"alternatives": [{"transcript": "two"}]}},
    {"type": "Results", "is_final": True, "channel": {"alternatives": [{"transcript": None}]}},
    {"type": "Results", "is_final": True, "channel": {"alternatives": [{"transcript": "x", "languages": [None]}]}},
    {"type": "Results", "is_final": True, "channel": {"alternatives": [{"transcript": "a b", "words": [{"word": "a", "speaker": 1.0}, {"word": "b", "speaker": 1.0}]}]}},
    {"type": "TurnInfo"}, {"type": "TurnInfo", "event": 5}, {"type": "TurnInfo", "event": "EndOfTurn"},
    {"type": "TurnInfo", "event": "Update", "transcript": None},
    {"type": "TurnInfo", "event": "Update", "transcript": "x", "languages": None},
    {"type": "TurnInfo", "event": "EndOfTurn", "transcript": "x", "words": None},
]


async def hostile() -> list:
    """What each message alone does. `raises` when upstream's handler does, which it logs and survives."""
    recorded = []
    for name, make in (("nova", stt.nova), ("flux", stt.flux)):
        for message in HOSTILE:
            try:
                out = await stt.play(make({"diarize": True} if name == "nova" else {}), [["message", message]])
            except Exception as e:
                out = ["raises " + type(e).__name__]
            recorded.append({"service": name, "message": message, "out": out})
    return recorded


TRANSCRIPTS = [
    (200, {"text": "\u3000 hi\u00a0"}), (200, {"text": ""}), (200, {"text": "  \u2003"}),
    (200, {"text": "A B", "segments": [{"speaker": "A", "text": " A"}, {"speaker": "B", "text": "B\u3000"}]}),
    (200, {"text": "A B", "segments": []}),
    (200, {"text": "A B", "segments": [{"speaker": "A", "text": " A"}, {"speaker": "B", "text": "B\u3000"}]}, {"model": "gpt-4o-transcribe-diarize"}),
    (200, {"text": "A B", "segments": [{"text": "A B", "avg_logprob": -1}]}),
    (400, {"error": {"message": "no"}}), (401, "denied"), (404, ""), (400, {"message": "flat"}),
    (400, {"error": "text", "message": "m"}), (400, {"error": {"message": 5}}), (422, [1]),
]
DEEPGRAM = [
    (200, {}), (200, {"results": {"channels": []}}), (200, {"results": {"channels": [{"alternatives": []}]}}),
    (200, {"results": {"channels": [{"alternatives": [{"transcript": "\u3000hi "}]}]}}),
    (200, {"results": {"channels": [{"detected_language": "xx", "alternatives": [{"transcript": "hi", "languages": ["de"]}]}]}}),
    (200, {"results": {"channels": [{"alternatives": [{"transcript": "hi", "languages": ["de"]}]}]}}),
    (200, {"results": {"channels": [{"alternatives": [{"transcript": "a b", "words": [{"word": "a", "speaker": 3}, {"word": "b", "speaker": 1}]}]}]}}),
    (202, {"results": {"channels": [{"alternatives": [{"transcript": "hi"}]}]}}),
    (400, {"err_code": "BAD", "err_msg": "no", "request_id": "r"}), (401, {"err_msg": "key"}), (429, "slow down"),
    (500, ""), (503, {"other": 1}), (400, [1]), (400, {"err_code": "", "err_msg": None}),
]


async def responses() -> list:
    """The frames each provider response gives, from a segment sent to a local server."""
    answer: list = []

    async def handle(request):
        await request.read()
        status, body = answer[0]
        text = body if isinstance(body, str) else json.dumps(body)
        return web.Response(status=status, text=text, content_type="application/json", headers={"x-should-retry": "false"})

    app = web.Application()
    app.router.add_post("/{path:.*}", handle)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    base = f"http://127.0.0.1:{runner.addresses[0][1]}"
    recorded = []
    async with aiohttp.ClientSession() as session:
        for provider, cases in (("openai", TRANSCRIPTS), ("groq", TRANSCRIPTS), ("deepgram", DEEPGRAM)):
            for status, body, *rest in cases:
                settings = rest[0] if rest and provider == "openai" else {}
                answer[:] = [(status, body)]
                if provider == "deepgram":
                    service = DeepgramSegmentedSTTService(
                        api_key="k", base_url=base, aiohttp_session=session, name="DeepgramSegmentedSTTService",
                        settings=DeepgramSegmentedSTTService.Settings(diarize=True),
                    )
                else:
                    cls = OpenAISTTService if provider == "openai" else GroqSTTService
                    service = cls(api_key="k", base_url=base, settings=cls.Settings(**settings))
                out: list = []

                async def push_frame(frame, direction=None):
                    out.append(stt.describe(frame))

                async def push_error(error_msg="", exception=None, category=None, **kwargs):
                    out.append(f"error {error_msg}")

                service.push_frame = push_frame
                service.push_error = push_error
                async for frame in service.run_stt(b"\0\0" * 160):
                    if isinstance(frame, ErrorFrame):
                        out.append(f"error {frame.error}")
                    elif frame:
                        out.append(stt.describe(frame))
                recorded.append({"provider": provider, "settings": settings, "status": status, "body": body, "out": out})
    await runner.cleanup()
    return recorded


async def main():
    stt.write("verify_queries", queries())
    stt.write("verify_runs", runs())
    stt.write("verify_scripts", await scripts())
    stt.write("verify_hostile", await hostile())
    stt.write("verify_responses", await responses())


if __name__ == "__main__":
    asyncio.run(main())
