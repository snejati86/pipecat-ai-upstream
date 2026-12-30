"""Record what upstream's speech-to-text code does, as expected values for pipecat/stt/oracle_tests.blood.

Run with a Python that has upstream Pipecat installed, from any directory:

    python tools/oracle/stt.py

Nothing leaves the machine: the OpenAI client gets a transport that records its request, and the
Deepgram services are never connected.
"""

import asyncio
import json
import math
import struct
from email.parser import BytesParser
from pathlib import Path
from unittest.mock import patch

import openai
from openai import AsyncOpenAI

from pipecat.audio.resamplers.sinc_resampler import SincAudioResampler
from pipecat.audio.resamplers.sinc_stream_resampler import SincStreamAudioResampler
from pipecat.audio.utils import pcm_to_wav
from pipecat.frames.frames import (
    EagerTranscriptionFrame,
    Frame,
    InputAudioRawFrame,
    InterimTranscriptionFrame,
    TranscriptionFrame,
    TranscriptionSpeaker,
    VADUserStartedSpeakingFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.services.ai_service import AIService
from pipecat.services.deepgram.flux.stt import DeepgramFluxSTTService
from pipecat.services.deepgram.flux.stt_base import language_to_deepgram_flux_language
from pipecat.services.deepgram.stt import (
    DeepgramSegmentedSTTService,
    DeepgramSTTService,
    _websocket_base_url,
)
from pipecat.services.groq.stt import GroqSTTService
from pipecat.services.openai.stt import OpenAISTTService
from pipecat.services.stt_service import STTService
from pipecat.services.whisper.base_stt import language_to_whisper_language
from pipecat.transcriptions.language import Language
from pipecat.utils.errors import classify_http_status_code
from pipecat.utils.network import QuickFailureTracker, exponential_backoff_time

OUT = Path(__file__).resolve().parents[2] / "testdata" / "stt"


def tone(samples: int) -> bytes:
    """The input oracle_tests.blood generates identically: a triangle wave."""
    return b"".join(struct.pack("<h", abs((i * 700) % 24000 - 12000) - 6000) for i in range(samples))


def samples(pcm: bytes) -> list[int]:
    return list(struct.unpack(f"<{len(pcm) // 2}h", pcm))


def languages() -> dict:
    codes = [language.value for language in Language]
    return {
        "codes": codes,
        "whisper": [language_to_whisper_language(Language(c)) for c in codes],
        "flux": [language_to_deepgram_flux_language(Language(c)) for c in codes],
    }


def network() -> dict:
    tracker = QuickFailureTracker()
    durations = [0.0, 1.0, 5.0, 4.99, 0.1, 0.2, 0.3, 60.0, 1.0]
    return {
        "backoff": [
            {
                "args": [attempt, *limits],
                "wait": exponential_backoff_time(
                    attempt, min_wait=limits[0], max_wait=limits[1], multiplier=limits[2]
                ),
            }
            for limits in ((0.5, 10.0, 0.5), (4, 10, 1), (1.0, 2.5, 1.0))
            for attempt in range(1, 8)
        ],
        "quick": [
            {"duration": d, "give_up": tracker.record(d).should_give_up, "count": tracker.count}
            for d in durations
        ],
        "statuses": [
            {"status": s, "category": classify_http_status_code(s).value}
            for s in (400, 401, 402, 403, 404, 408, 418, 422, 429, 499, 500, 503, 599, 600)
        ],
        "base_urls": [
            {"base": base, "url": _websocket_base_url(base)}
            for base in (
                "api.deepgram.com",
                "https://api.eu.deepgram.com/",
                "http://localhost:8080",
                "ws://localhost:8080/dg//",
                "wss://host",
                "ftp://host/x",
            )
        ],
    }


def nova(settings: dict, **kwargs) -> DeepgramSTTService:
    service = DeepgramSTTService(
        api_key="k", settings=DeepgramSTTService.Settings(**settings), name="DeepgramSTTService", **kwargs
    )
    service._sample_rate = 16000
    return service


def flux(settings: dict, **kwargs) -> DeepgramFluxSTTService:
    service = DeepgramFluxSTTService(
        api_key="k",
        settings=DeepgramFluxSTTService.Settings(**settings),
        name="DeepgramFluxSTTService",
        **kwargs,
    )
    service._sample_rate = 16000
    return service


def segmented(settings: dict, **kwargs) -> DeepgramSegmentedSTTService:
    return DeepgramSegmentedSTTService(
        api_key="k",
        aiohttp_session=None,
        settings=DeepgramSegmentedSTTService.Settings(**settings),
        **kwargs,
    )


def queries() -> dict:
    from urllib.parse import urlencode

    nova_cases = [
        ({}, {}),
        (
            {
                "language": "multi",
                "model": "nova-3",
                "diarize": True,
                "speaker_format": "{speaker}: {text}",
                "keyterm": ["Pip cat", "a&b=c", "naïve"],
                "endpointing": 300,
                "interim_results": False,
                "utterance_end_ms": 1000,
                "language_hint": ["en", "es"],
                "extra": {"smart_format": True, "no_delay": True, "vad_events": None},
            },
            {"tag": ["one", "two"], "mip_opt_out": True, "addons": {"dictation": "x", "rate": 1.5}},
        ),
        (
            {"endpointing": False, "extra": {"endpointing": 25, "paragraphs": "true"}},
            {"channels": 2, "multichannel": True, "callback": "https://x.test/?a=1", "callback_method": "PUT"},
        ),
    ]
    flux_cases = [
        ({}, {}),
        (
            {
                "model": "flux-general-multi",
                "eot_threshold": 0.8,
                "eager_eot_threshold": 0.35,
                "eot_timeout_ms": 4000,
                "keyterm": ["a b", "c&d"],
                "numerals": True,
                "profanity_filter": False,
                "redact": "numbers",
                "redact_usage": True,
                "language_hints": ["en-GB", "en", "nb", "zh-TW", "yue", "tlh"],
            },
            {"tag": ["x y"], "mip_opt_out": False},
        ),
        ({"language_hints": ["en"]}, {"enable_eager_end_of_turn": True}),
    ]
    segmented_cases = [
        ({}, {}),
        ({"diarize": True, "keyterm": "x", "extra": {"paragraphs": True}}, {"tag": "t", "mip_opt_out": True}),
        ({"diarize": True, "diarize_model": "v2", "detect_language": True}, {}),
    ]
    return {
        "nova": [
            {"settings": s, "options": o, "query": urlencode(nova(s, **o)._query_params())}
            for s, o in nova_cases
        ],
        "flux": [
            {"settings": s, "options": o, "query": flux(s, **o)._build_query_string()}
            for s, o in flux_cases
        ],
        "segmented": [
            {"settings": s, "options": o, "query": urlencode(segmented(s, **o)._query_params())}
            for s, o in segmented_cases
        ],
    }


def speakers() -> dict:
    cases = [
        ("Hi. Hello there.", [("Hi.", "0"), ("Hello", "1"), ("there.", "1")]),
        ("[noise] Hi you. Ok", [("Hi", "0"), ("you.", "0"), ("Ok", "2")]),
        ("a a b", [("a", "x"), ("a", "y"), ("b", "x")]),
        ("Hi", [("Hi", None)]),
        ("Hi", [("Ho", "1")]),
        ("Hi", [("", "1")]),
        ("Hi", []),
        ("", [("Hi", "1")]),
        ("Größe ist ok", [("Größe", "0"), ("ist", "1"), ("ok", "1")]),
    ]
    formats = ["{speaker}: {text}", "Speaker {speaker_number}: {text}", "{{{speaker}}} {text} {text}", "plain", "ü{text}ü"]
    speaker = TranscriptionSpeaker(label="A{text}", number=3)
    return {
        "runs": [
            {"transcript": t, "words": [list(w) for w in ws], "runs": [list(r) for r in STTService._speaker_runs(t, ws)]}
            for t, ws in cases
        ],
        "formats": [
            {
                "format": f,
                "text": f.format(speaker=speaker.label, speaker_number=speaker.number, text="hey {speaker}"),
            }
            for f in formats
        ],
    }


async def audio() -> dict:
    clip = SincAudioResampler()
    stream = SincStreamAudioResampler()
    pcm = tone(480)
    chunks = [tone(480)[i : i + 320] for i in range(0, 960, 320)]
    return {
        "clip_16k_to_8k": samples(await clip.resample(pcm, 16000, 8000)),
        "clip_8k_to_16k": samples(await SincAudioResampler().resample(tone(100), 8000, 16000)),
        "stream_16k_to_24k": [samples(await stream.resample(c, 16000, 24000)) for c in chunks],
        "wav": pcm_to_wav(tone(5) + b"\1", 16000).hex(),
    }


def describe(frame: Frame) -> str:
    """One line for a frame, as oracle_tests.blood writes it."""
    if isinstance(frame, TranscriptionFrame):
        speaker = f"{frame.speaker.label}#{frame.speaker.number}" if frame.speaker else "-"
        return f"final|{frame.text}|{frame.user_id}|{frame.language or '-'}|{frame.finalized}|{speaker}"
    if isinstance(frame, InterimTranscriptionFrame):
        return f"interim|{frame.text}|{frame.user_id}|{frame.language or '-'}"
    if isinstance(frame, EagerTranscriptionFrame):
        return f"eager|{frame.text}|{frame.user_id}|{frame.language or '-'}"
    return type(frame).__name__


async def play(service, steps: list) -> list[str]:
    """Run a script of messages and VAD events through a service, listing what it pushes and sends."""
    out: list[str] = []

    async def push_frame(self, frame, direction=None):
        out.append(describe(frame))

    async def broadcast_frame(frame_cls, **kwargs):
        out.append(f"broadcast {frame_cls.__name__}")

    async def push_error(error_msg="", exception=None, **kwargs):
        out.append(f"error {error_msg.replace('#0', '')}")

    async def send_json(message):
        out.append(f"send {json.dumps(message, separators=(',', ':'))}")

    class Socket:
        from websockets.protocol import State

        state = State.OPEN

        async def send(self, message):
            out.append(f"send {json.dumps(json.loads(message), separators=(',', ':'))}")

    is_flux = isinstance(service, DeepgramFluxSTTService)
    service.broadcast_frame = broadcast_frame
    service.push_error = push_error
    if is_flux:
        service._transport_send_json = send_json
        service._transport_is_active = lambda: True
    else:
        service._WebsocketService__websocket_connection = Socket()
        service._connected_model = service._settings.model
        service._accepted_keyterm = service._settings.keyterm
    service._user_id = "u"
    with patch.object(AIService, "push_frame", push_frame):
        for step in steps:
            kind, value = step
            if kind == "message":
                if is_flux:
                    await service._handle_message(value)
                else:
                    await service._on_message(value)
            elif kind == "settings":
                await service._update_settings(service.Settings(**value))
            elif kind == "start":
                await service._handle_vad_user_started_speaking(VADUserStartedSpeakingFrame())
            elif kind == "stop":
                await service._handle_vad_user_stopped_speaking(VADUserStoppedSpeakingFrame())
                if not is_flux:
                    service.request_finalize()
                    await send_json({"type": "Finalize"})
                elif service._vad_force_turn_endpoint:
                    await service.force_end_turn()
    return out


def results(transcript: str, final: bool = True, finalize: bool = False, **alternative) -> dict:
    return {
        "type": "Results",
        "is_final": final,
        "from_finalize": finalize,
        "channel": {"alternatives": [{"transcript": transcript, **alternative}]},
    }


def turn(event: str, transcript: str = "", **extra) -> dict:
    return {"type": "TurnInfo", "event": event, "transcript": transcript, **extra}


async def scripts() -> list:
    words = [
        {"word": "hi", "punctuated_word": "Hi.", "speaker": 1},
        {"word": "hello", "punctuated_word": "Hello.", "speaker": 0},
    ]
    nova_scripts = [
        (
            {},
            {},
            [
                ["start", 0],
                ["message", results("hel", final=False)],
                ["message", results("hello")],
                ["stop", 0],
                ["message", results("", finalize=True)],
                ["message", results("", finalize=True)],
                ["message", results("again", finalize=True, languages=["es"])],
                ["message", {"type": "Results", "is_final": True, "channel": {"alternatives": []}}],
                ["message", {"type": "Metadata"}],
                ["message", {"type": "Error", "description": "ignored"}],
            ],
        ),
        (
            {"diarize": True, "speaker_format": "{speaker_number}/{speaker}: {text}"},
            {},
            [
                ["start", 0],
                ["stop", 0],
                ["message", results("Hi. Hello.", finalize=True, words=words)],
                ["message", results("Hello.", words=words[1:])],
                ["message", results("Hi.", words=[{"word": "hi"}])],
            ],
        ),
        (
            {"keyterm": ["one"]},
            {},
            [
                ["settings", {"keyterm": ["two"]}],
                ["settings", {"keyterm": ["three"]}],
                ["settings", {"keyterm": "four"}],
                ["message", {"type": "ConfigureSuccess"}],
                ["message", {"type": "ConfigureFailure", "code": "BAD", "description": "too many"}],
                ["settings", {"keyterm": ["two"]}],
                ["settings", {"keyterm": None}],
                ["message", {"type": "ConfigureSuccess"}],
                ["message", {"type": "ConfigureSuccess"}],
            ],
        ),
    ]
    flux_scripts = [
        (
            {"min_confidence": 0.5},
            {"enable_eager_end_of_turn": True},
            [
                ["message", {"type": "Connected"}],
                ["message", turn("StartOfTurn", "he")],
                ["message", turn("Update", "hello")],
                ["message", turn("Update", "")],
                ["message", turn("EagerEndOfTurn", "hello you")],
                ["message", turn("TurnResumed")],
                ["message", turn("TurnResumed")],
                ["message", turn("EagerEndOfTurn", "hello you two")],
                ["message", turn("EndOfTurn", "hello you two", words=[{"confidence": 0.9}, {"confidence": 0.3}])],
                ["message", turn("EndOfTurn", "low", words=[{"confidence": 0.5}])],
                ["message", turn("EndOfTurn", "none")],
                ["message", turn("Unknown", "x")],
            ],
        ),
        (
            {"model": "flux-general-multi"},
            {"vad_force_turn_endpoint": True},
            [
                ["stop", 0],
                ["message", turn("StartOfTurn")],
                ["message", turn("Update", "hola", languages=["es"])],
                ["stop", 0],
                ["message", turn("EndOfTurn", "hola", languages=["es"], trigger="manual")],
                ["message", turn("EndOfTurn", "x", languages=["zz"])],
            ],
        ),
        (
            {},
            {},
            [
                ["settings", {"eot_threshold": 0.6, "keyterm": ["a"]}],
                ["settings", {"eager_eot_threshold": 0.4}],
                ["settings", {"numerals": True, "eot_timeout_ms": 100}],
                ["message", {"type": "ConfigureSuccess"}],
                ["message", {"type": "ConfigureFailure", "error_code": "E", "description": "d"}],
                ["settings", {"language_hints": ["en"]}],
                ["settings", {"min_confidence": 0.1}],
                ["message", {"type": "Warning", "code": "W", "description": "d"}],
            ],
        ),
        (
            {"model": "flux-general-multi-v1.5", "language_hints": ["en"]},
            {},
            [["settings", {"language_hints": ["en-US", "nb"]}], ["message", {"type": "ConfigureSuccess"}], ["settings", {"language_hints": []}]],
        ),
    ]
    recorded = []
    for name, make, group in (("nova", nova, nova_scripts), ("flux", flux, flux_scripts)):
        for settings, options, steps in group:
            copy = json.loads(json.dumps(steps))
            recorded.append(
                {
                    "service": name,
                    "settings": settings,
                    "options": options,
                    "steps": copy,
                    "out": await play(make(settings, **options), steps),
                }
            )
    return recorded


async def forms() -> list:
    """The multipart fields OpenAI's client sends for each service and setting."""
    httpx = __import__(openai._base_client.httpx2.__name__) if hasattr(openai._base_client, "httpx2") else __import__("httpx")
    seen: list = []

    def handler(request):
        body = request.read()
        head = f"Content-Type: {request.headers['content-type']}\r\n\r\n".encode()
        parts = BytesParser().parsebytes(head + body).get_payload()
        fields = []
        for part in parts:
            name = part.get_param("name", header="content-disposition")
            fields.append(
                [name, part.get_filename() + ";" + part.get_content_type()]
                if part.get_filename()
                else [name, part.get_payload(decode=True).decode()]
            )
        seen.append({"url": str(request.url), "auth": request.headers["authorization"], "fields": sorted(fields)})
        return httpx.Response(200, json={"text": "hi"})

    cases = [
        ("openai", {}, False),
        ("openai", {"language": "es-MX", "prompt": "a", "temperature": 0.0, "keywords": ["x", "y"]}, False),
        ("openai", {"language": None, "model": "gpt-4o-transcribe"}, True),
        ("openai", {"model": "whisper-1", "temperature": 0.3}, True),
        ("openai", {"model": "gpt-4o-transcribe-diarize"}, True),
        ("groq", {}, False),
        ("groq", {"language": "pt-BR", "prompt": "p"}, True),
    ]
    for provider, settings, probabilities in cases:
        cls = OpenAISTTService if provider == "openai" else GroqSTTService
        service = cls(
            api_key="k",
            settings=cls.Settings(**settings),
            include_prob_metrics=probabilities,
            http_client=openai.DefaultAsyncHttpxClient(transport=httpx.MockTransport(handler)),
        )
        await service._transcribe(b"RIFF")
        seen[-1].update(provider=provider, settings=settings, probabilities=probabilities)
    return seen


def write(name: str, value):
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / f"{name}.json").write_text(json.dumps(value, ensure_ascii=False, indent=1) + "\n")


async def main():
    write("languages", languages())
    write("network", network())
    write("queries", queries())
    write("speakers", speakers())
    write("audio", await audio())
    write("scripts", await scripts())
    write("forms", await forms())


if __name__ == "__main__":
    asyncio.run(main())
