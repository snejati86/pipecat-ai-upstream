"""Record what upstream's streaming speech-to-text services do, for pipecat/stt_streaming/oracle_tests.blood.

Run with a Python that has upstream Pipecat and `speechmatics-agent-stt` 0.3 installed, from any directory:

    python tools/oracle/stt_streaming.py [provider ...]

Every service runs in a pipeline of its own against fake servers on this machine: connections and
requests are recorded with the URL and headers meant for the provider, and sent to those servers
instead. Nothing leaves the machine, and the keys are made up.

A case is a list of steps. For each, `io` lists what the service sent and connected to, `down` and
`up` the frames it pushed.
"""

import asyncio
import contextlib
import json
import re
import sys
from email.parser import BytesParser
from pathlib import Path
from urllib.parse import urlsplit

import aiohttp
import stt_streaming_odd
from aiohttp import web
from loguru import logger
from websockets.asyncio.client import connect as real_connect
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosedError

import pipecat.services.websocket_service as websocket_service
from pipecat import version as pipecat_version
from pipecat.frames import frames
from pipecat.frames.frames import (
    BotStoppedSpeakingFrame,
    CancelFrame,
    EagerTranscriptionFrame,
    EndFrame,
    ErrorFrame,
    InputAudioRawFrame,
    InterimTranscriptionFrame,
    InterruptionFrame,
    LLMContextAssistantTurnFrame,
    MetricsFrame,
    ProposedUserStartedSpeakingFrame,
    ProposedUserStoppedSpeakingFrame,
    STTMetadataFrame,
    STTUpdateSettingsFrame,
    TranscriptionFinalizedFrame,
    TranscriptionFrame,
    TranslationFrame,
    TTSStartedFrame,
    TTSTextFrame,
    UserAudioRawFrame,
    UserStoppedSpeakingFrame,
    UserTurnResponseCancelFrame,
    VADUserStartedSpeakingFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.metrics.metrics import ProcessingMetricsData, STTUsageMetricsData, TTFBMetricsData
from pipecat.observers.base_observer import FramePushed
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.filters.identity_filter import IdentityFilter
from pipecat.processors.frame_processor import FrameDirection
from pipecat.transcriptions.language import Language
from pipecat.utils.text.base_text_aggregator import TextType
from pipecat.workers.runner import WorkerRunner

OUT = Path(__file__).resolve().parents[2] / "testdata" / "stt_streaming"
QUIET = 0.08
IDLE_KEEPALIVE = 'text {"type":"keepalive"}'


def compact(value) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def own_version(text: str) -> str:
    """The version pipecat.stt_streaming tells providers, in place of upstream's, and no random ids."""
    text = re.sub(r"(X-Request-Id: )[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", r"\1*", text)
    return text.replace(pipecat_version(), "0.1.0")


def describe(frame) -> str | None:
    """One line for a frame, as oracle_tests.blood writes it."""
    if isinstance(frame, TranscriptionFrame):
        speaker = f"{frame.speaker.label}#{frame.speaker.number}" if frame.speaker else "-"
        return f"final|{frame.text}|{frame.user_id}|{frame.language or '-'}|{frame.finalized}|{speaker}"
    if isinstance(frame, InterimTranscriptionFrame):
        speaker = f"{frame.speaker.label}#{frame.speaker.number}" if frame.speaker else "-"
        return f"interim|{frame.text}|{frame.user_id}|{frame.language or '-'}|{speaker}"
    if isinstance(frame, EagerTranscriptionFrame):
        return f"eager|{frame.text}|{frame.user_id}|{frame.language or '-'}"
    if isinstance(frame, TranslationFrame):
        return f"translation|{frame.text}|{frame.user_id}|{frame.language or '-'}"
    if isinstance(frame, ErrorFrame):
        category = frame.category.value if frame.category else "none"
        # Python's own words for what is wrong with a message are not compared.
        text = re.sub(r"\d+ validation errors? for .*", "invalid message", frame.error, flags=re.DOTALL)
        text = re.sub(r"[A-Z][a-z ]+: line \d+ column \d+ \(char \d+\)", "invalid message", text)
        text = re.sub(r"'int' object is not subscriptable", "invalid message", text)
        return f"error|{re.sub(r'(STTService)#[0-9]+', r'\1', text)}|{category}"
    if isinstance(frame, STTMetadataFrame):
        strategies = type(frame.user_turn_strategies).__name__ if frame.user_turn_strategies else "-"
        interrupts = getattr(frame.user_turn_strategies, "enable_interruptions", "-")
        return f"metadata|{frame.ttfs_p99_latency:.2f}|{strategies}|{interrupts}"
    if isinstance(frame, MetricsFrame):
        usage = [d.value.audio_seconds for d in frame.data if isinstance(d, STTUsageMetricsData)]
        if usage:
            return f"usage|{sum(usage):.6f}"
        # Only cases with `metrics` have these. How long they took depends on the clock, and the
        # worker starts with one of each that is 0.
        timed = [d for d in frame.data if getattr(d, "value", None)]
        if any(isinstance(d, TTFBMetricsData) for d in timed):
            return "ttfb"
        return "processing" if any(isinstance(d, ProcessingMetricsData) for d in timed) else None
    if isinstance(
        frame,
        (
            ProposedUserStartedSpeakingFrame,
            ProposedUserStoppedSpeakingFrame,
            TranscriptionFinalizedFrame,
            UserTurnResponseCancelFrame,
            EndFrame,
            CancelFrame,
        ),
    ):
        return type(frame).__name__
    return None


class Fakes:
    """The servers of one case, and what reached them."""

    def __init__(self, case: dict):
        self.case = case
        self.io: list[str] = []
        self.socket = None
        self.responses = list(case.get("http", []))
        self.refusals = list(case.get("refuse", []))
        # The address of the HTTP server, and of the one it stands in for.
        self.local = "http://127.0.0.1"
        self.remote = ""

    async def __aenter__(self):
        self._ws = serve(self._serve_socket, "127.0.0.1", 0, process_request=self._handshake)
        server = await self._ws.__aenter__()
        self._ws_port = server.sockets[0].getsockname()[1]
        app = web.Application(client_max_size=1 << 26)
        app.router.add_route("*", "/{path:.*}", self._serve_http)
        self._runner = web.AppRunner(app)
        await self._runner.setup()
        site = web.TCPSite(self._runner, "127.0.0.1", 0)
        await site.start()
        self._http_port = site._server.sockets[0].getsockname()[1]
        self.local = f"http://127.0.0.1:{self._http_port}"
        return self

    async def __aexit__(self, *args):
        await self._ws.__aexit__(*args)
        await self._runner.cleanup()

    # Connections

    async def connect(self, uri, **kwargs):
        headers = dict(kwargs.get("additional_headers") or {})
        self.io.append(
            own_version(" | ".join([f"connect {uri}", *(f"{k}: {v}" for k, v in headers.items())]))
        )
        parts = urlsplit(uri)
        kwargs.pop("ssl", None)
        local = f"ws://127.0.0.1:{self._ws_port}{parts.path}" + (f"?{parts.query}" if parts.query else "")
        return await real_connect(local, **kwargs)

    def _handshake(self, connection, request):
        if self.refusals and (status := self.refusals.pop(0)):
            return connection.respond(status, "refused\n")
        return None

    async def _serve_socket(self, socket):
        self.socket = socket
        for message in self.case.get("on_open", []):
            await self.send(message)
        if self.case.get("close_on_open"):
            await socket.close(1008, "refused")
            return
        with contextlib.suppress(ConnectionClosedError):
            await self._read(socket)

    async def _read(self, socket):
        async for message in socket:
            if isinstance(message, bytes):
                self.io.append(f"binary {len(message)}")
                continue
            try:
                self.io.append(own_version(f"text {compact(json.loads(message))}"))
            except json.JSONDecodeError:
                self.io.append(f"text {message}")
            for trigger, answer in self.case.get("replies", []):
                if trigger and trigger in message:
                    if answer == "close":
                        await socket.close()
                    else:
                        for reply in answer:
                            await self.send(reply)

    async def send(self, message):
        await self.socket.send(message if isinstance(message, str) else json.dumps(message))

    # Requests

    async def request(self, session, method, url, **kwargs):
        headers = dict(kwargs.get("headers") or {})
        full = str(url)
        if params := kwargs.get("params"):
            full += "?" + "&".join(f"{k}={v}" for k, v in params.items())
        headers = {k: v for k, v in headers.items() if k.lower() != "content-type"}
        self.io.append(" | ".join([f"{method.lower()} {full}", *(f"{k}: {v}" for k, v in headers.items())]))
        parts = urlsplit(str(url))
        self.remote = f"{parts.scheme}://{parts.netloc}"
        return await REAL_REQUEST(session, method, self.local + parts.path, **kwargs)

    async def _serve_http(self, request):
        body = await request.read()
        kind = request.headers.get("Content-Type", "")
        if kind.startswith("multipart/"):
            parsed = BytesParser().parsebytes(f"Content-Type: {kind}\r\n\r\n".encode() + body)
            for part in parsed.get_payload():
                name = part.get_param("name", header="content-disposition")
                filename = part.get_filename()
                payload = part.get_payload(decode=True)
                value = f"{len(payload)} bytes" if filename else payload.decode()
                if part.get_content_type() == "application/json":
                    value = compact(json.loads(value))
                self.io.append(f"part {name}|{filename or '-'}|{part.get_content_type()}|{value}")
        elif body:
            self.io.append(own_version(f"body {compact(json.loads(body))}"))
        if request.method == "GET":
            return web.Response(status=200, text="")
        answer = self.responses.pop(0)
        text = answer["body"] if isinstance(answer["body"], str) else compact(answer["body"])
        return web.Response(status=answer["status"], text=text, content_type="application/json")


REAL_REQUEST = aiohttp.ClientSession._request


BOT_EVENTS = {
    "bot_stopped": BotStoppedSpeakingFrame,
    "interruption": InterruptionFrame,
    "tts_started": TTSStartedFrame,
}


def bot_word(service, text: str, ahead: float | None, options: dict):
    """A word the bot says `ahead` seconds from now, or at no given time."""
    frame = TTSTextFrame(text, text_type=TextType.WORD)
    frame.pts = None if ahead is None else service.get_clock().get_time() + int(ahead * 1e9)
    frame.interruptible = options.get("interruptible", True)
    frame.includes_inter_frame_spaces = options.get("spaced", False)
    return frame


async def observe(service, frame):
    """Show a frame to the observer a Soniox service adds, as the pipeline would."""
    if observer := service._agent_text_observer:
        await observer.on_push_frame(
            FramePushed(
                source=IdentityFilter(),
                destination=IdentityFilter(),
                frame=frame,
                direction=FrameDirection.DOWNSTREAM,
                timestamp=0,
                first_push=True,
            )
        )


async def quiet(*logs):
    """Wait until nothing more happens."""
    last = -1
    while (total := sum(len(log) for log in logs)) != last:
        last = total
        await asyncio.sleep(QUIET)


async def play(case: dict, build) -> dict:
    hook = case.get("patch")
    case = {k: v for k, v in case.items() if k != "patch"}
    down: list[str] = []
    up: list[str] = []
    async with Fakes(case) as fakes:
        websocket_service.websocket_connect = fakes.connect

        async def request(session, method, url, **kwargs):
            return await fakes.request(session, method, url, **kwargs)

        aiohttp.ClientSession._request = request
        if hook:
            hook(fakes)
        async with aiohttp.ClientSession() as session:
            try:
                service = build(case, session)
            except ValueError as e:
                return case | {"raises": str(e)}
            push_error_frame = service.push_error_frame

            # Not caught upstream of the service: what it reports before the start gets lost there.
            async def note_error(error, **kwargs):
                await push_error_frame(error, **kwargs)
                up.append(describe(error).replace(fakes.local, fakes.remote))

            service.push_error_frame = note_error
            push_frame = service.push_frame

            # In the order the service pushes them: a queue behind it lets system frames overtake.
            async def note_frame(frame, direction=FrameDirection.DOWNSTREAM):
                await push_frame(frame, direction)
                # Pushing completes some frames, as with `finalized`.
                if direction == FrameDirection.DOWNSTREAM and (line := describe(frame)):
                    down.append(line)

            service.push_frame = note_frame
            worker = PipelineWorker(
                Pipeline([service]),
                cancel_on_idle_timeout=False,
                enable_rtvi=False,
                params=PipelineParams(
                    enable_metrics=case.get("metrics", False),
                    enable_usage_metrics=True,
                    audio_in_sample_rate=case.get("rate", 16000),
                ),
            )
            runner = WorkerRunner()
            await runner.add_workers(worker)
            running = asyncio.create_task(runner.run())
            out = []

            async def note(kind=None):
                await quiet(fakes.io, down, up)
                # When these fall due depends on the clock, so only a step that asks for one shows it.
                if kind != "keepalive":
                    fakes.io[:] = [line for line in fakes.io if line != IDLE_KEEPALIVE]
                out.append({"io": list(fakes.io), "down": list(down), "up": list(up)})
                for log in (fakes.io, down, up):
                    log.clear()

            await note()
            for kind, *args in case["steps"]:
                if kind == "message":
                    await fakes.send(args[0])
                elif kind == "close":
                    await fakes.socket.close(args[0], args[1])
                elif kind == "drop":
                    fakes.socket.transport.abort()
                elif kind == "wait":
                    await asyncio.sleep(args[0])
                elif kind == "keepalive":
                    await service._send_keepalive(b"\0" * int(service.send_sample_rate * 0.1) * 2)
                elif kind == "word":
                    await observe(service, bot_word(service, *args))
                elif kind in BOT_EVENTS:
                    await observe(service, BOT_EVENTS[kind]())
                else:
                    frame = {
                        "audio": lambda: InputAudioRawFrame(b"\0\0" * args[0], case.get("rate", 16000), 1),
                        "user_audio": lambda: UserAudioRawFrame(
                            audio=b"\0\0" * args[0],
                            sample_rate=case.get("rate", 16000),
                            num_channels=1,
                            user_id=args[1],
                        ),
                        "start": lambda: VADUserStartedSpeakingFrame(),
                        "stop": lambda: VADUserStoppedSpeakingFrame(stop_secs=args[0] if args else 0.0),
                        "turn_end": lambda: UserStoppedSpeakingFrame(),
                        "settings": lambda: STTUpdateSettingsFrame(delta=settings_of(service, args[0])),
                        "assistant": lambda: LLMContextAssistantTurnFrame(text=args[0], timestamp=""),
                        "interrupted": lambda: InterruptionFrame(),
                        "end": lambda: EndFrame(),
                        "cancel": lambda: CancelFrame(),
                    }[kind]()
                    await worker.queue_frame(frame)
                await note(kind)
            if not case["steps"] or case["steps"][-1][0] not in ("end", "cancel"):
                case["steps"].append(["cancel"])
                await worker.queue_frame(CancelFrame())
                await note()
            await asyncio.wait_for(running, 10)
    return case | {"out": out}


def settings_of(service, values: dict):
    """A settings object, with codes of `Language` as its members where upstream types them so."""
    values = dict(values)
    if isinstance(values.get("language"), str) and values["language"] in Language._value2member_map_:
        values["language"] = Language(values["language"])
    for name in ("language_hints", "language_codes"):
        if values.get(name):
            values[name] = [Language(v) if v in Language._value2member_map_ else v for v in values[name]]
    return service.Settings(**values)


def builder(cls, *names, **fixed):
    def build(case, session):
        extra = {"aiohttp_session": session} if "session" in names else {}
        return cls(
            api_key="test-key",
            settings=settings_of(cls, case.get("settings", {})),
            name=cls.__name__,
            **case.get("options", {}),
            **extra,
            **fixed,
        )

    return build


# Cartesia


def cartesia_cases() -> list:
    def heard(text, final=True, **extra):
        return {"type": "transcript", "text": text, "is_final": final, **extra}

    return [
        {
            "steps": [
                ["audio", 320],
                ["message", heard("hel", final=False)],
                ["message", heard("hello", language="en")],
                ["message", heard("", language="en")],
                ["message", heard("hola", language="tlh")],
                ["message", {"type": "transcript"}],
                ["message", {"type": "flush_done"}],
                ["message", {"type": "error", "message": "bad audio"}],
                ["message", {"type": "error"}],
                ["message", "not json"],
                ["stop"],
                ["keepalive", 155],
                ["end"],
            ],
        },
        {
            "options": {
                "base_url": "https://eu.cartesia.test/ignored",
                "encoding": "pcm_x",
                "extra_headers": {"X-Trace": "1", "Cartesia-Version": "2027-01-01"},
            },
            "settings": {
                "model": "ink-2",
                "language": None,
                "keyterm": [" Pip cat ", "", "a/b&c=d", "naïve~*"],
                "min_volume": 0.5,
            },
            "steps": [["cancel"]],
        },
        {
            "options": {"base_url": "eu.cartesia.test"},
            "settings": {
                "language": "es-MX",
                "keyterm": ["dropped"],
                "min_volume": 0.25,
                "max_silence_duration_secs": 1.5,
            },
            "steps": [
                ["start"],
                ["settings", {"min_volume": 0.5}],
                ["stop"],
                ["turn_end"],
                ["audio", 160],
                ["settings", {"language": "fr"}],
                ["settings", {"language": "fr"}],
                ["close", 1000, ""],
                ["cancel"],
            ],
        },
        {
            "settings": {"model": "ink-preview-7", "keyterm": ["x" * 600, "y" * 600, "z"]},
            "refuse": [401],
            "steps": [["audio", 160], ["end"]],
        },
    ]


def cartesia_turns_cases() -> list:
    def turn(kind, text="", **extra):
        return {"type": f"turn.{kind}", "transcript": text, **extra}

    connected = {"type": "connected", "request_id": "r"}
    patient = {"watchdog_min_timeout": 60.0}
    return [
        {
            "options": patient,
            "on_open": [connected],
            "replies": [['"close"', "close"]],
            "steps": [
                ["audio", 320],
                ["message", turn("start", "he")],
                ["message", turn("update", "hel")],
                ["message", turn("update")],
                ["message", turn("eager_end", "hello")],
                ["message", turn("resume")],
                ["message", turn("end", "hello", languages=[{"language": "en"}, {"language": "es"}])],
                ["message", turn("start")],
                ["message", turn("end")],
                ["message", {"type": "error", "message": "odd", "error_code": "weird", "status_code": 401}],
                ["message", {"type": "error"}],
                ["message", {"type": "later"}],
                ["end"],
            ],
        },
        {
            "options": patient | {"enable_eager_end_of_turn": True, "should_interrupt": False},
            "settings": {
                "keyterm": ["Pip cat"],
                "language_hints": ["en-GB", "en", "pt-BR"],
                "turn_start_threshold": 0.3,
                "turn_eager_end_threshold": 0.4,
                "turn_end_threshold": 0.7,
                "turn_end_timeout_ms": 900,
            },
            "on_open": [connected],
            "replies": [['"close"', [turn("end", "last words")]], ['"close"', "close"]],
            "steps": [
                ["message", turn("start", "hi")],
                ["message", turn("eager_end", "hi there", languages=[{"language": "pt"}])],
                ["message", turn("resume")],
                ["message", turn("resume")],
                ["message", turn("eager_end", "hi there you")],
                ["message", turn("end", "hi there you", languages=[{"language": "xx"}])],
                ["settings", {"language_hints": ["hi", "hi-IN"]}],
                ["settings", {"model": "ink-3"}],
                ["settings", {"language_hints": ["en", "es", "pt", "fr", "de", "hi", "ja"]}],
                ["message", turn("start", "last")],
                ["cancel"],
            ],
        },
        {
            "options": patient,
            "on_open": [connected],
            "replies": [['"close"', "close"]],
            "steps": [
                ["message", turn("start", "one")],
                ["message", turn("update", "one two")],
                ["drop"],
                ["settings", {"keyterm": ["new"], "language_hints": ["en"]}],
                ["end"],
            ],
        },
        {
            "options": patient,
            "on_open": [
                {"type": "error", "error_code": "model_not_found", "message": "No model.", "status_code": 400}
            ],
            "close_on_open": True,
            "steps": [["end"]],
        },
    ]


def cartesia():
    from pipecat.services.cartesia.stt import CartesiaSTTService

    return cartesia_cases(), builder(CartesiaSTTService)


def cartesia_turns():
    from pipecat.services.cartesia.turns.stt import CartesiaTurnsSTTService

    return cartesia_turns_cases(), builder(CartesiaTurnsSTTService)


# ElevenLabs


def elevenlabs_cases() -> list:
    def words(*items):
        return [{"text": t, "type": "word" if s else "spacing", "speaker_id": s} for t, s in items]

    segment = [["start"], ["user_audio", 1600, "session-user"], ["stop"]]
    return [
        {
            "settings": {"keyterms": ["Pipecat", "Scribe V2"], "tag_audio_events": True},
            "http": [
                {"status": 200, "body": {"text": " hello ", "language_code": "eng", "words": []}},
                {"status": 200, "body": {"text": " ", "language_code": "eng"}},
                {"status": 200, "body": {"text": "bonjour"}},
                {"status": 200, "body": {"text": "nuqneH", "language_code": "tlh"}},
                {"status": 401, "body": "no such key"},
                {"status": 500, "body": "oops"},
            ],
            "steps": [
                *segment,
                *segment,
                ["settings", {"language": "fr-CA", "no_verbatim": True, "tag_audio_events": False}],
                *segment,
                ["settings", {"language": None}],
                *segment,
                *segment,
                *segment,
                ["end"],
            ],
        },
        {
            "settings": {"diarize": True, "speaker_format": "{speaker}: {text}", "language": "es-MX"},
            "http": [
                {
                    "status": 200,
                    "body": {
                        "text": "Hi there. Hello.",
                        "language_code": "eng",
                        "words": words(
                            ("Hi", "speaker_0"),
                            (" ", None),
                            ("there.", "speaker_0"),
                            (" ", None),
                            ("Hello.", "speaker_1"),
                        ),
                    },
                }
            ],
            "steps": [*segment, ["end"]],
        },
    ]


def elevenlabs_realtime_cases() -> list:
    def committed(text, timed=False, **extra):
        kind = "committed_transcript_with_timestamps" if timed else "committed_transcript"
        return {"message_type": kind, "text": text, **extra}

    tuned = {
        "vad_silence_threshold_secs": 1.5,
        "end_of_turn_threshold": 0.7,
        "vad_threshold": 0.4,
        "min_speech_duration_ms": 100,
        "min_silence_duration_ms": 200,
    }
    errors = [
        "error",
        "auth_error",
        "quota_exceeded",
        "transcriber_error",
        "input_error",
        "invalid_request",
        "commit_throttled",
        "unaccepted_terms",
        "rate_limited",
        "queue_overflow",
        "resource_exhausted",
        "session_time_limit_exceeded",
        "chunk_size_exceeded",
        "insufficient_audio_activity",
    ]
    return [
        {
            "settings": tuned,
            "steps": [
                ["start"],
                ["audio", 20],
                ["message", {"message_type": "session_started"}],
                ["message", {"message_type": "partial_transcript", "text": " hel "}],
                ["message", {"message_type": "partial_transcript", "text": " "}],
                ["stop"],
                ["message", committed("hello there")],
                ["message", committed("bonjour", True, language_code="fra")],
                ["message", committed(" ")],
                *[["message", {"message_type": kind}] for kind in errors],
                ["message", {"message_type": "error", "error": "bad"}],
                ["message", {"message_type": "error", "error": None}],
                ["message", {"message_type": "later"}],
                ["message", "not json"],
                ["turn_end"],
                ["start"],
                ["settings", {"filter_background_audio": True, "language": "es-MX"}],
                ["cancel"],
            ],
        },
        {
            "rate": 48000,
            "options": {
                "commit_strategy": "vad",
                "include_timestamps": True,
                "enable_logging": True,
                "include_language_detection": True,
                "base_url": "example.test",
            },
            "settings": tuned
            | {
                "model": "scribe_v2_realtime",
                "language": "en-US",
                "keyterms": ["Pipecat", "Scribe V2 & co/é"],
                "no_verbatim": False,
                "secondary_languages": ["spa", "f a"],
            },
            "steps": [
                ["stop"],
                ["message", committed("Hello.", True, language_code="eng")],
                ["message", committed("Hello.", language_code="eng")],
                ["message", committed("Hola.", True, language_code="xyz")],
                ["message", committed("Hola.", True, language_code="en")],
                ["end"],
            ],
        },
        {
            "rate": 12000,
            "options": {"commit_strategy": "turn_prediction"},
            "settings": tuned,
            "steps": [
                ["message", committed("Hello.")],
                ["settings", {"end_of_turn_threshold": None}],
                ["settings", {"end_of_turn_threshold": None}],
                ["end"],
            ],
        },
    ]


def elevenlabs():
    from pipecat.services.elevenlabs.stt import ElevenLabsSTTService

    return elevenlabs_cases(), builder(ElevenLabsSTTService, "session")


def elevenlabs_realtime():
    from pipecat.services.elevenlabs.stt import CommitStrategy, ElevenLabsRealtimeSTTService

    def build(case, session):
        options = dict(case.get("options", {}))
        if strategy := options.get("commit_strategy"):
            options["commit_strategy"] = CommitStrategy(strategy)
        return builder(ElevenLabsRealtimeSTTService)(case | {"options": options}, session)

    return elevenlabs_realtime_cases(), build


# Gladia


def gladia_cases() -> list:
    def transcript(text, final=True, language="en", words=(), **extra):
        spoken = [{"word": w, "speaker": s} for w, s in words]
        utterance = {"text": text, "language": language, "words": spoken}
        return {"type": "transcript", "data": {"is_final": final, "utterance": utterance, **extra}}

    def translation(language, **extra):
        utterance = {"language": language, "text": "Bonjour"}
        data = {"original_language": "en", "translated_utterance": utterance}
        return {"type": "translation", "error": None, "data": data, **extra}

    def acknowledge(start, end):
        return {"type": "audio_chunk", "acknowledged": True, "data": {"byte_range": [start, end]}}

    created = {"status": 201, "body": {"url": "wss://gladia.test/session?token=t", "id": "session-1"}}
    end = [["end"]]
    return [
        {
            "http": [created],
            "steps": [
                ["audio", 160],
                ["audio", 160],
                ["message", acknowledge(0, 320)],
                ["message", {"type": "audio_chunk", "acknowledged": False, "error": {"message": "quota"}}],
                ["message", {"type": "audio_chunk", "acknowledged": False}],
                ["message", transcript("Hel", final=False)],
                ["message", transcript("Hello there.", words=[("Hello", 0), (" there.", 1)])],
                ["stop"],
                ["message", transcript("Hello there.", from_finalize=True)],
                ["message", {"type": "finalize", "data": {"channel": 0, "finalized": True}}],
                ["stop"],
                ["message", {"type": "finalize", "data": {"channel": 0, "finalized": False}}],
                ["message", {"type": "error", "error": "cannot change during a session: model"}],
                ["message", {"type": "error", "error": {"message": "model_substituted"}}],
                ["message", {"type": "error", "data": {"message": "in data"}}],
                ["message", {"type": "error"}],
                ["message", translation("fr")],
                ["message", translation("en")],
                ["message", {"type": "translation", "error": {"message": "addon failed"}, "data": None}],
                ["message", {"type": "translation", "error": None, "data": None}],
                ["message", {"type": "speech_start"}],
                ["message", {"type": "later"}],
                ["message", "not json"],
                ["settings", {"language": "fr-CA"}],
                ["close", 1000, ""],
                ["message", acknowledge(0, 320)],
                ["message", {"type": "audio_chunk", "acknowledged": True}],
                ["keepalive", 26],
                ["end"],
            ],
        },
        {
            "http": [created],
            "rate": 8000,
            "options": {
                "url": "https://gladia.test/v2/live",
                "region": "us-west",
                "encoding": "wav/ulaw",
                "bit_depth": 8,
                "channels": 2,
                "should_interrupt": False,
                "max_buffer_size": 500,
            },
            "settings": {
                "model": None,
                "profile": "fast",
                "custom_metadata": {"user": "é", "n": 1},
                "endpointing": 0.3,
                "maximum_duration_without_endpointing": 10,
                "language_config": {"languages": ["en"], "code_switching": None},
                "pre_processing": {"audio_enhancer": None, "speech_threshold": 0.5},
                "realtime_processing": {
                    "custom_vocabulary": True,
                    "custom_vocabulary_config": {
                        "vocabulary": ["a", {"value": "b", "intensity": 0.5, "pronunciations": None}],
                        "default_intensity": None,
                    },
                },
                "messages_config": {"receive_partial_transcripts": False},
                "diarization": True,
                "diarization_config": {"number_of_speakers": 2, "min_speakers": None},
                "speaker_format": "{speaker}: {text}",
                "enable_vad": True,
            },
            "steps": [
                ["message", {"type": "speech_start"}],
                ["message", {"type": "speech_start"}],
                ["message", {"type": "speech_end"}],
                ["message", {"type": "speech_end"}],
                ["message", transcript("Hello there. Hi.", words=[("Hello", 0), (" there.", 0), (" Hi.", 1)])],
                ["message", transcript("Hello.", words=[("Hello.", None)])],
                ["audio", 200],
                ["audio", 200],
                ["message", acknowledge(0, 350)],
                ["drop"],
                ["cancel"],
            ],
        },
        *[
            {"http": [created], "options": options, "steps": [["cancel"]]}
            for options in [
                {"region": "us-west"},
                {"region": "eu-west", "url": ""},
                {"region": "us-west", "url": "https://eu.api.gladia.io/v2/live"},
                {"region": "", "url": "https://us.api.gladia.io/v2/live"},
            ]
        ],
        {"http": [created], "settings": {"diarization": False}, "refuse": [403], "steps": end},
    ]


def gladia():
    from pipecat.services.gladia import config
    from pipecat.services.gladia.stt import GladiaSTTService

    kinds = {
        "language_config": config.LanguageConfig,
        "pre_processing": config.PreProcessingConfig,
        "realtime_processing": config.RealtimeProcessingConfig,
        "messages_config": config.MessagesConfig,
        "diarization_config": config.DiarizationConfig,
    }

    def build(case, session):
        settings = dict(case.get("settings", {}))
        for name, kind in kinds.items():
            if name in settings:
                settings[name] = kind(**settings[name])
        return builder(GladiaSTTService)(case | {"settings": settings}, session)

    return gladia_cases(), build


# AssemblyAI


def assemblyai_cases() -> list:
    def turn(text, end=True, formatted=True, words=(), **extra):
        return {
            "type": "Turn",
            "turn_order": 0,
            "turn_is_formatted": formatted,
            "end_of_turn": end,
            "transcript": text,
            "end_of_turn_confidence": 0.9,
            "words": [
                {"start": 0, "end": 1, "text": t, "confidence": 0.9, "word_is_final": True, "speaker": s}
                for t, s in words
            ],
            **extra,
        }

    begin = {"type": "Begin", "id": "s", "expires_at": 1}
    goodbye = {"type": "Termination", "audio_duration_seconds": 1.0, "session_duration_seconds": 1.0}
    server = {"on_open": [begin], "replies": [["Terminate", [goodbye]]]}
    started = {"type": "SpeechStarted", "timestamp": 10}
    split = [("Hello", "A"), ("there.", "A"), ("Hi.", "B")]
    everything = {
        "word_finalization_max_wait_time": 80,
        "end_of_turn_confidence_threshold": 0.5,
        "min_turn_silence": 120,
        "max_turn_silence": 900,
        "keyterms_prompt": ["Pip cat", 'caf\u00e9 "x"', "\U0001f600"],
        "language_detection": True,
        "language_code": "es",
        "language_codes": ["en-US", "en-GB", "es", "sw"],
        "max_speakers": 2,
        "filter_profanity": False,
        "vad_threshold": 0.4,
        "domain": "medical",
        "interruption_delay": 500,
        "agent_context": "x" * 10 + "How are you?" + "y" * 1490,
        "previous_context_n_turns": 3,
        "voice_focus": "near-field",
        "voice_focus_threshold": 1.0,
    }
    old = "universal-streaming-english"
    return [
        server
        | {
            "steps": [
                ["audio", 700],
                ["audio", 200],
                ["message", turn("hello", end=False, formatted=False, language_code="es", language_confidence=0.6)],
                ["message", turn("hola", end=False, formatted=False, language_code="ES", language_confidence=0.7)],
                ["message", turn("hola", end=False, language_code="xx", language_confidence=0.9)],
                ["message", turn("hello there", formatted=False)],
                ["message", turn("Hello there.")],
                ["audio", 700],
                ["stop"],
                ["message", turn("Hello.", language_code="fr", language_confidence=0.95)],
                ["audio", 100],
                ["stop"],
                ["message", turn("", formatted=False)],
                ["message", turn("")],
                ["message", turn("")],
                ["message", started],
                ["message", {"type": "SpeakerRevision", "revisions": [{"turn_order": 1}]}],
                ["message", {"type": "Later"}],
                ["message", {}],
                ["message", "not json"],
                *[
                    ["message", {"type": "Error", "error_code": code, "error": "why"}]
                    for code in (3006, 3007, 3009, 3005, None)
                ],
                ["message", {"type": "Error"}],
                ["assistant", "How can I help?"],
                ["assistant", ""],
                ["assistant", "z" * 1501],
                ["settings", {"agent_context": "New.", "keyterms_prompt": ["a"], "language_codes": ["fr-CA", "fr"]}],
                ["settings", {"keyterms_prompt": None, "language_codes": []}],
                ["settings", {"keyterms_prompt": ["t"] * 101}],
                ["settings", {"language_codes": ["en", "es", "pt", "fr", "de", "it", "ja", "ko", "nl", "ru", "sv"]}],
                ["settings", {"speaker_format": "{speaker}: {text}"}],
                ["settings", {"mode": "manual"}],
                ["start"],
                ["settings", {"filter_profanity": True, "agent_context": "Both."}],
                ["end"],
            ],
        },
        server
        | {
            "options": {"vad_force_turn_endpoint": False, "should_interrupt": False},
            "settings": {
                "speaker_labels": True,
                "speaker_format": "{speaker}: {text}",
                "format_turns": False,
                "previous_context_n_turns": 0,
            },
            "steps": [
                ["message", started],
                ["message", turn("hello there", end=False, formatted=False, speaker_label="PENDING")],
                ["message", turn("Hello there. Hi.", words=split, speaker_label="A")],
                ["message", turn("Hello there. Hi.", words=[("Hello", "UNKNOWN"), ("there.", None), ("Hi.", "B")], speaker_label="C")],
                ["message", turn("Hello there.", words=[("missing", "A")], speaker_label="B")],
                ["message", turn("Hello there.", words=[("Hello", None)], speaker_label="UNKNOWN")],
                ["message", turn("Hello.", formatted=False)],
                ["message", turn("")],
                ["audio", 1000],
                ["stop"],
                ["assistant", "Ignored."],
                ["cancel"],
            ],
        },
        server | {"settings": everything, "steps": [["cancel"]]},
        server
        | {
            "rate": 8000,
            "options": {"encoding": "pcm_mulaw", "api_endpoint_base_url": "wss://aai.test/ws"},
            "settings": everything
            | {"model": old, "language_codes": ["en"], "mode": "balanced", "voice_focus": None},
            "steps": [
                ["audio", 100],
                ["assistant", "Ignored."],
                ["settings", {"agent_context": "Ignored.", "language_codes": ["fr"]}],
                ["end"],
            ],
        },
        server
        | {
            "settings": {"mode": "manual", "max_turn_silence": 700},
            "steps": [
                ["settings", {"speaker_labels": True, "model": "universal-3-6-pro"}],
                ["settings", {"mode": "manual", "speaker_labels": True}],
                ["settings", {"mode": "balanced", "model": "universal-3-6-pro"}],
                ["settings", {"mode": "manual"}],
                ["settings", {"mode": "min_latency"}],
                ["cancel"],
            ],
        },
        server | {"steps": [["settings", {"model": old}], ["cancel"]]},
        server | {"steps": [["settings", {"speaker_labels": True}], ["settings", {"min_turn_silence": 50}], ["cancel"]]},
        server
        | {
            "settings": {"model": "u3-rt-pro-beta-1", "prompt": "Names & more", "keyterms_prompt": []},
            "steps": [["cancel"]],
        },
        server | {"settings": {"model": "universal-3-5-pro", "mode": "max_accuracy"}, "refuse": [401], "steps": [["audio", 900], ["end"]]},
        *[
            {"settings": settings, "options": options, "steps": []}
            for settings, options in [
                ({"model": old}, {"vad_force_turn_endpoint": False}),
                ({"model": old, "prompt": "p"}, {}),
                ({"interruption_delay": -1}, {}),
                ({"interruption_delay": 1001}, {}),
                ({"previous_context_n_turns": 101}, {}),
                ({"voice_focus_threshold": 1.5}, {}),
                ({"mode": "manual", "model": "universal-3-6-pro"}, {}),
                ({"mode": "manual"}, {"vad_force_turn_endpoint": False}),
                ({"mode": "manual", "speaker_labels": True}, {}),
                ({"language_codes": ["en", "es", "pt", "fr", "de", "it", "ja", "ko", "nl", "ru", "sv", "en-GB"]}, {}),
            ]
        ],
    ]


def assemblyai():
    from pipecat.services.assemblyai.stt import AssemblyAISTTService

    return assemblyai_cases(), builder(AssemblyAISTTService)


def assemblyai_sync_cases() -> list:
    def said(text):
        return {"status": 200, "body": {"text": text}}

    segment = [["start"], ["audio", 160], ["stop"]]
    return [
        {
            "http": [
                said(" one "),
                said(" "),
                said("two"),
                {"status": 413, "body": {"error_code": "too_long", "title": "Too long", "detail": "It's 5 minutes"}},
                {"status": 500, "body": {"error_code": "oops", "message": 'He said "it\'s"'}},
                {"status": 503, "body": "busy\n"},
                {"status": 400, "body": {"other": 1}},
                said("three"),
            ],
            "options": {"max_context_turns": 3},
            "steps": [
                ["assistant", " Hello! "],
                ["assistant", " "],
                *segment,
                *segment,
                ["assistant", "Two?"],
                *segment,
                *segment,
                *segment,
                *segment,
                ["settings", {"prompt": "p", "keyterms_prompt": ["a", "b"], "timestamps": False}],
                *segment,
                ["settings", {"language": None, "conversation_context": "Given.", "prompt": None}],
                *segment,
                ["end"],
            ],
        },
        {
            "http": [said("x" * 30), said("y"), said("z")],
            "options": {"max_context_chars": 20, "enable_prewarming": False, "base_url": "https://aai.test//"},
            "settings": {
                "model": "universal-3-5-pro",
                "language": "es-MX",
                "language_codes": ["en-US", "en-GB", "es", "pt", "fr", "de", "it", "ja", "ko", "nl", "ru", "sv"],
                "keyterms_prompt": [],
            },
            "steps": [
                *segment,
                *segment,
                ["settings", {"language_codes": []}],
                *segment,
                ["cancel"],
            ],
        },
        {
            "http": [said("a"), {"status": 401, "body": {"title": "Unauthorized"}}],
            "options": {"max_context_turns": 0},
            "settings": {"language": None},
            "steps": [*segment, *segment, *segment, ["end"]],
        },
    ]


def assemblyai_sync():
    from pipecat.services.assemblyai.stt import AssemblyAISyncSTTService

    return assemblyai_sync_cases(), builder(AssemblyAISyncSTTService, "session")


# Soniox


def soniox_cases() -> list:
    def token(text, final=True, **extra):
        return {"text": text, "is_final": final, **extra}

    def tokens(*items, **extra):
        return {"tokens": list(items), **extra}

    end, fin = token("<end>"), token("<fin>")
    echo = {"enable_echo_cancellation": True, "agent_text_lead_ms": 100}
    offer = {"type": "reconnect", "reconnect_url": "wss://resume.test/a", "reconnect_token": "t1"}
    resumed = {"type": "reconnected", "reconnect_token": "t2", "last_request": 1}
    resumable = {"enable_reconnect": True}
    return [
        {
            "steps": [
                ["start"],
                ["audio", 160],
                ["message", tokens(token("hel", False))],
                ["message", tokens(token("Hel"), token("lo", False))],
                ["message", tokens(token("lo", language="en"), token(" you", language="es"), token(".", language="es"))],
                ["message", tokens(token("x", False), end)],
                ["message", tokens(end)],
                ["stop"],
                ["message", tokens(token("Hi", language="tlh"), token(" there"), fin)],
                ["message", tokens(token("One"), end, token("Two"), fin, token("Three", False))],
                ["message", tokens()],
                ["message", {"no": "tokens", "error_code": 400}],
                ["message", "not json"],
                ["message", tokens(token("Cut"))],
                ["message", tokens(error_code=402, error_message="out of credit")],
                ["message", tokens(error_code=400)],
                ["message", tokens(error_message="odd")],
                ["assistant", "How can I help?"],
                ["assistant", " "],
                ["keepalive", 5],
                ["settings", {"speaker_format": "{speaker}: {text}"}],
                ["message", tokens(token("Open", False))],
                ["settings", {"language": "fr-CA"}],
                ["settings", {"language": "tlh"}],
                ["settings", {"language": "de", "language_hints": ["es"]}],
                ["message", tokens(token("Last"), finished=True)],
                ["end"],
            ],
        },
        {
            "options": {"vad_force_turn_endpoint": False, "should_interrupt": False, "url": "wss://soniox.test/s"},
            "settings": {
                "model": "stt-rt-v5",
                "language": "nb",
                "language_hints_strict": True,
                "context": {"text": "a call", "terms": ["Pipecat"]},
                "enable_speaker_diarization": True,
                "enable_language_identification": True,
                "max_endpoint_delay_ms": 900,
                "endpoint_sensitivity": 0.5,
                "endpoint_latency_adjustment_level": 2,
                "client_reference_id": "ref",
                "speaker_format": "{speaker}: {text}",
            },
            "steps": [
                ["start"],
                ["message", tokens(token("Hi", speaker="1"), token(" there.", speaker="1"), token(" Yes?", speaker=2), end)],
                ["stop"],
                ["message", tokens(end)],
                ["message", tokens(token("again", False))],
                ["message", tokens(token("again"), token(" now", speaker="1"), end, token("more", False))],
                ["start"],
                ["message", tokens(error_code=500, error_message="why")],
                ["assistant", "Ignored."],
                ["drop"],
                ["cancel"],
            ],
        },
        {
            "settings": echo,
            "steps": [
                ["word", "Hello", 0.01, {}],
                ["word", "there.", 0.02, {}],
                ["assistant", "Hello there."],
                ["bot_stopped"],
                ["bot_stopped"],
                ["word", "Again", None, {}],
                ["word", " spaced", 0.05, {"spaced": True}],
                ["word", "late", 0.8, {}],
                ["wait", 0.6],
                ["word", "never", 9, {}],
                ["interruption"],
                ["word", "stale", 0.01, {}],
                ["tts_started"],
                ["word", "New", 0.01, {}],
                ["word", "kept", 0.6, {"interruptible": False}],
                ["word", "dropped", 0.7, {}],
                ["interruption"],
                ["wait", 0.5],
                ["tts_started"],
                ["word", "far", 9, {}],
                ["settings", {"max_endpoint_delay_ms": 800}],
                ["word", "First", 0.01, {}],
                ["settings", {"enable_echo_cancellation": False}],
                ["word", "off", 0.01, {}],
                ["assistant", "Whole turn."],
                ["cancel"],
            ],
        },
        {"settings": {"enable_agent_text_input": False, "context": "words"}, "steps": [["assistant", "No."], ["end"]]},
        {"settings": {"model": "stt-rt-preview"}, "refuse": [401], "steps": [["end"]]},
        {
            "settings": resumable,
            "replies": [["enable_reconnect", [offer]], ["last_seq", [resumed]], ["ping", [{"type": "pong", "id": 1}]]],
            "steps": [
                ["audio", 100],
                ["audio", 200],
                ["message", tokens(token("Hel"), seq=7)],
                ["drop"],
                ["message", tokens(token("lo"), end, seq=8)],
                ["message", {"tokens": [], "error_type": "connection_replaced", "error_code": 409}],
                ["wait", 3.8],
                ["audio", 300],
                ["wait", 1.3],
                ["message", tokens(token("Bye"), end, seq=9)],
                ["close", 1011, "oops"],
                ["message", tokens(finished=True)],
                ["end"],
            ],
        },
        {
            "settings": resumable,
            "replies": [
                ["enable_reconnect", [offer]],
                ["last_seq", [{"error_type": "reconnect_failed", "error_message": "expired"}]],
            ],
            "steps": [["audio", 100], ["drop"], ["audio", 50], ["end"]],
        },
        {
            "settings": resumable,
            "steps": [["message", tokens(token("No offer"), end)], ["drop"], ["cancel"]],
        },
        {"settings": {"agent_text_lead_ms": -1}, "steps": []},
    ]


def soniox():
    from pipecat.services.soniox.stt import SonioxContextObject, SonioxSTTService

    def build(case, session):
        settings = dict(case.get("settings", {}))
        if isinstance(settings.get("context"), dict):
            settings["context"] = SonioxContextObject(**settings["context"])
        return builder(SonioxSTTService)(case | {"settings": settings}, session)

    return soniox_cases(), build


# Speechmatics


def speechmatics_cases() -> list:
    def segment(text, final=True, speaker=None, start=0.0):
        body = {"transcript": text} | ({"speaker": speaker} if speaker else {})
        return {
            "message": "AddSegment" if final else "AddPartialSegment",
            "metadata": {"start_time": start, "end_time": start + 1.0},
            "segment": body,
        }

    started = {"message": "RecognitionStarted", "id": "session-1"}
    done = {"message": "EndOfTranscript"}
    replies = [["StartRecognition", [started]], ["EndOfStream", [done]]]
    ready = {"replies": replies}
    end = [["end"]]
    vocab = [{"content": "Pipecat", "sounds_like": ["pipe cat"]}, {"content": "Blood"}]
    return [
        ready
        | {
            "steps": [
                ["stop"],
                ["audio", 1600],
                ["audio", 160],
                ["message", segment("Hel", final=False)],
                ["message", segment("Hello there.", speaker="S1")],
                ["message", segment("")],
                ["message", {"message": "AudioAdded", "seq_no": 2}],
                ["start"],
                ["audio", 1600],
                ["stop"],
                ["message", segment("Again.", speaker="S2")],
                ["message", {"message": "AddSegment"}],
                ["message", {"message": "StartOfTurn"}],
                ["message", {"message": "EndOfTurn"}],
                ["message", {"message": "Warning", "type": "x", "reason": "y"}],
                ["message", {"message": "Info"}],
                ["user_audio", 160, "caller"],
                ["message", segment("Hi.", speaker="S1")],
            ]
            + end,
        },
        # The service ends the turns, and says who speaks.
        ready
        | {
            "options": {"should_interrupt": False},
            "settings": {
                "turn_detection_mode": "vad",
                "language": "en-GB",
                "enable_diarization": True,
                "max_speakers": 3,
                "speaker_sensitivity": 0.5,
                "prefer_current_speaker": True,
                "known_speakers": [{"label": "ann", "speaker_identifiers": ["a", "b"]}],
                "additional_vocab": vocab,
                "domain": "finance",
                "enable_partials": True,
                "emit_sentences": False,
                "punctuation_overrides": {"permitted_marks": [".", ","], "sensitivity": None},
                "transcript_filtering_config": {"remove_disfluencies": True},
                "speaker_format": "<{speaker}>{text}</{speaker}>",
            },
            "steps": [
                ["message", {"message": "StartOfTurn"}],
                ["audio", 320],
                ["message", segment("Hel", final=False, speaker="ann")],
                ["message", segment("Hello.", speaker="ann", start=1.5)],
                ["message", {"message": "EndOfTurn"}],
                ["message", {"message": "SpeakersResult", "speakers": []}],
                ["stop"],
                ["settings", {"speaker_format": "{speaker}: {text}"}],
                ["message", segment("More.", speaker="S2")],
                ["settings", {"speaker_active_format": "@{speaker_id} {ts} {lang} {{{text}}}"}],
                ["message", segment("Named.", speaker="S2", start=1.5)],
                ["message", segment("Unnamed.", start=2)],
                ["settings", {"turn_detection_mode": "external", "language": "es"}],
                ["audio", 160],
                ["stop"],
            ]
            + end,
        },
        # Languages and models.
        ready
        | {
            "settings": {"language": None, "model": "linden-2"},
            "steps": [
                ["message", segment("Hola.")],
                ["settings", {"language": "en-CA"}],
                ["settings", {"operating_point": "linden-1"}],
                ["settings", {"model": "linden-3", "operating_point": "linden-4"}],
                ["settings", {"language": "fil", "model": "linden-2"}],
            ],
        },
        ready
        | {
            "settings": {"language": None},
            "options": {"base_url": "wss://sm.test/v2/?tenant=a&sm-app=own"},
            "steps": [["message", segment("Hello.")]],
        },
        {"settings": {"model": "linden-1", "operating_point": "linden-2"}, "steps": []},
        ready | {"settings": {"operating_point": "linden-2"}, "rate": 8000, "steps": [["audio", 80], *end]},
        ready | {"rate": 24000, "steps": [["audio", 160]]},
        # The first connect fails.
        ready | {"refuse": [401], "steps": [["audio", 160], ["settings", {"language": "es"}]]},
        ready | {"refuse": [403], "steps": []},
        ready | {"refuse": [503], "steps": [["audio", 160]]},
        {"on_open": [{"message": "Error", "type": "invalid_model", "reason": "no such model"}], "steps": []},
        {"on_open": [{"message": "Error", "type": "job_error"}], "steps": []},
        {"on_open": [done], "steps": []},
        {"replies": [["StartRecognition", "close"]], "steps": []},
        {"steps": [["wait", 5.2]], "replies": [["EndOfStream", [done]]], "refuse": [0, 401]},
        # The session ends.
        ready
        | {
            "steps": [
                ["message", {"message": "Error", "type": "not_authorised", "code": 4001, "reason": "no"}],
                ["audio", 160],
                ["settings", {"language": "es"}],
                ["audio", 160],
            ],
        },
        ready
        | {
            "steps": [
                ["message", {"message": "Error", "type": "job_error", "reason": "lost"}],
                ["audio", 160],
                ["start"],
                ["message", {"message": "Error", "type": "job_error", "reason": "lost again"}],
                ["audio", 160],
                ["turn_end"],
                ["audio", 160],
            ]
            + end,
        },
        ready
        | {
            "steps": [
                ["close", 1000, ""],
                ["audio", 160],
                ["audio", 320],
                ["start"],
                ["drop"],
                ["audio", 160],
                ["stop"],
                ["turn_end"],
            ]
            + end,
        },
        ready
        | {
            "refuse": [0, 503, 503],
            "steps": [
                ["message", {"message": "Error", "type": "job_error", "reason": "lost"}],
                ["audio", 160],
                ["wait", 4.2],
                ["audio", 320],
                ["wait", 4.2],
                ["audio", 160],
            ]
            + end,
        },
        ready
        | {
            "refuse": [0, 503, 503, 503],
            "steps": [
                ["message", {"message": "Error", "type": "job_error", "reason": "lost"}],
                ["wait", 4.2],
                ["wait", 4.2],
                ["audio", 160],
            ]
            + end,
        },
        # The goodbye is not answered.
        {"replies": replies[:1], "steps": [["audio", 160], ["cancel"]]},
    ]


def speechmatics():
    from pipecat.services.speechmatics.stt import SpeechmaticsSTTService, TurnDetectionMode
    from speechmatics.agent_stt import AdditionalVocabEntry, SpeakerIdentifier
    from speechmatics.rt import _transport

    class Service(SpeechmaticsSTTService):
        """The service, taking settings as JSON has them."""

        class Settings(SpeechmaticsSTTService.Settings):
            def __init__(self, **values):
                if "turn_detection_mode" in values:
                    values["turn_detection_mode"] = TurnDetectionMode(values["turn_detection_mode"])
                if "known_speakers" in values:
                    values["known_speakers"] = [SpeakerIdentifier(**v) for v in values["known_speakers"]]
                if "additional_vocab" in values:
                    values["additional_vocab"] = [AdditionalVocabEntry(**v) for v in values["additional_vocab"]]
                super().__init__(**values)

    Service.__name__ = "SpeechmaticsSTTService"

    def patch(fakes):
        _transport.connect = fakes.connect

    return [case | {"patch": patch} for case in speechmatics_cases()], builder(Service)


PROVIDERS = {
    "assemblyai": assemblyai,
    "assemblyai_sync": assemblyai_sync,
    "cartesia": cartesia,
    "cartesia_turns": cartesia_turns,
    "elevenlabs": elevenlabs,
    "elevenlabs_realtime": elevenlabs_realtime,
    "gladia": gladia,
    "soniox": soniox,
    "speechmatics": speechmatics,
}


def languages() -> dict:
    """Every code of `Language`, and each provider's code where it is not the base code."""
    from pipecat.services.assemblyai.stt import language_to_assemblyai_language
    from pipecat.services.elevenlabs.stt import language_to_elevenlabs_language
    from pipecat.services.gladia.stt import language_to_gladia_language
    from pipecat.services.soniox.stt import language_to_soniox_language
    from pipecat.services.speechmatics.stt import SpeechmaticsSTTService

    speechmatics = SpeechmaticsSTTService(api_key="test-key")
    tables = {
        "assemblyai": language_to_assemblyai_language,
        "elevenlabs": language_to_elevenlabs_language,
        "gladia": language_to_gladia_language,
        "soniox": language_to_soniox_language,
        "speechmatics": speechmatics._language_to_speechmatics_language,
    }
    out = {"codes": " ".join(Language)}
    for name, convert in tables.items():
        given = {code: convert(code) for code in Language}
        out[name] = {k: v for k, v in given.items() if v != k.split("-")[0]}
    return out


async def record(name, cases, build):
    played = [await play(case, build) for case in cases]
    (OUT / f"{name}.json").write_text(json.dumps(played, indent=1, ensure_ascii=False) + "\n")


async def main():
    logger.remove()
    # The kernel does not mask credentials in errors yet, and upstream masks a word it takes for one.
    frames.redact_secrets = lambda text: text
    OUT.mkdir(parents=True, exist_ok=True)
    if not sys.argv[1:] or "languages" in sys.argv:
        (OUT / "languages.json").write_text(json.dumps(languages(), indent=1) + "\n")
    for name in [n for n in sys.argv[1:] if n != "languages"] or (PROVIDERS if not sys.argv[1:] else []):
        cases, build = PROVIDERS[name]()
        await record(name, cases, build)
        # The same, given what no provider should send.
        patches = [case.get("patch") for case in cases[:1]]
        odd = [case | ({"patch": patches[0]} if patches[0] else {}) for case in stt_streaming_odd.CASES[name]]
        await record(f"{name}_odd", odd, build)


if __name__ == "__main__":
    asyncio.run(main())
