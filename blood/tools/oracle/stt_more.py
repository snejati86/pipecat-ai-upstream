"""Record what upstream's other speech-to-text services do, for pipecat/stt_more/oracle_tests.blood.

Run with a Python that has upstream Pipecat and the providers' packages (`mistralai`, `sarvamai`)
installed, from any directory:

    python tools/oracle/stt_more.py [service ...]

Each case plays a script through a service that runs in a real pipeline and talks to a server on
this machine: every connection and request is redirected there, and its real address is recorded.
Per step it lists what went over the wire and which frames came out.
"""

import asyncio
import json
import os
import re
import struct
import sys
import time
import traceback
from email.parser import BytesParser
from http import HTTPStatus
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit

import aiohttp
import websockets.asyncio.client
from aiohttp import web
from loguru import logger
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from pipecat import version as pipecat_version
from pipecat.frames.frames import (
    EndFrame,
    ErrorFrame,
    InputAudioRawFrame,
    InterimTranscriptionFrame,
    ProposedUserStartedSpeakingFrame,
    ProposedUserStoppedSpeakingFrame,
    STTMetadataFrame,
    STTUpdateSettingsFrame,
    TranscriptionFinalizedFrame,
    TranscriptionFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
    VADUserStartedSpeakingFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.services.fal.stt import FalSTTService, language_to_fal_language
from pipecat.services.gradium.stt import GradiumSTTService, language_to_gradium_language
from pipecat.services.inworld.stt import InworldSTTService, language_to_inworld_stt_language
from pipecat.services.meta.stt import MetaSTTService, language_to_meta_language
from pipecat.services.mistral.stt import MistralSTTService
from pipecat.services.openai.stt import OpenAIRealtimeSTTService
from pipecat.services.plivo.stt import PlivoHttpSTTService, PlivoSTTService, language_to_plivo_language
from pipecat.services.sarvam.stt import (
    SarvamHttpSTTService,
    SarvamRealtimeSTTService,
    SarvamSTTService,
    language_to_sarvam_language,
    language_to_sarvam_realtime_language,
)
from pipecat.services.smallest.stt import SmallestSTTService, language_to_smallest_stt_language
from pipecat.services.together.stt import TogetherSTTService
from pipecat.services.websocket_service import WebsocketService
from pipecat.services.xai.stt import XAISTTService, language_to_xai_stt_language
from pipecat.services.zoom_ai.stt import ZoomAISTTService, language_to_zoom_ai_language
from pipecat.transcriptions.language import Language
from pipecat.workers.runner import WorkerRunner

from stt_more_cases import CASES
from stt_more_checks import CHECKS

SCRIPTS = CASES + CHECKS

OUT = Path(__file__).resolve().parents[2] / "testdata" / "stt_more"

SERVICES = {
    "gradium": GradiumSTTService,
    "smallest": SmallestSTTService,
    "xai": XAISTTService,
    "together": TogetherSTTService,
    "openai_realtime": OpenAIRealtimeSTTService,
    "meta": MetaSTTService,
    "plivo": PlivoSTTService,
    "plivo_http": PlivoHttpSTTService,
    "inworld": InworldSTTService,
    "zoom_ai": ZoomAISTTService,
    "fal": FalSTTService,
    "mistral": MistralSTTService,
    "sarvam": SarvamSTTService,
    "sarvam_realtime": SarvamRealtimeSTTService,
    "sarvam_http": SarvamHttpSTTService,
}

UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
HOP_HEADERS = {"host", "upgrade", "connection", "content-length", "accept-encoding", "accept"}


def masked(text: str) -> str:
    """Text without what differs per run or per version of upstream."""
    return UUID.sub("<uuid>", text).replace(pipecat_version(), "0.1.0")


def headers_of(items) -> dict:
    """The headers a service chose, by lower-case name."""
    out = {}
    for name, value in items:
        name = name.lower()
        if name in HOP_HEADERS or name.startswith(("sec-websocket", "x-fern")):
            continue
        if name == "user-agent" and value.startswith(("Python/", "speakeasy-sdk/")):
            continue
        out[name] = re.sub(r"boundary=\S+", "boundary=<b>", masked(value.split(" Python/")[0]))
    return out


def short(value):
    """A message with its audio replaced by the audio's length."""
    if isinstance(value, dict):
        return {k: short(v) for k, v in value.items()}
    if isinstance(value, list):
        return [short(v) for v in value]
    if isinstance(value, str) and len(value) > 80 and " " not in value:
        head, _, data = value.rpartition(",")
        return f"{head},<{len(data)}>" if head else f"<{len(data)}>"
    return value


def tone(samples: int) -> bytes:
    """The input oracle_tests.blood generates identically: a triangle wave."""
    return b"".join(struct.pack("<h", abs((i * 700) % 24000 - 12000) - 6000) for i in range(samples))


def with_languages(settings: dict) -> dict:
    """Settings with their languages as upstream's enum."""
    out = dict(settings)
    if isinstance(out.get("language"), str) and out["language"] in {l.value for l in Language}:
        out["language"] = Language(out["language"])
    for name in ("languages", "language_bias"):
        if isinstance(out.get(name), list):
            out[name] = [Language(v) if v in {l.value for l in Language} else v for v in out[name]]
    return out


class Tap(FrameProcessor):
    """Passes frames on, handing those going one way to a callback."""

    def __init__(self, direction, seen):
        super().__init__()
        self._direction = direction
        self._seen = seen

    async def process_frame(self, frame, direction):
        await super().process_frame(frame, direction)
        if direction == self._direction:
            self._seen(frame)
        await self.push_frame(frame, direction)


class Play:
    """One case under way."""

    def __init__(self, case: dict):
        self.case = case
        self.wire: list = []
        self.frames: list = []
        self.changed = time.monotonic()
        self.connections: list = []
        self.opened = 0
        self.http_port = 0
        self.replies: list = []

    def note(self, log: list, entry):
        log.append(entry)
        self.changed = time.monotonic()

    def frame(self, frame):
        if isinstance(frame, TranscriptionFrame):
            speaker = f"{frame.speaker.label}#{frame.speaker.number}" if frame.speaker else None
            entry = {
                "final": frame.text,
                "language": frame.language,
                "finalized": frame.finalized,
                "speaker": speaker,
                "result": frame.result,
            }
        elif isinstance(frame, InterimTranscriptionFrame):
            entry = {"interim": frame.text, "language": frame.language, "result": frame.result}
        elif isinstance(frame, ErrorFrame):
            entry = {
                "error": masked(frame.error).split("#0")[-1].removeprefix(": "),
                "category": frame.category.value if frame.category else None,
            }
        elif isinstance(frame, STTMetadataFrame):
            strategies = frame.user_turn_strategies
            entry = {
                "metadata": frame.service_name.split("#")[0],
                "ttfs": frame.ttfs_p99_latency,
                "external": type(strategies).__name__ == "ExternalUserTurnStrategies",
                "interrupts": bool(getattr(strategies, "enable_interruptions", False)),
            }
        elif isinstance(
            frame,
            (
                ProposedUserStartedSpeakingFrame,
                ProposedUserStoppedSpeakingFrame,
                TranscriptionFinalizedFrame,
                EndFrame,
            ),
        ):
            entry = {"frame": type(frame).__name__}
        else:
            return
        self.note(self.frames, entry)

    # The server

    def refuse(self, connection, request):
        greeting = self.greeting(self.opened)
        if isinstance(greeting, int):
            self.opened += 1
            return connection.respond(HTTPStatus(greeting), "refused\n")
        return None

    def greeting(self, index: int):
        """What the server does with a connection: a status to refuse it with, or messages."""
        greetings = self.case.get("greetings", [[]])
        return greetings[min(index, len(greetings) - 1)]

    async def serve(self, connection):
        greeting = self.greeting(self.opened)
        self.opened += 1
        self.connections.append(connection)
        if not self.case.get("asks"):
            for message in greeting:
                await connection.send(json.dumps(message))
            greeting = []
        bye = self.case.get("bye")
        try:
            async for message in connection:
                if isinstance(message, bytes):
                    self.note(self.wire, {"binary": len(message)})
                    continue
                self.note(self.wire, {"text": short(json.loads(message))})
                for reply in greeting:
                    await connection.send(json.dumps(reply))
                greeting = []
                if bye and bye["on"] in message:
                    for reply in bye["messages"]:
                        await connection.send(json.dumps(reply))
                    if bye.get("close"):
                        await connection.close()
        except ConnectionClosed:
            pass
        self.changed = time.monotonic()

    async def handle_http(self, request):
        body = await request.read()
        headers = headers_of(request.headers.items())
        url = headers.pop("x-original-url", f"https://api.sarvam.ai{request.path}")
        if request.query_string:
            # The HTTP client leaves some characters as they are that may also be escaped.
            url += "?" + urlencode(parse_qsl(request.raw_path.partition("?")[2], keep_blank_values=True))
        kind = request.headers.get("Content-Type", "")
        if kind.startswith("multipart/"):
            parsed = BytesParser().parsebytes(b"Content-Type: " + kind.encode() + b"\r\n\r\n" + body)
            content = []
            for part in parsed.get_payload():
                name = part.get_param("name", header="content-disposition")
                data = part.get_payload(decode=True)
                file = part.get_filename()
                content.append([name, f"{file};{part.get_content_type()};{len(data)}" if file else data.decode()])
        elif kind == "application/json":
            content = short(json.loads(body))
        else:
            content = len(body)
        self.note(self.wire, {"http": request.method, "url": url, "headers": headers, "body": content})
        status, reply = self.replies.pop(0)
        text = reply if isinstance(reply, str) else json.dumps(reply)
        return web.Response(status=status, text=text, content_type="application/json")

    # The script

    async def settle(self, quiet: float = 0.05):
        self.changed = time.monotonic()
        while time.monotonic() - self.changed < quiet:
            await asyncio.sleep(0.01)

    async def step(self, worker, step: list):
        kind, *args = step
        if kind == "message":
            await self.connections[-1].send(json.dumps(args[0]))
        elif kind == "close":
            await self.connections[-1].close(*args)
        elif kind == "audio":
            await worker.queue_frame(
                InputAudioRawFrame(audio=tone(args[0]), sample_rate=16000, num_channels=1)
            )
        elif kind == "start":
            await worker.queue_frame(VADUserStartedSpeakingFrame())
        elif kind == "stop":
            await worker.queue_frame(VADUserStoppedSpeakingFrame())
        elif kind == "user_started":
            await worker.queue_frame(UserStartedSpeakingFrame())
        elif kind == "user_stopped":
            await worker.queue_frame(UserStoppedSpeakingFrame())
        elif kind == "settings":
            settings = SERVICES[self.case["service"]].Settings(**with_languages(args[0]))
            await worker.queue_frame(STTUpdateSettingsFrame(delta=settings))
        elif kind == "wait":
            await asyncio.sleep(args[0] / 1000)
        elif kind == "speak":
            self.replies = list(args[1])
            await self.step(worker, ["start"])
            await self.step(worker, ["audio", args[0]])
            await self.step(worker, ["stop"])
            await asyncio.sleep(0.1)
        elif kind == "end":
            await worker.queue_frame(EndFrame())
        else:
            raise ValueError(kind)

    def service(self, session):
        case = self.case
        cls = SERVICES[case["service"]]
        kwargs = dict(case.get("options", {}))
        for name in ("turn_detection",):
            if kwargs.get(name) == "default":
                kwargs[name] = None
        if case["service"] in ("plivo", "plivo_http"):
            kwargs |= {"auth_id": "id", "auth_token": "token"}
        else:
            kwargs["api_key"] = "key"
        if case["service"] in ("plivo_http", "fal"):
            kwargs["aiohttp_session"] = session
        if case.get("settings") is not None:
            kwargs["settings"] = cls.Settings(**with_languages(case["settings"]))
        service = cls(name=cls.__name__, **kwargs)
        if case["service"] == "sarvam_http":
            wrapper = service._sarvam_client._client_wrapper
            environment = wrapper.get_environment()
            wrapper._environment = type(environment)(
                base=f"http://127.0.0.1:{self.http_port}", production=environment.production
            )
        return service

    def redirected(self, connect, port: int):
        """`connect`, but to this machine and noting where it was to go."""

        def redirect(uri, *args, **kwargs):
            headers = kwargs.get("additional_headers") or kwargs.get("extra_headers") or {}
            agent = kwargs.get("user_agent_header")
            items = list(dict(headers).items())
            if isinstance(agent, str):
                items.append(("User-Agent", agent))
            protocols = kwargs.get("subprotocols") or []
            self.note(
                self.wire,
                {
                    "connect": masked(uri),
                    "headers": headers_of(items),
                    "protocol": protocols[0] if protocols else None,
                },
            )
            parts = urlsplit(uri)
            local = f"ws://127.0.0.1:{port}{parts.path or '/'}" + (f"?{parts.query}" if parts.query else "")
            return connect(local, *args, **kwargs)

        return redirect

    async def run(self) -> dict:
        import mistralai.extra.realtime.transcription as mistral_realtime
        import sarvamai.speech_to_text_streaming.client as sarvam_client
        import sarvamai.speech_to_text_streaming.raw_client as sarvam_raw

        import pipecat.services.websocket_service as websocket_service

        play = self

        class Session(aiohttp.ClientSession):  # type: ignore
            async def _request(self, method, url, **kwargs):
                headers = dict(kwargs.pop("headers", None) or {})
                headers["X-Original-URL"] = str(url)
                return await super()._request(method, f"http://127.0.0.1:{play.http_port}/x", headers=headers, **kwargs)

        server = await serve(
            self.serve,
            "127.0.0.1",
            0,
            process_request=self.refuse,
            select_subprotocol=lambda connection, offered: offered[0] if offered else None,
        )
        port = server.sockets[0].getsockname()[1]
        app = web.Application(client_max_size=1 << 26)
        app.router.add_route("*", "/{tail:.*}", self.handle_http)
        http = web.AppRunner(app)
        await http.setup()
        await web.TCPSite(http, "127.0.0.1", 0).start()
        self.http_port = http.addresses[0][1]

        modules = [
            (websocket_service, "websocket_connect"),
            (mistral_realtime, "connect"),
            (sarvam_client, "websockets_client_connect"),
            (sarvam_raw, "websockets_client_connect"),
        ]
        originals = [(m, n, getattr(m, n)) for m, n in modules]
        for module, name, original in originals:
            setattr(module, name, self.redirected(original, port))
        try:
            async with Session() as session:
                service = self.service(session)
                up = Tap(FrameDirection.UPSTREAM, lambda f: self.frame(f) if isinstance(f, ErrorFrame) else None)
                down = Tap(FrameDirection.DOWNSTREAM, self.frame)
                worker = PipelineWorker(
                    Pipeline([up, service, down]),
                    cancel_on_idle_timeout=False,
                    enable_rtvi=False,
                    params=PipelineParams(
                        audio_in_sample_rate=self.case.get("rate", 16000),
                        enable_metrics=False,
                        enable_usage_metrics=False,
                    ),
                )
                started = asyncio.Event()

                @worker.event_handler("on_pipeline_started")
                async def on_pipeline_started(worker, frame):
                    started.set()

                runner = WorkerRunner(handle_sigint=False)
                await runner.add_workers(worker)
                running = asyncio.create_task(runner.run())
                await asyncio.wait_for(started.wait(), 10)
                await self.settle()
                out = [self.take(["open"])]
                for step in self.case["steps"]:
                    await self.step(worker, step)
                    if step[0] != "end":
                        await self.settle()
                    else:
                        await asyncio.wait_for(running, 15)
                    out.append(self.take(step))
                if self.case["steps"][-1:] != [["end"]]:
                    await runner.cancel()
                    await asyncio.wait_for(running, 15)
        finally:
            for module, name, original in originals:
                setattr(module, name, original)
            server.close()
            await http.cleanup()
        return {**{k: v for k, v in self.case.items() if k != "steps"}, "steps": out}

    def take(self, step: list) -> dict:
        wire, self.wire = self.wire, []
        frames, self.frames = self.frames, []
        return {"step": step, "wire": wire, "frames": frames}


def languages() -> dict:
    tables = {
        "gradium": language_to_gradium_language,
        "smallest": language_to_smallest_stt_language,
        "xai": language_to_xai_stt_language,
        "meta": language_to_meta_language,
        "plivo": language_to_plivo_language,
        "inworld": language_to_inworld_stt_language,
        "zoom_ai": language_to_zoom_ai_language,
        "fal": language_to_fal_language,
        "sarvam": language_to_sarvam_language,
        "sarvam_realtime": language_to_sarvam_realtime_language,
    }
    codes = [language.value for language in Language]
    return {"codes": codes, **{name: [str(f(Language(c))) for c in codes] for name, f in tables.items()}}


def constructors() -> list:
    """What each service says to settings and options it cannot take."""
    out = []
    for service, options, settings in [
        ("smallest", {}, {"model": "pulse-2", "language": "hi"}),
        ("smallest", {}, {"model": "pulse-2", "language": "en-GB"}),
        ("smallest", {}, {"model": "pulse-2", "language": None}),
        ("plivo", {}, {"languages": ["en", "hi", "ta", "te", "bn"]}),
        ("plivo_http", {}, {"languages": ["en", "hi", "en-GB", "ta", "te"]}),
        ("sarvam", {}, {"model": "saarika:v2.5"}),
        ("sarvam_http", {}, {"model": None}),
        ("sarvam_realtime", {}, {"model": "saaras:v3"}),
        ("sarvam_realtime", {"sample_rate": 24000}, {}),
    ]:
        try:
            Play({"service": service, "options": options, "settings": settings, "steps": []}).service(None)
            error = None
        except Exception as e:
            error = str(e)
        out.append({"service": service, "options": options, "settings": settings, "error": error})
    return out


def compact(value) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str)


async def main():
    wanted = sys.argv[1:]
    logger.remove()
    OUT.mkdir(parents=True, exist_ok=True)
    if not wanted:
        (OUT / "languages.json").write_text(compact(languages()) + "\n")
        (OUT / "constructors.json").write_text(compact(constructors()) + "\n")
    for service in dict.fromkeys(c["service"] for c in SCRIPTS):
        if wanted and service not in wanted:
            continue
        played = [await asyncio.wait_for(Play(c).run(), 60) for c in SCRIPTS if c["service"] == service]
        lines = ",\n".join(compact(p) for p in played)
        (OUT / f"{service}.json").write_text(f"[{lines}]\n")
        print(service, len(played))


async def run():
    # A pipeline left running by a failed case would keep the loop from closing.
    try:
        await main()
    except BaseException:
        traceback.print_exc()
        os._exit(1)


asyncio.run(run())
