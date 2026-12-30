"""Record what upstream's text-to-speech services send, push and compute into testdata/tts/.

Run with upstream installed: python tools/oracle/tts.py [scenario-name-prefix | --file=NAME]
A scenario is a list of steps. Each is one thing that happens to the service, with everything it then sends to
the provider and pushes, in the notation of testkit_tests.blood. No network is used: the service's own socket
and HTTP session are replaced.
"""

import asyncio
import base64
import itertools
import json
import random
import re
import sys
import warnings
import zlib
from contextlib import asynccontextmanager
from dataclasses import asdict
from enum import Enum
from pathlib import Path
from types import SimpleNamespace

warnings.simplefilter("ignore")

import httpx2 as httpx
from loguru import logger
from openai import DefaultAsyncHttpxClient
from websockets.exceptions import ConnectionClosedError
from websockets.datastructures import Headers
from websockets.exceptions import InvalidStatus
from websockets.frames import Close
from websockets.http11 import Response as Handshake
from websockets.protocol import State

import pipecat.frames.frames as F
import pipecat.services.websocket_service as websocket_service
from pipecat.adapters.tts.services.cartesia_adapter import CartesiaExpressionAdapter
from pipecat.adapters.tts.services.elevenlabs_adapter import ElevenLabsAudioTagExpressionAdapter
from pipecat.clocks.base_clock import BaseClock
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor, FrameProcessorSetup
from pipecat.services.cartesia.tts import CartesiaHttpTTSService, CartesiaTTSService, GenerationConfig, language_to_cartesia_language
from pipecat.services.elevenlabs.tts import ElevenLabsHttpTTSService, ElevenLabsTTSService
from pipecat.services.elevenlabs.tts_base import (
    elevenlabs_language_code,
    language_to_elevenlabs_language,
    output_format_from_sample_rate,
)
from pipecat.services.openai.tts import OpenAIRealtimeTTSService, OpenAITTSService
from pipecat.services.settings import TTSSettings
from pipecat.services.tts_service import (
    InterruptibleTTSService,
    TextAggregationMode,
    TTSService,
    WebsocketTTSService,
)
from pipecat.transcriptions.language import Language
from pipecat.utils.asyncio.task_manager import TaskManager
from pipecat.utils.text.markdown_text_filter import MarkdownTextFilter
from pipecat.utils.text.transforms.pronunciations import pronunciation_transform

logger.remove()
if len(sys.argv) > 1:
    logger.add(sys.stderr, level="WARNING")
OUT = Path(__file__).resolve().parents[2] / "testdata" / "tts"
DOWN, UP = FrameDirection.DOWNSTREAM, FrameDirection.UPSTREAM
SETTLE = 0.04


def tone(count: int) -> bytes:
    """A triangle wave, loud from the first sample."""
    return b"".join((abs(i * 700 % 24000 - 12000) - 6000).to_bytes(2, "little", signed=True) for i in range(count))


def b64(count: int) -> str:
    """Stands for that much of `tone`, in base64, to keep the recordings small."""
    return f"$t{count}$"


def expand(text: str) -> str:
    return re.sub(r"\$t(\d+)\$", lambda m: base64.b64encode(tone(int(m[1]))).decode(), text)


def canonical(value) -> str:
    def plain(v):
        if isinstance(v, dict):
            return {k: plain(v[k]) for k in sorted(v)}
        if isinstance(v, list):
            return [plain(x) for x in v]
        return int(v) if isinstance(v, float) and v.is_integer() else v

    return json.dumps(plain(value), separators=(",", ":"), ensure_ascii=False)


class Clock(BaseClock):
    now = 1_000_000_000

    def get_time(self):
        return self.now

    def start(self):
        pass


class Side(FrameProcessor):
    """Takes what the service pushes one way."""

    def __init__(self, frames: list):
        super().__init__()
        self.frames = frames

    async def queue_frame(self, frame, direction=DOWN, callback=None):
        self.frames.append(frame)


class Socket:
    def __init__(self, wire: list, world):
        self.wire, self.world = wire, world
        self.state = State.OPEN
        self.inbox: asyncio.Queue = asyncio.Queue()

    async def send(self, message):
        if self.state is not State.OPEN:
            raise ConnectionClosedError(None, None)
        self.wire.append("text " + canonical(json.loads(message)))

    async def ping(self):
        pass

    async def wait_closed(self):
        pass

    async def close(self, *args, **kwargs):
        if self.state is State.OPEN:
            self.wire.append("close")
        self.state = State.CLOSED

    def __aiter__(self):
        return self

    async def __anext__(self):
        item = await self.inbox.get()
        if item is None:
            self.state = State.CLOSED
            raise ConnectionClosedError(Close(1011, "gone"), None)
        return item


class World:
    """The network."""

    def __init__(self):
        self.wire: list[str] = []
        self.socket: Socket | None = None
        self.refusal: str | None = None
        # What handshakes are refused with: `status`, and maybe `headers` and `body`.
        self.refused: dict | None = None
        # What the server says right after the handshake.
        self.greeting: list = []
        self.call: asyncio.Queue | None = None

    async def connect(self, uri, **kwargs):
        headers = {k.lower(): v for k, v in kwargs.get("additional_headers", {}).items()}
        self.wire.append(f"connect {uri} {canonical(headers)}")
        # A handshake takes a moment, in which the service gets on with other things.
        await asyncio.sleep(0.005)
        if self.refusal is not None:
            raise ConnectionRefusedError(self.refusal)
        if self.refused:
            r = self.refused
            raise InvalidStatus(Handshake(r["status"], "", Headers(r.get("headers", {})), r.get("body", "").encode()))
        self.socket = Socket(self.wire, self)
        for message in self.greeting:
            self.socket.inbox.put_nowait(message)
        return self.socket

    def request(self, method, url, headers, body) -> asyncio.Queue:
        kept = {k.lower(): v for k, v in headers.items() if k.lower() not in ("host", "user-agent", "content-length", "connection", "accept-encoding") and not k.lower().startswith("x-stainless")}
        self.wire.append(f"http {method} {url} {canonical(kept)} {canonical(body)}")
        self.call = asyncio.Queue()
        return self.call


class Response:
    """An aiohttp response fed by the scenario."""

    def __init__(self, status: int, events: asyncio.Queue):
        self.status, self.events = status, events
        self.content = self

    async def chunks(self):
        while (item := await self.events.get()) is not None:
            if isinstance(item, Exception):
                raise item
            yield item

    iter_any = chunks

    def iter_chunked(self, size):
        return self.chunks()

    async def read(self):
        return b"".join([c async for c in self.chunks()])

    async def text(self):
        return (await self.read()).decode()

    async def __aiter__(self):
        rest = b""
        async for chunk in self.chunks():
            rest += chunk
            while b"\n" in rest:
                line, rest = rest.split(b"\n", 1)
                yield line + b"\n"
        if rest:
            yield rest


class Session:
    def __init__(self, world: World):
        self.world = world

    @asynccontextmanager
    async def post(self, url, json=None, headers=None, params=None):
        if params:
            url += "?" + "&".join(f"{k}={v}" for k, v in params.items())
        events = self.world.request("POST", url, headers, json)
        head = await events.get()
        if isinstance(head, Exception):
            raise head
        yield Response(head, events)

    async def close(self):
        pass


class Body(httpx.AsyncByteStream):
    def __init__(self, events):
        self.events = events

    async def __aiter__(self):
        while (item := await self.events.get()) is not None:
            if isinstance(item, Exception):
                raise item
            yield item


def openai_client(world: World) -> httpx.AsyncClient:
    async def handler(request: httpx.Request):
        events = world.request("POST", str(request.url), dict(request.headers), json.loads(request.content))
        head = await events.get()
        if isinstance(head, Exception):
            raise head
        return httpx.Response(head, stream=Body(events), headers={"content-type": "application/json"} if head != 200 else {})

    return DefaultAsyncHttpxClient(transport=httpx.MockTransport(handler))


# Providers of our own, with a protocol simple enough to script. testkit_tests.blood has their twins.


class MockHooks:
    said_speakers = None
    adapter = None

    def can_generate_metrics(self):
        return True

    @property
    def speakers(self):
        return self.said_speakers

    def get_expression_adapter(self):
        return self.adapter or super().get_expression_adapter()


def mock_socket_service(base):
    class MockSocketTTS(MockHooks, base):
        async def setup(self, setup):
            await super().setup(setup)
            await self._connect()

        async def _connect(self):
            await super()._connect()
            await self._connect_websocket()
            if self._websocket:
                self._start_receive_task()

        async def _disconnect(self):
            await super()._disconnect()
            if self._receive_task:
                await self.cancel_task(self._receive_task)
                self._receive_task = None
            await self._disconnect_websocket()

        async def _connect_websocket(self):
            try:
                self._websocket = await self._websocket_connect("wss://mock")
            except Exception as e:
                self._websocket = None
                await self.push_error(error_msg=f"Unknown error occurred: {e}", exception=e)

        async def _disconnect_websocket(self):
            await self.stop_all_metrics()
            if self._websocket:
                await self._websocket.close()
            self._websocket = None

        async def note(self, **message):
            if self._websocket and self._websocket.state is State.OPEN:
                await self._websocket.send(json.dumps(message))

        async def run_tts(self, text, context_id):
            if not self._websocket:
                yield F.ErrorFrame(error="not connected")
                return
            message = {"say": text, "ctx": context_id}
            if self.expression_settings:
                message["settings"] = self.expression_settings
            if speaker := self.current_speaker(context_id):
                message["speaker"] = speaker.number
            await self.note(**message)
            await self.start_tts_usage_metrics(text)
            yield None

        async def flush_audio(self, context_id=None):
            await self.note(flush=context_id)

        async def on_turn_context_created(self, context_id):
            await self.note(created=context_id)

        async def on_turn_context_completed(self):
            context_id = self._turn_context_id
            await super().on_turn_context_completed()
            if context_id:
                await self.note(completed=context_id)

        async def on_audio_context_interrupted(self, context_id):
            await self.note(interrupted=context_id)

        async def on_audio_context_completed(self, context_id):
            await self.note(played=context_id)

        async def _receive_messages(self):
            async for message in self._websocket:
                m = json.loads(message)
                ctx = m["ctx"]
                if "audio" in m:
                    rate = m.get("rate", self.sample_rate)
                    await self.append_to_audio_context(ctx, F.TTSAudioRawFrame(tone(m["audio"]), rate, 1, context_id=ctx))
                if "b64" in m:
                    channels = m.get("channels", 1)
                    await self.append_to_audio_context(ctx, F.TTSAudioRawFrame(base64.b64decode(m["b64"]), m.get("rate", self.sample_rate), channels, context_id=ctx))
                if "words" in m:
                    await self.add_word_timestamps([tuple(w) for w in m["words"]], ctx)
                if m.get("done"):
                    await self.append_to_audio_context(ctx, F.TTSStoppedFrame(context_id=ctx))
                    await self.remove_audio_context(ctx)
                if m.get("end"):
                    await self.remove_audio_context(ctx)

    return MockSocketTTS


class MockHttpTTS(MockHooks, TTSService):
    session = None

    async def run_tts(self, text, context_id):
        try:
            async with self.session.post("https://mock/say", json={"text": text}, headers={}) as response:
                if response.status != 200:
                    yield F.ErrorFrame(error=f"status {response.status}: {await response.text()}")
                    return
                await self.start_tts_usage_metrics(text)
                async for frame in self._stream_audio_frames_from_iterator(response.content.iter_any(), strip_wav_header=True, context_id=context_id):
                    await self.stop_ttfb_metrics()
                    yield frame
        except Exception as e:
            yield F.ErrorFrame(error=f"Unknown error occurred: {e}")
        finally:
            await self.stop_ttfb_metrics()


async def shout(text, text_type, language=None):
    return text.replace("Dr.", "Doctor").replace("!", ".")


async def broken(text, text_type, language=None):
    raise ValueError("no such rule")


def make(world: World, provider: str, config: dict):
    settings = dict(config.get("settings", {}))
    options = {k: v for k, v in config.get("options", {}).items()}
    if "generation_config" in settings:
        settings["generation_config"] = GenerationConfig(**settings["generation_config"])
    common = {"name": "tts"}
    if config.get("token"):
        common["text_aggregation_mode"] = TextAggregationMode.TOKEN
    names = {
        "stop_frame_timeout": "stop_frame_timeout_s", "push_silence_after_stop": "push_silence_after_stop",
        "silence_time": "silence_time_s", "max_consecutive_zero_audio_contexts": "max_consecutive_zero_audio_contexts",
        "sample_rate": "sample_rate", "skip_text_types": "skip_text_types", "transport_destination": "transport_destination",
    }
    for ours, theirs in names.items():
        if ours in config:
            common[theirs] = config[ours]
    if config.get("markdown"):
        common["text_filters"] = [MarkdownTextFilter()]
    if config.get("transform"):
        common["text_transforms"] = [(config.get("transform_type", "*"), {"shout": shout, "broken": broken}[config["transform"]])]
    if provider == "cartesia":
        return CartesiaTTSService(api_key="key", settings=CartesiaTTSService.Settings(**settings), **options, **common)
    if provider == "cartesia_http":
        return CartesiaHttpTTSService(api_key="key", settings=CartesiaHttpTTSService.Settings(**settings), aiohttp_session=Session(world), **options, **common)
    if provider == "elevenlabs":
        if "words" in config:
            pairs = {a: b for a, b in config["words"]}
            common["text_transforms"] = [("*", ElevenLabsTTSService.pronunciation_transform_ipa(pairs))]
        return ElevenLabsTTSService(api_key="key", settings=ElevenLabsTTSService.Settings(**settings), **options, **common)
    if provider == "elevenlabs_http":
        return ElevenLabsHttpTTSService(api_key="key", settings=ElevenLabsHttpTTSService.Settings(**settings), aiohttp_session=Session(world), **options, **common)
    if provider == "openai":
        return OpenAITTSService(api_key="key", settings=OpenAITTSService.Settings(**settings), http_client=openai_client(world), **options, **common)
    if provider == "openai_realtime":
        return OpenAIRealtimeTTSService(api_key="key", settings=OpenAIRealtimeTTSService.Settings(**settings), **options, **common)
    base = {"model": "mock", "voice": "v", "language": None}
    if provider == "mock_http":
        service = MockHttpTTS(settings=TTSSettings(**{**base, **settings}), **options, **common)
        service.session = Session(world)
    else:
        kind = InterruptibleTTSService if provider == "mock_interruptible" else WebsocketTTSService
        service = mock_socket_service(kind)(settings=TTSSettings(**{**base, **settings}), **options, **common)
    service.said_speakers = config.get("speakers")
    service.adapter = {"cartesia": CartesiaExpressionAdapter(), "elevenlabs": ElevenLabsAudioTagExpressionAdapter()}.get(config.get("adapter"))
    return service


def frame_of(step: dict):
    """The frame of an input step."""
    kind = step["do"]
    frame = {
        "llm_start": lambda: F.LLMFullResponseStartFrame(),
        "llm": lambda: F.LLMTextFrame(step["text"]),
        "llm_end": lambda: F.LLMFullResponseEndFrame(),
        "text": lambda: F.TextFrame(step.get("text")),
        "aggregated": lambda: F.AggregatedTextFrame(step["text"], step["type"], raw_text=step.get("raw")),
        "speak": lambda: F.TTSSpeakFrame(step["text"], append_to_context=step.get("append", True)),
        "backchannel": lambda: F.BotBackchannelFrame(step["text"]),
        "interrupt": lambda: F.InterruptionFrame(),
        "bot_started": lambda: F.BotStartedSpeakingFrame(),
        "bot_stopped": lambda: F.BotStoppedSpeakingFrame(),
        "message": lambda: F.OutputTransportMessageFrame(message={"n": step.get("n", 0)}),
        "end": lambda: F.EndFrame(),
        "cancel": lambda: F.CancelFrame(),
        "transcription": lambda: F.TranscriptionFrame(step["text"], "user", "now"),
        "interim": lambda: F.InterimTranscriptionFrame(step["text"], "user", "now"),
        "translation": lambda: F.TranslationFrame(step["text"], "user", "now"),
        "input_text": lambda: F.InputTextRawFrame(text=step["text"]),
        "vision_start": lambda: F.VisionFullResponseStartFrame(),
        "vision": lambda: F.VisionTextFrame(step["text"]),
        "vision_end": lambda: F.VisionFullResponseEndFrame(),
    }[kind]()
    if step.get("skip"):
        frame.skip_tts = True
    if step.get("item"):
        frame.llm_provider_item_id = step["item"]
    if step.get("uninterruptible"):
        frame.interruptible = False
    return frame


def describe(frame: F.Frame, config: dict) -> str:
    out = [type(frame).__name__]
    ctx = getattr(frame, "context_id", None)
    if ctx:
        out.append(f"ctx={ctx}")
    if isinstance(frame, F.AggregatedTextFrame):
        out.append(json.dumps(frame.text, ensure_ascii=False))
        out.append(str(getattr(frame.text_type, "value", frame.text_type)))
        if frame.raw_text is not None and frame.raw_text != frame.text:
            out.append("raw=" + json.dumps(frame.raw_text, ensure_ascii=False))
        for flag, name in (("append_to_context", "append"), ("will_be_spoken", "spoken"), ("includes_inter_frame_spaces", "ifs"), ("skip_tts", "skip")):
            if getattr(frame, flag, None):
                out.append(name)
        if frame.speaker:
            out.append(f"speaker={frame.speaker.label}#{frame.speaker.number}")
        if frame.llm_provider_item_id:
            out.append(f"item={frame.llm_provider_item_id}")
        if getattr(frame, "delivery", None):
            out.append("delivery=" + ",".join(frame.delivery))
        if getattr(frame, "segment_id", None) is not None:
            out.append(f"seg=#{frame.segment_id}#")
        elif type(frame) is F.AggregatedTextFrame and frame.will_be_spoken:
            out.append(f"id=#{frame.id}#")
    elif isinstance(frame, F.AggregatedTextProgressFrame):
        out += [json.dumps(t, ensure_ascii=False) for t in (frame.text, frame.accumulated_text, frame.remaining_text)]
        out.append(f"seg=#{frame.segment_id}#")
        if frame.speaker:
            out.append(f"speaker={frame.speaker.label}#{frame.speaker.number}")
        if getattr(frame, "delivery", None):
            out.append("delivery=" + ",".join(frame.delivery))
    elif isinstance(frame, F.TextFrame):
        out.append(json.dumps(frame.text, ensure_ascii=False))
    elif isinstance(frame, F.TTSStartedFrame):
        out += ["append"] if frame.append_to_context else []
    elif isinstance(frame, F.TTSAudioRawFrame):
        if config.get("resampled"):
            out.append(f"rate={frame.sample_rate}")
        else:
            out.append(f"bytes={len(frame.audio)} rate={frame.sample_rate} crc={zlib.crc32(frame.audio)}")
    elif isinstance(frame, F.ErrorFrame):
        category = frame.category.value if frame.category else "none"
        out += [json.dumps(frame.error, ensure_ascii=False), category]
    elif isinstance(frame, F.MetricsFrame):
        for d in frame.data:
            name = type(d).__name__
            out.append(f"{name}={d.value}" if name == "TTSUsageMetricsData" else name)
            out.append(f"model={d.model}")
    elif isinstance(frame, F.TTSMetadataFrame):
        out += [str(frame.service_name), "speakers=" + ",".join(frame.speakers or []), "expression" if frame.expression else "plain"]
    if frame.pts:
        out.append(f"pts={frame.pts}")
    if not frame.interruptible and not isinstance(frame, (F.EndFrame, F.CancelFrame)):
        out.append("uninterruptible")
    if frame.transport_destination:
        out.append(f"to={frame.transport_destination}")
    return " ".join(out)


def answer(step: dict, said: list, names: dict) -> dict:
    """What a provider could send next, as a step of its own."""
    if step["do"] == "reply":
        # The words of everything said since the last reply, as a provider would report them, then the end.
        words, at = [], 0.0
        for request in said:
            for word in re.sub(r"<[^>]*>|\[[^\]]*\]", " ", request["say"]).split():
                words.append([word, round(at, 1), round(at + 0.2, 1)])
                at += 0.3
        context = said[-1]["ctx"] if said else "c1"
        said.clear()
        return server(ctx=f"${context}$", audio=20, words=words, done=True)
    rng = step["rng"]
    contexts = sorted(set(names.values()), key=lambda c: int(c[1:]))[-3:]
    message = {"ctx": f"${rng.choice(contexts)}$" if contexts else "nobody"}
    asked = [r for r in said if f"${r['ctx']}$" == message["ctx"]]
    if rng.random() < 0.6:
        message["audio"] = rng.randint(1, 40)
    if asked and rng.random() < 0.6:
        said.remove(asked[0])
        if step["timed"]:
            message["words"] = [[w, round(i * 0.2, 1), round(i * 0.2 + 0.1, 1)] for i, w in enumerate(asked[0]["say"].split())]
    if rng.random() < 0.4:
        message["done"] = True
    return server(**message)


def step_error(step: dict) -> Exception:
    return OSError(step["message"])


async def play(provider: str, config: dict, steps: list) -> list:
    world = World()
    websocket_service.websocket_connect = world.connect
    world.refusal = config.get("refusal")
    world.greeting = config.get("greeting", [])
    service = make(world, provider, config)
    up_frames: list = []
    down_frames: list = []
    before, after = Side(up_frames), Side(down_frames)
    before.link(service)
    service.link(after)
    clock, tasks = Clock(), TaskManager()
    worker = SimpleNamespace(app_resources=None, turn_tracking_observer=None)
    flags = dict(
        enable_metrics=config.get("metrics", False), enable_usage_metrics=config.get("metrics", False),
        report_only_initial_ttfb=config.get("initial_ttfb", False),
        enable_expressive_conversation=config.get("expressive", False), audio_out_sample_rate=config.get("rate", 24000),
    )
    names: dict[str, str] = {}
    segments: dict[str, str] = {}
    usable = [True]
    log = []

    def take() -> list[str]:
        # Metrics come from two tasks, so their place among the other frames is a matter of chance.
        down = ["down " + describe(f, config) for f in down_frames]
        metrics = sorted(line for line in down if line.startswith("down MetricsFrame"))
        lines = [*world.wire, *metrics, *(line for line in down if line not in metrics), *("up " + describe(f, config) for f in up_frames)]
        if service.is_usable != usable[0]:
            usable[0] = service.is_usable
            lines.append("usable" if usable[0] else "unusable")
        world.wire.clear()
        down_frames.clear()
        up_frames.clear()

        def named(match):
            return names.setdefault(match.group(0), f"c{len(names) + 1}")

        def numbered(match):
            return segments.setdefault(match.group(0), f"s{len(segments) + 1}")

        lines = [re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", named, line) for line in lines]
        return [re.sub(r"(?<==)#\d+#", numbered, line) for line in lines]

    def fill(text: str) -> str:
        for real, name in names.items():
            text = text.replace(f"${name}$", real)
        return expand(text)

    await service.setup(FrameProcessorSetup(clock=clock, task_manager=tasks, pipeline_worker=worker, **flags))
    await service.queue_frame(F.StartFrame(audio_out_sample_rate=flags["audio_out_sample_rate"], enable_metrics=flags["enable_metrics"], enable_usage_metrics=flags["enable_usage_metrics"]))
    await asyncio.sleep(SETTLE)
    log.append({"do": "start", "out": take()})
    said: list = []
    for step in steps:
        kind = step["do"]
        if kind in ("reply", "random"):
            step = answer(step, said, names)
            kind = step["do"]
        if kind == "server":
            world.socket.inbox.put_nowait(fill(step["text"]))
        elif kind == "binary":
            world.socket.inbox.put_nowait(base64.b64decode(expand(step["b64"])))
        elif kind == "drop":
            world.socket.inbox.put_nowait(None)
        elif kind == "server_binary":
            world.socket.inbox.put_nowait(fill(step.get("prefix", "")).encode() + base64.b64decode(expand(step["b64"])))
        elif kind == "refuse":
            world.refusal = step.get("message")
            world.refused = step if "status" in step else step.get("refused")
        elif kind == "wait":
            await asyncio.sleep(step["secs"])
            clock.now += round(step["secs"] * 1e9)
        elif kind == "tick":
            clock.now += round(step["secs"] * 1e9)
        elif kind == "head":
            world.call.put_nowait(step["status"])
        elif kind == "data":
            world.call.put_nowait(base64.b64decode(expand(step["b64"])) if "b64" in step else expand(step["text"]).encode())
        elif kind == "done":
            world.call.put_nowait(None)
        elif kind == "fail":
            world.call.put_nowait(step_error(step))
        elif kind == "update":
            kind_of = type(service._settings)
            delta = kind_of.from_mapping(step["delta"]) if step.get("mapping") else kind_of(**step["delta"])
            await service.queue_frame(F.TTSUpdateSettingsFrame(delta=delta, service=service if step.get("service") is None else SimpleNamespace(name="other")))
        else:
            await service.queue_frame(frame_of(step), UP if kind in ("bot_started", "bot_stopped") else DOWN)
        await asyncio.sleep(step.get("settle", SETTLE))
        lines = take()
        said += [json.loads(line[5:]) for line in lines if line.startswith("text ") and '"say":' in line]
        log.append({**step, "out": lines})
    await service.cleanup()
    return log


# The scenarios. `s` and the like keep them short.


def say(*texts) -> list:
    return [{"do": "llm_start"}, *({"do": "llm", "text": t} for t in texts), {"do": "llm_end"}]


def server(**message) -> dict:
    return {"do": "server", "text": json.dumps(message, ensure_ascii=False)}


def do(kind: str, **more) -> dict:
    return {"do": kind, **more}


INTERRUPT = do("interrupt")
END = do("end")


def mock_scenarios() -> list:
    ws = {"push_start_frame": True}
    raw = lambda *b, **k: server(ctx="$c1$", b64=base64.b64encode(bytes(b)).decode(), **k)
    timed = {"push_start_frame": True, "push_text_frames": False}
    two = say("Hello there. ", "How are you?")
    audio = lambda n=480, c="$c1$", **k: server(ctx=c, audio=n, **k)
    out = [
        ("ws one turn", "mock", {"options": ws, "metrics": True}, [*two, audio(), do("message", n=1), audio(), server(ctx="$c1$", done=True)]),
        ("ws two turns", "mock", {"options": ws}, [*two, *say("Second."), audio(), server(ctx="$c1$", done=True), audio(240, "$c2$"), server(ctx="$c2$", done=True)]),
        ("ws a context for each sentence", "mock", {"options": {**ws, "reuse_context_id_within_turn": False}}, [*two, audio(), server(ctx="$c1$", done=True), audio(240, "$c2$"), server(ctx="$c2$", done=True)]),
        ("ws words", "mock", {"options": timed}, [
            *two, server(ctx="$c1$", words=[["Hello", 0.1], ["there.", 0.4, 0.7]]), audio(), server(ctx="$c1$", words=[["How", 0.8], ["are", 1.0]]),
            do("tick", secs=0.5), server(ctx="$c1$", words=[["you?", 1.2, 1.5]]), do("message"), server(ctx="$c1$", done=True), *say("More."), audio(240, "$c2$"),
            server(ctx="$c2$", words=[["More.", 0.0, 0.3]]), server(ctx="$c2$", done=True)]),
        ("ws words that never come", "mock", {"options": timed}, [*two, audio(), server(ctx="$c1$", words=[["Hello", 0.1]]), server(ctx="$c1$", done=True)]),
        ("ws timeout ends a context", "mock", {"options": {**ws, "push_stop_frames": True}, "stop_frame_timeout": 0.2}, [*two, audio(), do("wait", secs=0.1), audio(), do("wait", secs=0.3), do("message")]),
        ("ws no audio three times", "mock", {"options": {**ws, "push_stop_frames": True}, "stop_frame_timeout": 0.1}, [
            *say("One."), do("wait", secs=0.15), *say("Two."), do("wait", secs=0.15), *say("Three."), do("wait", secs=0.15), *say("Four."), do("wait", secs=0.15),
            do("update", delta={"voice": "w"}), *say("Five."), audio(240, "$c5$"), server(ctx="$c5$", done=True)]),
        ("ws interrupted", "mock", {"options": timed, "metrics": True}, [
            *two[:2], audio(), INTERRUPT, server(ctx="$c1$", audio=100), do("llm", text=" are"), do("llm_end"), *say("Next."), audio(240, "$c3$"), server(ctx="$c3$", done=True)]),
        ("ws interrupted while text waits", "mock", {"options": ws}, [do("llm_start"), do("llm", text="Not a sentence yet"), INTERRUPT, *say("Clean."), audio(240, "$c2$"), server(ctx="$c2$", done=True)]),
        ("ws paused while speaking", "mock", {"options": {**ws, "pause_frame_processing": True}}, [*two, *say("Later."), do("message"), audio(), server(ctx="$c1$", done=True), audio(240, "$c2$"), server(ctx="$c2$", done=True)]),
        ("ws paused and interrupted", "mock", {"options": {**ws, "pause_frame_processing": True}}, [*two, *say("Later."), INTERRUPT, *say("Now."), audio(240, "$c2$"), server(ctx="$c2$", done=True)]),
        ("ws speak frame", "mock", {"options": ws}, [do("speak", text="Welcome."), audio(), server(ctx="$c1$", done=True), do("speak", text="Quietly.", append=False), audio(240, "$c2$"), server(ctx="$c2$", done=True)]),
        ("ws speak frame with words", "mock", {"options": timed}, [do("speak", text="Welcome home."), audio(), server(ctx="$c1$", words=[["Welcome", 0.0], ["home.", 0.3, 0.6]]), server(ctx="$c1$", done=True)]),
        ("ws speak frame inside a response", "mock", {"options": ws}, [do("llm_start"), do("llm", text="Before. "), do("speak", text="Hold on."), do("llm", text="After. "), do("llm_end"),
            audio(), server(ctx="$c1$", done=True), audio(240, "$c2$"), server(ctx="$c2$", done=True)]),
        ("ws uninterruptible speech", "mock", {"options": timed}, [do("speak", text="Legal notice.", uninterruptible=True), audio(), server(ctx="$c1$", words=[["Legal", 0.0]]), INTERRUPT,
            server(ctx="$c1$", words=[["notice.", 0.2, 0.5]]), audio(100), server(ctx="$c1$", done=True), *say("Then."), audio(240, "$c2$"), server(ctx="$c2$", done=True)]),
        ("ws uninterruptible behind interruptible", "mock", {"options": ws}, [*say("First."), do("speak", text="Notice.", uninterruptible=True), audio(), INTERRUPT, audio(240, "$c2$"), server(ctx="$c2$", done=True)]),
        ("ws backchannel", "mock", {"options": ws}, [do("backchannel", text="Mm-hm."), audio(), INTERRUPT, server(ctx="$c1$", done=True)]),
        ("ws skipped response", "mock", {"options": ws}, [do("llm_start", skip=True), do("llm", text="Silent one. ", skip=True), do("llm", text="And two", skip=True), do("llm_end", skip=True)]),
        ("ws skipped text types", "mock", {"options": timed, "skip_text_types": ["code"]}, [do("llm_start"), do("aggregated", text="Look:", type="sentence"), do("aggregated", text="x = 1", type="code", raw="<c>x = 1</c>"),
            do("aggregated", text="Done.", type="sentence"), do("llm_end"), audio(), server(ctx="$c1$", words=[["Look:", 0.0, 0.2], ["Done.", 0.3, 0.6]]), server(ctx="$c1$", done=True)]),
        ("ws skipped frames", "mock", {"options": ws}, [do("text", text="Shown only.", skip=True), do("transcription", text="user words"), do("aggregated", text="As is.", type="sentence", skip=True)]),
        ("ws provider item", "mock", {"options": timed}, [do("llm_start"), do("llm", text="One. ", item="item_a"), do("llm", text="Two", item="item_b"), do("llm_end"), audio(), server(ctx="$c1$", words=[["One.", 0.0], ["Two", 0.3, 0.5]]), server(ctx="$c1$", done=True)]),
        ("ws tokens", "mock", {"options": timed, "token": True, "metrics": True}, [do("llm_start"), do("llm", text=" "), do("llm", text="Hello"), do("llm", text=" there"), do("llm", text="."), do("llm", text=" "), do("llm", text="Bye"), do("llm_end"),
            audio(), server(ctx="$c1$", words=[["Hello", 0.0], ["there.", 0.3, 0.6]]), server(ctx="$c1$", words=[["Bye", 0.8, 1.0]]), server(ctx="$c1$", done=True)]),
        ("ws tokens untimed", "mock", {"options": ws, "token": True}, [do("llm_start"), do("llm", text="Hello"), do("llm", text=" there. "), do("llm", text="Bye"), do("llm_end"), audio(), server(ctx="$c1$", done=True)]),
        ("ws tokens interrupted", "mock", {"options": ws, "token": True, "metrics": True}, [do("llm_start"), do("llm", text="Hello"), do("llm", text=" there"), INTERRUPT]),
        ("ws silence and destination", "mock", {"options": ws, "push_silence_after_stop": True, "silence_time": 0.05, "transport_destination": "booth"}, [*say("Hi."), audio(), server(ctx="$c1$", done=True)]),
        ("ws trailing space", "mock", {"options": {**ws, "append_trailing_space": True}}, [*two]),
        ("ws filter and transform", "mock", {"options": ws, "markdown": True, "transform": "shout"}, [*say("Ask **Dr.** Who! ", "`ok`")]),
        ("ws transform fails", "mock", {"options": ws, "transform": "broken"}, [*say("Hi."), do("message")]),
        ("ws transform of another type", "mock", {"options": ws, "transform": "shout", "transform_type": "code"}, [*say("Hey!")]),
        ("ws end waits", "mock", {"options": ws, "metrics": True}, [*say("Bye."), END, audio(), do("message"), server(ctx="$c1$", done=True)]),
        ("ws cancel", "mock", {"options": ws, "metrics": True, "token": True}, [do("llm_start"), do("llm", text="Bye"), do("cancel")]),
        ("ws resampled", "mock", {"options": ws, "resampled": True, "rate": 24000}, [*say("Hi."), audio(4000, rate=16000), audio(4000, rate=16000), audio(2000), server(ctx="$c1$", done=True)]),
        ("ws samples cut anywhere", "mock", {"options": ws}, [*say("Hi."), raw(1, 0, 2), raw(0, 3, 0, 4), raw(0), raw(5), raw(6, 0, 7), server(ctx="$c1$", done=True)]),
        ("ws samples cut at the end", "mock", {"options": ws}, [*say("Hi."), raw(1, 0, 2), server(ctx="$c1$", done=True), *say("Yo."), server(ctx="$c2$", audio=10, done=True)]),
        ("ws samples cut at another rate", "mock", {"options": ws, "resampled": True}, [*say("Hi."), *(raw(*([7, 1] * 1000), 3, rate=16000) for _ in range(4)), server(ctx="$c1$", done=True)]),
        ("ws samples cut by a timeout", "mock", {"options": {**ws, "push_stop_frames": True}, "stop_frame_timeout": 0.2}, [*say("Hi."), raw(1, 0, 2), do("wait", secs=0.3)]),
        ("ws samples cut by a drop", "mock", {"options": ws}, [do("llm_start"), do("llm", text="One. Two"), raw(1, 0, 2), do("drop"), do("llm_end"), server(ctx="$c2$", audio=10, done=True)]),
        ("ws rate changes", "mock", {"options": ws, "resampled": True}, [*say("Hi."), audio(3000, rate=16000), audio(3000, rate=48000), audio(100), audio(3000, rate=16000), INTERRUPT, *say("Yo."), audio(3000, "$c2$", rate=16000), server(ctx="$c2$", done=True)]),
        ("ws no audio, no limit", "mock", {"options": {**ws, "push_stop_frames": True}, "stop_frame_timeout": 0.1, "max_consecutive_zero_audio_contexts": 0}, [*say("One."), do("wait", secs=0.15), *say("Two."), do("wait", secs=0.15), *say("Three."), do("wait", secs=0.15), *say("Four."), do("wait", secs=0.15)]),
        ("ws no audio with audio between", "mock", {"options": ws, "max_consecutive_zero_audio_contexts": 2}, [*say("One."), server(ctx="$c1$", done=True), *say("Two."), server(ctx="$c2$", audio=9, done=True), *say("Three."), server(ctx="$c3$", done=True), *say("Four."), server(ctx="$c4$", done=True), *say("Five.")]),
        ("ws first ttfb only", "mock", {"options": ws, "metrics": True, "initial_ttfb": True}, [*say("One."), audio(), server(ctx="$c1$", done=True), *say("Two."), audio(20, "$c2$"), server(ctx="$c2$", done=True)]),
        ("ws empty replies", "mock", {"options": ws, "pause": True}, [*say(), *say("Hi."), *say(), audio(), server(ctx="$c1$", done=True), *say(" "), *say("...")]),
        ("ws settings for another service", "mock", {"options": ws}, [do("update", delta={"voice": "w"}, service="other"), do("update", delta={"language": "de-AT"}), *say("Hallo.")]),
        ("ws dropped between turns", "mock", {"options": ws}, [*say("One."), audio(), server(ctx="$c1$", done=True), do("drop"), *say("Two."), audio(240, "$c2$"), server(ctx="$c2$", done=True)]),
        ("ws dropped in a turn", "mock", {"options": timed}, [do("llm_start"), do("llm", text="One. "), audio(), do("drop"), do("llm", text="Two. "), do("llm_end"), audio(240, "$c2$"), server(ctx="$c2$", done=True)]),
        ("ws first connect refused", "mock", {"options": ws, "refusal": "no route"}, [do("refuse"), *say("Hi."), audio(), server(ctx="$c1$", done=True)]),
        ("ws connect refused for good", "mock", {"options": {**ws, "push_stop_frames": True}, "refusal": "no route", "stop_frame_timeout": 0.15}, [*say("Hi."), do("wait", secs=0.2)]),
        ("ws bad message", "mock", {"options": ws}, [*say("One."), server(audio=3), *say("Two."), audio(240, "$c2$"), server(ctx="$c2$", done=True)]),
        ("interruptible reconnects", "mock_interruptible", {"options": ws}, [*say("One."), audio(), INTERRUPT, *say("Two."), INTERRUPT, INTERRUPT]),
        ("interruptible while silent", "mock_interruptible", {"options": ws}, [INTERRUPT, do("bot_started"), INTERRUPT, do("bot_started"), do("bot_stopped"), INTERRUPT]),
        ("interruptible keeps a notice", "mock_interruptible", {"options": ws}, [do("speak", text="Notice.", uninterruptible=True), audio(), INTERRUPT, server(ctx="$c1$", done=True)]),
        ("speakers", "mock", {"options": timed, "speakers": ["v", "w"]}, [
            *say("<s1>Hi, Ann here. </s1>", "<s2>And Bob.</s2>"), audio(), server(ctx="$c1$", words=[["Hi,", 0.0], ["Ann", 0.2], ["here.", 0.4], ["And", 0.8], ["Bob.", 1.0, 1.3]]), server(ctx="$c1$", done=True)]),
        ("speakers in one sentence", "mock", {"options": ws, "speakers": ["v", "w"]}, [*say("<s2>Yes</s2> <s1>no</s1> <s9>maybe.</s9>"), do("speak", text="Fixed.")]),
        ("http one turn", "mock_http", {"options": {"push_start_frame": True, "push_stop_frames": True}, "metrics": True}, [
            do("llm_start"), do("llm", text="Hello there. "), do("llm", text="How are you?"), do("message"), do("head", status=200), do("data", b64=b64(100)), do("data", b64=base64.b64encode(tone(3)[:5]).decode()), do("done"),
            do("llm_end"), do("head", status=200), do("data", b64=b64(50)), do("done")]),
        ("http odd ending", "mock_http", {"options": {"push_start_frame": True, "push_stop_frames": True}}, [*say("Hi."), do("head", status=200), do("data", b64=base64.b64encode(b"\1\0\2").decode()), do("done")]),
        ("http wav", "mock_http", {"options": {"push_start_frame": True, "push_stop_frames": True}}, [*say("Hi."), do("head", status=200), do("data", b64=base64.b64encode(b"RIFF" + bytes(20) + (24000).to_bytes(4, "little") + bytes(16) + tone(20)).decode()), do("done")]),
        ("http status", "mock_http", {"options": {"push_start_frame": True, "push_stop_frames": True}, "metrics": True, "stop_frame_timeout": 0.15}, [*say("Hi."), do("head", status=500), do("data", text="overloaded"), do("done"), do("wait", secs=0.2)]),
        ("http fails before the response", "mock_http", {"options": {"push_start_frame": True, "push_stop_frames": True}, "stop_frame_timeout": 0.15}, [*say("Hi."), do("fail", message="no route"), do("wait", secs=0.2)]),
        ("http fails in the response", "mock_http", {"options": {"push_start_frame": True, "push_stop_frames": True}}, [*say("Hi."), do("head", status=200), do("data", b64=b64(100)), do("fail", message="cut off"), do("message")]),
        ("http slow response", "mock_http", {"options": {"push_start_frame": True, "push_stop_frames": True}, "stop_frame_timeout": 0.1}, [*say("Hi."), do("wait", secs=0.25), do("head", status=200), do("data", b64=b64(100)), do("wait", secs=0.15), do("data", b64=b64(10)), do("done")]),
        ("http interrupted", "mock_http", {"options": {"push_start_frame": True, "push_stop_frames": True}, "metrics": True}, [do("llm_start"), do("llm", text="One. Two. "), do("llm", text="Three. "), do("head", status=200), do("data", b64=b64(100)), INTERRUPT, *say("New."), do("head", status=200), do("data", b64=b64(50)), do("done")]),
        ("http end waits", "mock_http", {"options": {"push_start_frame": True, "push_stop_frames": True}}, [*say("Bye."), END, do("head", status=200), do("data", b64=b64(50)), do("done")]),
    ]
    lively = {"expressive": True, "adapter": "cartesia"}
    tagged = {"expressive": True, "adapter": "elevenlabs"}
    out += [
        ("expression sentence scope", "mock", {"options": timed, **lively}, [
            *say("<<happy>> So good to see you! [[laugh]] ", "<<slow: One two three.>> ", "<<neutral>> Plain now."), audio(),
            server(ctx="$c1$", words=[["So", 0.0], ["good", 0.1], ["to", 0.2], ["see", 0.3], ["you!", 0.4], ["[laughter]", 0.6], ["One", 1.0], ["two", 1.2], ["three.", 1.4]]),
            server(ctx="$c1$", words=[["Plain", 2.0], ["now.", 2.2, 2.4]]), server(ctx="$c1$", done=True)]),
        ("expression untimed", "mock", {"options": ws, **lively}, [*say("<<sad>> I am sorry. [[pause 500]] [[chuckle]] Well, ^^fine^^."), audio(), server(ctx="$c1$", done=True)]),
        ("expression anywhere", "mock", {"options": timed, **tagged}, [
            *say("<<excited>> Wow! [[sigh]] But ^^never^^ again. ", "<<whisper>> Come <<fast: closer>> now."), audio(),
            server(ctx="$c1$", words=[["[excited]", 0.0], ["Wow!", 0.1], ["[sighs]", 0.4], ["But", 0.8], ["NEVER", 1.0], ["again.", 1.2]]), server(ctx="$c1$", done=True)]),
        ("expression in a speak frame", "mock", {"options": ws, **tagged}, [do("speak", text="<<warm>> Welcome. [[laugh]] Come in."), do("speak", text="Plain.")]),
        ("expression tokens", "mock", {"options": timed, **tagged, "token": True}, [do("llm_start"), *(do("llm", text=t) for t in ["<<ex", "cited>>", " Wow", " so", " [[la", "ugh]]", " nice", "."]), do("llm_end")]),
        ("expression only tags", "mock", {"options": timed, **lively}, [*say("<<unknown_mood>> [[cough]]")]),
        ("expression without an adapter", "mock", {"options": ws, "expressive": True}, [*say("<<happy>> Hi there. [[laugh]]")]),
        ("ws a vision service's reply", "mock", {"options": timed}, [
            do("vision_start"), do("vision", text="A cat. On", item="i1"), do("vision", text=" a mat"), do("vision_end"), server(ctx="$c1$", audio=48, words=[["A", 0.1], ["cat.", 0.3, 0.5], ["On", 0.6], ["a", 0.7], ["mat", 0.8, 1.0]]), server(ctx="$c1$", done=True),
            do("vision_start", skip=True), do("vision", text="Not this. Nor", skip=True, item="i2"), do("vision_end", skip=True), *say("Bye.")]),
        ("ws texts of other kinds", "mock", {"options": ws}, [
            do("translation", text="Hola. ", item="i1"), do("translation", text="Adios. ", skip=True), do("input_text", text="Read this. "), do("input_text", text="Not this. ", skip=True), do("transcription", text="Heard. "), do("transcription", text="Heard. ", skip=True), do("interim", text="Hea", skip=True)]),
        ("ws a sound with no words", "mock", {"options": {**timed, "push_stop_frames": True}, "expressive": True, "adapter": "elevenlabs"}, [
            *say("<<warm>>Stra\u00dfe ^^stra\u00dfe \ufb01^^ [[laugh]]"), audio(48), do("tick", secs=0.5), server(ctx="$c1$", end=True), do("speak", text="[[pause 9]]"), server(ctx="$c2$", audio=10, done=True)]),
        ("http wav without a rate", "mock_http", {"options": ws}, [*say("Hello."), do("head", status=200), do("data", b64=base64.b64encode(b"RIFF" + bytes(40) + tone(20)).decode()), do("done")]),
    ]
    return out


MARKUP = [
    "<<happy>> ", "<<Very  Happy>>", "<<neutral>> ", "<<calm: ", "<<slow: ", "<<fast: ", "<<emphasis: ", ">>", ">> ", "^^", "^^", "[[laugh]]", " [[sigh]] ", "[[cough]]",
    "[[pause 400]]", "[[pause 99999]]", "[[pause]]", "[[react: whoa]]", "[[", "]]", "<<", "<b>", "[x]", "\n", "  ", "<<sad>>", "<<whispering>> ", "[[react: ]]",
]
WORDS = ["Hello", " there", ". ", "! ", "? ", ", ", " it's", " fine", "Bye", " 42", " Dr. Who", "... ", " ok", ".", " élan", "well "]


def random_texts(rng: random.Random, count: int) -> list[str]:
    return ["".join(rng.choice(MARKUP if rng.random() < 0.4 else WORDS) for _ in range(rng.randint(2, 12))) for _ in range(count)]


def random_scenarios(first: int = 0, count: int = 26) -> list:
    """Delivery markup at random, and services at random."""
    out = []
    for seed, (adapter, mode, timed) in enumerate(itertools.product(("cartesia", "elevenlabs", None), ("sentence", "token"), (True, False))):
        rng = random.Random(first + seed)
        steps = []
        for text in random_texts(rng, 12):
            if rng.random() < 0.3:
                steps += [do("speak", text=text), do("reply")]
                continue
            cut = rng.randint(0, len(text))
            steps += [do("llm_start"), *(do("llm", text=t) for t in (text[:cut], text[cut:]) if t), do("llm_end"), do("reply")]
        config = {"options": {"push_start_frame": True, "push_text_frames": not timed}, "expressive": True, "token": mode == "token"}
        if adapter:
            config["adapter"] = adapter
        out.append((f"random markup {seed}", "mock", config, steps))
    for seed in range(first, first + count):
        rng = random.Random(1000 + seed)
        timed = rng.random() < 0.5
        config = {
            "options": {"push_start_frame": True, "push_text_frames": not timed, "reuse_context_id_within_turn": rng.random() < 0.8, "append_trailing_space": rng.random() < 0.2, "pause_frame_processing": rng.random() < 0.3},
            "token": rng.random() < 0.2, "metrics": rng.random() < 0.3,
        }
        if rng.random() < 0.2:
            config["skip_text_types"] = ["code"]
        steps, open_turn = [], False
        for _ in range(28):
            x = rng.random()
            if x < 0.12:
                steps.append(do("llm_end" if open_turn else "llm_start"))
                open_turn = not open_turn
            elif x < 0.40:
                steps.append(do("llm", text=rng.choice(["One two. ", "Three", " four", ". ", "Five six! Seven", " "])) if open_turn else do("llm_start"))
                open_turn = True
            elif x < 0.50:
                steps.append(do("speak", text=rng.choice(["Hold on.", "Notice given."]), append=rng.random() < 0.7, **({"uninterruptible": True} if rng.random() < 0.4 else {})))
            elif x < 0.58:
                steps.append(INTERRUPT)
                open_turn = False
            elif x < 0.63:
                steps.append(do("aggregated", text="x = 1", type=rng.choice(["code", "sentence"])))
            elif x < 0.70:
                steps.append(do("message"))
            elif x < 0.74:
                steps.append(do("tick", secs=0.5))
            elif x < 0.76:
                steps.append(do("drop"))
            else:
                steps.append(do("random", rng=rng, timed=timed))
        out.append((f"random service {seed}", rng.choice(["mock", "mock", "mock_interruptible"]), config, steps))
    return out


def provider_scenarios() -> list:
    voice = {"voice": "v1"}
    c = lambda **m: server(context_id="$c1$", **m)
    al = lambda text, step=100, start=0: {"chars": list(text), "charStartTimesMs": [start + i * step for i in range(len(text))], "charDurationsMs": [step] * len(text)}
    hal = lambda text, start=0.0, step=0.1: {"characters": list(text), "character_start_times_seconds": [round(start + i * step, 3) for i in range(len(text))], "character_end_times_seconds": [round(start + (i + 1) * step, 3) for i in range(len(text))]}
    e = lambda ctx="$c1$", **m: server(contextId=ctx, **m)
    line = lambda **m: do("data", text=json.dumps(m, ensure_ascii=False) + "\n")
    return [
        ("cartesia turn", "cartesia", {"settings": voice, "metrics": True}, [
            *say("Hello there. ", "Spell <spell>A. B. C.</spell> now."), c(type="chunk", data=b64(480), done=False), c(type="timestamps", word_timestamps={"words": ["Hello", "there."], "start": [0.0, 0.3], "end": [0.3, 0.6]}),
            c(type="timestamps", word_timestamps={"words": ["Spell", "<spell>A.", "B.", "C.</spell>", "now."], "start": [0.8, 1.0, 1.1, 1.2, 1.4], "end": [0.9, 1.05, 1.15, 1.3, 1.6]}),
            c(type="flush_done"), c(type="done", done=True)]),
        ("cartesia settings", "cartesia", {"settings": {**voice, "language": "fr-CA", "accent": "quebec", "generation_config": {"speed": 1.1, "emotion": "calm"}, "pronunciation_dict_id": "d1", "normalization": "off"}, "options": {"max_buffer_delay_ms": 200, "extra_headers": {"X-Team": "a"}, "encoding": "pcm_mulaw", "url": "wss://eu/tts"}, "rate": 8000}, [*say("Bonjour.")]),
        ("cartesia tokens", "cartesia", {"settings": voice, "token": True}, [do("llm_start"), do("llm", text="Hi"), do("llm", text=" you."), do("llm_end")]),
        ("cartesia interrupted", "cartesia", {"settings": voice}, [*say("Hello there."), c(type="chunk", data=b64(480)), INTERRUPT, c(type="chunk", data=b64(10))]),
        ("cartesia settings change", "cartesia", {"settings": voice}, [do("llm_start"), do("llm", text="One. "), do("update", delta={"voice": "v2"}), do("llm", text="Two. "), do("llm_end"), do("update", delta={"voice": "v2"}), do("update", delta={"language": "de-DE"})]),
        ("cartesia errors", "cartesia", {"settings": voice}, [*say("Hello."), c(type="chunk", data=b64(100)), c(type="odd"), c(type="error", error="bad voice", status_code=400, done=True), server(type="error", error="nameless")]),
        ("cartesia japanese", "cartesia", {"settings": {**voice, "language": "ja"}}, [*say("元気です、はい。"), c(type="chunk", data=b64(100)), c(type="timestamps", word_timestamps={"words": ["元", "気", "で", "す", "、", "は", "い", "。"], "start": [0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7], "end": [0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8]}), c(type="done")]),
        ("cartesia expressive", "cartesia", {"settings": voice, "expressive": True}, [*say("<<happy>> Great! [[laugh]] ", "<<slow: It is four two.>> [[pause 700]] <<loud>> Done.")]),
        ("cartesia refused", "cartesia", {"settings": voice, "refusal": "no route", "stop_frame_timeout": 0.15}, [*say("Hi."), do("wait", secs=0.2)]),
        ("cartesia_http turn", "cartesia_http", {"settings": {**voice, "generation_config": {"volume": 1.5}}, "metrics": True}, [*say("Hello there."), do("head", status=200), do("data", b64=b64(100)), do("data", b64=b64(50)), do("done")]),
        ("cartesia_http error", "cartesia_http", {"settings": voice, "stop_frame_timeout": 0.15}, [*say("Hello."), do("head", status=402), do("data", text="no credits"), do("done"), do("wait", secs=0.2)]),
        ("elevenlabs turn", "elevenlabs", {"settings": voice, "metrics": True}, [
            *say("Hello there. ", "How are you?"), e(audio=b64(480), alignment=al(" Hello th")), e(audio=b64(100), alignment=al("ere. How ")), e(audio=b64(100), normalizedAlignment=al("are you? ")), e(isFinal=True)]),
        ("elevenlabs settings", "elevenlabs", {"settings": {**voice, "model": "eleven_turbo_v2_5", "language": "pt-BR", "stability": 0.5, "similarity_boost": 0.75, "style": 0.0, "use_speaker_boost": True, "speed": 1.1, "apply_text_normalization": "off"}, "options": {"enable_ssml_parsing": True, "enable_logging": False, "url": "wss://eu"}, "rate": 11025}, [*say("Bom dia.")]),
        ("elevenlabs tokens", "elevenlabs", {"settings": voice, "token": True}, [do("llm_start"), do("llm", text="Hi"), do("llm", text=" you."), do("llm_end")]),
        ("elevenlabs interrupted", "elevenlabs", {"settings": voice}, [*say("Hello there."), e(audio=b64(480), alignment=al("Hello ")), INTERRUPT, e(audio=b64(10), alignment=al("there. ")), *say("Again."), e("$c2$", audio=b64(20), alignment=al(" Again. ")), e("$c2$", isFinal=True)]),
        ("elevenlabs settings change", "elevenlabs", {"settings": voice}, [do("llm_start"), do("llm", text="One. "), do("update", delta={"stability": 0.4}), do("llm", text="Two. "), do("update", delta={"voice": "v2"}), do("llm", text="Three. "), do("llm_end")]),
        ("elevenlabs phonemes", "elevenlabs", {"settings": {**voice, "model": "eleven_flash_v2"}, "options": {"enable_ssml_parsing": True}, "words": [["tomato", "/təˈmeɪtoʊ/"], ["New York", "nuː jɔːk"]]}, [*say("A tomato from New York & more.")]),
        ("elevenlabs end", "elevenlabs", {"settings": voice}, [*say("Bye."), e(audio=b64(480), alignment=al("Bye. ")), e(isFinal=True), END]),
        ("elevenlabs refused", "elevenlabs", {"settings": voice, "refusal": "no route", "stop_frame_timeout": 0.15}, [*say("Hi."), do("wait", secs=0.2)]),
        ("elevenlabs_http turn", "elevenlabs_http", {"settings": {**voice, "stability": 0.5}, "metrics": True}, [
            do("llm_start"), do("llm", text="Hello there. "), do("llm", text="How are you?"), do("head", status=200), line(audio_base64=b64(100), alignment=hal("Hello th")), line(audio_base64=b64(60), alignment=hal("ere.", 0.8)), do("data", text="not json\n"), do("done"), do("llm_end"),
            do("head", status=200), line(audio_base64=b64(50), alignment=hal(" How are you?")), do("done"), do("message"), *say("Next.")]),
        ("elevenlabs_http settings", "elevenlabs_http", {"settings": {**voice, "model": "eleven_v3", "language": "ja", "optimize_streaming_latency": 3, "apply_text_normalization": "on"}, "options": {"enable_logging": False, "base_url": "https://eu"}, "rate": 44100}, [*say("はい。"), do("head", status=200), line(audio_base64=b64(50), normalized_alignment=hal("はい。")), do("done")]),
        ("elevenlabs_http expressive", "elevenlabs_http", {"settings": {**voice, "model": "eleven_v3"}, "expressive": True}, [*say("<<sheepish>> Oops, sorry. [[deep breath]] Again."), do("head", status=200), line(audio_base64=b64(50), alignment=hal("[sheepishly] Oops, sorry.")), do("done"),
            do("head", status=200), line(audio_base64=b64(40), alignment=hal("[deep breath] [sheepishly] Again.")), do("done")]),
        ("elevenlabs_http error", "elevenlabs_http", {"settings": voice, "stop_frame_timeout": 0.15}, [*say("Hi."), do("head", status=401), do("data", text='{"detail":"bad key"}'), do("done"), do("wait", secs=0.2)]),
        ("cartesia korean", "cartesia", {"settings": {**voice, "language": "ko-KR"}}, [*say("안녕하세요 GPT 입니다."), c(type="chunk", data=b64(100)), c(type="timestamps", word_timestamps={"words": ["안녕하세요", "GPT", "입니다."], "start": [0.0, 0.5, 0.9], "end": [0.4, 0.8, 1.3]}), c(type="done")]),
        ("cartesia chinese", "cartesia", {"settings": {**voice, "language": "zh"}}, [*say("你好，世界！我是AI。"), c(type="chunk", data=b64(100)), c(type="timestamps", word_timestamps={"words": ["你", "好", "，", "世", "界", "！"], "start": [0, 0.1, 0.2, 0.3, 0.4, 0.5], "end": [0.1, 0.2, 0.3, 0.4, 0.5, 0.6]}),
            c(type="timestamps", word_timestamps={"words": ["我", "是", "AI", "。"], "start": [0.7, 0.8, 0.9, 1.1], "end": [0.8, 0.9, 1.1, 1.2]}), c(type="done")]),
        ("cartesia thai", "cartesia", {"settings": {**voice, "language": "th"}}, [*say("สวัสดี ครับ 42 GPT"), c(type="chunk", data=b64(100)), c(type="timestamps", word_timestamps={"words": ["ส", "วั", "ส", "ดี", " ", "ค", "รั", "บ", " ", "42", " ", "GPT"], "start": [i / 10 for i in range(12)], "end": [(i + 1) / 10 for i in range(12)]}), c(type="done")]),
        ("cartesia dropped in a turn", "cartesia", {"settings": voice}, [do("llm_start"), do("llm", text="One. "), c(type="chunk", data=b64(100)), do("drop"), do("llm", text="Two. "), do("llm_end"), server(type="done", context_id="$c2$")]),
        ("cartesia resampled", "cartesia", {"settings": voice, "sample_rate": 16000, "rate": 24000}, [*say("Hi."), c(type="chunk", data=b64(100)), c(type="done")]),
        ("cartesia emotion of the settings", "cartesia", {"settings": {**voice, "generation_config": {"emotion": "calm", "speed": 1.2}}, "expressive": True}, [*say("Now <<fast: this is quick.>> <<angry>> So."), c(type="done")]),
        ("elevenlabs resampled", "elevenlabs", {"settings": voice, "rate": 11025, "resampled": True}, [*say("Hi there."), e(audio=b64(2000), alignment=al("Hi there. ")), e(audio=b64(2000)), e(isFinal=True)]),
        ("elevenlabs japanese", "elevenlabs", {"settings": {**voice, "language": "ja"}}, [*say("元気です。はい。"), e(audio=b64(100), alignment=al("元気で")), e(audio=b64(100), alignment=al("す。はい。")), e(isFinal=True)]),
        ("elevenlabs alignments", "elevenlabs", {"settings": voice}, [*say("It costs $5 now."), e(audio=b64(100), alignment=al("It costs $5 "), normalizedAlignment=al("It costs five dollars ")), e(audio=b64(100), alignment=al("now. "), normalizedAlignment=al("now. ")), e(audio=b64(10), alignment=None, normalizedAlignment=None), e(isFinal=True)]),
        ("elevenlabs dropped in a turn", "elevenlabs", {"settings": voice}, [do("llm_start"), do("llm", text="One. "), e(audio=b64(100), alignment=al("One. ")), do("drop"), do("llm", text="Two. "), do("llm_end"), e("$c2$", audio=b64(20), alignment=al("Two. ")), e("$c2$", isFinal=True)]),
        ("elevenlabs contexts interleaved", "elevenlabs", {"settings": voice}, [*say("One two."), *say("Three four."), e("$c1$", audio=b64(20), alignment=al("One tw")), e("$c2$", audio=b64(20), alignment=al("Three f")), e("$c1$", audio=b64(20), alignment=al("o. ")), e("$c2$", audio=b64(20), alignment=al("our. ")), e("$c1$", isFinal=True), e("$c2$", isFinal=True)]),
        ("elevenlabs messages it does not know", "elevenlabs", {"settings": voice}, [*say("Hi."), server(audio=b64(10)), server(message="bad", error="quota"), e("gone", audio=b64(10)), e(isFinal=False), e(audio=b64(20), alignment={"chars": [" "], "charStartTimesMs": [0], "charDurationsMs": [100]}), e(isFinal=True)]),
        ("elevenlabs normalization change", "elevenlabs", {"settings": voice}, [do("llm_start"), do("llm", text="One. "), do("update", delta={"apply_text_normalization": "on"}), do("llm", text="Two. "), do("llm_end"), do("update", delta={"model": "eleven_multilingual_v2", "language": "de"}), *say("Drei.")]),
        ("elevenlabs_http model change", "elevenlabs_http", {"settings": {**voice, "model": "eleven_v3"}, "expressive": True}, [do("update", delta={"model": "eleven_flash_v2_5"}), *say("<<happy>> Plain. [[laugh]]"), do("head", status=200), line(audio_base64=b64(50), alignment=hal("Plain.")), do("done")]),
        ("elevenlabs_http resampled", "elevenlabs_http", {"settings": voice, "rate": 11025, "resampled": True}, [*say("Hi."), do("head", status=200), line(audio_base64=b64(2000), alignment=hal("Hi.")), do("done")]),
        ("elevenlabs_http interrupted", "elevenlabs_http", {"settings": voice}, [*say("Hi there.", " Bye."), do("head", status=200), line(audio_base64=b64(100), alignment=hal("Hi th")), INTERRUPT, *say("Again."), do("head", status=200), line(audio_base64=b64(100), alignment=hal("Again.")), do("done")]),
        ("elevenlabs_http split lines", "elevenlabs_http", {"settings": voice}, [*say("Hi."), do("head", status=200), do("data", text=json.dumps({"audio_base64": expand(b64(30))})[:50]), do("data", text=json.dumps({"audio_base64": expand(b64(30))})[50:] + "\n\n" + json.dumps({"alignment": hal("Hi.")})), do("done")]),
        ("openai resampled", "openai", {"rate": 16000, "resampled": True}, [*say("Hello there."), do("head", status=200), do("data", b64=b64(9000)), do("data", b64=b64(3000)), do("done")]),
        ("openai interrupted", "openai", {}, [*say("Hello there. ", "More."), do("head", status=200), do("data", b64=b64(100)), INTERRUPT, *say("Again."), do("head", status=200), do("data", b64=b64(100)), do("done")]),
        ("openai settings change", "openai", {}, [do("update", delta={"voice": "nova", "model": "tts-1-hd"}), *say("Hi."), do("head", status=200), do("data", b64=b64(100)), do("done")]),
        ("openai_realtime odd messages", "openai_realtime", {"settings": {"model": "gpt-realtime-2", "speed": 1.1}, "rate": 16000, "resampled": True}, [
            *say("Hello."), server(type="response.output_audio.delta", response_id="r9", delta=b64(10)), server(type="response.created", response={"id": "r1", "metadata": {"context_id": "$c1$"}}), server(type="response.output_audio.delta", response_id="r1", delta=b64(4000)),
            server(type="response.done", response={"id": "r1", "status": "failed", "status_details": {"error": {"code": "x", "message": "boom"}}}), server(type="response.done", response={"id": "r9"}), do("update", delta={"speed": None}), do("drop"), *say("More.")]),
        ("openai turn", "openai", {"settings": {"instructions": "Be kind.", "speed": 1.2}, "metrics": True}, [*say("Hello there."), do("head", status=200), do("data", b64=b64(11000)), do("data", b64=b64(2000)), do("done")]),
        ("openai unknown voice", "openai", {"settings": {"voice": "bob's"}, "stop_frame_timeout": 0.15}, [*say("Hi."), do("wait", secs=0.2)]),
        ("openai bad request", "openai", {"stop_frame_timeout": 0.15}, [*say("Hi."), do("head", status=400), do("data", text='{"error":{"message":"too long","code":"x"}}'), do("done"), do("wait", secs=0.2)]),
        ("openai_realtime turn", "openai_realtime", {"settings": {"instructions": "Whisper."}, "metrics": True}, [
            *say("Hello there. ", "Bye."), server(type="session.updated"), server(type="response.created", response={"id": "r1", "metadata": {"context_id": "$c1$"}}), server(type="response.output_audio.delta", response_id="r1", delta=b64(480)),
            server(type="response.done", response={"id": "r1", "status": "completed"}), server(type="response.created", response={"id": "r2", "metadata": {"context_id": "$c2$"}}), server(type="response.output_audio.delta", response_id="r2", delta=b64(100)),
            server(type="response.done", response={"id": "r2", "status": "incomplete", "status_details": {"reason": "max_tokens", "n": None}})]),
        ("openai_realtime interrupted", "openai_realtime", {"settings": {"model": "gpt-realtime", "speed": 1.25}}, [
            *say("Hello there. ", "Bye."), server(type="response.created", response={"id": "r1", "metadata": {"context_id": "$c1$"}}), INTERRUPT, server(type="response.created", response={"id": "r2", "metadata": {"context_id": "$c2$"}}),
            server(type="error", error={"code": "response_cancel_not_active", "message": "late"}), server(type="error", error={"message": "odd"}), do("update", delta={"speed": 0.9}), do("update", delta={"model": "gpt-realtime-2"})]),
        ("openai_realtime response named twice", "openai_realtime", {}, [
            *say("Hello there. ", "Bye."), server(type="response.created", response={"id": "r1", "metadata": {"context_id": "$c1$"}}), server(type="response.created", response={"id": "r1", "metadata": {"context_id": "$c2$"}}),
            server(type="response.output_audio.delta", response_id="r1", delta=b64(20)), server(type="response.done", response={"id": "r1", "status": "completed"}), INTERRUPT]),
    ]


async def tables() -> dict:
    """What the providers' functions make of values."""
    languages = {l.value: [language_to_cartesia_language(l), language_to_elevenlabs_language(l)] for l in Language}
    models = [None, "eleven_flash_v2_5", "eleven_turbo_v2_5", "eleven_v3", "eleven_v4", "eleven_multilingual_v2", "eleven_flash_v2", "odd"]
    codes = [[m, l, elevenlabs_language_code(m, l)] for m in models for l in [None, "en", "ja", "hu", "vi", "af", "sw", "xx", "zh", "el"]]
    rates = [[r, output_format_from_sample_rate(r)] for r in (8000, 11025, 16000, 22050, 24000, 32000, 44100, 48000, 96000)]
    words = {
        "Metformin": "/mɛtˈfɔɹmɪn/", "New York": "nuː ˈjɔːk", "York": "jɔːk", "crème": "kʁɛm", "tschüss": "t͡ʃʏs", "vin": "vɛ̃", "day.off": "ˈdeɪ.ɒf", "A&B": "eɪ ænd biː", "oh": "", "g": "ɡ",
        "O'Neil": "oʊˈniːl", "<b>": "biː", "two words": "tuː", "c++": "siː plʌs plʌs", "naïve": "[naɪˈiːv]", "Νίκος": "ˈnikos", "İzmir": "ˈizmiɾ", "ſo": "soʊ",
    }
    texts = [
        "Take metformin, METFORMIN or Metformin-XR.", "New york and York, new  york.", "Une crème, crèmes, day.off! dayoff", "A&B and A&BC; oh, O'Neil's c++ (c++)", "two words <b> naïve. tschüss vin", "g_g g gg G.", "", "NEW YORK-based", "ΝΊΚΟΣ, νίκοσ και Νίκος. İzmir, izmir, So.",
    ]
    said = {}
    for name, cls in (("cartesia", CartesiaTTSService), ("elevenlabs", ElevenLabsTTSService)):
        transform = pronunciation_transform(words, cls.format_pronunciation)
        said[name] = {"formats": [cls.format_pronunciation(w, i) for w, i in words.items()], "texts": [await transform(t, "sentence") for t in texts]}
    cartesia = CartesiaTTSService(api_key="k", settings=CartesiaTTSService.Settings(voice="v"))
    tagged = [
        "<spell>A.", "B.</spell>", "<spell>A</spell>,", "one<break time=\"1s\"/>two", "<emotion value=\"happy\" />", "[laughter]", "a <b> c", "x<spell>y</spell>z", "<volume ratio=\"1.5\" /> loud", "<speed ratio=\"1\"/>fast", "a  b", "<break time=\"1s\"", "é<spell>é</spell>é", "<spelling>x", "a\nb", "a \n<break/> b\t",
    ]
    markers = [CartesiaTTSService.SPELL("ab"), CartesiaTTSService.PAUSE_TAG(1.0), CartesiaTTSService.PAUSE_TAG(0.25), CartesiaTTSService.VOLUME_TAG(1.5), CartesiaTTSService.SPEED_TAG(2)]
    adapters = {}
    for name, cls in (("cartesia", CartesiaExpressionAdapter), ("elevenlabs", ElevenLabsAudioTagExpressionAdapter)):
        adapters[name] = {k: v.value if isinstance(v, Enum) else v for k, v in asdict(cls().capabilities()).items()}
    return {
        "adapters": adapters, "languages": languages, "codes": codes, "rates": rates, "pronunciations": {"words": [[k, v] for k, v in words.items()], "texts": texts, **said},
        "stripped": [[t, cartesia._strip_cartesia_tags(t)] for t in tagged], "markers": markers,
    }


async def main():
    only = sys.argv[1] if len(sys.argv) > 1 else ""
    whole = only.removeprefix("--file=") if only.startswith("--file=") else ""
    if whole:
        only = ""
    # The SDK loads some of itself with its first request, which must not take a step's time.
    await play("openai", {}, say("Warm up."))
    OUT.mkdir(parents=True, exist_ok=True)
    if not only and whole in ("", "tables"):
        (OUT / "tables.json").write_text(json.dumps(await tables(), ensure_ascii=False, separators=(",", ":")) + "\n")
    for file, scenarios in (("service", mock_scenarios()), ("providers", provider_scenarios()), ("random", random_scenarios())):
        if whole and file != whole:
            continue
        recorded = []
        for name, provider, config, steps in scenarios:
            if name.startswith(only):
                recorded.append({"name": name, "provider": provider, "config": config, "steps": await play(provider, config, steps)})
        if only:
            for r in recorded:
                for s in r["steps"]:
                    print({k: v for k, v in s.items() if k not in ("out", "b64")})
                    for l in s["out"]:
                        print("     ", l)
        else:
            text = "[\n" + ",\n".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) for r in recorded) + "\n]\n"
            (OUT / f"{file}.json").write_text(text)
            print(file, len(recorded), len(text))


if __name__ == "__main__":
    asyncio.run(main())
