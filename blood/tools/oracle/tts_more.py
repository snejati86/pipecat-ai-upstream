"""Record what more of upstream's text-to-speech services send and push into testdata/tts_more/, a file to a provider.

Run with upstream installed, and groq, mistralai, camb-sdk, ormsgpack, aiobotocore, google-genai and google-cloud-texttospeech:
python tools/oracle/tts_more.py [provider [scenario]]. The harness and its notation are tts.py's. No network is
used. Google's HTTP service speaks gRPC upstream; its request is recorded as the REST call that Google's own
library makes of it.
"""

import asyncio
import base64
import datetime
import importlib.util
import json
import os
import struct
import sys
from contextlib import asynccontextmanager
from dataclasses import asdict
from enum import Enum
from pathlib import Path

for name in list(os.environ):
    if name.lower().endswith("_proxy") or name.startswith("GOOGLE_"):
        del os.environ[name]

from unittest.mock import MagicMock

# Only Piper's local service needs its library, and only its HTTP service is recorded.
for name in ("piper", "piper.download_voices", "piper_tts", "piper_tts.download_voices"):
    sys.modules.setdefault(name, MagicMock())
# Speechmatics' library is only for its recognition.
for name in ("speechmatics", "speechmatics.rt"):
    sys.modules.setdefault(name, MagicMock())
# So are the two-way streams of SageMaker.
sys.modules["pipecat.services.aws.sagemaker.bidi_client"] = MagicMock()

import aiobotocore.session
import aiohttp
import botocore.auth
import botocore.session
import httpx
import httpx2
import ormsgpack
from botocore.awsrequest import AWSResponse
from google.api_core import exceptions as google_exceptions
from google.cloud import texttospeech_v1
from google.cloud.texttospeech_v1._compat import transcode_request
from google.cloud.texttospeech_v1.services.text_to_speech.transports.rest_base import _BaseTextToSpeechRestTransport

spec = importlib.util.spec_from_file_location("tts", Path(__file__).with_name("tts.py"))
h = importlib.util.module_from_spec(spec)
arguments, sys.argv = sys.argv[1:], sys.argv[:1]
spec.loader.exec_module(h)

import pipecat.services.speechify.tts as speechify
import pipecat.services.speechmatics.tts as speechmatics
import pipecat.services.zoom_ai.tts as zoom
from pipecat.adapters.tts.services.camb_adapter import CambExpressionAdapter
from pipecat.adapters.tts.services.fish_adapter import FishAudioS2ExpressionAdapter
from pipecat.adapters.tts.services.gemini_adapter import Gemini38ExpressionAdapter
from pipecat.adapters.tts.services.minimax_adapter import MiniMaxExpressionAdapter
from pipecat.adapters.tts.services.mistral_adapter import MistralExpressionAdapter
from pipecat.services.asyncai.tts import AsyncAIHttpTTSService, AsyncAITTSService, language_to_async_language
from pipecat.services.bland.tts import BlandHttpTTSService, BlandTTSService
from pipecat.services.camb.tts import CambTTSService, language_to_camb_language
from pipecat.services.fish.tts import FishAudioTTSService
from pipecat.services.google.tts import (
    GeminiTTSService,
    GoogleHttpTTSService,
    language_to_gemini_tts_language,
    language_to_google_tts_language,
)
from pipecat.services.groq.tts import GroqTTSService
from pipecat.services.minimax.tts import MiniMaxHttpTTSService, language_to_minimax_language
from pipecat.services.mistral.tts import MistralTTSService
from pipecat.services.neuphonic.tts import NeuphonicHttpTTSService, NeuphonicTTSService, language_to_neuphonic_lang_code
from pipecat.services.nvidia.sagemaker.tts import NvidiaSageMakerHTTPTTSService
from pipecat.services.piper.tts import PiperHttpTTSService
from pipecat.services.plivo.tts import PlivoHttpTTSService, PlivoTTSService, format_plivo_pronunciation, language_to_plivo_language
from pipecat.services.resembleai.tts import ResembleAITTSService
from pipecat.services.speechify.tts import SpeechifyHttpTTSService, language_to_speechify_language
from pipecat.services.speechmatics.tts import SpeechmaticsTTSService
from pipecat.services.together.tts import TogetherTTSService, language_to_together_language
from pipecat.services.xai.tts import XAIHttpTTSService, XAITTSService, language_to_xai_language
from pipecat.services.xtts.tts import XTTSService, language_to_xtts_language
from pipecat.services.zoom_ai.tts import ZoomAIHttpTTSService
from pipecat.transcriptions.language import Language

OUT = Path(__file__).resolve().parents[2] / "testdata" / "tts_more"
say, server, do, b64, INTERRUPT, END = h.say, h.server, h.do, h.b64, h.INTERRUPT, h.END
speechify.CALLER_HEADERS["Speechify-Caller-Version"] = "0.1.0"
speechmatics.pipecat_version = lambda: "0.1.0"


OVER = object()


class Socket(h.Socket):
    async def send(self, message):
        if isinstance(message, bytes):
            if self.state is not h.State.OPEN:
                raise h.ConnectionClosedError(None, None)
            self.wire.append("binary " + h.canonical(ormsgpack.unpackb(message)))
            return
        await super().send(message)
        if json.loads(message) == {"type": "close"}:
            self.inbox.put_nowait('{"type":"done"}')

    async def close(self, *args, **kwargs):
        await super().close(*args, **kwargs)
        self.inbox.put_nowait(OVER)

    async def __anext__(self):
        # Iterating over a connection ends once the client closes it.
        item = await self.inbox.get() if self.state is h.State.OPEN else OVER
        if item is OVER:
            raise StopAsyncIteration
        self.inbox._queue.appendleft(item)
        return await super().__anext__()

    response = None

    async def recv(self):
        return await self.inbox.get()


h.Socket = Socket

# What an SDK says of itself, which is not what this port says.
OURS = {"host", "content-length", "connection", "accept-encoding", "x-fern-language"}


class World(h.World):
    def request(self, method, url, headers, body):
        kept = {}
        for name, value in headers.items():
            name = name.lower()
            if name == "x-goog-api-client":
                value = "pipecat/0.1.0"
            if name == "user-agent":
                if not value.startswith("pipecat/"):
                    continue
                value = "pipecat/0.1.0"
            if name not in OURS and not name.startswith("x-stainless"):
                kept[name] = value
        self.wire.append(f"http {method} {url} {h.canonical(kept)} {h.canonical(body)}")
        self.call = asyncio.Queue()
        return self.call


h.World = World


class Response(h.Response):
    headers = {}

    async def text(self, errors="strict"):
        self.whole = getattr(self, "whole", None) or (await self.read()).decode(errors=errors)
        return self.whole

    async def json(self):
        return json.loads(await self.text())


class Session:
    closed = False

    def __init__(self, world):
        self.world = world

    @asynccontextmanager
    async def ask(self, method, url, body, headers):
        events = self.world.request(method, url, headers or {}, body)
        head = await events.get()
        if isinstance(head, Exception):
            raise head
        yield Response(head, events)

    def post(self, url, json=None, data=None, headers=None):
        # As aiohttp does for `json=`.
        given = {} if json is None or any(n.lower() == "content-type" for n in headers or {}) else {"Content-Type": "application/json"}
        return self.ask("POST", url, json if data is None else __import__("json").loads(data), {**given, **(headers or {})})

    def get(self, url):
        return self.ask("GET", url, None, {})

    async def close(self):
        pass


def step_error(step):
    kinds = {"payload": aiohttp.ClientPayloadError, "connection": aiohttp.ClientConnectionError, "httpx": httpx.ConnectError, "httpx2": httpx2.ConnectError}
    return kinds.get(step.get("raises"), OSError)(step["message"])


h.step_error = step_error


def client(module, world, kind, **options):
    """An SDK's HTTP client, whose requests the scenario answers."""

    class Body(module.AsyncByteStream):
        def __init__(self, events):
            self.events = events

        async def __aiter__(self):
            while (item := await self.events.get()) is not None:
                if isinstance(item, Exception):
                    raise item
                yield item

    async def handler(request):
        events = world.request("POST", str(request.url), dict(request.headers), json.loads(request.content))
        head = await events.get()
        if isinstance(head, Exception):
            raise head
        return module.Response(head, stream=Body(events), headers={"content-type": kind if head == 200 else "application/json"})

    return module.AsyncClient(transport=module.MockTransport(handler), **options)


class GoogleClient:
    """Google's gRPC client, whose call is recorded as its library's REST transport would make it."""

    def __init__(self, world, host):
        self.world, self.host = world, host

    async def synthesize_speech(self, request):
        options = _BaseTextToSpeechRestTransport._BaseSynthesizeSpeech._get_http_options()
        transcoded, body, _ = transcode_request(http_options=options, request=request)
        body = json.loads(body)
        headers = {"content-type": "application/json", "authorization": "Bearer key"}
        events = self.world.request("POST", f"https://{self.host}{transcoded['uri']}", headers, body)
        response = Response(await events.get(), events)
        if isinstance(response.status, Exception):
            raise response.status
        answer = await response.json()
        if response.status != 200:
            raise google_exceptions.from_http_status(response.status, answer["error"]["message"])
        return texttospeech_v1.SynthesizeSpeechResponse(audio_content=base64.b64decode(answer["audioContent"]))


class SageMaker:
    """The client of SageMaker, whose requests botocore signs and whose refusals it reads."""

    def __init__(self, world):
        self.world = world
        self.runtime = botocore.session.get_session().create_client(
            "sagemaker-runtime", region_name="us-west-2", aws_access_key_id="me", aws_secret_access_key="key")
        self.runtime.meta.events.register("before-send.sagemaker-runtime.*", self.send)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        pass

    def send(self, request, **_):
        """Note the request, and answer it with what there is."""
        self.sent, (status, body) = request, self.answer
        return AWSResponse(request.url, status, {"content-type": "application/json"}, MagicMock(stream=lambda *a, **k: iter([body])))

    async def invoke_endpoint(self, Body, **given):
        given["Body"] = Body
        self.answer = 200, b""
        self.runtime.invoke_endpoint(**given)
        headers = {n: v if isinstance(v, str) else v.decode() for n, v in self.sent.headers.items() if not n.lower().startswith("amz-sdk")}
        events = self.world.request("POST", self.sent.url, headers, json.loads(Body))
        response = Response(await events.get(), events)
        if response.status != 200:
            self.answer = response.status, await response.read()
            self.runtime.invoke_endpoint(**given)
        return {"Body": MagicMock(iter_chunks=lambda chunk_size: response.content.iter_chunked(chunk_size))}


# When the port's clock starts.
botocore.auth.get_current_datetime = lambda: datetime.datetime(1970, 1, 1)

KEY = {"api_key": "key"}
SERVICES = {
    "nvidia": (NvidiaSageMakerHTTPTTSService, {"endpoint_name": "magpie"}, False),
    "fish": (FishAudioTTSService, KEY, False),
    "minimax": (MiniMaxHttpTTSService, {**KEY, "group_id": "g1"}, True),
    "neuphonic": (NeuphonicTTSService, KEY, False),
    "neuphonic_http": (NeuphonicHttpTTSService, KEY, True),
    "asyncai": (AsyncAITTSService, KEY, False),
    "asyncai_http": (AsyncAIHttpTTSService, KEY, True),
    "resembleai": (ResembleAITTSService, KEY, False),
    "speechify": (SpeechifyHttpTTSService, KEY, True),
    "camb": (CambTTSService, KEY, False),
    "xai": (XAITTSService, KEY, False),
    "xai_http": (XAIHttpTTSService, KEY, True),
    "together": (TogetherTTSService, KEY, False),
    "mistral": (MistralTTSService, KEY, False),
    "groq": (GroqTTSService, KEY, False),
    "plivo": (PlivoTTSService, {"auth_id": "me", "auth_token": "key"}, False),
    "plivo_http": (PlivoHttpTTSService, {"auth_id": "me", "auth_token": "key"}, True),
    "bland": (BlandTTSService, KEY, False),
    "bland_http": (BlandHttpTTSService, KEY, True),
    "zoom_ai": (ZoomAIHttpTTSService, KEY, True),
    "piper": (PiperHttpTTSService, {"base_url": "http://piper/"}, True),
    "speechmatics": (SpeechmaticsTTSService, KEY, True),
    "xtts": (XTTSService, {"base_url": "http://xtts"}, True),
    "gemini": (GeminiTTSService, KEY, False),
    "google_http": (GoogleHttpTTSService, {}, False),
}


def make(world, provider, config):
    cls, given, takes_session = SERVICES[provider]
    options = {**given, **config.get("options", {}), "name": "tts"}
    if config.get("token"):
        options["text_aggregation_mode"] = h.TextAggregationMode.TOKEN
    if config.get("sentence"):
        options["text_aggregation_mode"] = h.TextAggregationMode.SENTENCE
    if "stop_frame_timeout" in config:
        options["stop_frame_timeout_s"] = config["stop_frame_timeout"]
    if "sample_rate" in config:
        options["sample_rate"] = config["sample_rate"]
    if takes_session:
        options["aiohttp_session"] = Session(world)
    settings = cls.Settings(**config.get("settings", {}))
    if provider == "nvidia":
        aiobotocore.session.get_session = lambda: MagicMock(create_client=lambda *_, **__: SageMaker(world))
    if provider == "google_http":
        cls._create_client = lambda self, *_: GoogleClient(world, f"{self._location}-texttospeech.googleapis.com" if self._location else "texttospeech.googleapis.com")
    service = cls(settings=settings, **options)
    if provider == "groq":
        inner = service._client
        inner._client = client(httpx, world, "audio/wav", base_url=inner.base_url)
    elif provider == "mistral":
        service._client = h.sys.modules["pipecat.services.mistral.tts"].Mistral(api_key="key", async_client=client(httpx2, world, "text/event-stream"))
    elif provider == "gemini":
        api = service._client._api_client
        api._async_httpx_client = client(httpx2 if isinstance(api._async_httpx_client, httpx2.AsyncClient) else httpx, world, "text/event-stream")
        api._use_aiohttp = lambda: False
    elif provider == "camb":
        setup = service.setup

        async def with_client(given):
            await setup(given)
            service._client._client_wrapper.httpx_client.httpx_client = client(httpx, world, "audio/pcm")

        service.setup = with_client
    return service


h.make = make
frame_of = h.frame_of
# Settings in a dictionary, which upstream reads through `Settings.from_mapping`.
h.frame_of = lambda step: h.F.TTSUpdateSettingsFrame(settings=step["settings"]) if step["do"] == "settings" else frame_of(step)


def reconnects_once(lines):
    """Resemble's service answers a refused key with a new connection, whose reader then finds the old one closed and
    opens yet another. The port opens one."""
    out = []
    for line in lines:
        out.append(line)
        if len(out) >= 4 and out[-1].startswith("connect ") and out[-4:-2] == ["close", line] and out[-2] == "close":
            del out[-2:]
        elif len(out) >= 3 and out[-3] == "close" and line.startswith("connect ") and out[-2] == line:
            out.pop()
    # The first of the two connections may have failed too.
    return [line for i, line in enumerate(out) if not (line.startswith("up ErrorFrame") and line in out[i + 1:])]


# The scenarios.


def line(**message) -> dict:
    return do("data", text=json.dumps(message, ensure_ascii=False) + "\n")


def sse(event=None, **message) -> dict:
    head = f"event: {event}\n" if event else ""
    return do("data", text=f"{head}data: {json.dumps(message, ensure_ascii=False)}\n\n")


def packed(prefix="", **message) -> dict:
    return do("server_binary", prefix=prefix, b64=base64.b64encode(ormsgpack.packb(message)).decode())


def wav(count: int, rate: int = 24000, channels: int = 1) -> str:
    audio = h.tone(count)
    header = b"RIFF" + struct.pack("<I", 36 + len(audio)) + b"WAVEfmt " + struct.pack("<IHHIIHH", 16, 1, channels, rate, rate * channels * 2, channels * 2, 16)
    return base64.b64encode(header + b"data" + struct.pack("<I", len(audio)) + audio).decode()


OK, DONE, WAIT = do("head", status=200), do("done"), do("wait", secs=0.2)
SHORT = {"stop_frame_timeout": 0.15}
TWO = say("Hello there. ", "How are you?")
MARKUP = ["<<happy>> Great! [[laugh]] ", "<<slow: It is four two.>> [[pause 700]] <<loud>> Done. ", "<<fast>> <<angry>> **Now** go. [[deep breath]] [[pause 1500]] Bye."]
AUDIO = do("data", b64=b64(100))


def http_answer(*bodies) -> list:
    return [OK, *bodies, DONE]


def http_basics(provider: str, config: dict, body: list, error: str = '{"error":{"code":"bad","message":"no credits"}}') -> list:
    """What can happen to any service that requests each text."""
    return [
        ("turn", provider, {**config, "metrics": True}, [*say("Hello there."), OK, *body, DONE]),
        ("two texts", provider, config, [*TWO, OK, *body, DONE, OK, *body, DONE, END]),
        ("refused", provider, {**config, **SHORT}, [*say("Hi."), do("head", status=401), do("data", text=error), DONE, WAIT]),
        ("failed", provider, {**config, **SHORT}, [*say("Hi."), do("fail", message="no route"), WAIT]),
        ("failed midway", provider, {**config, **SHORT}, [*say("Hi."), OK, *body, do("fail", message="gone"), WAIT]),
        ("interrupted", provider, config, [*say("Hello there. ", "More."), OK, *body, INTERRUPT, *say("Again."), OK, *body, DONE]),
    ]


def ws_basics(provider: str, config: dict, audio, done: list) -> list:
    """What can happen to any service on a socket. `audio` makes the message for a context."""
    one = audio("$c1$")
    return [
        ("turn", provider, {**config, "metrics": True}, [*TWO, one, one, *done]),
        ("two turns", provider, {**config, **SHORT}, [*say("One."), one, *done, WAIT, do("bot_started"), do("bot_stopped"), *say("Two."), audio("$c2$"), END]),
        ("interrupted", provider, config, [*say("Hello there."), one, INTERRUPT, one, *say("Again."), audio("$c2$")]),
        ("interrupted before audio", provider, config, [*say("Hello there."), INTERRUPT, *say("Again.")]),
        ("dropped in a turn", provider, config, [do("llm_start"), do("llm", text="One. "), one, do("drop"), do("llm", text="Two. "), do("llm_end")]),
        ("refused", provider, {**config, **SHORT, "refusal": "no route"}, [*say("Hi."), WAIT]),
        ("refused with a status", provider, {**config, **SHORT}, [do("refuse", status=401, body="bad key"), do("drop"), *say("Hi."), WAIT]),
        ("nonsense", provider, {**config, "stop_frame_timeout": 0.3}, [*say("Hi."), do("server", text="[]"), do("server", text="{}"), do("server", text="oops"), do("wait", secs=0.5)]),
        ("cancelled", provider, config, [*say("Hi."), one, do("cancel")]),
    ]


def neuphonic() -> list:
    v = {"settings": {"voice": "v1"}}
    audio = lambda c: server(data={"audio": b64(480)})
    got = lambda **m: do("data", text="data: " + json.dumps(m) + "\n\n")
    return [
        *ws_basics("neuphonic", v, audio, []),
        ("settings", "neuphonic", {"settings": {"voice": "v1", "language": "es-MX", "speed": 1.2, "temperature": 0.5, "ipa_key": "k"}, "options": {"url": "wss://x", "encoding": "pcm_mulaw"}, "rate": 16000}, [do("update", delta={"speed": 0.9}), *say("Hola.")]),
        ("keepalive", "neuphonic", v, [*say("Hi."), audio(""), do("wait", secs=10.1), END]),
        ("tokens", "neuphonic", {**v, "token": True}, [do("llm_start"), do("llm", text="Hi"), do("llm", text=" you."), do("llm_end")]),
        *[(f"http {n}", *r) for n, *r in http_basics("neuphonic_http", v, [got(data={"audio": b64(100)}), do("data", text="event: message\n"), got(status_code=200, data={"audio": b64(50)})])],
        ("http settings", "neuphonic_http", {"settings": {"voice": None, "language": "de-DE", "temperature": 0.7, "ipa_key": "k"}, "options": {"url": "https://x/"}}, say("Hallo.")),
        ("http api errors", "neuphonic_http", v, [*say("Hi."), OK, got(errors=["bad voice", None], status_code=400), got(errors="odd"), do("data", text="data: [DONE]\n\ndata:x\ndata: {bad\n\ndata: {\"data\": {\"audio\": null}}\ndata: {}\n"), got(data={"audio": b64(20)}), DONE]),
        ("http split lines", "neuphonic_http", v, [*say("Hi."), OK, do("data", text='data: {"data": {"aud'), do("data", text=f'io": "{b64(20)}"}}}}\nda'), do("data", text=f'ta: {{"data": {{"audio": "{b64(10)}"}}}}'), DONE]),
    ]


def asyncai() -> list:
    v = {"settings": {"voice": "v1"}}
    audio = lambda c: server(context_id=c, audio=b64(480), final=False)
    return [
        *ws_basics("asyncai", v, audio, [server(context_id="$c1$", audio="", final=True)]),
        ("settings", "asyncai", {"settings": {"voice": "v1", "language": "fr-CA", "model": "m"}, "options": {"url": "wss://x", "version": "v2", "container": "wav", "encoding": "pcm_f32le"}, "rate": 16000}, [do("update", delta={"language": "de"}), do("update", delta={"voice": "v1"}), *say("Hallo.")]),
        ("settings between turns", "asyncai", v, [do("update", delta={"voice": "v2"}), *say("Hi.")]),
        ("keepalive", "asyncai", v, [do("wait", secs=10.1), *say("Hi."), audio("$c1$"), END]),
        ("contexts", "asyncai", {**v, **SHORT}, [*say("One."), server(context_id="nobody", audio=b64(10)), server(audio=b64(10)), audio("$c1$"), WAIT, audio("$c1$")]),
        *[(f"http {n}", *r) for n, *r in http_basics("asyncai_http", v, [AUDIO, do("data", b64=b64(50))])],
        ("http settings", "asyncai_http", {"settings": {"voice": "v1", "language": "pt-BR", "model": "m"}, "options": {"url": "https://x", "version": "v2", "container": "wav", "encoding": "pcm_f32le"}, "rate": 16000}, say("Ola.")),
    ]


def fish() -> list:
    v = {"settings": {"voice": "ref"}}
    audio = lambda c: packed(event="audio", audio=h.tone(100), time=1.5)
    return [
        *ws_basics("fish", v, audio, [packed(event="finish", reason="stop")]),
        ("settings", "fish", {"settings": {"voice": "ref", "model": "s1", "language": "en-US", "latency": "normal", "normalize": False, "temperature": 0.7, "top_p": 0.5, "prosody_speed": 1.2, "prosody_volume": -3, "prosody_normalize_loudness": True, "chunk_length": 200, "min_chunk_length": 0, "condition_on_previous_chunks": False}, "options": {"output_format": "wav"}, "rate": 44100}, [do("update", delta={"voice": "other"}), *say("Hi."), do("update", delta={"voice": "third"})]),
        ("errors", "fish", v, [*say("Hi."), packed(event="finish", reason="error"), packed(event="finish"), packed(event="odd"), packed(event="audio", audio=b""), do("server_binary", b64=base64.b64encode(b"\xc1").decode()), audio("")]),
        ("expressive", "fish", {**v, "expressive": True}, say(*MARKUP)),
        ("not expressive", "fish", {"settings": {"voice": "ref", "model": "s1"}, "expressive": True}, say(*MARKUP)),
    ]


def minimax() -> list:
    v = {}
    block = lambda **m: do("data", text="data: " + json.dumps(m) + "\n\n")
    hexed = lambda n: h.tone(n).hex()
    body = [block(data={"audio": hexed(20), "status": 1}, trace_id="t"), block(data={"audio": hexed(10), "status": 1}), block(data={"audio": "", "status": 2}, extra_info={"usage_characters": 9})]
    return [
        *http_basics("minimax", v, body),
        ("settings", "minimax", {"settings": {"model": "speech-02-hd", "voice": "v", "speed": 1.1, "volume": 2.0, "pitch": -2, "emotion": "sad", "text_normalization_mode": "enhanced", "latex_read": True, "language_boost": "auto", "pronunciation_dict": ["omg/oh my god"]}, "options": {"base_url": "https://x", "stream": False}, "rate": 32000}, say("Hi.")),
        ("text normalization", "minimax", {"settings": {"text_normalization": True}}, [*say("Hi."), OK, DONE, do("update", delta={"text_normalization": False}), *say("Two."), OK, DONE, do("update", delta={"text_normalization": True, "text_normalization_mode": "off"}), *say("Three.")]),
        ("odd data", "minimax", {"rate": 16}, [*say("Hi."), OK, do("data", text="x da"), do("data", text="ta: {bad}\ndata: {\"data\": null}\ndata: {\"data\": {}}\ndata: {\"extra_info\": {}, \"data\": {\"audio\": \"0101\"}}\n"),
            do("data", text="data: {\"data\": {\"audio\": \"zz01\"}}\ndata: {\"data\": {\"audio\": \"010\"}}\ndata: {\"data\": {\"audio\": \"" + hexed(20) + "zz" + hexed(16) + "\"}}\ndata: {\"data\": {\"audio\": \"0202\"}}"), DONE]),
        ("expressive", "minimax", {"settings": {"emotion": "sad"}, "expressive": True}, [*say(*MARKUP), *http_answer(*body), *http_answer(*body), *http_answer(*body), *http_answer(*body)]),
        ("not expressive", "minimax", {"settings": {"model": "speech-02-turbo"}, "expressive": True}, say(MARKUP[0])),
    ]


def resembleai() -> list:
    v = {"settings": {"voice": "v1"}}
    m = lambda n, i=0, **k: server(type="audio", request_id=i, audio_content=b64(n), **k)
    end = lambda i=0: server(type="audio_end", request_id=i)
    stamps = {"graph_chars": ["H", "i", "."], "graph_times": [[0.0, 0.1], [0.1, 0.2], [0.2]]}
    return [
        ("turn", "resembleai", {**v, "metrics": True}, [*say("Hi."), m(12000), m(11000, audio_timestamps=stamps), m(1500), end()]),
        ("two sentences", "resembleai", v, [*TWO, m(300), end(), m(400, 1), end(1), END]),
        ("interleaved", "resembleai", v, [*TWO, m(300, 1), m(300), end(1), end()]),
        ("interrupted", "resembleai", v, [*say("Hello there."), m(23000), INTERRUPT, m(100), end(), *say("Again."), m(100, 1), end(1)]),
        ("options", "resembleai", {"settings": {"voice": "v1", "apply_custom_pronunciations": True}, "options": {"url": "wss://x", "precision": None, "output_format": None}, "sample_rate": 16000}, say("Hi.")),
        ("error", "resembleai", v, [*say("Hello."), m(100), server(type="error", request_id=0, error_name="BadVoice", message="no such voice", status_code=400), *say("Again."), m(50, 1), end(1)]),
        ("unauthorized", "resembleai", v, [*say("Hello."), server(type="error", request_id=0, error_name="Auth", message="bad key", status_code=401, success=False), *say("Again.")]),
        ("bare error", "resembleai", v, [*say("Hello."), server(type="error", request_id=0)]),
        ("odd messages", "resembleai", v, [*say("Hello."), do("server", text="oops"), server(type="odd", request_id=0), server(type="audio", request_id=9, audio_content=b64(10)), server(type="audio", request_id=0), server(type="audio", audio_content=""), do("server", text="{}"), end(), end()]),
        ("odd bytes", "resembleai", v, [*say("Hello."), server(type="audio", request_id=0, audio_content=base64.b64encode(b"abc").decode()), end()]),
        ("dropped in a turn", "resembleai", v, [do("llm_start"), do("llm", text="One. "), m(23000), do("drop"), do("llm", text="Two. "), do("llm_end"), m(100, 1), end(1)]),
        ("refused", "resembleai", {**v, "refusal": "no route"}, [*say("Hi.")]),
        ("settings", "resembleai", v, [do("update", delta={"voice": "v2"}), *say("Hi.")]),
    ]


def speechify_() -> list:
    v = {}
    mark = lambda text, start, end, at, **k: {"type": "word", "value": text[start:end], "start": start, "end": end, "start_time": at, "end_time": at + 100, **k}
    hi = "Hello there."
    chunk = lambda n, marks=None: sse("speech.chunk", audio=b64(n), speech_marks=marks)
    body = [chunk(100, [mark(hi, 0, 5, 0)]), chunk(60, [mark(hi, 6, 11, 200), mark(hi, 11, 12, 300)]), sse("speech.done", audio_duration_ms=700)]
    long = "Well-known, isn't it? Yes"
    return [
        *http_basics("speechify", v, body, "bad key"),
        ("settings", "speechify", {"settings": {"voice": "v", "model": "m", "language": "de", "loudness_normalization": True, "text_normalization": False, "safety_identifier": "s", "pronunciations": [{"word": "a", "ipa": "b"}]}, "options": {"base_url": "https://x"}, "rate": 11025, "resampled": True}, [*say("Hallo."), *http_answer(sse("speech.chunk", audio=b64(2000)))]),
        ("two sentences", "speechify", v, [*TWO, *http_answer(*body), *http_answer(chunk(100, [mark("How are you?", 0, 3, 0), mark("How are you?", 4, 7, 100), mark("How are you?", 8, 12, 250)]), sse("speech.done", audio_duration_ms=600))]),
        ("marks", "speechify", v, [*say(long), OK, chunk(100, [mark(long, 0, 4, 0), mark(long, 4, 5, 50), mark(long, 5, 11, 60), {"type": "sentence", "value": "x"}]), chunk(20, [mark(long, 12, 17, 200)]), chunk(20, [{"value": " it? ", "start_time": 300, "end_time": 400}, {"value": " ", "start": 4, "end": 2}, mark(long, 22, 25, 500)]), sse("speech.done"), DONE]),
        ("events", "speechify", v, [*say("Hi."), OK, sse("speech.error", error={"code": "busy", "message": "later"}), sse("speech.error"), do("data", text="event: speech.chunk\r\ndata:{bad\r\n\r\n: note\n\nevent\ndata\n\nid: 1\n\n"), do("data", text=f'event: speech.chunk\ndata: {{"audio":\ndata:  "{b64(10)}"}}\n\n'), do("data", text=f'event: speech.chunk\ndata: {{"audio": "{b64(20)}"}}'), DONE]),
        ("tokens", "speechify", {"token": True}, [do("llm_start"), do("llm", text="Hi"), do("llm", text=" you."), do("llm_end")]),
    ]


def camb() -> list:
    body = [AUDIO, do("data", b64=base64.b64encode(b"abc").decode()), do("data", b64=base64.b64encode(b"defg").decode())]
    basics = http_basics("camb", {}, body)
    return [
        *[r for r in basics if r[0] not in ("refused", "failed")],
        ("refused by the network", "camb", SHORT, [*say("Hi."), do("fail", message="no route"), WAIT]),
        ("settings", "camb", {"settings": {"voice": 5, "model": "mars-pro", "language": "es", "user_instructions": "Be kind."}}, [*say("Hola."), *http_answer(AUDIO)]),
        ("instructions", "camb", {"settings": {"model": "mars-instruct", "user_instructions": "Be kind."}, "sample_rate": 24000}, [*say("Hi."), *http_answer(AUDIO)]),
        ("unknown model", "camb", {"settings": {"model": "mars-9", "language": None}}, [*say("Hi."), *http_answer(AUDIO)]),
        ("long text", "camb", {"token": True}, [do("speak", text="Wörter " * 500)]),
        ("expressive", "camb", {"settings": {"model": "mars-instruct"}, "expressive": True}, [*say(*MARKUP), *http_answer(AUDIO), *http_answer(AUDIO), *http_answer(AUDIO), *http_answer(AUDIO)]),
        ("not expressive", "camb", {"expressive": True}, say(MARKUP[0])),
    ]


def xai() -> list:
    v = {}
    stamps = lambda text, at=0.0: {"graph_chars": list(text), "graph_times": [[round(at + i * 0.1, 2), round(at + i * 0.1 + 0.1, 2)] for i in range(len(text))]}
    delta = lambda n, text=None, at=0.0: server(type="audio.delta", delta=b64(n), **({"audio_timestamps": stamps(text, at)} if text else {}))
    done = server(type="audio.done")
    return [
        *ws_basics("xai", v, lambda c: delta(480, "Hello the"), [delta(20, "re. How are you? ", 0.9), done]),
        ("partial words", "xai", v, [*say("Hello there."), delta(100, "Hel"), delta(100, "lo there.", 0.3), done, *say("Again now."), delta(100, "Again n"), INTERRUPT, *say("Third."), delta(100, "Third. ")]),
        ("settings", "xai", {"settings": {"voice": "ara v", "language": "pt-BR", "speed": 1.1, "optimize_streaming_latency": 2, "text_normalization": False, "with_timestamps": False, "replace": {"a": "b"}}, "options": {"base_url": "wss://x", "codec": "mulaw"}, "rate": 16000, "metrics": True}, [*say("Hi there."), delta(100), done, do("update", delta={"voice": "leo", "replace": None}), *say("Again.")]),
        ("no language", "xai", {"settings": {"language": None, "with_timestamps": None}}, [*say("Hi."), delta(10)]),
        ("errors", "xai", v, [*say("Hi."), server(type="error", message="slow down"), *say("Two."), server(type="error", error={"code": 1}), server(type="error"), server(type="audio.clear"), server(type="session.updated"), server(type="odd")]),
        ("odd timestamps", "xai", v, [*say("Hi you."), server(type="audio.delta", audio_timestamps={"graph_chars": ["a"], "graph_times": []}), server(type="audio.delta", delta=b64(20), audio_timestamps={"graph_chars": ["a", "b"], "graph_times": [[0, 1]]}), server(type="audio.delta", delta="", audio_timestamps=stamps("Hi "))]),
        *[(f"http {n}", *r) for n, *r in http_basics("xai_http", v, [AUDIO, do("data", b64=base64.b64encode(b"abc").decode())])],
        ("http settings", "xai_http", {"settings": {"voice": "ara", "language": "es-MX", "speed": 0.9, "optimize_streaming_latency": 0, "text_normalization": True, "replace": {"a": "b"}}, "options": {"base_url": "https://x", "encoding": "mulaw"}, "rate": 8000}, say("Hola.")),
        ("http no language", "xai_http", {"settings": {"language": None}}, say("Hi.")),
    ]


def together() -> list:
    audio = lambda c="": server(type="conversation.item.audio_output.delta", item_id="i1", delta=b64(480))
    done = server(type="conversation.item.audio_output.done", item_id="i1")
    return [
        *ws_basics("together", {}, audio, [done]),
        ("settings", "together", {"settings": {"model": "a/b c", "voice": "x&y", "language": "zh-HK", "max_partial_length": 0, "extra_params": {"k": 1}}, "options": {"url": "wss://x"}, "sample_rate": 16000}, [do("update", delta={"voice": "z", "language": None, "max_partial_length": None}), *say("Hi.")]),
        ("odd messages", "together", {}, [*say("Hi."), server(type="session.created", session={"id": "s"}), server(type="session.updated", session={"voice": "v"}), server(type="conversation.item.input_text.received", text="Hi."), server(type="odd"), server(type="conversation.item.audio_output.delta"), do("server", text="oops"), audio(), done, done]),
        ("failed", "together", {}, [*say("Hi."), audio(), server(type="conversation.item.tts.failed", error={"message": "no voice", "code": None}), server(type="conversation.item.tts.failed")]),
        ("error", "together", {}, [*say("Hi."), do("server", text=json.dumps({"type": "error", "error": {"message": "bad", "code": "x1"}})), *say("Again."), audio()]),
        ("bare error", "together", {}, [do("server", text='{"type":"error"}')]),
    ]


def mistral() -> list:
    floats = lambda *f: base64.b64encode(struct.pack(f"<{len(f)}f", *f)).decode()
    delta = lambda *f: sse("speech.audio.delta", type="speech.audio.delta", audio_data=floats(*f))
    done = sse("speech.audio.done", type="speech.audio.done", usage={"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3})
    return [
        *http_basics("mistral", {"settings": {"voice": "v1"}}, [delta(0.0, 0.5, -0.5, 1.0, -1.0, 2.0, -2.0, 0.00004), delta(0.1), done]),
        ("settings", "mistral", {"settings": {"voice": "v1", "model": "m", "watermarking": True, "voice_locale": "en-GB"}, "rate": 16000, "resampled": True}, [*say("Hi."), *http_answer(delta(*[0.1] * 1000))]),
        ("no voice", "mistral", {}, say("Hi.")),
        ("unprocessable", "mistral", SHORT, [*say("Hi."), do("head", status=500), do("data", text="oops"), DONE, WAIT]),
        ("expressive", "mistral", {"settings": {"voice": "v1", "model": "voxtral-mini-tts-3-1"}, "expressive": True}, [*say(*MARKUP), *http_answer(delta(0.1)), *http_answer(delta(0.1)), *http_answer(delta(0.1)), *http_answer(delta(0.1))]),
        ("not expressive", "mistral", {"settings": {"voice": "v1"}, "expressive": True}, say(MARKUP[0])),
    ]


def groq() -> list:
    whole = do("data", b64=wav(100))
    return [
        *[r for r in http_basics("groq", {}, [whole]) if r[0] not in ("failed", "failed midway")],
        ("settings", "groq", {"settings": {"voice": "troy", "model": "m", "speed": 1.2, "language": "fr"}, "rate": 16000, "resampled": True}, [*say("Hi."), *http_answer(do("data", b64=wav(500, 48000)))]),
        ("stereo", "groq", {}, [*say("Hi."), *http_answer(do("data", b64=wav(100, 24000, 2)))]),
        ("no voice", "groq", {"settings": {"voice": None}, **SHORT}, [*say("Hi."), WAIT]),
        ("no model", "groq", {"settings": {"model": None}, **SHORT}, [*say("Hi."), WAIT]),
        ("no speed", "groq", {"settings": {"speed": None}, **SHORT}, [*say("Hi."), WAIT]),
        ("not a wave", "groq", SHORT, [*say("Hi."), *http_answer(do("data", text="oops, this is no audio")), WAIT]),
    ]


def plivo() -> list:
    v = {}
    sound = lambda n, c="$c1$": do("server_binary", prefix="$\x00" + c, b64=b64(n))
    c = lambda **m: server(context_id="$c1$", **m)
    stamps = lambda text, at=0: c(type="timestamps", chars=list(text), start_ms=[at + i * 100 for i in range(len(text))], duration_ms=[90] * len(text))
    return [
        *[r for r in ws_basics("plivo", v, lambda c: sound(480, c), [stamps("Hello there. "), stamps("How are you? ", 1400), c(type="done")]) if r[0] != "nonsense"],
        # A third failure in a row ends the service. Upstream then leaves its socket open, and the port does not.
        ("nonsense", "plivo", {**v, "stop_frame_timeout": 0.3}, [*say("Hi."), do("server", text="[]"), do("server", text="oops"), WAIT]),
        ("sentences", "plivo", {"sentence": True}, [*TWO, sound(100), c(type="done"), do("speak", text="Extra."), END]),
        ("settings", "plivo", {"settings": {"voice": "v", "model": "m", "language": "en-CA", "speed": 1.1, "volume": 0.5, "pronunciation_dictionary_id": "d", "seed": 0, "continuation": True, "text_normalization": False}, "options": {"url": "wss://x", "client_ref": "r1"}, "rate": 16000}, say("Hi.")),
        ("settings change", "plivo", v, [do("llm_start"), do("llm", text="One. "), do("update", delta={"voice": "v2"}), do("llm", text="Two. "), do("update", delta={"speed": 1.2}), do("llm_end"), do("update", delta={"voice": "v2"})]),
        ("errors", "plivo", v, [*say("Hi."), server(type="warning", code="W1", message="odd"), server(type="error", code="E1", message="slow", api_id="a1"), server(type="error", context_id="nobody", code="E2", message="gone", api_id="a2"), do("server_binary", prefix="$\x0000000000-0000-4000-8000-000000000000", b64=b64(10)), c(type="odd"), c(type="error", code=7, message=None, api_id="a3"), do("server", text='{"type":"error"}')]),
        *[(f"http {n}", *r) for n, *r in http_basics("plivo_http", v, [AUDIO, do("data", b64=base64.b64encode(b"abc").decode())]) if not n.startswith("failed")],
        ("http failed", "plivo_http", SHORT, [*say("Hi."), do("fail", message="no route", raises="connection"), WAIT]),
        ("http failed midway", "plivo_http", SHORT, [*say("Hi."), OK, AUDIO, do("fail", message="it's gone", raises="payload"), WAIT]),
        ("http settings", "plivo_http", {"settings": {"language": "hi-IN", "speed": 1.1}, "options": {"base_url": "https://x", "client_ref": "r1"}, "rate": 16000}, say("Hi.")),
    ]


def bland() -> list:
    ready = lambda rate=24000: {"greeting": [json.dumps({"type": "ready", "encoding": "pcm_s16le", "sample_rate": rate})], "settings": {"voice": "v1"}}
    c = lambda **m: server(context_id="$c1$", **m)
    sound = lambda c="", n=480: do("server_binary", b64=b64(n))
    return [
        *ws_basics("bland", ready(), sound, [c(type="utterance_end", reason="completed")]),
        ("settings", "bland", {"settings": {"voice": "v", "expressiveness": 0.4, "stability": 0.0, "auto_formatting": False}, "options": {"url": "wss://x"}, "sentence": True, "rate": 8000, "greeting": ready(8000)["greeting"]}, [do("update", delta={"voice": "v2", "stability": None}), *TWO, sound(), c(type="utterance_start"), c(type="utterance_end", reason="failed")]),
        ("another rate", "bland", {**ready(48000), "settings": {}, "rate": 22050, "resampled": True}, [*say("Hi."), sound(n=4000)]),
        ("rejected", "bland", {"greeting": [json.dumps({"type": "error", "code": "bad_voice", "message": "no such voice"})], **SHORT}, [*say("Hi."), WAIT]),
        ("rejected without a reason", "bland", {"greeting": [json.dumps({"type": "error", "n": None})], **SHORT}, []),
        ("another format", "bland", {"greeting": [json.dumps({"type": "ready", "encoding": "mulaw"})], **SHORT}, []),
        ("errors", "bland", ready(), [*say("Hi."), do("server", text="oops"), c(type="error", code="idle_timeout"), *say("Two."), server(type="error", code="busy", message="later", context_id="$c2$"), server(type="error"), server(type="done"), server(type="odd")]),
        *[(f"http {n}", *r) for n, *r in http_basics("bland_http", {}, [AUDIO, do("data", b64=base64.b64encode(b"abc").decode())])],
        ("http settings", "bland_http", {"settings": {"voice": "v", "expressiveness": 0.4, "auto_formatting": True}, "options": {"base_url": "https://x/"}, "rate": 22050, "resampled": True}, [*say("Hi."), *http_answer(do("data", b64=b64(4000)))]),
        *[(f"http error {i}", "bland_http", SHORT, [*say("Hi."), do("head", status=400), do("data", text=text), DONE, WAIT]) for i, text in enumerate(["oops", '{"error":{"message":"only"}}', '{"error":"text"}', "[1]", '{"error":{}}'])],
    ]


def zoom_ai() -> list:
    long = "word " * 801
    return [
        # "ended early" has what aiohttp raises for a response that breaks off.
        *[r for r in http_basics("zoom_ai", {"resampled": True}, [do("data", b64=b64(2000))], '{"reason":"denied","message":"no credits"}') if r[0] != "failed midway"],
        ("settings", "zoom_ai", {"settings": {"voice": "v", "speed": 1.2, "volume": 0.5}, "options": {"base_url": "https://x"}, "rate": 44100}, [*say("Hi."), *http_answer(AUDIO, do("data", b64=base64.b64encode(b"abc").decode()))]),
        ("pieces", "zoom_ai", {"rate": 44100}, [do("speak", text=long.strip()), *http_answer(AUDIO), do("head", status=500), do("data", text=" down "), DONE]),
        ("a piece fails", "zoom_ai", {"rate": 44100}, [do("speak", text=("ab " * 1334).strip()), do("fail", message="no route"), *http_answer(AUDIO)]),
        ("ended early", "zoom_ai", {"rate": 44100}, [*say("Hi."), OK, AUDIO, do("fail", message="cut", raises="payload")]),
        ("odd errors", "zoom_ai", {}, [*say("Hi."), do("head", status=429), do("data", text="[1]"), DONE, *say("Hi."), do("head", status=403), do("data", text='{"message":5}'), DONE]),
    ]


def speechmatics_() -> list:
    busy = [do("head", status=503), DONE]
    odd = do("data", b64=base64.b64encode(b"abc").decode())
    return [
        *http_basics("speechmatics", {}, [AUDIO, odd, odd]),
        ("settings", "speechmatics", {"settings": {"voice": "theo", "max_retries": 2}, "options": {"base_url": "https://x"}, "sample_rate": 24000, **SHORT}, [*say("Hi."), *busy, do("wait", secs=0.3), *busy, WAIT]),
        ("busy", "speechmatics", {**SHORT, "metrics": True}, [*TWO, *busy, do("wait", secs=0.1), do("wait", secs=0.2), *busy, do("wait", secs=0.6), OK, AUDIO, DONE, OK, AUDIO, DONE]),
        ("always busy", "speechmatics", SHORT, [*say("Hi."), *[s for secs in (0.3, 0.6, 1.1, 2.1, 0.3) for s in (*busy, do("wait", secs=secs))], *say("Again."), OK, AUDIO, DONE]),
        ("no limit", "speechmatics", {"settings": {"max_retries": None}, **SHORT}, [*say("Hi."), *[s for secs in (0.3, 0.6, 1.1, 2.1, 4.1, 8.1, 8.1) for s in (*busy, do("wait", secs=secs))], OK, AUDIO, DONE]),
        ("interrupted while it waits", "speechmatics", SHORT, [*say("Hi."), *busy, do("wait", secs=0.1), INTERRUPT, do("wait", secs=0.5), *say("Again."), OK, AUDIO, DONE]),
    ]


def nvidia() -> list:
    v = {}
    basics = http_basics("nvidia", v, [AUDIO, do("data", b64=b64(50))], '{"message":"no such endpoint","code":"ValidationError"}')
    return [
        *[r for r in basics if not r[0].startswith("failed")],
        ("settings", "nvidia", {"settings": {"voice": "v", "language": "es-US"}, "rate": 16000}, [*say(" ¿Qué? "), *http_answer(AUDIO)]),
        ("nothing to say", "nvidia", SHORT, [do("speak", text=" ... "), WAIT]),
        *[(f"refusal {i}", "nvidia", SHORT, [*say("Hi."), do("head", status=400), do("data", text=text), DONE, WAIT]) for i, text in enumerate(['{"__type":"a.b#ModelError","Message":"gone"}', "{}"])],
    ]


def piper() -> list:
    return [
        *http_basics("piper", {"settings": {"voice": "v1"}, "resampled": True}, [do("data", b64=wav(500, 22050)), do("data", b64=b64(50))]),
        ("settings", "piper", {"settings": {"voice": "v1", "speaker_id": 0, "length_scale": 1.1, "noise_scale": 0.5, "noise_w_scale": 0.0}, "options": {"base_url": "http://x"}}, [*say("Hi."), *http_answer(do("data", b64=wav(20)), do("data", b64=base64.b64encode(b"abc").decode()))]),
        ("no voice", "piper", {}, [*say("Hi."), *http_answer(do("data", b64=wav(20)))]),
    ]


def xtts() -> list:
    speakers = {"ann": {"speaker_embedding": [0.5, 1], "gpt_cond_latent": [[0.25]]}, "bob": {"speaker_embedding": [1], "gpt_cond_latent": []}}
    ready = [OK, do("data", text=json.dumps(speakers)), DONE]
    v = {"settings": {"voice": "ann"}, "resampled": True}
    # A failed request raises out of upstream's service, which then loses the frame it was at. The port does not.
    return [
        *[(n, p, c, [*ready, *s]) for n, p, c, s in http_basics("xtts", v, [do("data", b64=b64(2000))]) if not n.startswith("failed")],
        ("settings", "xtts", {"settings": {"voice": "ann", "language": "zh-CN"}}, [*ready, *say("*One*. Two."), *http_answer(do("data", b64=b64(20))), *http_answer(do("data", b64=b64(20))), do("update", delta={"voice": "bob"}), *say("Hi.")]),
        ("no such voice", "xtts", {"settings": {"voice": "eve"}, **SHORT}, [*ready, *say("Hi."), WAIT]),
        ("no speakers", "xtts", {**v, **SHORT}, [do("head", status=500), do("data", text="starting"), DONE, *say("Hi."), WAIT]),
    ]


def gemini() -> list:
    v = {}
    chunk = lambda n: sse(candidates=[{"content": {"role": "model", "parts": [{"inlineData": {"mimeType": "audio/L16;rate=24000", "data": b64(n)}}]}}])
    last = sse(candidates=[{"finishReason": "STOP"}], usageMetadata={"totalTokenCount": 3})
    first = sse(candidates=[{"content": {"parts": [{"text": "x"}, {"inlineData": {"mimeType": "audio/wav", "data": wav(100)}}]}}])
    return [
        *[r for r in http_basics("gemini", v, [first, chunk(12500), chunk(60), last], '{"error":{"code":401,"message":"bad key","status":"UNAUTHENTICATED"}}') if not r[0].startswith("failed")],
        ("settings", "gemini", {"settings": {"voice": "Puck", "model": "gemini-3.1-flash-tts-preview", "language": "es-MX", "prompt": "Be kind."}, "rate": 16000, "resampled": True}, [*say("Hola."), *http_answer(chunk(3000), last)]),
        ("prompt", "gemini", {"settings": {"voice": "Puck", "language": None, "prompt": "Be kind."}}, [*say("Hi."), *http_answer(chunk(10), last)]),
        ("expressive", "gemini", {"settings": {"prompt": "Be kind."}, "expressive": True}, [*say(*MARKUP), *http_answer(chunk(10)), *http_answer(chunk(10)), *http_answer(chunk(10)), *http_answer(chunk(10))]),
        ("not expressive", "gemini", {"settings": {"model": "gemini-3.1-flash-tts-preview"}, "expressive": True}, say(MARKUP[0])),
    ]


def google_http() -> list:
    body = [do("data", text=json.dumps({"audioContent": base64.b64encode(b"\x01" * 44).decode()[:-2] + "=="}))]
    audio = lambda n: do("data", text=json.dumps({"audioContent": wav(n)}))
    plain = {"voice": "en-US-Neural2-A"}
    return [
        *[r for r in http_basics("google_http", {}, [audio(100)], '{"error":{"code":401,"message":"bad key","status":"UNAUTHENTICATED"}}') if r[0] != "failed midway"],
        ("long audio", "google_http", {"rate": 100}, [*say("Hi."), *http_answer(audio(120))]),
        ("no audio", "google_http", SHORT, [*say("Hi."), *http_answer(*body), WAIT]),
        ("speaking rate", "google_http", {"settings": {"speaking_rate": 1.5}, "options": {"location": "eu"}}, [*say("Hi."), *http_answer(audio(10)), do("update", delta={"speaking_rate": 3.0}), *say("Two."), *http_answer(audio(10)), do("update", delta={"speaking_rate": 0.25}), *say("Three.")]),
        ("journey", "google_http", {"settings": {"voice": "en-US-Journey-D", "language": "en-GB"}}, say("Hi & bye.")),
        ("markup", "google_http", {"settings": {**plain, "pitch": "+2st", "rate": "slow", "volume": "loud", "emphasis": "strong", "gender": "female", "google_style": "calm", "speaking_rate": 1.5}}, say("Hi & <bye> \"you\".")),
        ("little markup", "google_http", {"settings": {**plain, "language": "pt"}}, say("Hi.")),
    ]


def verify() -> list:
    """What a second reader of the port tried: hostile answers, nested settings, and requests that end badly."""
    v1 = {"settings": {"voice": "v1"}}
    raw = lambda data: do("data", b64=base64.b64encode(data).decode())
    event = lambda **m: do("data", text="data: " + json.dumps(m) + "\n\n")
    given = lambda **m: do("settings", settings=m)
    floats = lambda *f: base64.b64encode(struct.pack(f"<{len(f)}f", *f)).decode()
    delta = lambda audio: sse("speech.audio.delta", type="speech.audio.delta", audio_data=audio)
    spoken = lambda n, **k: sse("speech.chunk", audio=b64(n), **k)
    r = lambda n, i=0, **k: server(type="audio", request_id=i, audio_content=b64(n), **k)
    over = lambda i=0: server(type="audio_end", request_id=i)
    x = lambda n, chars=None, times=None: server(type="audio.delta", delta=b64(n), **({"audio_timestamps": {"graph_chars": chars, "graph_times": times}} if chars is not None else {}))
    bad_auth = server(type="error", request_id=0, error_name="Auth", message="bad key", status_code=403)
    waved = base64.b64decode(wav(100))
    streamed = waved[:40] + b"\xff\xff\xff\xff" + waved[44:]
    unsized = waved[:4] + b"\xff\xff\xff\xff" + waved[8:40] + b"\xff\xff\xff\xff" + waved[44:]
    noted = b"RIFF" + struct.pack("<I", 48 + 200) + waved[8:36] + b"LIST" + struct.pack("<I", 4) + b"note" + waved[36:]
    out = [
        ("minimax nested voice", "minimax", {"settings": {"speed": 1.5, "volume": 2.0, "emotion": "sad"}}, [given(voice_setting={"speed": 0.8}), *say("Hi."), OK, DONE, given(voice_setting={"vol": 3, "emotion": "happy"}, speed=1.1), *say("Two."), OK, DONE, given(voice_setting="odd"), *say("Three.")]),
        ("fish nested prosody", "fish", {"settings": {"voice": "ref"}}, [given(prosody={"speed": 1.0}), given(prosody={"speed": 1.3, "normalize_loudness": True}), given(prosody={"speed": 1.3}), given(prosody="odd"), given(prosody={"speed": 0.5}, prosody_speed=1.3), given(odd=1), *say("Hi.")]),
        ("fish odd messages", "fish", {"settings": {"voice": "ref"}}, [*say("Hi."), do("server_binary", b64=base64.b64encode(ormsgpack.packb([1])).decode()), do("server_binary", b64=""), packed(event="audio"), packed(event="audio", audio=h.tone(5)), do("server_binary", b64=base64.b64encode(b"\xdd\xff\xff\xff\xff").decode()), WAIT]),
        ("resemble forbidden", "resembleai", v1, [*say("Hello."), r(23000), bad_auth, *say("Again."), r(60, 1), over(1), do("drop"), *say("More."), r(80, 2), over(2)]),
        ("resemble forbidden and refused", "resembleai", {**v1, "stop_frame_timeout": 0.3}, [*say("Hello."), do("refuse", status=503, body="busy"), bad_auth, do("wait", secs=0.3), *say("Again.")]),
        ("resemble odd times", "resembleai", v1, [*say("Hi."), r(22100, audio_timestamps={"graph_chars": ["H", "i"], "graph_times": [[0.0, 0.1], None]}), r(30, audio_timestamps={"graph_chars": ["."], "graph_times": []}), over(), over()]),
        ("resemble odd ids", "resembleai", v1, [*say("Hi."), server(type="audio", request_id=0.0, audio_content=b64(22100)), server(type="audio_end", request_id="0"), server(type="audio_end", request_id=-1), server(type="audio_end", request_id=1e30), over()]),
        ("resemble bad base64", "resembleai", v1, [*say("Hi."), server(type="audio", request_id=0, audio_content="abc"), WAIT]),
        ("mistral bad base64", "mistral", {**v1, **SHORT}, [*say("Hi."), OK, delta(floats(0.5)), delta("abc"), delta(floats(0.25)), DONE, WAIT]),
        ("mistral no number", "mistral", {**v1, **SHORT}, [*say("Hi."), OK, delta(floats(0.5)), delta(floats(0.1, float("nan"))), delta(floats(0.25)), DONE, WAIT]),
        ("mistral infinity", "mistral", {**v1, **SHORT}, [*say("Hi."), OK, delta(floats(float("-inf"))), delta(floats(0.25)), DONE, WAIT]),
        ("mistral part of a sample", "mistral", {**v1, **SHORT}, [*say("Hi."), OK, delta(base64.b64encode(b"abcdef").decode()), delta(floats(0.25)), DONE, WAIT]),
        ("mistral no audio", "mistral", {**v1, **SHORT}, [*say("Hi."), OK, delta(""), delta(floats(0.25)), DONE, WAIT]),
        ("groq streamed file", "groq", {}, [*say("Hi."), *http_answer(raw(streamed)), *say("Yo."), *http_answer(raw(unsized))]),
        ("groq short file", "groq", SHORT, [*say("Hi."), *http_answer(raw(waved[:150])), WAIT, *say("No."), *http_answer(raw(noted)), *say("Ok."), *http_answer(raw(waved[:44])), WAIT]),
        ("groq nothing", "groq", SHORT, [*say("Hi."), OK, DONE, WAIT]),
        ("speechify bad base64", "speechify", SHORT, [*say("Hello there."), OK, spoken(20, speech_marks=[{"type": "word", "start": 0, "end": 5, "start_time": 0, "end_time": 100}]), sse("speech.chunk", audio="abc"), spoken(10), sse("speech.done", audio_duration_ms=700), DONE, *say("More now."), OK, spoken(30, speech_marks=[{"start": 0, "end": 4, "start_time": 0, "end_time": 90}]), DONE, WAIT]),
        ("speechify odd marks", "speechify", {}, [*say("One two\x1cthree. Four."), OK, spoken(20, speech_marks=[{"start": 0.0, "end": 3.0, "start_time": 0.5, "end_time": 100}, {"start": 4, "end": 7, "start_time": 100, "end_time": 200}, {"start": 8, "end": 99, "value": "three.", "start_time": 200}]), DONE]),
        ("camb created", "camb", {}, [*say("Hi."), do("head", status=201), AUDIO, DONE]),
        ("asyncai settings in a turn", "asyncai", v1, [do("llm_start"), do("llm", text="One. "), do("update", delta={"voice": "v2"}), do("llm", text="Two. "), do("llm_end")]),
        ("asyncai end in a turn", "asyncai", v1, [do("llm_start"), do("llm", text="One. "), do("llm_end"), server(context_id="$c1$", audio=b64(48)), do("cancel")]),
        ("asyncai bad message in a context", "asyncai", v1, [*say("Hi."), server(context_id="$c1$", audio=b64(48)), do("server", text="oops"), *say("Yo.")]),
        ("asyncai lost and refused", "asyncai", v1, [*say("Hi."), server(context_id="$c1$", audio=b64(48)), do("refuse", status=503, body="busy"), do("drop"), do("wait", secs=1.2)]),
        ("fish lost and refused", "fish", {"settings": {"voice": "ref"}}, [*say("Hi."), do("refuse", status=503, body="busy"), do("drop"), do("wait", secs=1.2)]),
        ("asyncai odd messages", "asyncai", {**v1, **SHORT}, [*say("Hi."), server(context_id="$c1$", audio="abc"), WAIT]),
        ("asyncai final word", "asyncai", v1, [*say("Hi."), server(context_id="$c1$", audio=b64(5), final=1), server(context_id="$c1$", audio=b64(7), final=None), server(context_id=5, audio=b64(7))]),
        ("asyncai http wav", "asyncai_http", v1, [*say("Hi."), OK, DONE, *say("Yo."), OK, raw(b"abc"), DONE]),
        ("neuphonic invalid text", "neuphonic_http", v1, [*say("Hi."), OK, raw(b'data: {"data": {"audio": "' + b64(6).encode() + b'\xff"}}\n'), event(data={"audio": b64(20)}), event(data=[]), do("data", text="data: 5\n\n"), event(data={"audio": b64(9)}), DONE]),
        ("xai odd times", "xai", {}, [*say("Hi you."), x(30, ["H", "i", " "], [[0, 0.1], [0.1, 0.2], [0.2, 0.3]]), x(30, ["", "y", "o"], [[0.3, 0.3], [0.3, 0.4], [0.4, 0.5]]), server(type="audio.done")]),
        ("xai bad base64", "xai", SHORT, [*say("Hi you."), server(type="audio.delta", delta="abc"), WAIT]),
        ("together bad base64", "together", SHORT, [*say("Hi you."), server(type="conversation.item.audio_output.delta", delta="abc"), WAIT]),
        ("plivo odd binaries", "plivo", {}, [*say("Hi you."), do("server_binary", b64=""), do("server_binary", b64=base64.b64encode(b"$").decode()), do("server_binary", b64=base64.b64encode(b"$\x00abc").decode()), WAIT]),
        ("plivo odd times", "plivo", SHORT, [*say("Hi you."), server(type="timestamps", context_id="$c1$", chars=["H", "i", "\x1c", "y"], start_ms=[0, 5, 6, 7], duration_ms=[5, 5, 5, 5]), WAIT]),
        ("google no pace", "google_http", {"settings": {"speaking_rate": 1.5}}, [do("update", delta={"speaking_rate": None}), *say("Hi."), OK, do("data", text=json.dumps({"audioContent": wav(3)})), DONE, do("update", delta={"speaking_rate": 0.1, "voice": "en-US-Journey-D"}), *say("Two.")]),
        ("gemini odd parts", "gemini", {}, [*say("Hi."), OK, sse(candidates=[]), sse(candidates=[{"content": {"parts": None}}]), sse(candidates=[{"content": {"parts": [{"inlineData": {"data": b64(9)}}, {"inlineData": {"data": base64.b64encode(b"abc").decode()}}]}}]), DONE]),
        ("piper cut header", "piper", {**v1}, [*say("Hi."), *http_answer(raw(waved[:20]), raw(waved[20:])), *say("Yo."), *http_answer(raw(waved[:45]), raw(waved[45:]))]),
        ("bland in a turn", "bland", {"greeting": [json.dumps({"type": "ready", "encoding": "pcm_s16le", "sample_rate": 24000})], **v1}, [do("llm_start"), do("llm", text="One. "), do("update", delta={"voice": "v2"}), do("llm", text="Two. "), do("llm_end"), do("server_binary", b64=b64(11)), do("server_binary", b64=base64.b64encode(b"abc").decode()), server(type="utterance_end", context_id="$c1$")]),
        ("xtts odd speakers", "xtts", {**v1, **SHORT}, [OK, do("data", text="[]"), DONE, *say("Hi."), WAIT]),
    ]
    return out


SCENARIOS = {
    "fish": fish, "minimax": minimax, "neuphonic": neuphonic, "asyncai": asyncai, "resembleai": resembleai, "speechify": speechify_, "camb": camb, "xai": xai,
    "together": together, "mistral": mistral, "groq": groq, "plivo": plivo, "bland": bland, "zoom_ai": zoom_ai, "piper": piper, "speechmatics": speechmatics_, "nvidia": nvidia, "xtts": xtts, "gemini": gemini,
    "google_http": google_http, "verify": verify,
}


def tables() -> dict:
    """What the providers' functions make of values."""
    maps = {
        "asyncai": language_to_async_language, "camb": language_to_camb_language, "gemini": language_to_gemini_tts_language, "google": language_to_google_tts_language,
        "minimax": language_to_minimax_language, "neuphonic": language_to_neuphonic_lang_code, "plivo": language_to_plivo_language, "speechify": language_to_speechify_language,
        "together": language_to_together_language, "xai": language_to_xai_language, "xtts": language_to_xtts_language,
    }
    adapters = {
        "camb": CambExpressionAdapter, "fish": FishAudioS2ExpressionAdapter, "gemini": Gemini38ExpressionAdapter, "minimax": MiniMaxExpressionAdapter,
        "mistral": MistralExpressionAdapter,
    }
    values = [None, True, False, 0, 1, 127, 128, 255, 256, 65535, 65536, 2**32 - 1, 2**32, 2**63, -1, -32, -33, -128, -129, -32768, -32769, -(2**31), -(2**31) - 1, 0.5, 1.0, -2.25, "", "a" * 31, "é" * 16, "b" * 255, "c" * 256, [], [1, "x"], list(range(16)), {}, {"a": {"b": [None]}}, {str(i): i for i in range(16)}]
    deliveries = [[], ["slow"], ["fast"], ["happy"], ["happy", "slow"], ["emphasis"], ["angry", "fast", "emphasis"]]
    said = {}
    for name, cls in adapters.items():
        a = cls()
        said[name] = {
            "capabilities": {k: v.value if isinstance(v, Enum) else v for k, v in asdict(a.capabilities()).items()},
            "texts": [a.format_text("Hello", d, p) for d in deliveries for p in deliveries],
            "ends": [a.format_end(d) for d in deliveries], "settings": [a.request_settings(d) for d in deliveries],
            "sounds": [a.format_sound(s) for s in ("laugh", "clear throat")], "pauses": [a.format_pause(ms) for ms in (100, 250, 999, 1000, 1500, 99990)],
        }
    words = [["Metformin", "/mɛtˈfɔɹmɪn/"], ["New York", "nuː ˈjɔːk"], ["oh", ""], ["g", "g"], ["naïve", "[naɪˈiːv]"]]
    # A start, something repeated, and an end.
    texts = [["short", "", 0, ""], ["", "word ", 1000, ""], ["", "x", 4001, ""], ["", "x", 4000, ""], ["a", " ", 4005, "b"], [" ", "y", 4005, ""], ["", "é", 4001, ""], ["", "ab  c", 1700, ""]]
    return {
        # What stays the same is null.
        "codes": [l.value for l in Language], "languages": {name: [None if f(l) == l.value else f(l) for l in Language] for name, f in maps.items()}, "adapters": said, "deliveries": deliveries,
        "msgpack": [[v, base64.b64encode(ormsgpack.packb(v)).decode()] for v in values], "plivo_ipa": [[w, i, format_plivo_pronunciation(w, i)] for w, i in words],
        "zoom_pieces": [[*t, [len(p) for p in zoom._split_text(t[0] + t[1] * t[2] + t[3])]] for t in texts],
    }


async def main():
    only, scenario = [*arguments, "", ""][:2]
    # The SDKs load some of themselves with their first request, which must not take a step's time.
    for provider in ("groq", "mistral", "gemini", "camb"):
        await h.play(provider, {"settings": {"voice": 1 if provider == "camb" else "v"}}, [*say("Warm up."), do("wait", secs=0.5)])
    OUT.mkdir(parents=True, exist_ok=True)
    if only in ("", "tables"):
        (OUT / "tables.json").write_text(json.dumps(tables(), ensure_ascii=False, separators=(",", ":")) + "\n")
    for file, scenarios in SCENARIOS.items():
        if only not in ("", file):
            continue
        recorded = []
        for name, provider, config, steps in scenarios():
            if scenario in ("", name):
                played = [{"do": "update", "delta": s["settings"], "out": s["out"]} if s["do"] == "settings" else s for s in await h.play(provider, config, steps)]
                if provider == "resembleai":
                    played = [{**s, "out": reconnects_once(s["out"])} for s in played]
                recorded.append({"name": name, "provider": provider, "config": config, "steps": played})
        if scenario:
            for r in recorded:
                for s in r["steps"]:
                    print({k: v for k, v in s.items() if k not in ("out", "b64")})
                    print(*("      " + l for l in s["out"]), sep="\n")
        else:
            text = "[\n" + ",\n".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) for r in recorded) + "\n]\n"
            (OUT / f"{file}.json").write_text(text)
            print(file, len(recorded), len(text), flush=True)


asyncio.run(main())
