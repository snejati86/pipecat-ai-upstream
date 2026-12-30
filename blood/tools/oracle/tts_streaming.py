"""Record what more of upstream's text-to-speech services send, push and compute into testdata/tts_streaming/.

Run with upstream installed: python tools/oracle/tts_streaming.py [scenario-name-prefix | --file=NAME]
The scenarios, their steps and their notation are those of tts.py, which this builds on. More steps:
`binary` is a binary message from the server, `flush_pipeline` a probe of a pipeline flush, and `refuse` may
give the `refused` answer of a server that turns the handshake down over HTTP. A config may have such a
`refused` answer from the start, and a `greeting`: the steps of a server that speaks first.

Times are read from the scenario's clock. The version of upstream in requests is written as this port's.
"""

import asyncio
import base64
import json
import os
import re
import sys
from pathlib import Path
from types import SimpleNamespace

RIME_API = os.environ.get("RIME_API")
if RIME_API:
    # The package `rime-api`, which upstream's extra installs.
    sys.path.append(RIME_API)

from dataclasses import asdict
from enum import Enum

import tts
from tts import DOWN, END, INTERRUPT, b64, canonical, do, expand, say, server
from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosedError, InvalidStatus
from websockets.http11 import Response as HttpResponse
from websockets.protocol import State

import pipecat.frames.frames as F
from pipecat import version
from pipecat.adapters.tts.services.gradium_adapter import GradiumExpressionAdapter
from pipecat.adapters.tts.services.inworld_adapter import InworldExpressionAdapter, InworldFlashExpressionAdapter
from pipecat.adapters.tts.services.soniox_adapter import SonioxExpressionAdapter
from pipecat.services.assemblyai import tts as assemblyai_module
from pipecat.services.assemblyai.tts import AssemblyAITTSService
from pipecat.services.deepgram.flux import tts as flux_module
from pipecat.services.deepgram.flux import tts_base as flux_base
from pipecat.services.deepgram.flux.tts import DeepgramFluxHttpTTSService, DeepgramFluxTTSService
from pipecat.services.deepgram.tts import DeepgramHttpTTSService, DeepgramTTSService, format_deepgram_pronunciation
from pipecat.services.elevenlabs.dialogue.tts import ElevenLabsDialogueTTSService
from pipecat.services.gradium.tts import GradiumMultiSpeakerTTSService, GradiumTTSService
from pipecat.services.inworld.tts import InworldHttpTTSService, InworldTTSService, format_inworld_pronunciation, language_to_inworld_language
from pipecat.services.rime import tts as rime_module
from pipecat.services.rime import tts_v1 as rime_v1_module
from pipecat.services.rime.tts import RimeHttpTTSService, RimeNonJsonTTSService, RimeTTSService
from pipecat.services.rime.tts_v1 import RimeV1TTSService
from pipecat.services.sarvam.tts import SarvamHttpTTSService, SarvamTTSService, get_speakers_for_model, language_to_sarvam_language
from pipecat.services.smallest.tts import SmallestTTSService, language_to_smallest_tts_language
from pipecat.services.soniox.tts import SonioxTTSService, language_to_soniox_tts_language
from pipecat.services.tts_service import TextAggregationMode
from pipecat.transcriptions.language import Language

OUT = Path(__file__).resolve().parents[2] / "testdata" / "tts_streaming"


class Clock(tts.Clock):
    current = None

    def __init__(self):
        super().__init__()
        Clock.current = self


def monotonic() -> float:
    return Clock.current.now / 1e9


tts.Clock = Clock
flux_base.monotonic = monotonic
# Its clock on the wall, which starts at zero.
assemblyai_module.time = SimpleNamespace(time=lambda: monotonic() - 1)


class Wire(list):
    """What was sent, without the version of upstream or Python."""

    def append(self, line):
        super().append(re.sub(r" Python/[\d.]+", "", line.replace(f"/{version()}", "/0.1.0").replace(f'"{version()}"', '"0.1.0"')))


class Socket(tts.Socket):
    def __init__(self, wire, world, subprotocol=None):
        super().__init__(wire, world)
        self.response = None
        self.subprotocol = subprotocol

    async def send(self, message):
        if self.state is not State.OPEN:
            raise ConnectionClosedError(None, None)
        if isinstance(message, bytes):
            return self.wire.append("binary " + base64.b64encode(message).decode())
        try:
            self.wire.append("text " + canonical(json.loads(message)))
        except json.JSONDecodeError:
            self.wire.append("text " + canonical("not JSON: " + message))

    async def recv(self):
        return await self.__anext__()


class World(tts.World):
    greeting = ()

    def __init__(self):
        super().__init__()
        self.wire = Wire()

    async def connect(self, uri, **kwargs):
        headers = {k.lower(): v for k, v in dict(kwargs.get("additional_headers") or {}).items()}
        if kwargs.get("user_agent_header"):
            headers["user-agent"] = kwargs["user_agent_header"]
        protocols = kwargs.get("subprotocols")
        self.wire.append(f"connect {uri} {canonical(headers)}" + (f" protocol={protocols[0]}" if protocols else ""))
        # A handshake takes a moment, in which the service gets on with other things.
        await asyncio.sleep(0.005)
        if self.refused:
            r = self.refused
            raise InvalidStatus(HttpResponse(r["status"], "", Headers(r.get("headers", {})), r.get("body", "").encode()))
        if self.refusal is not None:
            raise ConnectionRefusedError(self.refusal)
        self.socket = Socket(self.wire, self, protocols[0] if protocols else None)
        for step in self.greeting:
            self.socket.inbox.put_nowait(received(step))
        return self.socket

    def request(self, method, url, headers, body):
        kept = {k.lower(): v for k, v in headers.items() if k.lower() not in ("host", "content-length", "connection", "accept-encoding")}
        self.wire.append(f"http {method} {url} {canonical(kept)} {canonical(body)}")
        self.call = asyncio.Queue()
        return self.call


def received(step: dict):
    return base64.b64decode(expand(step["b64"])) if step["do"] == "binary" else expand(step["text"])


class Response(tts.Response):
    async def json(self):
        return json.loads(await self.text())


class Session(tts.Session):
    def post(self, url, json=None, headers=None, params=None):
        if isinstance(params, list):
            params, pairs = None, params
            url += "?" + "&".join(f"{k}={v}" for k, v in pairs)
        return super().post(url, json=json, headers=headers, params=params)


tts.Response = Response


def make(world: World, provider: str, config: dict):
    world.refused = config.get("refused")
    world.greeting = config.get("greeting", ())
    settings, options = dict(config.get("settings", {})), dict(config.get("options", {}))
    common = {"name": "tts"}
    if "token" in config:
        common["text_aggregation_mode"] = TextAggregationMode.TOKEN if config["token"] else TextAggregationMode.SENTENCE
    names = {"stop_frame_timeout": "stop_frame_timeout_s", "sample_rate": "sample_rate", "max_consecutive_zero_audio_contexts": "max_consecutive_zero_audio_contexts"}
    common |= {theirs: config[ours] for ours, theirs in names.items() if ours in config}
    if "words" in config:
        common["text_transforms"] = [("*", PROVIDERS[provider].pronunciation_transform_ipa(dict(config["words"])))]
    if provider.endswith("_http"):
        common["aiohttp_session"] = Session(world)
    kind = PROVIDERS[provider]
    if settings or provider not in WITHOUT_SETTINGS:
        if settings.get("number_pronunciation_language") in set(Language):
            settings["number_pronunciation_language"] = Language(settings["number_pronunciation_language"])
        common["settings"] = kind.Settings(**settings)
    service = kind(api_key="key", **options, **common)
    if config.get("markup"):
        # The same as in oracle_tests.blood.
        async def markup(text, text_type):
            return service.INLINE_SPEED(service.PRONOUNCE(text, "tomato", "t1xmYtX"), 0.5)

        async def more(text, text_type):
            return service.INLINE_SPEED(text, 2.0)

        service.add_text_transformer(markup)
        service.add_text_transformer(more)
    return service


tts.make = make

PROVIDERS = {
    "deepgram": DeepgramTTSService, "deepgram_http": DeepgramHttpTTSService,
    "deepgram_flux": DeepgramFluxTTSService, "deepgram_flux_http": DeepgramFluxHttpTTSService,
    "sarvam": SarvamTTSService, "sarvam_http": SarvamHttpTTSService, "smallest": SmallestTTSService, "soniox": SonioxTTSService,
    "elevenlabs_dialogue": ElevenLabsDialogueTTSService, "gradium": GradiumTTSService, "gradium_multi": GradiumMultiSpeakerTTSService,
    "inworld": InworldTTSService, "inworld_http": InworldHttpTTSService,
    "rime": RimeTTSService, "rime_http": RimeHttpTTSService, "rime_non_json": RimeNonJsonTTSService, "rime_v1": RimeV1TTSService,
    "assemblyai": AssemblyAITTSService,
}
WITHOUT_SETTINGS: set[str] = set()


# What upstream does that the port deliberately does not; STATUS.md gives the reasons.
UNLIKE = {
    # Saying goodbye on a connection that is already gone fails, and is reported on top of its loss.
    "deepgram": 'up ErrorFrame "tts error: no close frame received or sent" unknown',
    "rime": 'up ErrorFrame "Error disconnecting: no close frame received or sent" unknown',
}


async def play(provider: str, config: dict, steps: list) -> list:
    tts.World = World
    log = await tts.play(provider, config, steps)
    for step in log:
        step["out"] = [line for line in step["out"] if line != UNLIKE.get(provider)]
    return log




def frame_of(step: dict, plain=tts.frame_of):
    if step["do"] == "flush_pipeline":
        return F.PipelineFlushFrame(flush_id=step["n"])
    return plain(step)


tts.frame_of = frame_of


def binary(data) -> dict:
    return do("binary", b64=data if isinstance(data, str) else base64.b64encode(data).decode())


def refused(status: int, headers: dict | None = None, body: str = "") -> dict:
    return {"status": status, "headers": headers or {}, "body": body}


TOKENS = [do("llm_start"), do("llm", text="Hi"), do("llm", text=" you."), do("llm_end")]
QUIET = 0.15
"""A short time after which a context is over, for scenarios in which nothing ends it."""


def deepgram_scenarios() -> list:
    flushed, meta = server(type="Flushed", sequence_id=0), server(type="SpeechMetadata", speech_id="s", audio_duration_ms=10)
    heard = lambda ms, text: server(type="SpeechInterrupted", audio_played_ms=ms, text_spoken=text)
    flux = "deepgram_flux"
    audio = binary(b64(12000))
    return [
        ("deepgram turn", "deepgram", {"metrics": True}, [*say("Hello there. ", "How are you?"), binary(b64(480)), server(type="Metadata", request_id="r"), binary(b64(100)), flushed, *say("Next."), binary(b64(50)), flushed]),
        ("deepgram settings", "deepgram", {"settings": {"voice": "aura-2-luna-en", "speed": 1.2}, "options": {"base_url": "wss://eu", "encoding": "mulaw", "mip_opt_out": True}, "rate": 8000}, [*say("Hello.")]),
        ("deepgram tokens", "deepgram", {"token": True, "metrics": True}, [*TOKENS, binary(b64(50)), flushed]),
        ("deepgram interrupted", "deepgram", {"metrics": True}, [*say("Hello there."), binary(b64(480)), INTERRUPT, server(type="Cleared", sequence_id=0), binary(b64(10)), *say("Again."), binary(b64(100)), flushed]),
        ("deepgram settings change", "deepgram", {}, [do("update", delta={"voice": "aura-2-luna-en"}), do("update", delta={"voice": "aura-2-luna-en"}), do("update", delta={"speed": 0.9}), *say("Hi."), flushed]),
        ("deepgram odd messages", "deepgram", {}, [*say("Hi."), server(type="Warning", warn_msg="slow"), server(type="Odd"), do("server", text="no json"), binary(b64(20)), flushed]),
        ("deepgram list for a message", "deepgram", {}, [*say("Hi."), do("server", text="[1]")]),
        ("deepgram dropped in a turn", "deepgram", {}, [do("llm_start"), do("llm", text="One. "), binary(b64(100)), do("drop"), do("llm", text="Two. "), do("llm_end"), binary(b64(20)), flushed]),
        ("deepgram refused", "deepgram", {"refusal": "no route", "stop_frame_timeout": QUIET}, [*say("Hi."), do("wait", secs=0.2)]),
        ("deepgram refused with a reason", "deepgram", {"refused": refused(400, {"dg-error": "'speed' must be within documented range."})}, []),
        ("deepgram bad key", "deepgram", {"refused": refused(401)}, [*say("Hi.")]),
        ("deepgram server error", "deepgram", {"refused": refused(503)}, []),
        ("deepgram end", "deepgram", {}, [*say("Bye."), binary(b64(20)), flushed, END]),
        ("deepgram pronunciations", "deepgram", {"words": [["tomato", "/təˈmeɪtoʊ/"]]}, [*say("A tomato.")]),
        ("deepgram_http turn", "deepgram_http", {"settings": {"speed": 0.8}, "options": {"mip_opt_out": False}, "metrics": True}, [*say("Hello there."), do("head", status=200), do("data", b64=b64(100)), do("data", b64=base64.b64encode(b"\1\2\3").decode()), do("data", b64=base64.b64encode(b"\4").decode()), do("done")]),
        ("deepgram_http error", "deepgram_http", {"stop_frame_timeout": QUIET, "metrics": True}, [*say("Hello."), do("head", status=402), do("data", text="no credits"), do("done"), do("wait", secs=0.2)]),
        ("deepgram_http failure", "deepgram_http", {"stop_frame_timeout": QUIET}, [*say("Hello."), do("fail", message="gone"), do("wait", secs=0.2)]),
        ("deepgram_http voice change", "deepgram_http", {"metrics": True}, [do("update", delta={"voice": "aura-2-luna-en"}), *say("Hello."), do("head", status=200), do("data", b64=b64(10)), do("done")]),
        ("flux turn", flux, {"metrics": True}, [server(type="Connected", request_id="r", model_name="m"), *TOKENS, server(type="SpeechStarted"), binary(b64(480)), flushed, binary(b64(100)), meta, server(type="SessionMetadata"), *TOKENS, binary(b64(50)), meta]),
        ("flux sentences", flux, {"token": False, "metrics": True}, [*say("Hello there. ", "How are you?"), binary(b64(480)), meta]),
        ("flux settings", flux, {"settings": {"voice": "flux-anjali-hi", "speed": 1.2, "expressivity": 0.5, "normalize_volume": True}, "options": {"url": "wss://eu/v2/speak", "mip_opt_out": True, "tag": ["a b", "c&d"]}, "rate": 16000}, [*TOKENS]),
        ("flux interrupted", flux, {"metrics": True}, [*TOKENS, audio, do("tick", secs=0.2), INTERRUPT, binary(b64(10)), heard(180, "Hi "), *TOKENS, audio, do("tick", secs=0.1), INTERRUPT, heard(100, " ")]),
        ("flux interrupted twice before an answer", flux, {}, [*TOKENS, audio, do("tick", secs=0.2), INTERRUPT, *TOKENS, audio, do("tick", secs=0.1), INTERRUPT, server(type="Warning", code="INTERRUPT_IN_PROGRESS"), heard(300, "Hi")]),
        ("flux interrupted once more", flux, {}, [*TOKENS, audio, do("tick", secs=0.2), INTERRUPT, INTERRUPT, server(type="Warning", code="NO_ACTIVE_SPEECH", description="none"), server(type="Warning", code="OTHER")]),
        ("flux interrupted after the last audio", flux, {}, [*TOKENS, audio, meta, do("tick", secs=0.2), INTERRUPT, heard(200, "Hi")]),
        ("flux interrupted once all has played", flux, {}, [*TOKENS, audio, meta, do("tick", secs=0.6), INTERRUPT]),
        ("flux text that may not be interrupted", flux, {}, [do("speak", text="Legal text.", uninterruptible=True), audio, meta, do("tick", secs=0.1), INTERRUPT]),
        ("flux interrupted outside the conversation", flux, {}, [do("speak", text="Let me check.", append=False), audio, do("tick", secs=0.2), INTERRUPT, heard(180, "Let ")]),
        ("flux interrupted before audio", flux, {}, [*TOKENS, INTERRUPT, server(type="Warning", code="NO_AUDIO_GENERATED")]),
        ("flux flush answered", flux, {}, [*TOKENS, audio, do("tick", secs=0.2), INTERRUPT, do("flush_pipeline", n=1), heard(180, "Hi "), do("flush_pipeline", n=2)]),
        ("flux flush ignored", flux, {}, [*TOKENS, audio, do("tick", secs=0.2), INTERRUPT, do("flush_pipeline", n=1), server(type="Warning", code="NO_ACTIVE_SPEECH")]),
        ("flux flush never answered", flux, {}, [*TOKENS, audio, do("tick", secs=0.2), INTERRUPT, do("flush_pipeline", n=1), do("wait", secs=0.3), do("wait", secs=0.3), heard(180, "Hi ")]),
        ("flux flush after two interruptions", flux, {}, [*TOKENS, audio, do("tick", secs=0.2), INTERRUPT, do("flush_pipeline", n=1), *TOKENS, audio, do("tick", secs=0.1), INTERRUPT, do("flush_pipeline", n=2), heard(180, "Hi "), heard(300, "Hi")]),
        ("flux flush and a new connection", flux, {}, [*TOKENS, audio, do("tick", secs=0.2), INTERRUPT, do("flush_pipeline", n=1), server(type="Connected")]),
        ("flux settings change", flux, {"metrics": True}, [do("update", delta={"speed": 1.3}), server(type="ConfigureSuccess", applied={"speed": 1.3}), do("update", delta={"speed": None}), do("update", delta={"voice": "flux-b-en"}), *TOKENS, do("update", delta={"speed": 0.9, "expressivity": 1.0}), server(type="ConfigureFailure", code="BAD", field="speed", value=9.5, description="too fast"), server(type="ConfigureFailure")]),
        ("flux errors", flux, {}, [*TOKENS, server(type="Error", code="INTERNAL", description="boom"), server(type="Error"), do("server", text="no json"), server(type="Odd")]),
        ("flux dropped in a turn", flux, {}, [do("llm_start"), do("llm", text="One. "), audio, do("drop"), do("llm", text="Two. "), do("llm_end"), binary(b64(20)), meta]),
        ("flux refused", flux, {"refusal": "no route", "stop_frame_timeout": QUIET}, [*TOKENS, do("wait", secs=0.2)]),
        ("flux bad key", flux, {"refused": refused(401, {"dg-error": "Invalid credentials."})}, []),
        ("flux end", flux, {}, [*TOKENS, binary(b64(20)), meta, END]),
        ("flux_http turn", "deepgram_flux_http", {"settings": {"voice": "flux-anjali-hi", "speed": 0.8, "expressivity": 0.3, "normalize_volume": False}, "options": {"mip_opt_out": True, "tag": ["a", "b"]}, "metrics": True}, [*say("Hello there."), do("head", status=200), do("data", b64=b64(100)), do("done")]),
        ("flux_http error", "deepgram_flux_http", {"stop_frame_timeout": QUIET}, [*say("Hello."), do("head", status=400), do("data", text="bad voice"), do("done"), do("wait", secs=0.2)]),
        *[(f"{kind} two requests in a turn", provider, {"metrics": True}, [do("llm_start"), do("llm", text="One. Two."), do("head", status=200), do("data", b64=b64(10)), do("done"), do("llm_end"), do("tick", secs=0.2), do("head", status=200), do("data", b64=b64(12)), do("done")]) for kind, provider in (("http", "deepgram_http"), ("flux_http", "deepgram_flux_http"))],
        ("flux_http voice change", "deepgram_flux_http", {"metrics": True}, [do("update", delta={"voice": "flux-b-en"}), *say("Hello."), do("head", status=200), do("data", b64=b64(10)), do("done")]),
    ]


def data(message: dict | str) -> dict:
    return do("data", text=message if isinstance(message, str) else json.dumps(message))


def sarvam_scenarios() -> list:
    audio = lambda n=480: server(type="audio", data={"audio": b64(n), "content_type": "audio/wav"})
    final = server(type="event", data={"event_type": "final"})
    update = lambda **delta: do("update", delta=delta)
    v3 = {"model": "bulbul:v3"}
    http, short = "sarvam_http", {"stop_frame_timeout": QUIET}
    answer = [do("head", status=200), data({"audios": [b64(100)], "request_id": "r"}), do("done")]
    quiet = do("wait", secs=0.2)
    return [
        ("sarvam turn", "sarvam", {"metrics": True}, [*say("Hello there. ", "How are you?"), audio(), audio(100), final, *say("Next."), audio(50), final]),
        ("sarvam v2", "sarvam", {"settings": {"model": "bulbul:v2", "pitch": 0.3, "loudness": 1.5, "pace": 0.1, "temperature": 0.9, "enable_preprocessing": True, "language": "hi"}}, [*say("Hi.")]),
        ("sarvam v3", "sarvam", {"settings": {**v3, "pitch": 0.3, "loudness": 1.5, "pace": 2.5, "temperature": 0.9, "language": "or", "min_buffer_size": 30, "max_chunk_length": 200, "dict_id": "p_1"}, "sample_rate": 8000}, [*say("Hi.")]),
        ("sarvam v3 voice without a model", "sarvam", {"settings": {"voice": "priya"}}, []),
        ("sarvam v3 voice with a model", "sarvam", {"settings": {"model": "bulbul:v4-flash", "voice": "priya"}}, []),
        ("sarvam other voice without a model", "sarvam", {"settings": {"voice": "ritu_hi_edtech"}}, []),
        ("sarvam settings change", "sarvam", {}, [update(voice="priya"), update(temperature=0.9), update(dict_id="p_5"), update(language="ta-IN"), *say("Hi."), audio(20), final]),
        ("sarvam model change", "sarvam", {"settings": v3}, [update(model="bulbul:v4-flash", pitch=0.3), update(model="bulbul:v3", voice="priya"), update(model="bulbul:v9"), update(model="bulbul:v9", pace=1.1), update(model="bulbul:v2")]),
        ("sarvam settings by the names of its api", "sarvam", {"settings": v3}, [do("update", delta={"speaker": "priya"}, mapping=True), do("update", delta={"voice_id": "ritu"}, mapping=True), do("update", delta={"target_language_code": "hi-IN"}, mapping=True)]),
        ("sarvam interrupted", "sarvam", {"metrics": True}, [*say("Hello there."), audio(), INTERRUPT, *say("Again."), audio(20), final]),
        ("sarvam error", "sarvam", {**short, "metrics": True}, [*say("Hello."), server(type="error", data={"message": "bad text", "request_id": "req-a"}), quiet, *say("More."), server(type="error", data={"message": "bad text"}), quiet]),
        ("sarvam odd messages", "sarvam", short, [*say("Hi."), server(type="event", data={"event_type": "start"}), server(type="odd"), audio(20), do("server", text="no json"), quiet]),
        ("sarvam message with no data", "sarvam", short, [*say("Hi."), server(type="audio"), quiet]),
        ("sarvam refused", "sarvam", {"refusal": "no route", **short}, [*say("Hi."), quiet]),
        ("sarvam end", "sarvam", {}, [*say("Bye."), audio(20), final, END]),
        ("sarvam_http turn", http, {"metrics": True}, [*say("Hello there."), *answer]),
        ("sarvam_http settings", http, {"settings": {"pitch": 0.3, "loudness": 1.5, "temperature": 0.9, "dict_id": "p_5", "language": "hi"}, "options": {"base_url": "https://eu"}}, [*say("Hello there."), *answer]),
        ("sarvam_http v2", http, {"settings": {"model": "bulbul:v2"}, "metrics": True}, [*say("Hi."), do("head", status=200), data({"audios": [base64.b64encode(b"RIFF" + bytes(40) + b"\1\2\3\4").decode()]}), do("done")]),
        ("sarvam_http v3 voice without a model", http, {"settings": {"voice": "priya"}}, [*say("Hi."), *answer]),
        ("sarvam_http model change", http, {"settings": v3}, [update(model="bulbul:v4-flash", pitch=0.3), *say("Hi."), *answer, update(model="bulbul:v9"), do("update", delta={"speaker": "priya"}, mapping=True), *say("Yo."), *answer]),
        ("sarvam_http error", http, {**short, "metrics": True}, [*say("Hi."), do("head", status=400), data("bad voice"), do("done"), quiet]),
        ("sarvam_http no audio", http, {**short, "metrics": True}, [*say("Hi."), do("head", status=200), data({"audios": []}), do("done"), quiet]),
        ("sarvam_http no json", http, short, [*say("Hi."), do("head", status=200), data("oops"), do("done"), quiet]),
        ("sarvam_http failure", http, short, [*say("Hi."), do("fail", message="gone"), quiet]),
    ]


def smallest_scenarios() -> list:
    name, quiet = "smallest", do("wait", secs=0.2)
    audio = lambda n=480: server(status="chunk", data={"audio": b64(n)})
    word = lambda r, text, start, end: server(request_id=r, status="word_timestamp", data={"id": 0, "word": text, "start": start, "end": end})
    complete = server(status="complete")
    config = {"stop_frame_timeout": QUIET}
    full = {"model": "lightning_v3.1", "language": "hi-IN", "speed": 1.2, "math_notation": True, "content_filter": "flag", "date_format": "MM/DD/YYYY", "number_pronunciation_language": "hi-IN", "complete_backoff_ms": 500, "pronunciation_dicts": ["d1", "d2"]}
    return [
        ("smallest turn", name, {**config, "metrics": True}, [*say("Hi there. ", "Bye."), audio(), word("a", "Hi", 0.0, 0.4), word("a", "there.", 0.4, 0.9), word("b", "Bye.", 0.1, 0.5), complete, quiet, *say("Fresh."), audio(20), word("c", "Fresh.", 0.0, 0.3), complete, quiet]),
        ("smallest three requests", name, config, [*say("One. ", "Two. ", "Three."), audio(), word("a", "One.", 0.0, 1.0), word("b", "Two.", 0.0, 2.0), word("c", "Three.", 0.5, 1.0), quiet]),
        ("smallest words with no time", name, config, [*say("One two."), audio(), word("a", "One", None, 0.3), word("a", None, 0.1, 0.4), word(None, "two.", 0.2, None), quiet]),
        ("smallest settings", name, {"settings": full, "options": {"max_buffer_delay_ms": 1500, "base_url": "wss://eu/"}, "rate": 16000}, [*say("Hi.")]),
        ("smallest other settings", name, {"settings": {"voice": "v", "language": "auto", "number_pronunciation_language": "auto"}}, [*say("Hi.")]),
        ("smallest without words", name, {**config, "options": {"word_timestamps": False}}, [*say("Hello there."), audio(20), complete, quiet]),
        ("smallest settings change", name, {}, [do("update", delta={"voice": "v2", "speed": 0.9}), *say("Hi.")]),
        ("smallest interrupted", name, {**config, "metrics": True}, [*say("Hello there."), audio(), INTERRUPT, *say("Again."), audio(20), quiet]),
        ("smallest error", name, {**config, "metrics": True}, [*say("Hi."), server(status="error", error="bad text"), server(status="error", code=3), quiet]),
        ("smallest odd messages", name, config, [*say("Hi."), server(status="odd"), server(request_id="r"), audio(20), do("server", text="no json"), quiet]),
        ("smallest refused", name, {**config, "refusal": "no route"}, [*say("Hi."), quiet]),
        ("smallest end", name, config, [*say("Bye."), audio(20), END]),
    ]


def soniox_scenarios() -> list:
    name = "soniox"

    def times(text: str, start: float = 0.0, ctx: str = "$c1$", **more) -> dict:
        return server(stream_id=ctx, timestamps={"characters": list(text), "character_start_times_seconds": [round(start + i * 0.1, 1) for i in range(len(text))]}, **more)

    audio = lambda n=240, ctx="$c1$": server(stream_id=ctx, audio=b64(n))
    over = lambda ctx="$c1$": server(stream_id=ctx, terminated=True)
    spoken = lambda text, ctx="$c1$": [audio(ctx=ctx), times(text + " ", ctx=ctx), over(ctx)]
    update = lambda **delta: do("update", delta=delta)
    pending = [do("llm_start"), do("llm", text="Hi"), do("llm", text=" there")]
    missing = server(stream_id="$c1$", error_code=400, error_type="invalid_stream_state", error_message="Stream not found.")
    return [
        ("soniox turn", name, {"metrics": True}, [*say("Hi world. ", "Bye."), audio(), times("Hi world. Bye. "), over(), *say("Next."), *spoken("Next.", "$c2$")]),
        ("soniox settings", name, {"settings": {"model": "tts-rt-v1", "voice": "Emma", "language": "nb-NO", "speed": 1.2, "reduce_silence": True, "client_reference_id": "me"}, "options": {"url": "wss://eu", "audio_format": "mp3"}}, [*say("Hi.")]),
        ("soniox no language", name, {"settings": {"language": None}, "rate": 16000}, [*say("Hi.")]),
        ("soniox tags", name, {}, [do("speak", text="7. [neutral][long pause] Hi"), *spoken("7. [neutral][long pause] Hi"), do("speak", text="*Really* good"), *spoken("*Really* good", "$c2$")]),
        ("soniox words over messages", name, {}, [*say("Hello you"), audio(), times("Hel"), times("lo you", 0.3), over()]),
        ("soniox two streams at once", name, {}, [do("speak", text="Hello"), do("speak", text="world"), audio(), audio(ctx="$c2$"), times("Hel"), times("wor", 1.0, "$c2$"), times("lo ", 0.3), times("ld ", 1.3, "$c2$"), over(), over("$c2$")]),
        ("soniox times that do not match", name, {}, [*say("Hi there"), audio(), server(stream_id="$c1$", timestamps={"characters": ["H", "i"], "character_start_times_seconds": [0.0]}), times(" there ", 0.2), over()]),
        ("soniox japanese", name, {"settings": {"language": "ja"}}, [do("speak", text="こんにちは、私はAIです。"), *spoken("こんにちは、私はAIです。")]),
        ("soniox chinese", name, {"settings": {"language": "zh"}}, [do("speak", text="你好，世界。"), *spoken("你好，世界。")]),
        ("soniox settings change", name, {"token": True}, [*pending, update(voice="Emma"), do("llm", text=" Bye."), do("llm_end"), *spoken("Hi there"), *spoken(" Bye.", "$c2$")]),
        ("soniox settings change by sentence", name, {}, [*pending, update(speed=1.2), update(speed=1.2), do("llm", text=" Bye."), do("llm_end"), *spoken("Hi there"), *spoken(" Bye.", "$c2$")]),
        ("soniox settings change between turns", name, {}, [update(voice="Emma"), *say("Hi.")]),
        ("soniox settings change before text", name, {}, [do("llm_start"), update(voice="Emma"), do("llm", text="Hi."), do("llm_end")]),
        ("soniox turn without text", name, {}, [do("llm_start"), do("llm_end")]),
        ("soniox interrupted", name, {"metrics": True}, [do("llm_start"), do("llm", text="Hello. "), audio(), times("Hel"), INTERRUPT, audio(), over(), missing, *say("Again."), *spoken("Again.", "$c2$")]),
        ("soniox errors", name, {}, [server(error_code=402, error_type="organization_balance_exhausted"), server(error_code=401, error_type="unauthorized"), server(error_code="oops"), missing]),
        ("soniox error in a turn", name, {}, [*say("Hello."), audio(), server(stream_id="$c1$", error_code=500, error_type="internal", error_message="boom"), *say("Again."), *spoken("Again.", "$c2$")]),
        ("soniox odd messages", name, {}, [*say("Hi."), do("server", text="no json"), server(odd=1), audio(ctx="other"), over("other"), *spoken("Hi.")]),
        ("soniox dropped in a turn", name, {}, [do("llm_start"), do("llm", text="One. "), audio(), do("drop"), do("llm", text="Two. "), do("llm_end"), *spoken("Two.")]),
        ("soniox refused", name, {"refusal": "no route", "stop_frame_timeout": QUIET}, [*say("Hi."), do("wait", secs=0.2)]),
        ("soniox end", name, {}, [*say("Bye."), *spoken("Bye."), END]),
        ("soniox expression", name, {"expressive": True}, [*say("<<sympathetic>> I'm sorry. [[sigh]] Your code is <<slow: A B 7>>.", " <<neutral>> Anything ^^else^^? [[pause: 500ms]] [[pause: 2s]] Bye.")]),
        ("soniox expression per response", name, {"expressive": True}, [*say("<<calm>> One."), *spoken("[calm] One. [neutral]"), *say("Two.")]),
    ]


def inworld_scenarios() -> list:
    name, http, quiet = "inworld", "inworld_http", do("wait", secs=0.2)
    r = lambda ctx="$c1$", **result: server(result={"contextId": ctx, **result})
    al = lambda words, starts, ends: {"wordAlignment": {"words": words, "wordStartTimeSeconds": starts, "wordEndTimeSeconds": ends}}
    audio = lambda n=480, ctx="$c1$", **info: r(ctx, audioChunk={"audioContent": b64(n), **info})
    info = lambda *a, ctx="$c1$": r(ctx, audioChunk={"timestampInfo": al(*a)})
    flushed, closed = lambda ctx="$c1$": r(ctx, flushCompleted={}), lambda ctx="$c1$": r(ctx, contextClosed={})
    update = lambda **delta: do("update", delta=delta)
    line = lambda result, end="\n": data(json.dumps({"result": result}) + end)
    ok, done = do("head", status=200), do("done")
    # The id of the connection takes the first place among the ids, `c1`.
    c1, c2, c3 = "$c2$", "$c3$", "$c4$"
    full = {"model": "inworld-tts-1.5-max", "voice": "v", "language": "pt", "speaking_rate": 1.2, "temperature": 0.7, "delivery_mode": "CREATIVE"}
    everything = {"auto_mode": False, "apply_text_normalization": "OFF", "timestamp_transport_strategy": "SYNC", "max_buffer_delay_ms": 500, "buffer_char_threshold": 100, "encoding": "LINEAR16"}
    begun = [do("llm_start"), do("llm", text="Hello there. "), do("llm", text="How are")]
    pair = [do("llm_start"), do("llm", text="<<sympathetic>> I'm sorry. [[sigh]] Your code is <<slow: A B 7>>."), do("llm", text=" <<neutral>> Anything ^^else^^?"), do("llm_end")]
    return [
        ("inworld turn", name, {"metrics": True}, [*say("Hello there. ", "How are you?"), r(c1, contextCreated={}), audio(ctx=c1, timestampInfo=al(["Hello", " there", "."], [0.0, 0.3, 0.6], [0.3, 0.6, 0.7])), info(["How", "are"], [0.8, 1.0], [0.9, 1.1], ctx=c1), flushed(c1), info(["you?"], [0.1], [0.4], ctx=c1), closed(c1), *say("Next."), audio(50, c2), closed(c2)]),
        ("inworld tokens", name, {"token": True}, [*TOKENS, audio(ctx=c1), flushed(c1), closed(c1)]),
        ("inworld tokens with a threshold", name, {"token": True, "options": {"buffer_char_threshold": 400}}, [*TOKENS]),
        ("inworld tokens of an older model", name, {"token": True, "settings": {"model": "inworld-tts-1.5-max"}}, [*TOKENS]),
        ("inworld tokens without auto mode", name, {"token": True, "options": {"auto_mode": False}}, [*TOKENS]),
        ("inworld settings", name, {"settings": full, "options": everything, "rate": 16000}, [*say("Bom dia.")]),
        ("inworld no transport strategy", name, {"options": {"timestamp_transport_strategy": None}}, [*say("Hi.")]),
        ("inworld turn without text", name, {}, [do("llm_start"), do("llm_end")]),
        ("inworld interrupted", name, {}, [*begun, audio(ctx=c1), INTERRUPT, r(c1, status={"code": 5, "message": "Context not found"}), *say("Again."), audio(ctx=c2, timestampInfo=al(["Again."], [0.0], [0.3])), closed(c2)]),
        ("inworld interrupted after the text", name, {}, [*say("Hello there. How are you? "), INTERRUPT]),
        ("inworld interrupted with words", name, {}, [*say("Hello there."), audio(ctx=c1, timestampInfo=al(["Hello"], [0.0], [0.3])), INTERRUPT]),
        ("inworld cancel", name, {}, [*begun, do("cancel")]),
        ("inworld settings change", name, {}, [*begun, update(voice="v2"), do("llm", text=" you?"), do("llm_end"), do("update", delta={"voiceId": "v3", "modelId": "inworld-tts-2-flash"}, mapping=True)]),
        ("inworld errors", name, {}, [*say("Hi."), r(None, status={"code": 3, "message": "context_id is required"}), r(c1, status={"code": 9, "message": "No open context"}), r(c1, status={"code": 13, "message": "boom"}), r(c1, status={"code": 13}), server(error={"message": "bad"}), server(error="worse"), r(c1, status={"code": 0})]),
        ("inworld odd messages", name, {}, [*say("Hi."), do("server", text="no json"), server(odd=1), audio(20, None), server(result={"context_id": c1, "audioChunk": {"audioContent": b64(30)}}), info(["a"], [0.1, 0.2], [0.3], ctx=c1), closed(c1)]),
        ("inworld pause", name, {}, [do("speak", text='there <break time="500ms"/> friend'), audio(ctx=c1, timestampInfo=al(["there", ' <break time="500ms"/> ', "friend"], [0.1, 0.4, 0.9], [0.3, 0.9, 1.2])), closed(c1)]),
        ("inworld wav header", name, {}, [*say("Hi."), r(c1, audioChunk={"audioContent": base64.b64encode(b"RIFF" + bytes(40) + b"\1\2\3\4").decode()}), closed(c1)]),
        ("inworld dropped in a turn", name, {}, [do("llm_start"), do("llm", text="One. "), audio(ctx=c1), do("drop"), do("llm", text="Two. "), do("llm_end")]),
        ("inworld refused", name, {"refusal": "no route", "stop_frame_timeout": QUIET}, [*say("Hi."), quiet]),
        ("inworld end", name, {}, [*say("Bye."), audio(20, c1), closed(c1), END]),
        ("inworld not in the conversation", name, {}, [do("speak", text="Aside.", append=False), audio(ctx=c1), closed(c1)]),
        ("inworld expression", name, {"expressive": True}, pair),
        ("inworld flash expression", name, {"expressive": True, "settings": {"model": "inworld-tts-2-flash"}}, pair),
        ("inworld pronunciations", name, {"words": [["tomato", "/təˈmeɪtoʊ/"], ["New York", "nuː ˈjɔːk"]]}, [*say("A tomato in New York.")]),
        ("inworld_http turn", http, {"metrics": True}, [*say("Hello there."), ok, line({"audioContent": b64(100)}), line({"timestampInfo": al(["Hello", " there", "."], [0.0, 0.3, 0.6], [0.3, 0.6, 0.7])}, ""), data("\n\nno json\n"), done]),
        ("inworld_http two sentences", http, {}, [*say("One. ", "Two."), ok, line({"audioContent": b64(100), "timestampInfo": al(["One."], [0.0], [0.5])}), done, ok, line({"audioContent": b64(100), "timestampInfo": al(["Two."], [0.1], [0.5])}), done, do("wait", secs=0.2), *say("Three."), ok, line({"timestampInfo": al(["Three."], [0.1], [0.5]), "audioContent": b64(20)}), done]),
        ("inworld_http without words", http, {}, [*say("Hello there."), ok, line({"audioContent": b64(100)}), done]),
        ("inworld_http settings", http, {"settings": {**full, "instruction": "softly", "enhance_generation": True}, "options": {"timestamp_transport_strategy": None}, "rate": 16000}, [*say("Bom dia.")]),
        ("inworld_http whole", http, {"options": {"streaming": False}, "metrics": True, "rate": 8000}, [*say("Hello there."), ok, data({"audioContent": base64.b64encode(b"RIFF" + bytes(40) + bytes(range(1, 9)) * 1250).decode(), "timestampInfo": al(["Hello", "there."], [0.0, 0.3], [0.3, 0.6])}), done]),
        ("inworld_http whole without audio", http, {"options": {"streaming": False}, "stop_frame_timeout": QUIET}, [*say("Hello there."), ok, data({"odd": 1}), done, quiet]),
        *[(f"inworld_http whole {n}", http, {"options": {"streaming": False}, "metrics": True}, [*say("Hi."), ok, data(body), done]) for n, body in (("no json", "no json"), ("bad base64", {"audioContent": "AAA"}))],
        ("inworld_http bad base64", http, {"metrics": True}, [*say("Hi."), ok, line({"audioContent": b64(10)}), line({"audioContent": "AAA"}), line({"audioContent": b64(12)}), done]),
        ("inworld_http error", http, {"stop_frame_timeout": QUIET, "metrics": True}, [*say("Hi."), do("head", status=400), data("rejected"), done, quiet]),
        ("inworld_http failure", http, {"stop_frame_timeout": QUIET, "metrics": True}, [*say("Hi."), do("fail", message="gone"), quiet]),
        ("inworld_http failure behind another context", http, {}, [do("llm_start"), do("llm", text="One. T"), ok, line({"audioContent": b64(10)}), done, do("speak", text="Two.", append=True), do("fail", message="gone")]),
        ("inworld_http expression", http, {"expressive": True, "stop_frame_timeout": QUIET}, [*pair, *([do("head", status=400), data("rejected"), done] * 3)]),
    ]


def gradium_scenarios() -> list:
    name, multi, quiet = "gradium", "gradium_multi", do("wait", secs=0.2)
    m = lambda kind, ctx="$c1$", **more: server(type=kind, client_req_id=ctx, **more)
    audio = lambda n=480, ctx="$c1$": m("audio", ctx, audio=b64(n))
    word = lambda text, start=0.0, ctx="$c1$", **more: m("text", ctx, text=text, start_s=start, **more)
    words = lambda text, ctx="$c1$", **more: [word(w, i / 10, ctx, **more) for i, w in enumerate(text.split())]
    over = lambda ctx="$c1$": m("end_of_stream", ctx)
    update = lambda **delta: do("update", delta=delta)
    heard = lambda *pairs: [word(w, i / 10, stream_id=s) for i, (s, w) in enumerate(pairs)]
    expressive = {"expressive": True}

    def talk(label: str, text: str, *steps, **config) -> tuple:
        return (f"gradium_multi {label}", multi, config, [*say(*([text] if isinstance(text, str) else text)), *steps, *([audio(), over()] if steps else [])])

    pauses = "Wait [[pause 300]] ^^what^^? ^^ No ^^ [[laugh]] [[pause 1500]] [[laugh]] ^^so ^^ it is."
    return [
        ("gradium turn", name, {"metrics": True}, [m("ready"), *say("Hello there. ", "How are you?"), *words("Hello there."), audio(), *words("How are you?"), audio(100), over(), *say("Next."), *words("Next.", "$c2$"), audio(50, "$c2$"), over("$c2$")]),
        ("gradium settings", name, {"settings": {"model": "m-1", "voice": "v-1", "temp": 0.3, "rewrite_rules": "none"}, "options": {"url": "wss://eu", "json_config": {"temp": 0.9, "extra_key": 1}, "log_level": "debug"}}, [*say("Hello."), server(type="log", message="noted", level="info")]),
        ("gradium settings in a string", name, {"options": {"json_config": '{"padding_bonus": 0.5}'}, "settings": {"model": None}}, [*say("Hello.")]),
        ("gradium settings change", name, {}, [do("llm_start"), do("llm", text="This is the first sentence. This is"), update(model="other", temp=0.2), do("llm", text=" the second sentence."), do("llm_end"), audio(), over(), *say("Next."), audio(20, "$c2$"), over("$c2$"), update(voice="v2"), *say("More.")]),
        ("gradium interrupted", name, {"metrics": True}, [*say("Hello there."), *words("Hello"), audio(), INTERRUPT, audio(), over(), *say("Again."), audio(20, "$c2$"), over("$c2$")]),
        ("gradium error", name, {"metrics": True}, [*say("Hello there."), m("error", message="bad markup"), server(type="error", code=3), *say("Again."), audio(20, "$c2$"), over("$c2$")]),
        ("gradium odd messages", name, {"stop_frame_timeout": 0.5}, [*say("Hello there."), m("odd"), audio(20, "other"), server(type="audio", audio=b64(10)), word("x", ctx="other"), over("other"), server(type="end_of_stream"), audio(20), do("server", text="no json"), do("wait", secs=0.6)]),
        ("gradium message with no type", name, {"stop_frame_timeout": QUIET}, [*say("Hello there."), server(odd=1), quiet]),
        ("gradium dropped in a turn", name, {}, [do("llm_start"), do("llm", text="One. "), audio(), do("drop"), do("llm", text="Two. "), do("llm_end"), audio(20, "$c2$"), over("$c2$")]),
        ("gradium refused", name, {"refusal": "no route", "stop_frame_timeout": QUIET}, [*say("Hi."), quiet]),
        ("gradium end", name, {}, [*say("Bye."), audio(20), over(), END]),
        ("gradium_multi settings", multi, {"options": {"json_config": '{"temp": 0.5, "separate_output_streams": true}'}, "settings": {"voices": ["a", "b", "c"], "turn_gap": 12}}, [do("speak", text="Hello."), update(turn_gap=3)]),
        ("gradium_multi one voice", multi, {**expressive, "settings": {"voices": ["a"]}}, [*say("Sure,[[react: oh]] fine.")]),
        ("gradium_multi speakers", multi, {}, [do("llm_start"), do("llm", text="Before any tag. <s1>Welcome to the show."), do("llm", text=" Glad you're here.<s0>Thanks!"), do("llm_end"), *words("Before any tag.", stream_id=0), *words("Welcome to the show. Glad you're here.", stream_id=1), *words("Thanks!", stream_id=0), audio(), over()]),
        ("gradium_multi reactions", multi, expressive, [do("llm_start"), do("llm", text="<s0>I tried the robot barista,[[react: oh no]] twice.<s1>Brave."), do("llm_end"), *heard((0, "I"), (0, "tried"), (0, "the"), (0, "robot"), (0, "barista,"), (1, "oh no"), (0, "twice."), (1, "Brave.")), audio(), over()]),
        ("gradium_multi expression", multi, {**expressive, "options": {"speaker_names": ["Ana"]}}, [*say("<s0><<amused>> I tried it [[laugh]] ^^twice^^.", "<s1>Brave, <<neutral>> really."), *heard((0, "I"), (0, "tried"), (0, "it"), (0, "[laughter]"), (0, "twice."), (1, "Brave,"), (1, "really.")), audio(), over()]),
        ("gradium_multi markup and pauses", multi, expressive, [*say(pauses), *heard((0, "Wait"), (0, "what?"), (0, "No"), (0, "[laughter]"), (0, "[laughter]"), (0, "so"), (0, "it"), (0, "is.")), audio(), over()]),
        ("gradium_multi speaker with no voice", multi, {}, [*say("<s4>Who? <s1>[[yeah]] Me.")]),
        ("gradium_multi backchannel in a turn", multi, {}, [*say("<s1>I never told it my name. [[wait what]] I paid with my card.<s0>[[no way]] Really?")]),
        ("gradium_multi stage direction", multi, {}, [*say("<s0>Let me see,[[[checking calendar]]] Tuesday.", "<s1>Okay, [checking calendar] fine."), *heard((0, "Let"), (0, "me"), (0, "see,"), (0, "Tuesday."), (1, "Okay,"), (1, "fine.")), audio(), over()]),
        ("gradium_multi markup it rejects", multi, {}, [do("speak", text=t) for t in ("<s0>Ha [laughter:2] good one.", "<s0>I lost it,[[oh no]] [[really]] twice.", "<s0>I lost it,[[[amused] ha]] twice.", "<s0>Well [amused:2] fine.")]),
        ("gradium_multi reaction early", multi, expressive, [*say("<s1>I never told it my name.[[react: wait what]] I paid."), *heard((1, "I"), (1, "never"), (1, "told"), (1, "it"), (1, "my"), (0, "wait what"), (1, "name."), (1, "I"), (1, "paid.")), audio(), over()]),
        ("gradium_multi reaction told by its words", multi, expressive, [*say("<s1>Did you know that?[[react: Really?]]<s0>Yeah, even more."), *heard((1, "Did"), (1, "you"), (1, "know"), (0, "Really?"), (1, "that?"), (0, "Yeah,"), (0, "even"), (0, "more.")), audio(), over()]),
        ("gradium_multi words it did not expect", multi, {}, [*say("<s0>One two."), *heard((1, "One"), (0, "One"), (0, "two."), (0, "three")), audio(), over()]),
        ("gradium_multi interrupted", multi, {"metrics": True}, [do("llm_start"), do("llm", text="<s0>Let me tell you a story. It"), audio(), INTERRUPT, *say("<s1>Go ahead."), audio(20, "$c3$"), over("$c3$"), INTERRUPT]),
        ("gradium_multi voices change", multi, {**expressive, "settings": {"voices": ["first", "second"]}, "options": {"speaker_names": ["Ana", "Bo"]}}, [do("llm_start"), do("llm", text="<s1>Hi. Then"), update(voices=["a", "b", "c"]), do("llm", text=" more.<s2>Hello."), do("llm_end"), audio(), over(), do("speak", text="<s2>Hello."), update(voices=["a"])]),
    ]


def dialogue_scenarios() -> list:
    name = "elevenlabs_dialogue"
    voice = {"voice": "v"}
    config = {"settings": voice}

    def aligned(text: str, *durations) -> dict:
        durations = durations or (10,) * len(text)
        return {"chars": list(text), "char_start_times_ms": [sum(durations[:i]) for i in range(len(text))], "char_durations_ms": list(durations)}

    m = lambda ctx="$c1$", **more: server(context_id=ctx, **more)
    chunk = lambda text, ctx="$c1$", n=240, durations=(): m(ctx, audio=b64(n), alignment=aligned(text, *durations))
    final = lambda ctx="$c1$": m(ctx, is_final=True)
    update = lambda **delta: do("update", delta=delta)
    begun = [do("llm_start"), do("llm", text="First sentence. Second")]
    rest = [do("llm", text=" sentence. "), do("llm_end")]
    unpaused = {**config, "options": {"pause_frame_processing": False}}
    tagged = "[excited] Good news [clears throat] it's back. "
    return [
        ("dialogue turn", name, {**config, "metrics": True}, [*say("First sentence. ", "Second sentence."), chunk("First sentence. "), m(is_final_audio_for_turn=True), chunk("Second sentence. "), final(), *say("Next."), chunk("Next. ", "$c2$"), final("$c2$")]),
        ("dialogue settings", name, {"settings": {**voice, "language": "pt-BR", "stability": 0.3, "clone_strength": 0.2, "apply_text_normalization": "on"}, "options": {"url": "wss://eu", "enable_logging": False, "seed": 7}, "rate": 11025}, [*say("Hi.")]),
        ("dialogue older model", name, {"settings": {**voice, "model": "eleven_v3", "stability": 0.0, "clone_strength": 0.2, "language": "tg"}}, [*say("Hi.")]),
        ("dialogue no voice", name, {"token": True}, [*TOKENS]),
        ("dialogue interrupted", name, {**config, "metrics": True}, [*begun, chunk("First "), INTERRUPT, chunk("stale words "), final(), *say("Next turn."), chunk("Next turn. ", "$c2$"), final("$c2$")]),
        ("dialogue interrupted after the text", name, config, [*say("Hello there."), INTERRUPT, INTERRUPT]),
        ("dialogue voice settings change", name, config, [*begun, update(stability=0.3), *rest, chunk("First sentence. "), final(), *say("Next."), chunk("Next. ", "$c2$"), final("$c2$")]),
        ("dialogue voice change between turns", name, config, [update(voice="v2"), *say("Hi.")]),
        ("dialogue model change", name, config, [*begun, update(language="de"), *rest]),
        ("dialogue quiet context", name, {**config, "stop_frame_timeout": QUIET}, [*begun, chunk("First sentence. "), do("wait", secs=0.3), do("llm", text=" rest."), do("llm_end")]),
        ("dialogue dropped in a turn", name, config, [*begun, chunk("First sentence. "), do("drop"), *rest, chunk("Second sentence. ", "$c2$"), final("$c2$")]),
        ("dialogue two contexts at once", name, unpaused, [do("speak", text="Hello world again"), do("speak", text="Good morning all"), chunk("Hello wor"), chunk("Good mor", "$c2$"), chunk("ld again "), chunk("ning all ", "$c2$"), final(), final("$c2$")]),
        ("dialogue alignment with no word", name, config, [*say("Hi there! Bye."), chunk("Hi there", durations=(120, 120, 53, 54, 53, 53, 54, 53)), chunk("!", durations=(320,)), chunk(" Bye. "), final()]),
        ("dialogue other alignments", name, config, [*say("Hi there."), m(audio=b64(20), normalized_alignment=aligned("  Hi ")), m(alignment={}, normalized_alignment=None), m(alignment={"chars": ["t"], "char_start_times_ms": []}), m(alignment={"chars": list("there. "), "char_start_times_ms": [10 * i for i in range(7)]}), final()]),
        ("dialogue japanese", name, {"settings": {**voice, "language": "ja"}}, [do("speak", text="こん にちは。"), chunk("こん にちは。 "), final()]),
        ("dialogue errors", name, config, [*say("Hi."), server(error="bad", message="no such voice"), server(error="bad"), server(odd=1), m("pipecat-keepalive", is_final=True), m("other", audio=b64(5)), chunk("Hi. "), final()]),
        ("dialogue no json", name, config, [*say("Hi."), do("server", text="oops")]),
        ("dialogue refused", name, {**config, "refusal": "no route", "stop_frame_timeout": QUIET}, [*say("Hi."), do("wait", secs=0.2)]),
        ("dialogue end", name, config, [*say("Bye."), chunk("Bye. "), final(), END]),
        ("dialogue expression", name, {**config, "expressive": True}, [*say("<<excited>> Good news [[clears throat]] it's back."), *[chunk(tagged[i:i + 7]) for i in range(0, len(tagged), 7)], final()]),
        ("dialogue pronunciations", name, {**config, "words": [["tomato", "/təˈmeɪtoʊ/"], ["New York", "nuː ˈjɔːk"]]}, [*say("A tomato in New York.")]),
    ]


def assemblyai_scenarios() -> list:
    name = "assemblyai"

    def begin(expires=100000, limits=None, **configuration):
        configuration = {"word_boundaries": True, **configuration} | ({"limits": limits} if limits else {})
        return server(type="Begin", id="s", expires_at=expires, configuration=configuration)

    audio = lambda flush=0: server(type="Audio", audio=b64(1920), flush_id=flush)
    flushed = lambda flush=0, ms=80: server(type="FlushDone", flush_id=flush, audio_duration_ms=ms)

    def words(flush, start, *said):
        return server(type="WordBoundaries", flush_id=flush, audio_start_ms=start, words=[{"word": w, "start": start + 20 * i, "end": start + 20 * i + 20} for i, w in enumerate(said)])

    spoken = lambda flush, start, *said: [audio(flush), flushed(flush), words(flush, start, *said)]
    cancelled = server(type="Cancelled", audio_duration_seconds=0.08)
    error = lambda code, kind=None, **more: server(type="Error", error_code=code, error="no", **({"error_type": kind} if kind else {}), **more)
    config = lambda *greeting, settings=None, **more: {"settings": settings or {}, "greeting": [*(greeting or [begin()])], **more}
    update = lambda **delta: do("update", delta=delta)
    llm = lambda text: do("llm", text=text)
    reply = lambda *texts: [do("llm_start"), *[llm(t) for t in texts], do("llm_end")]
    many = {"stop_frame_timeout": 0.8}
    cloned = {"voice": "my-clone"}
    return [
        ("assemblyai turn", name, config(metrics=True), [*say("Hi there! ", "How can I help?"), *spoken(0, 0, "Hi", "there!"), audio(1), audio(1), flushed(1, 160), words(1, 80, "How", "can", "I", "help?"), *say("Next."), *spoken(2, 240, "Next.")]),
        ("assemblyai settings", name, config(settings={"voice": "aai-jane", "language": "es", "model": "assemblyai-tts-1"}, options={"url": "wss://eu/v1/ws"}, rate=16000), [*say("Hola.")]),
        ("assemblyai british", name, config(settings={"language": "en-GB"}), []),
        ("assemblyai korean", name, config(settings={"language": "korean"}), []),
        ("assemblyai tokens", name, config(token=True, metrics=True), [*TOKENS, *spoken(0, 0, "Hi", "you.")]),
        ("assemblyai tokens around other speech", name, config(token=True, **many), [do("llm_start"), llm("Before "), do("speak", text="Filler.", append=False), llm("after."), do("llm_end"), *spoken(0, 0, "Before"), *spoken(1, 80, "Filler."), *spoken(2, 160, "after.")]),
        ("assemblyai japanese", name, config(settings={"language": "ja"}), [do("speak", text="私はiPhone 15です。"), *spoken(0, 0, "私", "は", "iPhone", "15", "で", "す。")]),
        ("assemblyai language of the voice", name, config(begin(language="chinese"), settings={"voice": "v"}), [*say("你好。", "再见。"), *spoken(0, 0, "你", "好。"), *spoken(1, 80, "再", "见。")]),
        ("assemblyai no word times", name, config(begin(word_boundaries=False)), [*say("Hello."), audio(), flushed()]),
        ("assemblyai missing word times", name, config(), [*say("Hello."), audio(), flushed(), do("wait", secs=1.1), words(0, 0, "Hello.")]),
        ("assemblyai long text", name, config(begin(limits={"max_generate_text_length": 8})), [*say("Hello from AssemblyAI, é!")]),
        ("assemblyai interrupted", name, config(metrics=True), [*say("Cut off."), audio(), INTERRUPT, audio(), cancelled, *say("Go ahead."), *spoken(4, 80, "Go", "ahead."), *say("More."), *spoken(5, 160, "More.")]),
        ("assemblyai interrupted once spoken", name, config(), [*say("Hello."), *spoken(0, 0, "Hello."), INTERRUPT, server(type="Cancelled")]),
        ("assemblyai interrupted twice at once", name, config(**many), [*say("One."), INTERRUPT, *say("Two."), INTERRUPT, *reply("Three. ", "Four."), audio(0), cancelled, audio(1), cancelled, *spoken(9, 0, "Three."), *spoken(10, 80, "Four.")]),
        ("assemblyai silence after an interruption", name, config(), [*say("One."), INTERRUPT, cancelled, *say("Two."), flushed(7, 0), *say("Three."), *spoken(8, 0, "Three.")]),
        ("assemblyai voice change", name, config(), [*say("Hi."), audio(), update(voice="b"), update(voice="b"), *say("Next."), *spoken(0, 0, "Next.")]),
        ("assemblyai voice by its id", name, config(), [do("update", mapping=True, delta={"voice_id": "aai-mary"})]),
        ("assemblyai voice not found", name, config(error(3012, "voice_not_found", retryable=False)), [*say("Hi.")]),
        ("assemblyai voice not paired", name, config(error(3014, "voice_not_paired"), settings=cloned), []),
        ("assemblyai voice not paired with a model", name, config(error(3014, "voice_not_paired"), settings={**cloned, "model": "m"}), []),
        ("assemblyai bad key", name, config(error(1008, "unauthorized")), [do("drop")]),
        ("assemblyai errors", name, config(), [error(3006), error(3006, "invalid_request"), error(3009, "rate", retryable=True), error(3005, "at_capacity", retryable=True), server(type="Error"), error(3008, "session_expired", retryable=True), do("drop"), *say("Hi."), *spoken(0, 0, "Hi.")]),
        ("assemblyai asked to wait", name, config(), [error(3005, "at_capacity", retryable=True, retry_after_seconds=0.3), do("drop"), do("wait", secs=0.35), *say("Hi.")]),
        ("assemblyai session renewed", name, config(begin(expires=10)), [*say("First."), do("tick", secs=6), *spoken(0, 0, "First."), *say("Second."), *spoken(0, 0, "Second.")]),
        ("assemblyai session renewed in a turn", name, config(begin(expires=1000), **many), [do("llm_start"), llm("One. "), *spoken(0, 0, "One."), do("tick", secs=870), llm("Two. "), do("tick", secs=11), llm("Three. "), *spoken(1, 80, "Two."), do("llm_end")]),
        ("assemblyai session not renewed", name, {**config(begin(expires=10)), "stop_frame_timeout": QUIET}, [do("refuse", message="no route"), do("tick", secs=6), *say("Hi."), do("wait", secs=0.2)]),
        ("assemblyai quiet context", name, config(stop_frame_timeout=0.3), [do("llm_start"), llm("Hi. "), llm("Then"), *spoken(0, 0, "Hi."), do("wait", secs=0.35), llm(" more. "), do("llm_end"), *spoken(1, 80, "Then", "more.")]),
        ("assemblyai dropped in a turn", name, config(), [do("llm_start"), llm("One. "), audio(), do("drop"), llm("Two. "), do("llm_end"), *spoken(0, 0, "Two.")]),
        ("assemblyai dropped before the audio", name, config(metrics=True), [*say("One."), do("drop"), *say("Two."), *spoken(0, 0, "Two.")]),
        ("assemblyai odd messages", name, config(), [*say("Hi."), do("server", text="oops"), server(), server(type="Odd"), audio(5), flushed(5), words(5, 0, "x"), server(type="Audio", flush_id=0)]),
        ("assemblyai refused", name, config(refusal="no route"), [do("refuse", message=None), *say("Hi."), *spoken(0, 0, "Hi.")]),
        ("assemblyai end", name, config(), [*say("Bye."), *spoken(0, 0, "Bye."), END]),
    ]


def rime_scenarios() -> list:
    name, http, plain = "rime", "rime_http", "rime_non_json"
    m = lambda kind, ctx="$c1$", **more: server(type=kind, contextId=ctx, **more)
    chunk = lambda ctx="$c1$", n=240: m("chunk", ctx, data=b64(n))
    done = lambda ctx="$c1$": m("done", ctx)

    def timed(ctx, *words):
        words = [w if isinstance(w, tuple) else (w, i * 0.2, i * 0.2 + 0.1) for i, w in enumerate(words)]
        return m("timestamps", ctx, word_timestamps={"words": [w[0] for w in words], "start": [w[1] for w in words], "end": [w[2] for w in words]})

    update = lambda **delta: do("update", delta=delta)
    coda = {"voice": "astra", "repetition_penalty": 1.5, "temperature": 0.5, "top_p": 1}
    mist = {"model": "mistv2", "voice": "cove", "reduceLatency": True, "pauseBetweenBrackets": True, "phonemizeBetweenBrackets": False, "noTextNormalization": True, "saveOovs": False}
    replied = [do("head", status=200), do("data", b64=b64(100)), do("data", b64=base64.b64encode(b"\1\2\3").decode()), do("done")]
    french = {"settings": {"voice": "v", "language": "fr"}}
    return [
        ("rime turn", name, {"settings": {"voice": "astra"}, "metrics": True}, [*say("Hello there. ", "How are you?"), chunk(), timed("$c1$", "Hello", "there."), chunk(), timed("$c1$", "How", "are", "you", "?"), done(), *say("Next."), chunk("$c2$"), timed("$c2$", "Next."), done("$c2$")]),
        ("rime coda settings", name, {"settings": {**coda, "language": "en-US", "segment": "never", "speedAlpha": 1.1, "timeScaleFactor": 1.25, "reduceLatency": True}, "options": {"url": "wss://eu/ws3"}, "rate": 22050}, [*say("Hi.")]),
        ("rime mist settings", name, {"settings": {**mist, "language": "de", "temperature": 0.5, "timeScaleFactor": 1.25}}, [*say("Hi.")]),
        ("rime tokens", name, {"token": True}, [*TOKENS, chunk(), done()]),
        ("rime markup", name, {"markup": True, "settings": {"model": "mistv2"}}, [*say("A tomato here. ", "And there.")]),
        ("rime spelling", name, {}, [*say("Say spell(A. B.) now. Then go.")]),
        ("rime french abbreviation", name, french, [*say("Voir p. ex. ceci. Ok")]),
        ("rime odd words", name, {}, [*say("One, two."), chunk(), timed("$c1$", ",", "One", ",", " ", ("two", 0.7, 0.9), "!?", " ."), timed("$c1$"), timed("$c1$", "..."), m("timestamps"), m("timestamps", word_timestamps={"words": ["x", "y"], "start": [0.1], "end": [0.2, 0.3]}), done()]),
        ("rime odd messages", name, {}, [*say("Hi."), server(), m("chunk", "other", data=b64(10)), m("odd"), server(type="done"), chunk(), done(), done()]),
        ("rime message without audio", name, {}, [*say("Hi."), m("chunk")]),
        ("rime no json", name, {}, [*say("Hi."), do("server", text="oops")]),
        ("rime error", name, {"metrics": True}, [*say("Hi."), m("error", message="bad voice"), *say("Again."), chunk("$c2$"), done("$c2$")]),
        ("rime interrupted", name, {"metrics": True}, [*say("Hello there."), chunk(), INTERRUPT, chunk(), *say("Again."), chunk("$c2$"), done("$c2$")]),
        ("rime settings change", name, {}, [update(voice="b"), update(voice="b"), *say("Hi."), chunk(), update(language="es", temperature=0.4), *say("Next.")]),
        ("rime voice by its alias", name, {}, [do("update", mapping=True, delta={"speaker": "b", "model": "mistv3"}), *say("Hi.")]),
        ("rime dropped in a turn", name, {}, [do("llm_start"), do("llm", text="One. "), chunk(), do("drop"), do("llm", text="Two. "), do("llm_end"), chunk("$c2$"), done("$c2$")]),
        ("rime refused", name, {"refusal": "no route", "stop_frame_timeout": QUIET}, [*say("Hi."), do("wait", secs=0.2)]),
        ("rime end", name, {}, [*say("Bye."), chunk(), done(), END]),
        ("rime_http turn", http, {"settings": {**coda, "speedAlpha": 0.9, "inlineSpeedAlpha": "0.5", "reduceLatency": True}, "metrics": True}, [*say("Hello there."), *replied]),
        ("rime_http mist", http, {"settings": {**mist, "language": "ja", "timeScaleFactor": 1.25, "temperature": 0.5}}, [*say("Hello."), *replied]),
        ("rime_http error", http, {"stop_frame_timeout": QUIET, "metrics": True}, [*say("Hello."), do("head", status=402), do("data", text="no credits"), do("done"), do("wait", secs=0.2)]),
        ("rime_http failure", http, {"stop_frame_timeout": QUIET}, [*say("Hello."), do("fail", message="gone"), do("wait", secs=0.2)]),
        ("rime_http change", http, {}, [update(language="es", voice="b"), *say("Hola."), *replied]),
        ("rime_non_json turn", plain, {"settings": {"voice": "v", "segment": "never", "language": "it", "repetition_penalty": 1.5}, "metrics": True, "stop_frame_timeout": QUIET}, [*say("Hello there. ", "How are you?"), binary(b64(240)), do("server", text="odd"), do("wait", secs=0.2)]),
        ("rime_non_json interrupted", plain, {"options": {"audio_format": "mulaw"}}, [*say("Hello."), binary(b64(240)), do("bot_started"), INTERRUPT, *say("Again."), binary(b64(20))]),
        ("rime_non_json change and end", plain, {}, [update(voice="b"), *say("Hi."), END]),
        ("rime_non_json refused", plain, {"refusal": "no route", "stop_frame_timeout": QUIET}, [*say("Hi."), do("wait", secs=0.2)]),
    ]


def rime_v1_scenarios() -> list:
    name = "rime_v1"
    ready = server(ready={"protocol": 1, "languages": ["en"], "defaultLanguage": "en"})
    m = lambda ctx="$c1$", **more: server(contextId=ctx, **more)
    started = lambda ctx="$c1$": m(ctx, started={"requestId": "r"})
    audio = lambda ctx="$c1$", n=240: m(ctx, audio=b64(n))
    done = lambda ctx="$c1$": m(ctx, done={})
    error = lambda kind, ctx="$c1$", **more: m(ctx, error={"kind": kind, "message": "test error", **more})
    update = lambda **delta: do("update", delta=delta)

    def config(settings=None, greeting=(ready,), url=None, **more):
        options = {"websocket_protocol": "json"} | ({"websocket_url": url} if url else {})
        return {"settings": {"model": "coda", **(settings or {})}, "options": options, "greeting": list(greeting), **more}

    eu = "ws://eu/custom/stream"
    every = {"voice": "luna", "language": "en-US", "time_scale_factor": 1.2, "text_lookahead_tokens": 0, "pause_between_brackets": True, "phonemize_between_brackets": False, "save_oovs": True}
    llm = lambda text: do("llm", text=text)
    refused_by = lambda *greeting: [("rime_v1 not ready: " + str(i), name, config(greeting=(g,), stop_frame_timeout=QUIET), [*say("Hi."), do("wait", secs=0.2)]) for i, g in enumerate(greeting)]
    return [
        ("rime_v1 turn", name, config({"voice": "luna"}, metrics=True), [*say("Hello there. ", "How are you?"), started(), audio(), audio(), done(), *say("Next."), started("$c2$"), audio("$c2$"), done("$c2$")]),
        ("rime_v1 coda settings", name, config(every, rate=22050), [*say("Hi.")]),
        ("rime_v1 mistv3 settings", name, config({**every, "model": "mistv3"}), [*say("Hi.")]),
        ("rime_v1 mistv2 settings", name, config({**every, "model": "mistv2"}, url=eu), [*say("Hi.")]),
        ("rime_v1 tokens", name, config(token=True), [do("llm_start"), llm("Say "), llm("spell(AB) "), llm("now"), llm("."), do("llm_end"), started(), audio(), done()]),
        ("rime_v1 several sentences at once", name, config(), [do("speak", text="First one. Second spell(A. B.) one. Rest"), started(), audio(), done()]),
        ("rime_v1 settings change", name, config({"voice": "a"}), [*say("Hi."), started(), audio(), done(), update(voice="b", language="de"), update(model="mistv3"), *say("Next.")]),
        ("rime_v1 interrupted", name, config(metrics=True), [*say("Stop me."), started(), audio(), INTERRUPT, audio(), m(cancelled={}), *say("Again."), audio("$c2$"), done("$c2$")]),
        ("rime_v1 context error", name, config(metrics=True), [do("llm_start"), llm("First one. "), started(), error("internal", requestId="r"), llm("First two. "), do("llm_end"), do("llm_start"), llm("Second one. "), error("internal", "$c2$"), llm("Second two. "), do("llm_end")]),
        ("rime_v1 context error interrupted", name, config(), [do("llm_start"), llm("First one. "), error("timeout"), INTERRUPT, *say("Again."), audio("$c2$"), done("$c2$")]),
        ("rime_v1 rejected text", name, config(), [do("speak", text="Rejected text."), error("invalid_input"), do("speak", text="More."), error("odd", "$c2$")]),
        ("rime_v1 no audio", name, config(), [*say("This audio is empty."), started(), m(audio=""), done()]),
        ("rime_v1 odd audio", name, config(), [*say("Odd audio."), m(audio="AQID"), m(audio="BAU="), done()]),
        ("rime_v1 connection errors", name, config(), [server(error={"kind": "resource_exhausted", "message": "slow down"}), server(), audio("other"), server(contextId="x", odd=1), server(error={"kind": "unauthenticated", "message": "bad key", "requestId": "q"})]),
        ("rime_v1 no json", name, config(), [*say("Hi."), do("server", text="oops"), do("wait", secs=0.2)]),
        ("rime_v1 closed after a turn", name, config(), [*say("First turn."), audio(), done(), do("drop"), *say("Second turn."), audio("$c2$"), done("$c2$")]),
        ("rime_v1 dropped in a turn", name, config(), [do("llm_start"), llm("One. "), audio(), do("drop"), llm("Two. "), do("llm_end"), audio("$c2$"), done("$c2$")]),
        ("rime_v1 refused", name, config(refusal="no route", stop_frame_timeout=QUIET), [*say("Hi."), do("wait", secs=0.2)]),
        ("rime_v1 end", name, config(), [*say("Bye."), audio(), done(), END]),
        *refused_by(server(error={"kind": "unauthenticated", "message": "bad key"}), server(error={"kind": "unavailable", "message": "busy", "requestId": "q"}), server(ready={"protocol": 2}), server(contextId="x", done={}), do("server", text="oops")),
    ]


LANGUAGES = ["en", "en-US", "en-GB", "bn", "hi-IN", "ta", "or", "or-IN", "od-IN", "pt-PT", "zh", "zh-HK", "ja-JP", "nb", "nb-NO", "no", "sv-SE", "uk-UA", "ru-RU", "ru", "fr", "he", "tl", "fil", "cy", "eu", "sw-KE", "es-419", "cmn", "yue", "af", "nl-BE"]

IPA = [["tomato", "/təˈmeɪtoʊ/"], ["New York", "nuː ˈjɔːk"], ["a", "ˌɪntəˌnæʃəˈnælɪt"], ["dupilumab", "duːˈpɪljuːmæb"], ["x", " "], ["Straße", "[ˈʃtʁaːsə]"], ["q\"uo", "kwoʊ"], ["long", "a" * 129]]


RIME_AUDIO = {"audioFormat": "audio/pcm", "samplingRate": 24000}
RIME_V1_REQUESTS = [
    {"contextId": "ctx", "start": {"language": "en", "speaker": "luna", "audioParameters": {**RIME_AUDIO, "timeScaleFactor": 1.25}, "codaParameters": {"textLookaheadTokens": 0}}},
    {"contextId": "ctx", "start": {"audioParameters": {**RIME_AUDIO, "timeScaleFactor": 1.2}, "splitStrategy": "SPLIT_STRATEGY_ACCUMULATE_SENTENCE", "codaParameters": {"textLookaheadTokens": 300}}},
    {"contextId": "é" * 100, "start": {"speaker": "", "audioParameters": RIME_AUDIO, "mistParameters": {"pauseBetweenBrackets": False, "phonemizeBetweenBrackets": True, "saveOovs": True}}},
    {"contextId": "ctx", "start": {"audioParameters": RIME_AUDIO, "mistParameters": {"saveOovs": False}}},
    {"contextId": "ctx", "text": "Hello. "}, {"contextId": "ctx", "text": ""}, {"contextId": "ctx", "end": {}}, {"contextId": "ctx", "cancel": {}},
]
RIME_V1_RESPONSES = [
    {"ready": {"protocol": 1, "languages": ["en", "es"], "defaultLanguage": "en"}}, {"ready": {}}, {"contextId": "ctx", "started": {"requestId": "req"}},
    {"contextId": "ctx", "audio": "AAH+/w=="}, {"contextId": "ctx", "audio": base64.b64encode(bytes(range(256)) * 3).decode()}, {"contextId": "ctx", "audio": ""},
    {"contextId": "ctx", "done": {}}, {"contextId": "ctx", "cancelled": {}}, {"contextId": "ctx", "error": {"kind": "invalid_input", "message": "test error", "requestId": "req"}},
    {"error": {"kind": "unavailable", "message": "é"}}, {"contextId": "ctx"},
]


def both(kind, message: dict) -> dict:
    """A message in both of its forms."""
    parsed = rime_v1_module.json_format.ParseDict(message, kind())
    return {"json": rime_v1_module.json_format.MessageToDict(parsed), "b64": base64.b64encode(parsed.SerializeToString(deterministic=True)).decode()}


ADAPTERS = {
    "inworld": InworldExpressionAdapter(), "inworld_flash": InworldFlashExpressionAdapter(), "soniox": SonioxExpressionAdapter(),
    "gradium": GradiumExpressionAdapter(), "gradium_alone": GradiumExpressionAdapter(reactions=False),
}
DELIVERIES = [
    ["Hi.", ["calm"], None], ["Hi.", ["calm"], ["calm"]], ["Hi.", ["sad"], ["calm"]], ["A B 7", ["calm", "slow"], ["calm"]], ["Hi.", ["fast"], None], ["Bye.", [], ["calm"]],
    ["Bye.", [], None], ["Bye.", [], []], ["now", ["calm", "emphasis"], ["calm"]], ["really.", ["emphasis"], ["emphasis"]], ["(straße, now) then!", ["emphasis"], []], ["No", ["emphasis"], None],
]


def performed(adapter) -> dict:
    """What an adapter says it can do, and what it writes."""
    write = lambda text, delivery, before: adapter.format_text(text, delivery, before)
    return {
        "capabilities": {k: v.value if isinstance(v, Enum) else v for k, v in asdict(adapter.capabilities()).items()},
        "texts": [write(*d) for d in DELIVERIES], "ends": [adapter.format_end(d[1]) for d in DELIVERIES],
        "sounds": [adapter.format_sound(s) for s in ("laugh", "clears throat")], "pauses": [adapter.format_pause(ms) for ms in (100, 600, 999, 1000, 1250, 2000)],
        "reactions": [adapter.format_reaction(r) for r in ("oh~ no", "Really?")],
    }


def refusals() -> list:
    """Why services do not take their options."""
    out = []
    for make in (
        lambda: SarvamTTSService(api_key="k", settings=SarvamTTSService.Settings(model="bulbul:v1")),
        lambda: SarvamHttpTTSService(api_key="k", aiohttp_session=None, settings=SarvamHttpTTSService.Settings(model="odd")),
        lambda: GradiumTTSService(api_key="k", json_config="[1]"), lambda: GradiumMultiSpeakerTTSService(api_key="k", json_config="[1]"),
        lambda: GradiumMultiSpeakerTTSService(api_key="k", settings=GradiumMultiSpeakerTTSService.Settings(voices=[])),
        lambda: GradiumMultiSpeakerTTSService(api_key="k", text_aggregation_mode=TextAggregationMode.TOKEN),
    ):
        try:
            make()
            out.append("fine")
        except ValueError as e:
            out.append(str(e))
    return out


async def tables() -> dict:
    return {
        "adapters": {n: performed(a) for n, a in ADAPTERS.items()}, "deliveries": DELIVERIES, "refusals": refusals(),
        "ipa": IPA, "deepgram_ipa": [format_deepgram_pronunciation(w, i) for w, i in IPA],
        "inworld_ipa": [format_inworld_pronunciation(w, i) for w, i in IPA],
        "languages": [{"code": c} | {n: f(Language(c)) for n, f in CONVERTERS.items()} for c in LANGUAGES if c in set(Language)],
        "rime_v1_requests": [both(rime_v1_module.proto.WebSocketRequest, m) for m in RIME_V1_REQUESTS],
        "rime_v1_responses": [both(rime_v1_module.proto.WebSocketResponse, m) for m in RIME_V1_RESPONSES],
        "sarvam_speakers": {m: get_speakers_for_model(m) for m in ("bulbul:v2", "bulbul:v3-beta", "bulbul:v3", "bulbul:v4-flash", "none")},
    }


CONVERTERS = {
    "sarvam": language_to_sarvam_language, "smallest": language_to_smallest_tts_language, "soniox": language_to_soniox_tts_language,
    "inworld": language_to_inworld_language, "rime": rime_module.language_to_rime_language, "rime_v1": rime_v1_module.language_to_rime_v1_language,
    "assemblyai": assemblyai_module.language_to_assemblyai_tts_language,
}

FILES = {
    "deepgram": deepgram_scenarios, "sarvam": sarvam_scenarios, "smallest": smallest_scenarios, "soniox": soniox_scenarios,
    "inworld": inworld_scenarios, "gradium": gradium_scenarios,
    "elevenlabs_dialogue": dialogue_scenarios, "rime": rime_scenarios, "rime_v1": rime_v1_scenarios, "assemblyai": assemblyai_scenarios,
}


async def main():
    only = sys.argv[1] if len(sys.argv) > 1 else ""
    whole = only.removeprefix("--file=") if only.startswith("--file=") else ""
    only = "" if whole else only
    OUT.mkdir(parents=True, exist_ok=True)
    if not only and whole in ("", "tables"):
        (OUT / "tables.json").write_text(json.dumps(await tables(), ensure_ascii=False, separators=(",", ":")) + "\n")
    for file, scenarios in FILES.items():
        if whole and file != whole:
            continue
        recorded = []
        for name, provider, config, steps in scenarios():
            if name.startswith(only):
                recorded.append({"name": name, "provider": provider, "config": config, "steps": await play(provider, config, steps)})
        if only:
            for r in recorded:
                for s in r["steps"]:
                    print({k: v for k, v in s.items() if k not in ("out", "b64")})
                    for line in s["out"]:
                        print("     ", line)
        else:
            text = "[\n" + ",\n".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) for r in recorded) + "\n]\n"
            (OUT / f"{file}.json").write_text(text)
            print(file, len(recorded), len(text))


if __name__ == "__main__":
    asyncio.run(main())
