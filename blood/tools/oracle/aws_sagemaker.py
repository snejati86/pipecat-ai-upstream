"""Record what upstream's services on SageMaker endpoints send and push, for the `pipecat.aws` tests.

    python -P tools/oracle/aws_sagemaker.py testdata/aws

Speech recognition runs in the harness of stt_streaming.py, and speech in that of tts.py. `SageMakerBidiClient` is
replaced by one whose session is a WebSocket of theirs, to `sagemaker:///PATH?QUERY`. Nothing is sent.

sagemaker_stt.json  cases as in testdata/stt_streaming, with the service of each
sagemaker_tts.json  scenarios as in testdata/tts/providers.json
"""

import asyncio
import contextlib
import importlib.util
import json
import os
import pathlib
import sys


def sibling(name):
    spec = importlib.util.spec_from_file_location(name, pathlib.Path(__file__).with_name(f"{name}.py"))
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


lib = sibling("aws_lib")
sys.argv, OUT = sys.argv[:1], pathlib.Path(sys.argv[1])
tts = sibling("tts")

from websockets.exceptions import ConnectionClosed  # noqa: E402
from aws_sdk_sagemaker_runtime_http2.models import ResponsePayloadPart, ResponseStreamEventPayloadPart  # noqa: E402

import pipecat.services.deepgram.flux.sagemaker.stt as flux_stt  # noqa: E402
import pipecat.services.deepgram.flux.sagemaker.tts as flux_tts  # noqa: E402
import pipecat.services.deepgram.flux.tts_base as flux_base  # noqa: E402
import pipecat.services.deepgram.sagemaker.stt as deepgram_stt  # noqa: E402
import pipecat.services.deepgram.sagemaker.tts as deepgram_tts  # noqa: E402
import pipecat.services.nvidia.sagemaker.stt as nvidia_stt  # noqa: E402
import pipecat.services.nvidia.sagemaker.tts as nvidia_tts  # noqa: E402
import pipecat.services.websocket_service as websocket_service  # noqa: E402
from pipecat.services.aws.sagemaker.bidi_client import SageMakerBidiSessionError  # noqa: E402
from pipecat.services.deepgram.tts import format_deepgram_pronunciation  # noqa: E402


class Client:
    def __init__(self, *, model_invocation_path="", model_query_string="", **kwargs):
        self.url = f"sagemaker:///{model_invocation_path or ''}" + (f"?{model_query_string}" if model_query_string else "")
        self.is_active = False

    async def start_session(self):
        try:
            self.socket = await websocket_service.websocket_connect(self.url)
        except Exception as e:
            status = getattr(getattr(e, "response", None), "status_code", None)
            raise SageMakerBidiSessionError(f"Failed to start SageMaker BiDi session: {e}", http_status=status) from e
        self.is_active = True

    async def close_session(self):
        if self.is_active:
            self.is_active = False
            await self.socket.close()

    async def write(self, message):
        # The service's half of a stream stays open when the container ends its own.
        with contextlib.suppress(ConnectionClosed):
            await self.socket.send(message)

    async def send_audio_chunk(self, audio):
        await self.write(audio)

    async def send_json(self, data):
        if not self.is_active:
            raise RuntimeError("BiDi session not active")
        await self.write(json.dumps(data))
        if data["type"] == "input_text.done":
            # NVIDIA's container answers an interruption at once. Its service waits for that.
            self.socket.inbox.put_nowait(json.dumps({"type": "conversation.item.speech.completed"}))

    async def receive_response(self):
        try:
            message = await anext(aiter(self.socket), None)
        except ConnectionClosed as e:
            raise RuntimeError(e.rcvd.reason if e.rcvd else "gone") from e
        if message is None:
            return None
        data = message if isinstance(message, bytes) else message.encode()
        return ResponseStreamEventPayloadPart(value=ResponsePayloadPart(bytes_=data))


for module in (flux_stt, flux_tts, deepgram_stt, deepgram_tts, nvidia_stt, nvidia_tts):
    module.SageMakerBidiClient = Client

STT = {
    "deepgram": deepgram_stt.DeepgramSageMakerSTTService, "flux": flux_stt.DeepgramFluxSageMakerSTTService, "nvidia": nvidia_stt.NvidiaSageMakerSTTService,
}


def build(case, session):
    cls = STT[case["service"]]
    return cls(endpoint_name="endpoint", region="us-east-2", settings=h.settings_of(cls, case.get("settings", {})), name=cls.__name__, **case.get("options", {}))


def nova(text, final=True, finalize=None, **more):
    return ["message", {"type": "Results", "is_final": final, "channel": {"alternatives": [{"transcript": text, **more}]}} | ({} if finalize is None else {"from_finalize": finalize})]


def info(event, text="", **more):
    return ["message", {"type": "TurnInfo", "event": event, "transcript": text, **more}]


def nim(kind, **more):
    return ["message", {"type": kind, **more}]


def stt_cases():
    words = [{"word": "hi", "punctuated_word": "Hi.", "speaker": 0}, {"word": "hello", "speaker": 1}]
    many = {"keyterm": ["Q&A session", "é*~"], "diarize": True, "endpointing": 300, "language": "es", "redact": ["pci", "ssn"], "smart_format": True, "extra": {"tag": "a:b c", "flag": True}, "speaker_format": "{speaker}: {text}"}
    yield "deepgram", {"steps": [
        ["audio", 160], nova("Hel", False), nova("  ", False), nova("Hello.", languages=["en"]), nova("Bonjour", languages=["fr", "en"]), ["start"], ["stop", 0.2], nova(" ", finalize=True), nova("", finalize=True),
        ["stop", 0.2], nova("Bye.", finalize=True), ["message", {"type": "Metadata"}], ["message", {"channel": {}}], ["message", "not json"], ["user_audio", 160, "ann"], nova("Ann"), ["end"]]}
    yield "deepgram", {"settings": many, "options": {"mip_opt_out": True, "channels": 2, "multichannel": True, "encoding": "opus"}, "steps": [
        nova("Hi. Hello.", words=words), ["settings", {"speaker_format": "<{speaker}> {text}"}], nova("Hi. Hello.", words=words), ["settings", {"keyterm": ["x"]}], ["audio", 160],
        ["start"], ["settings", {"language": "de", "diarize": False}], nova("Hallo", words=words), ["stop", 0.2], ["turn_end"], ["audio", 160], ["cancel"]]}
    yield "deepgram", {"rate": 8000, "metrics": True, "steps": [["audio", 80], ["start"], ["stop", 0.2], nova("Hi", finalize=True), ["end"]]}
    yield "deepgram", {"steps": [["audio", 160], nova("Hi"), ["close", 1000, ""], ["end"]]}
    yield "deepgram", {"steps": [["audio", 160], ["close", 1011, "gone"], ["audio", 160], ["end"]]}
    for status in (403, 429, 503):
        yield "deepgram", {"refuse": [status], "steps": [["end"]]}
    yield "nvidia", {"rate": 24000, "steps": [
        ["audio", 160], nim("conversation.item.input_audio_transcription.delta", delta="Hel"), nim("conversation.item.input_audio_transcription.delta", delta=""),
        nim("conversation.item.input_audio_transcription.completed", transcript="Hello."), nim("conversation.item.input_audio_transcription.completed", transcript=" "), nim("input_audio_buffer.committed"),
        ["start"], ["settings", {"language": "de"}], ["stop", 0.2], nim("conversation.item.input_audio_transcription.completed", transcript="Hallo."),
        nim("error", message="it's lost", code=None, more=[1, True]), ["audio", 160], ["end"]]}
    yield "nvidia", {"settings": {"model": "m", "language": "fr-FR"}, "steps": [["start"], nim("conversation.item.input_audio_transcription.failed"), ["audio", 160], ["stop", 0.2], ["turn_end"], ["cancel"]]}
    yield "nvidia", {"refuse": [500], "steps": [["end"]]}
    ready = {"on_open": [{"type": "Connected"}]}
    yield "flux", {**ready, "steps": [
        ["audio", 1600], info("StartOfTurn", "Hel"), info("Update", "Hello"), info("EagerEndOfTurn", "Hello"), info("TurnResumed"), info("Update", "Hello you"), info("EndOfTurn", "Hello you."),
        ["settings", {"eot_threshold": 0.8, "keyterm": ["a"]}], ["settings", {"numerals": True}], ["message", {"type": "ConfigureSuccess"}], ["message", {"type": "ConfigureFailure", "error_code": "X", "description": "d"}],
        ["settings", {"model": "flux-general-multi", "language_hints": ["es"]}], ["end"]]}
    yield "flux", {**ready, "settings": {"redact": "pci", "eot_timeout_ms": 700}, "options": {"tag": ["a b"], "mip_opt_out": False, "vad_force_turn_endpoint": True}, "steps": [
        info("StartOfTurn", "Hel"), ["start"], ["stop", 0.2], info("EndOfTurn", "Hello.", trigger="manual"), ["cancel"]]}
    yield "flux", {**ready, "options": {"enable_eager_end_of_turn": True}, "steps": [info("StartOfTurn", "Hel"), info("EagerEndOfTurn", "Hello"), info("TurnResumed"), info("Update", "Hello you"), ["close", 1000, ""], ["end"]]}
    yield "flux", {**ready, "steps": [info("StartOfTurn", "Hel"), ["message", {"type": "Error", "code": "UNPARSABLE_CLIENT_MESSAGE", "description": "no"}], ["end"]]}
    yield "flux", {**ready, "steps": [info("StartOfTurn", "Hel"), ["message", {"type": "Error", "code": "NET-0001"}], ["end"]]}
    yield "flux", {"refuse": [429], "steps": [["end"]]}
    yield "flux", {"options": {"connection_timeout": 0.3}, "steps": [["wait", 0.4], ["end"]]}


class Clock(tts.Clock):
    """The scenario's clock, which the Flux service measures playback with."""

    latest = None

    def __init__(self):
        super().__init__()
        Clock.latest = self


tts.Clock = Clock
flux_base.monotonic = lambda: Clock.latest.now / 1e9 if Clock.latest else 0.0
AWS_KEYS = {"AWS_ACCESS_KEY_ID": lib.KEY, "AWS_SECRET_ACCESS_KEY": lib.SECRET}
world = None


class Audio(lib.HttpAnswer):
    rest = b""

    async def read(self, size):
        """What is there, up to that size."""
        if not self.rest:
            self.rest = await anext(self.chunks, b"")
        out, self.rest = self.rest[:size], self.rest[size:]
        return out


async def respond(request):
    """The answer to a request for a whole audio."""
    events = world.request(request.method, request.url, lib.shown_headers(request), json.loads(request.body))
    head = await events.get()
    return (Audio if head == 200 else lib.HttpAnswer)(request.url, head, {}, tts.Response(head, events).chunks())


def make(this, provider, config):
    global world
    world = this
    cls = {"flux": flux_tts.DeepgramFluxSageMakerTTSService, "aura": deepgram_tts.DeepgramSageMakerTTSService, "magpie": nvidia_tts.NvidiaSageMakerTTSService, "magpie_http": nvidia_tts.NvidiaSageMakerHTTPTTSService}[provider]
    names = {"sample_rate": "sample_rate", "stop_frame_timeout": "stop_frame_timeout_s"}
    common = {theirs: config[ours] for ours, theirs in names.items() if ours in config}
    if config.get("token") or provider == "flux":
        common["text_aggregation_mode"] = tts.TextAggregationMode.TOKEN if config.get("token") else tts.TextAggregationMode.SENTENCE
    common |= config.get("options", {})
    return cls(endpoint_name="endpoint", region="us-east-2", settings=cls.Settings(**config.get("settings", {})), name="tts", **common)


def tts_cases():
    do, say, b64, server = tts.do, tts.say, tts.b64, tts.server
    sound = lambda n: do("binary", b64=b64(n))
    data = lambda n: server(type="conversation.item.speech.data", audio=b64(n))
    done = server(type="conversation.item.speech.completed")
    flushed = server(type="Flushed", sequence_id=0)
    full = lambda *sizes: [do("head", status=200), *(do("data", b64=b64(n)) for n in sizes), do("done")]
    error = lambda status, **body: [do("head", status=status), do("data", text=json.dumps(body)), do("done"), do("wait", secs=0.2)]
    quick = {"stop_frame_timeout": 0.15}
    yield "aura turn", "aura", {"metrics": True}, [*say("Hello there. ", "Bye now."), sound(480), sound(100), server(type="Metadata", request_id="r"), flushed, server(type="Warning", description="w"), *say("More."), sound(10), flushed]
    yield "aura settings", "aura", {"settings": {"voice": "aura-2-thalia-en"}, "rate": 8000}, [do("update", delta={"voice": "aura-2-zeus-en"}), *say("Hi."), sound(50), flushed]
    yield "aura tokens", "aura", {"token": True, "metrics": True}, [do("llm_start"), do("llm", text="Hi"), do("llm", text=" you."), do("llm_end"), sound(10), flushed]
    yield "aura interrupted", "aura", {}, [*say("Hello there. ", "More."), sound(480), tts.INTERRUPT, server(type="Cleared"), *say("Again."), sound(10), flushed]
    yield "aura broken", "aura", {}, [*say("Hello."), sound(480), do("drop")]
    yield "aura refused", "aura", {"refusal": "no route"}, [do("wait", secs=0.2)]
    meta = server(type="SpeechMetadata", speech_id="s", audio_duration_ms=100)
    hello = server(type="Connected", request_id="r")
    # `wait` lets the audio play.
    yield "flux turn", "flux", {"token": True, "metrics": True, "rate": 8000}, [hello, do("llm_start"), do("llm", text="Hi"), do("llm", text=" you."), do("llm_end"), server(type="SpeechStarted"), sound(480), flushed, sound(100), meta, *say("More."), sound(10), meta]
    yield "flux sentences", "flux", {"settings": {"voice": "flux-alexis-en", "speed": 1.1, "expressivity": -1, "normalize_volume": True}, "options": {"mip_opt_out": True, "tag": ["a b", "c&d"]}}, [*say("Hello there. ", "Bye."), sound(480), meta]
    yield "flux settings", "flux", {"token": True}, [do("update", delta={"speed": 1.2}), server(type="ConfigureSuccess"), do("update", delta={"speed": None}), server(type="ConfigureFailure", code="BAD", field="speed", value=9.5, description="too fast"),
        server(type="ConfigureFailure"), do("update", delta={"voice": "flux-alexis-en", "speed": 0.9}), do("update", delta={"expressivity": 2})]
    yield "flux interrupted", "flux", {"token": True, "rate": 8000}, [hello, *say("Hello there."), sound(8000), do("wait", secs=0.125), tts.INTERRUPT, server(type="SpeechInterrupted", audio_played_ms=125, text_spoken="Hello"), *say("Again."), sound(8000), do("wait", secs=0.125), tts.INTERRUPT, tts.INTERRUPT]
    yield "flux interrupted after its end", "flux", {"token": True, "rate": 8000}, [hello, *say("Hello there."), sound(16000), meta, do("wait", secs=0.2), tts.INTERRUPT, server(type="SpeechInterrupted", audio_played_ms=200, text_spoken="Hello"), tts.INTERRUPT]
    yield "flux played out", "flux", {"token": True, "rate": 8000}, [hello, *say("Hello there."), sound(800), meta, do("wait", secs=0.2), tts.INTERRUPT, tts.INTERRUPT]
    yield "flux errors", "flux", {"token": True}, [*say("Hello."), server(type="Warning", code="NO_ACTIVE_SPEECH"), server(type="Error", code="E", description="bad"), server(type="Error"), sound(480), do("drop")]
    yield "flux refused", "flux", {**quick, "token": True, "refusal": "no route"}, [*say("Hi."), do("wait", secs=0.2), do("refuse"), *say("Now."), sound(10), meta]
    yield "magpie turn", "magpie", {"metrics": True, "rate": 8000}, [*say("  Hello there. ", "Bye now."), data(3000), data(6000), data(10), sound(20), done, *say("More."), data(9000)]
    yield "magpie nothing to say", "magpie", quick, [*say("... "), do("wait", secs=0.2)]
    yield "magpie interrupted", "magpie", {"rate": 8000}, [*say("Hello there."), data(9000), do("bot_started"), tts.INTERRUPT, *say("Again."), data(9000)]
    yield "magpie errors", "magpie", {"settings": {"voice": "v", "language": "de-DE"}, "rate": 8000}, [*say("Hello."), server(type="error", message="no voice"), server(type="error", code=4)]
    yield "magpie refused", "magpie", {**quick, "refusal": "no route"}, [*say("Hi."), do("wait", secs=0.2)]
    yield "http turn", "magpie_http", {"metrics": True, "rate": 8000}, [*say(" Hello there. ", "Bye é."), *full(9000, 9002), *full(100)]
    yield "http refused", "magpie_http", quick, [*say("Hi."), *error(424, Message="Received server error (500) from primary", OriginalStatusCode=500)]
    yield "http denied", "magpie_http", {**quick, "metrics": True}, [*say("Hi."), *error(403, Message="no", __type="AccessDeniedException")]


async def record_tts():
    os.environ.update(AWS_KEYS)
    lib.Clock(0).install()
    lib.answer_with(respond)
    tts.make = make
    # The first client loads the service's model, which must not take a step's time.
    await tts.play("magpie_http", {}, tts.say("Warm up."))
    out = [{"name": name, "provider": provider, "config": config, "steps": await tts.play(provider, config, steps)} for name, provider, config, steps in tts_cases()]
    text = ",\n".join(json.dumps(s, ensure_ascii=False, separators=(",", ":")) for s in out)
    said = [[w, i, format_deepgram_pronunciation(w, i)] for w, i in [("dupilumab", "duːˈpɪljuːmæb"), ("a", "ə" * 15), ("a", "ə" * 16), ("long" * 9, "ə" * 129), ("say \"é\"", "/ˈsɛ i/"), ("x", " "), ("tacos", "[ˈtɑkoʊs]")]]
    (OUT / "sagemaker_tts.json").write_text(f'{{"pronunciations":{json.dumps(said, ensure_ascii=False)},\n"scenarios":[\n{text}\n]}}\n')


async def record_stt():
    out = []
    for name, case in stt_cases():
        out.append(await h.play({"service": name} | case, build))
    lines = ",\n".join(json.dumps(c, ensure_ascii=False, separators=(",", ":")) for c in out)
    (OUT / "sagemaker_stt.json").write_text(f"[\n{lines}\n]\n")
    # Flux leaves a session that it never confirmed running.
    os._exit(0)


# Each harness has a clock of its own that it puts in place of the system's.
child = os.fork()
if child == 0:
    asyncio.run(record_tts())
    os._exit(0)
if os.waitpid(child, 0)[1] != 0:
    sys.exit("recording speech failed")
sibling("stt_streaming_odd")
h = sibling("stt_streaming")
asyncio.run(record_stt())
