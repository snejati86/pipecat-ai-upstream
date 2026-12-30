"""Record what upstream's Transcribe service sends and pushes, for the `pipecat.aws` tests.

    python -P tools/oracle/aws_transcribe.py testdata/aws

Runs cases through the harness of stt_streaming.py, against a server on this machine. See aws_signing.py for what it
needs. The keys are AWS's documented examples.

transcribe.json  "cases" as in testdata/stt_streaming, "urls": presigned addresses, "languages": the codes
"""

import asyncio
import base64
import importlib.util
import json
import pathlib
import random
import sys


def sibling(name):
    spec = importlib.util.spec_from_file_location(name, pathlib.Path(__file__).with_name(f"{name}.py"))
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


lib = sibling("aws_lib")
sibling("stt_streaming_odd")
h = sibling("stt_streaming")

from botocore.eventstream import EventStreamMessage  # noqa: E402, F401
from smithy_aws_event_stream.events import EventMessage  # noqa: E402

from pipecat.services.aws import utils  # noqa: E402
from pipecat.services.aws.stt import AWSTranscribeSTTService  # noqa: E402
from pipecat.transcriptions.language import Language  # noqa: E402

START = 1_700_000_000_000
STEP = 160  # What the replay lets pass after each step, in milliseconds.
clock = lib.Clock(START).install(utils)
KEYS = {"access_key": lib.KEY, "secret_key": lib.SECRET, "session_token": None}
real_quiet = h.quiet


async def quiet(*logs):
    await real_quiet(*logs)
    clock.ms += STEP


h.quiet = quiet


class Fakes(h.Fakes):
    async def connect(self, uri, **kwargs):
        # `websockets` sends these itself.
        own = {"Sec-WebSocket-Key", "Sec-WebSocket-Version", "Connection"}
        assert own <= set(kwargs["additional_headers"]) and kwargs.pop("subprotocols") == ["mqtt"]
        kwargs["additional_headers"] = {k: v for k, v in kwargs["additional_headers"].items() if k not in own}
        return await super().connect(uri, **kwargs)


h.Fakes = Fakes


def event(payload, kind="event", **headers):
    data = payload if isinstance(payload, bytes) else json.dumps(payload, ensure_ascii=False).encode()
    headers = {":message-type": kind, ":event-type": "TranscriptEvent", ":content-type": "application/json", **headers}
    return ["binary", base64.b64encode(EventMessage(headers=headers, payload=data).encode()).decode()]


def result(text, partial=False, items=None, **more):
    alternative = {"Transcript": text} | ({"Items": items} if items is not None else {})
    return event({"Transcript": {"Results": [{"Alternatives": [alternative], "IsPartial": partial, **more}]}})


def word(text, speaker=None, kind="pronunciation"):
    return {"Type": kind, "Content": text} | ({"Speaker": speaker} if speaker else {})


def cases():
    hello = [word("Hi", "0"), word("there", "0"), word(".", kind="punctuation"), word("Hello", "1"), word(".", kind="punctuation"), word("Bye", "0")]
    yield {"steps": [["audio", 160], ["user_audio", 320, "ann"], result("Hel", True), result("Hello, é."), ["audio", 1600], result("Bye"), ["end"]]}
    yield {"rate": 24000, "steps": [["audio", 480], result("Hi"), ["cancel"]]}
    yield {"rate": 8000, "metrics": True, "steps": [["audio", 80], ["start"], ["stop", 0.2], result("Hi"), ["end"]]}
    yield {"settings": {"language": "de", "partial_results_stability": "low", "show_speaker_label": True, "speaker_format": "{speaker}: {text}"},
           "steps": [["audio", 160], result("Hi there. Hello. Bye", items=hello), result("Hi there", items=[word("Hi", "0"), word("there")]), result("Odd", items=[word("Hi", "0")]), result("None"), result("Hi", True, items=hello), ["end"]]}
    yield {"steps": [["audio", 160], result("Hi there. Hello.", items=hello[:5]), ["settings", {"show_speaker_label": True}], ["audio", 160], result("Hi there. Hello.", items=hello[:5]), ["settings", {"speaker_format": "<{speaker_number}> {text}"}], result("Hi there. Hello.", items=hello[:5]), ["settings", {"speaker_format": "<{speaker_number}> {text}"}], ["end"]]}
    choice = {"language_options": ["en", "es-ES", "en-US", "fr"], "preferred_language": "es"}
    yield {"settings": choice, "steps": [["audio", 160], result("Hola", LanguageCode="es-ES"), result("Hm"), result("Bon", True, LanguageCode="fr-FR"), ["end"]]}
    yield {"settings": choice | {"identify_multiple_languages": True, "preferred_language": None}, "steps": [result("Hola", LanguageCode="es-US"), ["end"]]}
    yield {"steps": [
        ["settings", {"identify_multiple_languages": True}], ["settings", {"preferred_language": "en"}], ["settings", {"language_options": ["en"]}],
        ["settings", {"language_options": ["en", "de"], "preferred_language": "fr"}], ["settings", {"language_options": ["en", "de"], "preferred_language": "de-DE"}],
        ["start"], ["settings", {"language_options": None}], ["settings", {"preferred_language": None, "language_options": None, "language": "nl"}], ["turn_end"], ["end"]]}
    for bad in ({"identify_multiple_languages": True}, {"preferred_language": "en"}, {"language_options": ["en", "en-US"]}, {"language_options": ["en", "de"], "preferred_language": "xx"}):
        yield {"settings": bad, "steps": []}
    yield {"steps": [
        event({"Message": "Too slow."}, "exception"), event({"Reason": "x"}, "exception"), event({"Message": "x"}, "error"), event(b"not json"), event(b"not json", "exception"), event({"Transcript": {"Results": []}}),
        event({"Transcript": {"Results": [{"Alternatives": []}]}}), event({"Transcript": {"Results": [{"Alternatives": [{}]}]}}), event({"Transcript": {"Results": [{"Alternatives": [{"Transcript": "Yes"}]}]}}), event({}),
        ["binary", base64.b64encode(b"\0" * 40).decode()], ["message", "text"], result("Hi"), ["end"]]}
    yield {"steps": [["audio", 160], ["close", 1000, ""], ["audio", 160], ["drop"], result("Again"), ["end"]]}
    yield {"options": {"token": True}, "steps": [["end"]]}
    yield {"refuse": [403], "steps": [["audio", 160], result("Hi"), ["end"]]}


def build(case, session):
    token = lib.TOKEN if case.get("options", {}).get("token") else None
    return AWSTranscribeSTTService(
        aws_access_key_id=lib.KEY, api_key=lib.SECRET, aws_session_token=token, region="us-east-1", name="AWSTranscribeSTTService",
        settings=AWSTranscribeSTTService.Settings(**{k: Language(v) if k == "language" else v for k, v in case.get("settings", {}).items()}),
    )


def urls():
    rng = random.Random(5)
    for _ in range(40):
        take = lambda *of: rng.choice(of)
        given = {
            "language_code": take(None, "en-US", "de-DE"), "identify_language": take(True, False), "identify_multiple_languages": take(True, False),
            "language_options": take(None, [], ["en-US", "es-US"]), "preferred_language": take(None, "en-US"), "media_encoding": take("pcm", "ogg-opus", ""),
            "sample_rate": take(0, 8000, 16000), "number_of_channels": take(1, 2), "enable_partial_results_stabilization": take(True, False),
            "partial_results_stability": take("high", "low", ""), "vocabulary_name": take(None, "words"), "vocabulary_filter_name": take(None, "rude"),
            "show_speaker_label": take(True, False), "enable_channel_identification": take(True, False),
        }
        region, token = take("us-east-1", "eu-west-1"), take(None, lib.TOKEN)
        clock.ms = rng.randrange(START)
        url = utils.get_presigned_url(region=region, credentials=KEYS | {"session_token": token}, **given)
        yield {k: v for k, v in given.items() if v} | {"stabilize": given["enable_partial_results_stabilization"], "region": region, "token": token, "ms": clock.ms, "url": url}


async def main():
    out = []
    for case in cases():
        clock.ms = START
        out.append(await h.play(case, build))
    service = build({}, None)
    languages = {code.value: service.language_to_service_language(code) for code in Language}
    lines = lambda items: "[\n" + ",\n".join(json.dumps(i, ensure_ascii=False, separators=(",", ":")) for i in items) + "\n]"
    text = f'{{"languages":{json.dumps(languages, separators=(",", ":"))},\n"urls":{lines(urls())},\n"cases":{lines(out)}}}\n'
    pathlib.Path(sys.argv[1], "transcribe.json").write_text(text)


asyncio.run(main())
