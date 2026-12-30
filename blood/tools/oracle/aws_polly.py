"""Record what upstream's Polly service sends and pushes, for the `pipecat.aws` tests.

    python -P tools/oracle/aws_polly.py testdata/aws

Runs scenarios through the harness of tts.py. See aws_signing.py for what it needs. Nothing is sent.

polly.json  scenarios as in testdata/tts/providers.json, with the signature of each request
"""

import importlib.util
import json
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

import asyncio  # noqa: E402

from pipecat.services.aws.tts import AWSPollyTTSService, language_to_aws_language  # noqa: E402
from pipecat.transcriptions.language import Language  # noqa: E402

world = None


async def respond(request):
    body = request.body.decode()
    events = world.request(request.method, request.url, lib.shown_headers(request), json.loads(body))
    head = await events.get()
    if isinstance(head, Exception):
        raise head
    return lib.HttpAnswer(request.url, head, {}, tts.Response(head, events).chunks())


def make(this, provider, config):
    global world
    world = this
    settings = dict(config.get("settings", {}))
    if settings.get("language") in Language._value2member_map_:
        settings["language"] = Language(settings["language"])
    keys = config.get("keys", {"aws_access_key_id": lib.KEY, "api_key": lib.SECRET})
    names = {"sample_rate": "sample_rate", "stop_frame_timeout": "stop_frame_timeout_s"}
    common = {theirs: config[ours] for ours, theirs in names.items() if ours in config}
    return AWSPollyTTSService(**keys, region=config.get("region", "us-east-1"), settings=AWSPollyTTSService.Settings(**settings), name="tts", **common)


def scenarios():
    do, say, b64 = tts.do, tts.say, tts.b64
    full = lambda n: [do("head", status=200), do("data", b64=b64(n)), do("done")]
    dressed = {"voice": "Matthew", "engine": "standard", "language": "en-GB", "pitch": "high", "rate": "slow", "volume": "loud", "lexicon_names": ["w3c", "x"]}
    error = lambda status, **body: [do("head", status=status), do("data", text=json.dumps(body)), do("done"), do("wait", secs=0.2)]
    quick = {"stop_frame_timeout": 0.15}
    yield "turn", {"metrics": True, "resampled": True}, [*say("Hello there. ", "Bye <you> & 'me' \"é\"."), do("head", status=200), do("data", b64=b64(9000)), do("data", b64=b64(6000)), do("done"), *full(100)]
    yield "pieces", {"sample_rate": 8000, "rate": 8000}, [*say("Hi."), do("head", status=200), do("data", b64=b64(4000)), do("data", b64=b64(4001)), do("done")]
    yield "dressed", {"settings": dressed, "sample_rate": 16000, "rate": 16000}, [*say("Hi."), *full(10)]
    yield "no pitch", {"settings": {**dressed, "engine": "neural", "volume": None, "rate": ""}, "sample_rate": 16000, "rate": 16000}, [*say("Hi."), *full(10)]
    yield "session token", {"keys": {"aws_access_key_id": lib.KEY, "api_key": lib.SECRET, "aws_session_token": lib.TOKEN}, "region": "eu-west-1", "sample_rate": 16000, "rate": 16000}, [*say("Hi."), *full(10)]
    yield "change", {"sample_rate": 16000, "rate": 16000}, [do("update", delta={"voice": "Amy", "engine": "generative"}), *say("Hi."), *full(10)]
    yield "interrupted", {"sample_rate": 16000, "rate": 16000}, [*say("Hi there. ", "More."), do("head", status=200), do("data", b64=b64(100)), tts.INTERRUPT, *say("Again."), *full(10)]
    yield "refused", quick, [*say("Hi."), *error(400, code="InvalidSsmlException", message="Invalid SSML request")]
    yield "refused by type", quick, [*say("Hi."), *error(403, __type="com.amazon.coral#AccessDeniedException", Message="no é")]
    yield "refused without a name", quick, [*say("Hi."), *error(404, message="gone")]
    yield "no voice", {**quick, "settings": {"voice": None}}, [*say("Hi."), do("wait", secs=0.2)]
    yield "no audio", {**quick, "metrics": True}, [*say("Hi."), do("head", status=200), do("done"), do("wait", secs=0.2)]


async def main():
    lib.Clock(0).install()
    lib.answer_with(respond)
    tts.make = make
    out = []
    # The first client loads the service's model, which must not take a step's time.
    await tts.play("polly", {}, tts.say("Warm up."))
    for name, config, steps in scenarios():
        out.append({"name": name, "provider": "polly", "config": config, "steps": await tts.play("polly", config, steps)})
    languages = {code.value: language_to_aws_language(code) for code in Language}
    text = ",\n".join(json.dumps(s, ensure_ascii=False, separators=(",", ":")) for s in out)
    (OUT / "polly.json").write_text(f'{{"languages":{json.dumps(languages, separators=(",", ":"))},\n"scenarios":[\n{text}\n]}}\n')


asyncio.run(main())
