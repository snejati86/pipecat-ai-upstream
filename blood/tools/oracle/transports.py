#!/usr/bin/env python3
"""Record what upstream's transports do, for the tests of pipecat/transports.

usage: PYTHONPATH=<upstream checkout> <upstream python> tools/oracle/transports.py <what> > testdata/transports/<what>.json

  telephony  parse_telephony_websocket on provider messages, whole and mutated
  sampler    which frames VideoInSamplers passes on, for random streams and requests
  resize     Pillow's Image.resize, which upstream fits outgoing images with
"""
import asyncio, base64, copy, json, random, sys
from types import SimpleNamespace
from unittest.mock import MagicMock

from loguru import logger

logger.remove()


# ---- telephony ----


def connect_init(**init):
    return {
        "jsonrpc": "2.0", "method": "SendMessage", "id": "1",
        "params": {"message": {
            "messageId": "m-1", "contextId": "ctx-1", "role": "ROLE_USER",
            "parts": [{"data": {"initSession": init}, "mediaType": "application/json"}],
            "metadata": {"https://docs.aws.amazon.com/connect/a2a/ext/v1/eventType": "INIT_SESSION"},
        }},
    }


PCM = {"encoding": "LINEAR_PCM", "sampleRateHertz": 8000}
TWILIO = {"event": "start", "start": {"streamSid": "MZ1", "callSid": "CA1", "customParameters": {"from_number": "+1", "to_number": "+2", "x": "y"}}}
TELNYX = {"event": "start", "stream_id": "s1", "start": {"call_control_id": "cc1", "media_format": {"encoding": "PCMA"}, "from": "+1", "to": "+2"}}
PLIVO = {"event": "start", "start": {"streamId": "sp", "callId": "cp"}}
EXOTEL = {"event": "start", "start": {"stream_sid": "es", "call_sid": "ec", "account_sid": "ea", "from": "+1", "to": "+2", "custom_parameters": {"a": 1}}}
VOICE = connect_init(
    instanceArn="arn:i", contactArn="arn:c", supportedFinishTypes=["COMPLETE"], history=[{"role": "ROLE_USER"}],
    contactContext={"channel": "VOICE"}, audioInputConfiguration=PCM, audioOutputConfiguration=PCM, interactionMode="DELEGATE")
EVAL = {"label": "rtvi-ai", "type": "client-message", "id": "e", "data": {"t": "eval-connect", "d": {"skip_tts": True, "capture_bot_audio": "yes"}}}
CONNECTED = {"event": "connected", "protocol": "Call", "version": "1.0.0"}

CASES = [
    [], ["", ""], ["not json"], ["not json", json.dumps(PLIVO)], [json.dumps(CONNECTED), "not json"], ["[]"], ["1", "2"],
    *[[json.dumps(m)] for m in (TWILIO, TELNYX, PLIVO, EXOTEL, VOICE, EVAL, connect_init())],
    *[[json.dumps(CONNECTED), json.dumps(m), "{}"] for m in (TWILIO, TELNYX, PLIVO, EXOTEL, VOICE, EVAL)],
    [json.dumps(TWILIO), json.dumps(PLIVO)], [json.dumps(CONNECTED), json.dumps(CONNECTED)],
]


def paths(value, here=()):
    if isinstance(value, dict):
        for k, v in value.items():
            yield here + (k,)
            yield from paths(v, here + (k,))
    elif isinstance(value, list):
        for i, v in enumerate(value):
            yield here + (i,)
            yield from paths(v, here + (i,))


def mutate(message, rng):
    """Remove or replace one thing somewhere in the message."""
    message = copy.deepcopy(message)
    *way, last = rng.choice(list(paths(message)))
    at = message
    for k in way:
        at = at[k]
    how = rng.choice(["drop", None, 7, 0, True, "", "text", [], [1], {}, {"a": "b"}])
    if how == "drop":
        del at[last]
    else:
        at[last] = how
    return message


class Messages:
    def __init__(self, messages):
        self.left, self.read = list(messages), 0

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self.left:
            raise StopAsyncIteration
        self.read += 1
        return self.left.pop(0)


async def parse(messages, generic=False):
    from pipecat.runner.utils import parse_telephony_websocket

    stream = Messages(messages)
    ws = SimpleNamespace(iter_text=lambda: stream, state=SimpleNamespace(pipecat_generic_telephony=generic))
    record = {"messages": messages, "generic": generic}
    try:
        provider, data = await parse_telephony_websocket(ws)
        record |= {"provider": provider, "data": data.model_dump()}
        record["data"].pop("init_message", None)
    except Exception as e:
        record["error"] = type(e).__name__
    record["read"] = stream.read
    return record


async def telephony():
    rng = random.Random(1)
    out = [await parse(c) for c in CASES] + [await parse([json.dumps(VOICE)], True)]
    for _ in range(300):
        message = json.dumps(mutate(rng.choice([TWILIO, TELNYX, PLIVO, EXOTEL, VOICE, EVAL]), rng))
        out.append(await parse(rng.choice([[message], [json.dumps(CONNECTED), message]])))
    return out


# ---- sampler ----


async def sampler():
    import pipecat.transports.video_in_sampler as module

    clock = SimpleNamespace(now=0.0)
    module.time = SimpleNamespace(monotonic=lambda: clock.now, time=lambda: clock.now)
    rng = random.Random(2)
    out = []
    for _ in range(40):
        samplers = module._VideoInSamplers()
        rate = rng.choice([None, 0, 1, 2, 5, 15, 30])
        samplers.capture("p", "camera", rate)
        source_rate = rng.choice([1, 10, 29.97, 30, 60])
        # Times in whole microseconds, so that both sides see the same instants.
        t, steps = 100_000_000, []
        for _ in range(60):
            t += round(1_000_000 / source_rate * rng.uniform(0.7, 1.3)) + (rng.randrange(3_000_000) if rng.random() < 0.05 else 0)
            asks = rng.random() < 0.1
            request = object() if asks else None
            if asks:
                samplers.add_request("p", "camera", request)
            clock.now = t / 1e6
            passed, answered = samplers.sample("p", "camera")
            steps.append([t, int(asks), int(passed), int(answered is not None)])
        out.append({"rate": rate, "steps": steps})
    return out


# ---- resize ----


async def resize():
    """Pillow 13 picks which axis to resize first, which older ones did not. The order shows only where a
    value is cut off at 0 or 255 in between. These records have the width go first, or one axis only."""
    from PIL import Image

    rng = random.Random(3)
    bands = {"RGB": 3, "RGBA": 4, "L": 1, "LA": 2, "P": 1, "CMYK": 4, "YCbCr": 3}
    out = []
    for i in range(60):
        mode = list(bands)[i % len(bands)]
        size = (rng.randint(1, 24), rng.randint(1, 24))
        to = (rng.randint(1, 24), rng.randint(1, 24))
        kind = rng.choice(["noise", "edges"])
        n = size[0] * size[1] * bands[mode]
        data = bytes(rng.randrange(256) if kind == "noise" else rng.choice([0, 255]) for _ in range(n))
        if mode in ("RGBA", "LA"):
            to = rng.choice([(to[0], size[1]), (size[0], to[1])])
        made = Image.frombytes(mode, size, data)
        if mode != "P":
            made = made.resize((to[0], size[1]))
        made = made.resize(to).tobytes()
        b64 = lambda b: base64.b64encode(b).decode()
        out.append({"mode": mode, "size": size, "to": to, "image": b64(data), "resized": b64(made)})
    return out


if __name__ == "__main__":
    records = asyncio.run({"telephony": telephony, "sampler": sampler, "resize": resize}[sys.argv[1]]())
    print("[" + ",\n".join(json.dumps(r, separators=(",", ":")) for r in records) + "]")
