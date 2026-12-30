"""Record what botocore, AWS's Python SDKs and upstream sign, for the `pipecat.aws` tests.

    python -P tools/oracle/aws_signing.py testdata/aws

Needs a Python with upstream and its `aws`, `aws-nova-sonic` and `sagemaker` extras (the versions of upstream's
uv.lock). The keys are AWS's documented examples, the clock stands still, and nothing is sent.

signing.json  "requests": HTTP requests and the headers `botocore.auth.SigV4Auth` adds
              "events": event-stream messages by `botocore` and upstream, with what they decode to
              "streams": duplex requests of the Bedrock and SageMaker SDKs, and the signed messages that follow
"""

import asyncio
import importlib.util
import json
import pathlib
import random
import sys

from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from botocore.eventstream import EventStreamMessage, MessagePrelude, crc32
from smithy_aws_event_stream._private.serializers import EventHeaderEncoder
from smithy_aws_event_stream.events import EventMessage

from pipecat.services.aws import utils
from pipecat.services.aws.nova_sonic.llm import AWSNovaSonicLLMService
from pipecat.services.aws.sagemaker.bidi_client import SageMakerBidiClient

spec = importlib.util.spec_from_file_location("aws_lib", pathlib.Path(__file__).with_name("aws_lib.py"))
lib = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lib)


def requests():
    base = "https://bedrock-runtime.us-east-1.amazonaws.com"
    yield "POST", f"{base}/model/us.amazon.nova-lite-v1%3A0/converse-stream", {"Content-Type": "application/json"}, '{"a": 1}'
    yield "POST", "https://polly.eu-west-1.amazonaws.com/v1/speech", {"Content-Type": "application/json", "User-Agent": "x"}, "é"
    yield "GET", "https://example.amazonaws.com/", {}, ""
    yield "GET", "https://example.amazonaws.com:443", {}, ""
    yield "GET", "https://example.amazonaws.com:8443/a//b/./c/../d/", {"My-Header": "  a   b  c "}, ""
    yield "GET", "https://example.amazonaws.com/%E1%88%B4/x y~_-.*", {}, ""
    yield "GET", "https://example.amazonaws.com/?b=2&a=1&a=0&A=%20&flag", {"Expect": "x", "Transfer-Encoding": "chunked"}, ""
    yield "PUT", "https://example.amazonaws.com/..", {"host": "other.test", "X-Amzn-Trace-Id": "1"}, "body"
    rng = random.Random(1)
    for _ in range(40):
        path = "".join(rng.choice(["/", "a", "%2F", "%3A", "..", ".", "/", "é", "~", "+", "="]) for _ in range(rng.randint(0, 9)))
        query = "&".join(
            rng.choice("abAB") + rng.choice(["", "=", "=1", "=%2F", "=x=y", "=+"]) for _ in range(rng.randint(0, 4))
        )
        headers = {rng.choice(["X-B", "x-a", "Zeta", "accept"]): rng.choice(["1", " 2  3", "ü", ""]) for _ in range(3)}
        yield rng.choice(["GET", "POST"]), "https://h.test/" + path + (f"?{query}" if query else ""), headers, rng.choice(["", "x" * 70])


def signed():
    for i, (method, url, headers, body) in enumerate(requests()):
        token = lib.TOKEN if i % 3 == 0 else None
        ms = 1440938160000 + i * 86_399_777
        clock.ms = ms
        request = AWSRequest(method=method, url=url, headers=dict(headers), data=body.encode())
        SigV4Auth(Credentials(lib.KEY, lib.SECRET, token), "service", "us-east-1").add_auth(request)
        yield {"method": method, "url": url, "headers": headers, "body": body, "token": token or "", "ms": ms, "out": dict(request.headers.items())}


def events():
    import datetime
    import uuid

    yield {"by": "upstream", "headers": [], "payload": b"\x00\x01\xff".hex(), "wire": utils.build_event_message(b"\x00\x01\xff").hex()}
    yield {"by": "upstream", "headers": [], "payload": "", "wire": utils.build_event_message(b"").hex()}
    encoder = EventHeaderEncoder()
    from smithy_aws_event_stream.events import Byte, Long, Short

    headers = {
        "yes": True, "no": False, "byte": Byte(-2), "short": Short(-300), "int": -70000, "long": Long(-(2**40)), "min": Long(-(2**63)),
        "binary": b"\x00\xfe", "text": "häder", "at": datetime.datetime.fromtimestamp(1440938160.123, datetime.UTC),
        "id": uuid.UUID(int=0x0102030405060708090A0B0C0D0E0F10),
    }
    wire = EventMessage(headers=headers, payload=b"{}").encode()
    message = EventStreamMessage(*parse(wire))
    yield {"by": "smithy", "names": list(message.headers), "payload": message.payload.hex(), "wire": wire.hex()}


def parse(wire):
    from botocore.eventstream import EventStreamBuffer

    buffer = EventStreamBuffer()
    buffer.add_data(wire)
    m = buffer.next()
    return m.prelude, m.headers, m.payload, m.crc


async def streams():
    async def finish(name, exchange, send, close):
        for step in range(3):
            clock.ms += 86_400_123
            await send(step)
            await asyncio.sleep(0.01)
        await close()
        await asyncio.sleep(0.01)
        return {"name": name, **exchange.describe(), "sent": [m.hex() for m in exchange.sent]}

    clock.ms = 1440938160123
    transport = lib.Transport(on_open=lambda e: e.head())
    nova = AWSNovaSonicLLMService(secret_access_key=lib.SECRET, access_key_id=lib.KEY, session_token=lib.TOKEN, region="us-east-1")
    client = nova.create_client()
    client._config.transport = transport
    stream = await nova.open_stream(client)
    yield await finish("nova", transport.exchanges[0], lambda i: nova.send_event(json.dumps({"event": i}), stream), stream.input_stream.close)
    clock.ms = 1440938160999
    transport = lib.Transport(on_open=lambda e: e.head())
    import os

    os.environ.update(AWS_ACCESS_KEY_ID=lib.KEY, AWS_SECRET_ACCESS_KEY=lib.SECRET)
    bidi = SageMakerBidiClient("my-endpoint", "us-east-2", "v1/listen", "model=nova-3&language=en&x=a%20b")
    bidi._initialize_client()._config.transport = transport
    await bidi.start_session()
    sends = [lambda: bidi.send_audio_chunk(b"\x01\x02"), lambda: bidi.send_json({"type": "KeepAlive"}), lambda: bidi.send_data(b"x")]
    yield await finish("sagemaker", transport.exchanges[0], lambda i: sends[i](), bidi.close_session)


def main():
    out = pathlib.Path(sys.argv[1])
    out.mkdir(parents=True, exist_ok=True)

    async def collect():
        return [s async for s in streams()]

    data = {"requests": list(signed()), "events": list(events()), "streams": asyncio.run(collect())}
    (out / "signing.json").write_text(json.dumps(data, indent=1, ensure_ascii=False) + "\n")


clock = lib.Clock().install()
if __name__ == "__main__":
    main()
