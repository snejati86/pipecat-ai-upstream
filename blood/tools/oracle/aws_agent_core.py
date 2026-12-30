"""Record upstream's AgentCore processor for the `pipecat.aws` tests.

    python -P tools/oracle/aws_agent_core.py testdata/aws

A real `AWSAgentCoreProcessor` and a real aiobotocore client, driven like the Bedrock service in aws_bedrock.py.
Nothing is sent.

agent_core.json  the request for a context, and step scripts with the frames of upstream after each step
"""

import asyncio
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


b = sibling("aws_bedrock")
h, lib = b.h, b.lib

import botocore.retryhandler  # noqa: E402
import httpx2  # noqa: E402
from loguru import logger  # noqa: E402

from pipecat.services.aws.agent_core import AWSAgentCoreProcessor  # noqa: E402

ARN = "arn:aws:bedrock-agentcore:us-east-1:123456789012:runtime/agent-a~b"


class Streaming(lib.HttpAnswer):
    """Gives what is there, up to the size asked for, as aiohttp does."""

    rest = b""

    def at_eof(self):
        return False

    async def read(self, size=-1):
        if size is None or size < 0:
            return self.rest + b"".join([c async for c in self.chunks])
        while not self.rest:
            try:
                self.rest = await anext(self.chunks)
            except StopAsyncIteration:
                return b""
        out, self.rest = self.rest[:size], self.rest[size:]
        return out


b.lib.HttpAnswer = Streaming


def build(transport, settings, **kwargs):
    b.current = transport
    keys = {"aws_access_key": lib.KEY, "aws_secret_key": lib.SECRET, "aws_region": "us-east-1", **kwargs.pop("keys", {})}
    return AWSAgentCoreProcessor(ARN, **keys, name="agent", **kwargs)


h.build_service = build


def head(request=0, kind="text/event-stream", **fields):
    return {"op": "head", "request": request, "headers": {"content-type": kind}, **fields}


def line(text):
    return f"data: {json.dumps({'response': text}, ensure_ascii=False)}\n"


def scripts():
    ask, chunk, close = h.send("context"), b.chunk, b.close
    whole = lambda body: [ask, head(kind="application/json"), chunk(body), close()]
    yield "events", [ask, head(), chunk(line("Hello")), chunk("\n" + line(" there é") + "\nevent: x\n" + line("")), h.send("text", text="after"), close()]
    yield "a pause between texts", [ask, head(), chunk(line("One")), {"op": "sleep", "secs": 0.6}, chunk(line("Two")), {"op": "sleep", "secs": 0.6}, {"op": "sleep", "secs": 0.6}, chunk(line("Three")), close()]
    yield "one answer", whole('{"response": "All of it"}')
    yield "an answer without text", whole('{"result": "?"}')
    yield "an answer that is not JSON", whole("oops")
    yield "an answer that is a list", whole("[1]")
    yield "a bad event", [ask, head(), chunk(line("One") + "data: {oops\n" + line("Two")), {"op": "sleep", "secs": 1.0}]
    yield "interrupted", [ask, head(), chunk(line("One")), h.send("interruption"), {"op": "sleep", "secs": 0.4}, ask, head(1), chunk(line("Two"), 1), close(1)]
    yield "interrupted and left", [ask, head(), chunk(line("One")), h.send("interruption"), {"op": "sleep", "secs": 1.0}]
    yield "refused", [ask, *b.error(403, {"message": "no"}, **{"x-amzn-ErrorType": "AccessDeniedException"})]
    yield "throttled", [ask, *b.error(429, {"message": "slow"}, **{"x-amzn-ErrorType": "ThrottlingException"}), {"op": "sleep", "secs": 0.55}, head(1), chunk(line("ok"), 1), close(1)]
    yield "lost", [ask, head(), chunk(line("One")), {"op": "fail", "request": 0, "error": "read"}, {"op": "sleep", "secs": 1.0}]
    yield "ended while open", [ask, head(), chunk(line("One")), h.send("cancel")]
    yield "nothing to ask", [h.send("context", context=c) for c in [
        {"messages": []}, {"messages": [{"role": "assistant", "content": "a"}]}, {"messages": [{"role": "user", "content": ""}]}, {"messages": [{"role": "user"}]},
        {"messages": [{"llm": "aws", "message": {"role": "user", "content": "x"}}]}]]


CONTEXTS = [
    ({"messages": [{"role": "user", "content": "Hi é \"you\""}]}, {}),
    ({"messages": [{"role": "user", "content": "old"}, {"role": "system", "content": [{"type": "text", "text": "a"}, {"type": "image_url"}, {"type": "text", "text": "b"}]}]}, {"aws_session_token": lib.TOKEN, "aws_region": "eu-west-1"}),
]


async def main(out):
    logger.remove()
    lib.Clock().install()
    lib.answer_with(b.respond)
    botocore.retryhandler.random.random = lambda: 0.5
    requests, scripted = [], []
    for context, keys in [CONTEXTS[0], *CONTEXTS]:
        transport = h.Transport()
        task = asyncio.create_task(build(transport, {}, keys=keys).process_frame(h.LLMContextFrame(h.make_context(context)), h.DOWN))
        while not transport.exchanges:
            await asyncio.sleep(0.001)
        task.cancel()
        r = transport.exchanges[0].request
        headers = {k.lower(): v for k, v in r.headers.items() if k.lower() not in ("user-agent", "content-length", "host")}
        requests.append({"context": context, "keys": keys, "method": r.method, "url": r.url, "headers": headers, "body": r.content.decode()})
    for name, steps in scripts():
        scripted.append({"name": name, "record": (await h.run_script({"steps": steps}))["record"]})
    rows = lambda items: "[\n" + ",\n".join(json.dumps(i, ensure_ascii=False, separators=(",", ":")) for i in items) + "\n]"
    pathlib.Path(out, "agent_core.json").write_text(f'{{"arn":"{ARN}","requests":{rows(requests[1:])},"scripts":{rows(scripted)}}}\n')


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
