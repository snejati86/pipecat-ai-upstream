"""Record edges of upstream's AWS services that the other oracles leave out, for the `pipecat.aws` tests.

    python -P tools/oracle/aws_edges.py testdata/aws

See aws_signing.py for what it needs. Nothing is sent.

edges.json  "endpoints": the address botocore gives a service in a region
            "names": SageMaker's address for the name of an endpoint
            "histories": contexts, and what Nova Sonic is told of them
            "streams": step scripts as in bedrock_streams.json, where a model calls tools that are no longer offered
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

import botocore.session  # noqa: E402

from pipecat.adapters.llm.services.aws_nova_sonic_adapter import AWSNovaSonicLLMAdapter  # noqa: E402

REGIONS = [
    "us-east-1", "ap-southeast-5", "cn-north-1", "cn-northwest-1", "us-gov-west-1", "us-iso-east-1", "us-isob-east-1", "eu-isoe-west-1", "us-isof-south-1",
    "eusc-de-east-1", "cn-new-7", "mars-1", "local",
]
CALL = {"id": "c", "type": "function", "function": {"name": "get_time", "arguments": "{}"}}
USED = {"messages": [{"role": "user", "content": "q"}, {"role": "assistant", "tool_calls": [CALL]}, {"role": "tool", "tool_call_id": "c", "content": "r"}, {"role": "user", "content": "And now?"}]}
OFFERED = [{"name": "get_time", "description": "The time", "properties": {}, "required": []}]


def client(service, region):
    return botocore.session.get_session().create_client(service, region_name=region, aws_access_key_id=lib.KEY, aws_secret_access_key=lib.SECRET)


def named(name):
    """Where a request for the endpoint `name` would go."""
    sagemaker, seen = client("sagemaker-runtime", "us-east-1"), []

    def stop(request, **kwargs):
        seen.append(request.url)
        return botocore.awsrequest.AWSResponse(request.url, 200, {}, lib.types.SimpleNamespace(stream=lambda: iter([b"{}"]), read=lambda *a: b"{}"))

    sagemaker.meta.events.register("before-send.*", stop)
    sagemaker.invoke_endpoint(EndpointName=name, Body=b"")
    return seen[0]


def scripts():
    reply = b.START + b.text(0, "Hm.") + b.tool(1, "get_time", "t1") + b.tool(2, "no_operation", "t2") + b.end("tool_use")
    contexts = {"no tool is left": USED, "a tool is left": {**USED, "tools": OFFERED}, "tools were never used": h.HELLO, "an unused tool": {**h.HELLO, "tools": OFFERED}}
    for name, context in contexts.items():
        yield name, {"functions": [b.WEATHER, b.TIME, {"name": "no_operation"}], "steps": [h.send("context", context=context), *b.answer(0, reply)]}


def histories():
    say = lambda role, content: {"role": role, "content": content}
    part = lambda t: {"type": "text", "text": t}
    own = lambda llm, message: {"llm": llm, "message": message}
    yield [say("user", "a"), own("aws-nova-sonic", say("user", "mine")), own("aws", say("user", "theirs")), say("assistant", "b")]
    yield [own("aws-nova-sonic", say("system", "mine")), say("system", "S"), say("system", "again"), say("developer", "D")]
    yield [say("system", [part("one"), part("two")]), say("user", [part("a"), {"type": "image_url", "image_url": {"url": "x"}}, part(""), part("é")]), say("assistant", [])]
    yield [say("developer", "D"), {"role": "assistant", "tool_calls": [CALL]}, {"role": "tool", "tool_call_id": "c", "content": "r"}, say("assistant", None), say("user", ""), say("user", " ")]
    yield [say("system", ""), say("user", "a")]
    yield [say("system", "S")]
    yield []


async def told(messages, instruction):
    params = await AWSNovaSonicLLMAdapter().get_llm_invocation_params(h.make_context({"messages": messages}), system_instruction=instruction)
    return {"messages": messages, "instruction": instruction, "system": params["system_instruction"], "told": [[m.role.value, m.text] for m in params["messages"]]}


async def main(out):
    b.logger.remove()
    lib.Clock().install()
    lib.answer_with(b.respond)
    await b.record_request({}, h.HELLO, {}, None)  # Loads the description of the service.
    streams = []
    for name, script in scripts():
        streams.append({"name": name, "thoughts": True, **await h.run_script(script)})
        del streams[-1]["bodies"]
    endpoints = {s: {r: client(s, r).meta.endpoint_url for r in REGIONS} for s in ("polly", "bedrock-runtime", "bedrock-agentcore", "sagemaker-runtime")}
    names = {n: named(n) for n in ("my-endpoint", "a b/ü~c")}
    show = lambda v: json.dumps(v, ensure_ascii=False, separators=(",", ":"))
    history = [await told(m, i) for m in histories() for i in (None, "Own.")]
    lines = ",\n".join(show(s) for s in streams)
    pathlib.Path(out, "edges.json").write_text(f'{{"endpoints":{show(endpoints)},\n"names":{show(names)},\n"histories":{show(history)},\n"streams":[\n{lines}\n]}}\n')


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
