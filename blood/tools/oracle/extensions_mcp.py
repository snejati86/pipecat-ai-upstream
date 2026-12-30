"""Record what upstream's `MCPClient` and the MCP SDK under it send to a scripted server, and what they make of the replies.

    python -I tools/oracle/extensions_mcp.py testdata/extensions/mcp.json DIR_WITH_THE_MCP_PACKAGE

Each scenario has the client's options, `replies` (JSON-RPC method: the [status, headers, body] of each request in turn, the
last of which repeats, and with status 0 the connection breaks; `$ID` is the request's id, and GET stands for the request that resumes a stream), the `calls` to make,
the `requests` seen, the `tools` and `results`. `schemas` holds [input schema, fixed arguments, properties, required].
"""

import asyncio
import json
import sys
import tempfile
from pathlib import Path

sys.path.append(sys.argv[2])

from aiohttp import web  # noqa: E402
from mcp import StdioServerParameters  # noqa: E402
from mcp.client.session_group import SseServerParameters, StreamableHttpParameters  # noqa: E402

from pipecat.services.mcp_service import MCPClient  # noqa: E402

JSON = {"Content-Type": "application/json"}
SSE = {"Content-Type": "text/event-stream"}
SESSION = {"Mcp-Session-Id": "s-1"}


def result(value):
    return '{"jsonrpc":"2.0","id":$ID,"result":' + json.dumps(value, separators=(",", ":")) + "}"


def error(code, message, id="$ID"):
    return '{"jsonrpc":"2.0","id":' + id + ',"error":' + json.dumps({"code": code, "message": message}, separators=(",", ":")) + "}"


def event(data, head=""):
    return f"{head}event: message\ndata: {data}\n\n"


def text(*parts):
    return result({"content": [{"type": "text", "text": p} for p in parts]})


HELLO = result({"protocolVersion": "2025-06-18", "capabilities": {"tools": {}}, "serverInfo": {"name": "s", "version": "1"}})
TOOLS = result(
    {
        "tools": [
            {
                "name": "search",
                "description": "Search.",
                "inputSchema": {"type": "object", "properties": {"q": {"type": "string"}, "mode": {"type": "string"}}, "required": ["q", "mode"]},
            },
            {"name": "bare", "inputSchema": {"type": "object"}},
        ]
    }
)
NOTE = '{"jsonrpc":"2.0","method":"notifications/message","params":{"level":"info","data":"x"}}'
PING = '{"jsonrpc":"2.0","id":"p","method":"ping"}'
BASE = {
    "initialize": [[200, {**JSON, **SESSION}, HELLO]],
    "notifications/initialized": [[202, {}, ""]],
    "tools/list": [[200, JSON, TOOLS]],
    "DELETE": [[200, {}, ""]],
}
CALL = [["search", {"q": "a"}]]
TWICE = [["search", {"q": "a"}], ["bare", {}]]


def http(name, calls, replies=None, **options):
    return {"name": name, "transport": "http", "options": options, "calls": calls, "replies": {**BASE, **(replies or {})}}


def stdio(name, calls, replies):
    base = {k: [[200, {}, entries[0][2]]] for k, entries in BASE.items() if k != "DELETE"}
    return {"name": name, "transport": "stdio", "options": {}, "calls": calls, "replies": {**base, **replies}}


SCENARIOS = [
    http("json", TWICE, {"tools/call": [[200, JSON, text("one", "two")]]}, fixed={"search": {"mode": "pro", "n": 3}}),
    http("filter", CALL, {"tools/call": [[200, JSON, text("one")]]}, filter=["bare"]),
    http("sse", CALL, {"initialize": [[200, {**SSE, **SESSION}, event(HELLO)]], "tools/call": [[200, SSE, event(NOTE) + ": ping\n\n" + event(text("streamed"))]]}),
    http("no session", CALL, {"initialize": [[200, JSON, HELLO]], "tools/call": [[404, {}, "gone"]]}),
    http("session gone", TWICE, {"tools/call": [[404, {}, ""], [200, JSON, text("ok")]]}),
    http("server error", TWICE, {"tools/call": [[500, {}, "oops"], [200, JSON, text("ok")]]}),
    http("error reply", CALL, {"tools/call": [[200, JSON, error(-32602, "Unknown tool")]]}),
    http("error reply with a status", CALL, {"tools/call": [[400, JSON, error(-32602, "Bad arguments", "null")]]}),
    http("long error", CALL, {"tools/call": [[200, JSON, error(-32602, "é" * 201)]]}),
    http("tool error", CALL, {"tools/call": [[200, JSON, result({"content": [{"type": "text", "text": "it broke"}], "isError": True})]]}),
    http("empty result", CALL, {"tools/call": [[200, JSON, text()]]}),
    http("no text", CALL, {"tools/call": [[200, JSON, result({"content": [{"type": "image", "data": "aa==", "mimeType": "image/png"}]})]]}),
    http("accepted", CALL, {"tools/call": [[202, {}, ""]]}),
    http("odd type", CALL, {"tools/call": [[200, {"Content-Type": "text/html"}, "<p>"]]}),
    http("stream without an answer", TWICE, {"tools/call": [[200, SSE, event(NOTE)], [200, JSON, text("again")]]}),
    http(
        "resumed stream",
        CALL,
        {"tools/call": [[200, SSE, "id: 7\nretry: 20\ndata:\n\n"]], "GET": [[200, SSE, event(text("resumed"))]]},
    ),
    http("resuming fails", TWICE, {"tools/call": [[200, SSE, "id: 7\nretry: 20\ndata:\n\n"], [200, JSON, text("later")]], "GET": [[500, {}, ""]]}),
    http("resuming gets no stream", TWICE, {"tools/call": [[200, SSE, "id: 7\nretry: 20\ndata:\n\n"], [200, JSON, text("later")]], "GET": [[200, JSON, text("odd")]]}),
    # The code of a lost connection, which servers also use for errors of their own.
    http("server's own error", TWICE, {"tools/call": [[200, JSON, error(-32000, "Too many requests")], [200, JSON, text("ok")]]}),
    http("cut off", TWICE, {"tools/call": [[0, {}, ""], [200, JSON, text("ok")]]}),
    http("server asks", CALL, {"tools/call": [[200, SSE, event(PING) + event(text("asked"))]], "answer": [[202, {}, ""]]}),
    {
        "name": "sse transport",
        "transport": "sse",
        "options": {},
        "calls": TWICE,
        "replies": {**{k: v for k, v in BASE.items() if k != "DELETE"}, "tools/call": [[200, {}, text("one")]]},
    },
    stdio("stdio", TWICE, {"tools/call": [[200, {}, "starting up\n\n" + NOTE + "\n" + text("one", "\u00e9")]]}),
    stdio("stdio, error reply", CALL, {"tools/call": [[200, {}, error(-32602, "Unknown tool")]]}),
    stdio("stdio, the server asks", CALL, {"tools/call": [[200, {}, PING + "\n" + text("asked")]], "answer": [[200, {}, ""]]}),
    stdio("stdio, the server leaves", TWICE, {"tools/call": [[0, {}, ""], [200, {}, text("ok")]]}),
    stdio("stdio, an answer to nothing", CALL, {"tools/call": [[200, {}, '{"jsonrpc":"2.0","id":99,"result":{}}\n' + text("mine")]]}),
]

DEEP = {"type": "object", "properties": {"next": {"$ref": "#/$defs/Node"}, "v": {"type": "integer"}}}
SCHEMAS = [
    [{"type": "object"}, {}],
    [{"properties": {"a": {"type": "string"}, "b": {}}, "required": ["b", "a"]}, {"a": 1, "z": 2}],
    [{"properties": {"a": {"$ref": "#/$defs/A", "description": "here"}}, "$defs": {"A": {"type": "object", "description": "there", "x": [{"$ref": "#/$defs/B"}]}, "B": {"enum": [1, 2]}}}, {}],
    [{"properties": {"n": {"$ref": "#/$defs/Node"}}, "$defs": {"Node": DEEP}}, {}],
    [{"properties": {"n": {"$ref": "#/$defs/Gone", "title": "t"}, "m": {"$ref": "#/other"}}, "$defs": {"Node": DEEP}}, {}],
    [{"properties": {"a": {"$ref": "#/$defs/A"}}}, {}],
]
WANTED = ("accept", "content-type", "mcp-session-id", "mcp-protocol-version", "last-event-id", "x-key")


async def play(client, calls):
    tools = await client.tools()
    results = []

    async def take(value):
        results.append(value)

    for name, arguments in calls:
        await client._call_tool(name, arguments, take)
    await client.close()
    return [[t.name, t.description, t.properties, t.required] for t in tools.standard_tools], results


def without_own_names(body):
    body.pop("id", None)
    body.get("params", {}).pop("clientInfo", None)
    return body


async def run_stdio(s):
    with tempfile.TemporaryDirectory() as folder:
        log = Path(folder, "log")
        server = [str(Path(__file__).with_name("mcp_stdio_server.py")), json.dumps(s["replies"]), str(log)]
        client = MCPClient(server_params=StdioServerParameters(command=sys.executable, args=server))
        s["tools"], s["results"] = await play(client, s["calls"])
        s["requests"] = [["STDIN", "", {}, without_own_names(json.loads(line))] for line in log.read_text().splitlines()]


async def run(s):
    seen = []
    counts = {}
    streams = []

    def reply(key, id):
        entries = s["replies"][key]
        at = counts.get(key, 0)
        counts[key] = at + 1
        status, headers, body = entries[min(at, len(entries) - 1)]
        return status, headers, body.replace("$ID", json.dumps(id))

    async def handle(request):
        raw = await request.text()
        body = json.loads(raw) if raw else None
        if s["transport"] == "sse":
            if request.method == "GET":
                seen.append(["GET", request.path_qs, {k: request.headers[k] for k in WANTED if k in request.headers}, None])
                stream = web.StreamResponse(headers=SSE)
                await stream.prepare(request)
                await stream.write(b"event: endpoint\ndata: /messages?sessionId=1\n\n")
                streams.append(stream)
                await asyncio.sleep(30)
                return stream
        elif request.method == "GET" and "last-event-id" not in request.headers:
            return web.Response(status=405)
        seen.append([request.method, request.path_qs, {k: request.headers[k] for k in WANTED if k in request.headers}, body])
        key = request.method if request.method != "POST" else body.get("method", "answer")
        # A stream has one request behind it, so any id does.
        status, headers, text = reply(key, body.get("id") if body else 0)
        if status == 0:
            request.transport.abort()
        if s["transport"] == "sse":
            if text:
                await streams[0].write(event(text).encode())
            return web.Response(status=202)
        return web.Response(status=status, headers=headers, body=text.encode())

    app = web.Application()
    app.router.add_route("*", "/{tail:.*}", handle)
    runner = web.AppRunner(app, shutdown_timeout=0.1)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = runner.addresses[0][1]
    url = f"http://127.0.0.1:{port}/mcp"
    make = SseServerParameters if s["transport"] == "sse" else StreamableHttpParameters
    options = s["options"]
    client = MCPClient(
        server_params=make(url=url, headers={"X-Key": "k"}), tools_filter=options.get("filter"), tools_arguments=options.get("fixed")
    )
    s["tools"], s["results"] = await play(client, s["calls"])
    await runner.cleanup()
    for entry in seen:
        if entry[3]:
            without_own_names(entry[3])
    s["requests"] = seen


async def main():
    for s in SCENARIOS:
        await (run_stdio(s) if s["transport"] == "stdio" else run(s))
    schemas = []
    for schema, fixed in SCHEMAS:
        client = MCPClient(server_params=StreamableHttpParameters(url="http://x"), tools_arguments={"t": fixed})
        got = client._convert_mcp_schema_to_pipecat("t", {"description": "d", "input_schema": schema})
        schemas.append([schema, fixed, got.properties, got.required])
    json.dump({"scenarios": SCENARIOS, "schemas": schemas}, open(sys.argv[1], "w"), ensure_ascii=False, separators=(",", ":"))


asyncio.run(main())
