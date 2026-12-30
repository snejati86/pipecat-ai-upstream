#!/usr/bin/env python3
"""Record what upstream's `pipecat eval run` prints, or serve the bot and the LLM that it was recorded with.

usage: <python with pipecat[cli] installed> tools/oracle/evals_cli.py testdata/evals
       python3 tools/oracle/evals_cli.py serve

The first writes `cli.json`: scenario files, and for each command line its output and exit status, with times left
out and the ports as BOT and LLM. The second prints its ports as JSON and serves until it is stopped.
"""
import asyncio, json, os, pathlib, re, subprocess, sys, tempfile

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from evals_bot import converse  # noqa: E402

JUDGE = "judge: {eval: {model: j, endpoint: \"http://127.0.0.1:LLM/v1\"}}\n"
FILES = {
    "typed.yaml": "name: typed\nscenarios:\n"
    "  - name: good\n    turns:\n      - expect: [{event: response, text_contains: who}]\n      - user: Ada\n        expect:\n"
    "          - {event: function_call, calls: [{name: note, args: {text: Ada}}]}\n          - {event: response, text_contains: You said Ada}\n"
    "  - name: bad\n    turns:\n      - expect: [{event: response, text_contains: who}]\n      - user: Bob\n        expect: [{event: response, text_contains: Nope, within_ms: 500}]\n",
    "judged.yaml": "name: judged\n" + JUDGE + "scenarios:\n"
    "  - name: greets\n    turns:\n      - expect: [{event: response, eval: greets the user}]\n"
    "  - name: rude\n    turns:\n      - expect: [{event: response, eval: is rude, within_ms: 500}]\n",
    "caller.yaml": "name: caller\n" + JUDGE + "simulator: {model: p, endpoint: \"http://127.0.0.1:LLM/v1\"}\n"
    "persona: A guest.\ngoal: Say your name.\nmetrics: [{name: polite, criterion: is polite, min_score: 0.5}, {name: heard, criterion: is rude}]\nscenarios:\n"
    "  - name: named\n    success: the bot repeats the name\n"
    "  - name: angry\n    success: the bot is rude\n"
    "max_duration_s: 10\n",
    "rubric.yaml": "name: rubric\nscenarios:\n  - {name: r, success: the bot repeats the name}\n",
    "wrong.yaml": "name: wrong\nturns: 3\n",
    "part.yaml": "model: j\n",
}
CASES = [
    ["typed.yaml"], ["typed.yaml", "-v"], ["judged.yaml", "--verbose"], ["caller.yaml", "-v"], ["caller.yaml"], ["wrong.yaml"], ["rubric.yaml"],
]


def answer(body):
    """What the stand-in LLM says to a request: the persona gives its name, then hangs up; the judge finds nothing rude."""
    if body.get("tools"):
        if any(m["role"] == "assistant" for m in body["messages"]):
            return "Bye!", {"success": True, "reason": "it knows my name"}
        return "I am Ada.", None
    asked = body["messages"][-1]["content"]
    names = re.findall(r'^Question "(\w+)": (.*)$', asked, re.M)
    if names:
        out = {}
        for name, question in names:
            yes = "rude" not in question
            if question.startswith("Does the conversation"):
                out[name] = {"probability": 0.95 if yes else 0.05}
            else:
                keys = re.findall(r"^- (\w+):", asked, re.M)
                pick = keys[0] if yes else keys[1]
                out[name] = {"choice": pick, "probabilities": {k: 0.96 if k == pick else 0.02 for k in dict.fromkeys(keys)}}
        return json.dumps(out), None

    def fill(schema):
        return {k: fill(v) for k, v in schema["properties"].items()} if schema.get("type") == "object" else "it says so"

    schema = (body.get("response_format") or {}).get("json_schema", {}).get("schema")
    return json.dumps(fill(schema) if schema else {"reason": "it says so"}), None


async def llm(reader, writer):
    try:
        while True:
            head = (await reader.readuntil(b"\r\n\r\n")).decode()
            size = int(re.search(r"content-length: *(\d+)", head, re.I)[1])
            body = json.loads(await reader.readexactly(size))
            text, call = answer(body)
            if body.get("stream"):
                deltas = [{"content": text}]
                if call:
                    deltas.append({"tool_calls": [{"index": 0, "id": "c1", "type": "function", "function": {"name": "end_call", "arguments": json.dumps(call)}}]})
                chunk = {"id": "x", "object": "chat.completion.chunk", "created": 0, "model": "m"}
                data = "".join("data: " + json.dumps({**chunk, "choices": [{"index": 0, "delta": d}]}) + "\n\n" for d in deltas) + "data: [DONE]\n\n"
                kind = "text/event-stream"
            else:
                data = json.dumps({"id": "x", "object": "chat.completion", "created": 0, "model": "m", "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": text}}]})
                kind = "application/json"
            writer.write(f"HTTP/1.1 200 OK\r\nContent-Type: {kind}\r\nContent-Length: {len(data.encode())}\r\n\r\n{data}".encode())
            await writer.drain()
    except (asyncio.IncompleteReadError, OSError):
        writer.close()


async def serve():
    servers = [await asyncio.start_server(f, "127.0.0.1", 0) for f in (converse, llm)]
    print(json.dumps({"bot": servers[0].sockets[0].getsockname()[1], "llm": servers[1].sockets[0].getsockname()[1]}), flush=True)
    await asyncio.gather(*(s.serve_forever() for s in servers))


def masked(text, bot, folder):
    text = text.replace(f":{bot}/", ":BOT/").replace(folder, "DIR")
    lines = []
    for line in text.split("\n"):
        if line.endswith("ms)"):
            line = line[: line.rindex("(")] + "(TIME)"
        if "  ·  " in line:
            line = line.split("  ·  ")[0] + "  ·  TIME"
        lines.append(line)
    return "\n".join(lines)


def record(out):
    stand = subprocess.Popen([sys.executable, __file__, "serve"], stdout=subprocess.PIPE, text=True)
    try:
        ports = json.loads(stand.stdout.readline())
        cases = []
        with tempfile.TemporaryDirectory() as folder:
            folder = os.path.realpath(folder)
            for name, text in FILES.items():
                pathlib.Path(folder, name).write_text(text.replace("LLM", str(ports["llm"])))
            for args in [*CASES, ["."]]:
                run = subprocess.run(
                    [sys.executable, "-m", "pipecat.evals", "run", *args, "--bot-url", f"ws://127.0.0.1:{ports['bot']}/ws"],
                    cwd=folder, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, env={**os.environ, "COLUMNS": "80"},
                )
                cases.append({"args": args, "code": run.returncode, "out": masked(run.stdout, ports["bot"], folder)})
        pathlib.Path(out, "cli.json").write_text(json.dumps({"files": FILES, "cases": cases}, indent=1, ensure_ascii=False) + "\n")
    finally:
        stand.kill()


if __name__ == "__main__":
    if sys.argv[1] == "serve":
        try:
            asyncio.run(serve())
        except KeyboardInterrupt:
            pass
    else:
        record(sys.argv[1])
