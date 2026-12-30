#!/usr/bin/env python3
"""What the live tests of `pipecat.evals` start on 127.0.0.1. It needs nothing but Python.

usage: python3 tools/oracle/evals_bot.py --port <port> [--runner-body <file>]
       python3 tools/oracle/evals_bot.py harness <seconds> <job.json>

The first is a bot whose eval transport answers whatever is typed. It prints how it was started and serves
until it is stopped, as a bot's runner does; with a port of 0 it prints the one it got. The second stands in
for a suite's harness: once the bot has said how it was started, and after a while, it writes a result that passed, or, for a scenario called `crash`, none.
"""
import asyncio, json, os, sys, time

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from live_peer import Closed, MiniWs, accept_key, read_head  # noqa: E402


async def converse(reader, writer):
    try:
        _, headers = await read_head(reader)
    except (asyncio.IncompleteReadError, OSError):
        writer.close()  # only looking whether anyone is there
        return
    key = {k.lower(): v for k, v in headers}["sec-websocket-key"]
    writer.write(f"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept_key(key)}\r\n\r\n".encode())
    ws = MiniWs(reader, writer, False)

    async def say(kind, **data):
        await ws.send(json.dumps({"label": "rtvi-ai", "type": kind, "data": data}))

    async def reply(text):
        await say("bot-llm-started")
        for word in text.split(" "):
            await say("bot-llm-text", text=word + " ")
        await say("bot-llm-stopped")

    try:
        while True:
            message = json.loads(await ws.recv())
            if message["type"] == "client-ready":
                await say("bot-ready", version="2.0.0")
                await reply("Hello, who is this?")
            elif message["type"] == "send-text":
                content = message["data"]["content"]
                await say("llm-function-call-in-progress", function_name="note", tool_call_id="1", arguments={"text": content})
                await say("llm-function-call-stopped", function_name="note", tool_call_id="1", cancelled=False)
                await reply(f"You said {content}")
            elif message["type"] == "client-message" and message["data"]["t"] == "eval-cancel":
                await ws.close()
                return
    except Closed:
        pass


async def bot(argv):
    server = await asyncio.start_server(converse, "127.0.0.1", int(argv[argv.index("--port") + 1]))
    port = server.sockets[0].getsockname()[1]
    print(json.dumps({"port": port, "argv": argv, "cwd": os.getcwd()}), flush=True)
    await server.serve_forever()


def harness(seconds, path):
    with open(path) as f:
        job = json.load(f)
    log, limit = os.path.join(job["logs_dir"], job["prefix"] + ".log"), time.monotonic() + 20
    while not (os.path.exists(log) and os.path.getsize(log)) and time.monotonic() < limit:
        time.sleep(0.02)
    time.sleep(float(seconds))
    if job["scenario_name"].endswith("crash"):
        sys.exit("the harness crashed")
    with open(job["result_path"], "w") as f:
        json.dump({"scenario_name": job["scenario_name"], "passed": True, "debug_log": [job["bot_url"]]}, f)


if __name__ == "__main__":
    if sys.argv[1] == "harness":
        harness(*sys.argv[2:])
    else:
        try:
            asyncio.run(bot(sys.argv[1:]))
        except KeyboardInterrupt:
            pass
