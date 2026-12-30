"""Runs a bot against the fake providers and callers, and gathers what everyone saw.

usage: python3 tools/oracle/bots_run.py <bot> <scenario> -- <command that starts the bot> [args]

Starts `fake_providers.py`, the bot with its environment pointed at it, and the scenario's callers. Prints one JSON object:
what each caller heard, the bot's journal, what the providers were asked, and the bot's CPU time.
"""
import asyncio, json, os, signal, sys, time, urllib.request
from pathlib import Path

from bots_caller import Caller

HERE = Path(__file__).resolve().parent


def say(line):
    return {"say": line}


HEAR = {"listen": 1}
TALK = [HEAR, say("What is the weather in Lisbon?"), HEAR, say("What did I just ask you?"), HEAR]

SCENARIOS = {
    # The greeting, a function call, a memory of it, and a goodbye that hangs up.
    "talk": [TALK + [say("Goodbye."), {"until_closed": 10}]],
    # The caller hangs up in the middle of a sentence.
    "hangup": [[HEAR, say("Tell me a long story."), {"hear_ms": 1500}, {"hangup": "stop"}]],
    "drop": [[HEAR, say("Tell me a long story."), {"hear_ms": 1500}, {"hangup": "drop"}]],
    "barge": [[HEAR, say("Tell me a long story."), {"hear_ms": 3000}, say("Wait, stop."), HEAR, say("What did I just ask you?"), HEAR, {"hangup": "close"}]],
    # A request that fails once, which the SDKs try again, or one that fails for good.
    "small-problem": [[HEAR, say("Cause a small problem."), HEAR, say("Thank you."), HEAR, {"hangup": "close"}]],
    "big-problem": [[HEAR, say("Cause a big problem."), {"sleep": 3}, say("Hello?"), HEAR, {"hangup": "close"}]],
    "two": [TALK + [{"hangup": "close"}], [HEAR, say("Tell me a long story."), {"hear_ms": 3000}, say("Wait, stop."), HEAR, say("Goodbye."), {"until_closed": 10}]],
    "order": [[HEAR, say("I would like a pizza."), HEAR, say("A large pepperoni, please."), HEAR, say("Yes, that is right."), {"until_closed": 15}]],
}
for service in ("deepgram", "cartesia", "elevenlabs", "realtime"):
    SCENARIOS[f"lose-{service}"] = [[HEAR, {"control": {"drop": service}}, {"sleep": 1.5}, say("Thank you."), HEAR, {"hangup": "close"}]]
SCENARIOS["lose-cartesia-speaking"] = [[HEAR, say("Tell me a long story."), {"hear_ms": 1000}, {"control": {"drop": "cartesia"}}, {"sleep": 6}, say("Thank you."), HEAR, {"hangup": "close"}]]
SCENARIOS["refuse-deepgram"] = [[{"sleep": 0}, HEAR, {"hangup": "close"}]]
BEFORE = {"refuse-deepgram": {"fail": "deepgram", "status": 401, "times": 99}}


def environment(port):
    at = f"localhost:{port}"  # The bot has to look it up.
    return {
        "BOT_LISTEN": "127.0.0.1:0", "DEEPGRAM_API_KEY": "dg-key", "DEEPGRAM_BASE_URL": f"ws://{at}/deepgram", "OPENAI_API_KEY": "oa-key",
        "OPENAI_BASE_URL": f"http://{at}/openai/v1", "OPENAI_MODEL": "gpt-4.1", "OPENAI_REALTIME_URL": f"ws://{at}/openai/v1/realtime", "OPENAI_REALTIME_MODEL": "gpt-realtime",
        "CARTESIA_API_KEY": "ca-key", "CARTESIA_URL": f"ws://{at}/cartesia/tts/websocket", "CARTESIA_VOICE": "voice-1", "TWILIO_ACCOUNT_SID": "AC1", "TWILIO_AUTH_TOKEN": "tw-token",
        "TWILIO_BASE_URL": f"http://{at}/twilio", "ANTHROPIC_API_KEY": "an-key", "ANTHROPIC_BASE_URL": f"http://{at}/anthropic", "ANTHROPIC_MODEL": "test-model",
        "ELEVENLABS_API_KEY": "el-key", "ELEVENLABS_URL": f"ws://{at}/elevenlabs", "ELEVENLABS_VOICE": "voice-2", "NO_PROXY": "127.0.0.1,localhost", "no_proxy": "127.0.0.1,localhost",
    }


def fetch(port, path, body=None):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    return json.loads(opener.open(urllib.request.Request(f"http://127.0.0.1:{port}{path}", body), timeout=5).read())


def cpu_of(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def peak_of(pid):
    lines = Path(f"/proc/{pid}/status").read_text().splitlines()
    return next(int(l.split()[1]) for l in lines if l.startswith("VmHWM"))


async def run(bot, scenario, command):
    pipe = asyncio.subprocess.PIPE
    fakes = await asyncio.create_subprocess_exec(sys.executable, str(HERE / "fake_providers.py"), stdin=pipe, stdout=pipe)
    process = None
    try:
        port = json.loads(await fakes.stdout.readline())["port"]
        if scenario in BEFORE:
            fetch(port, "/control", json.dumps(BEFORE[scenario]).encode())
        process = await asyncio.create_subprocess_exec(*command, stdin=asyncio.subprocess.DEVNULL, stdout=pipe, env={**os.environ, **environment(port)}, limit=1 << 24)
        listening = json.loads(await asyncio.wait_for(process.stdout.readline(), 60))["port"]
        journal = []

        async def gather():
            while line := await process.stdout.readline():
                journal.append(json.loads(line))

        reader = asyncio.create_task(gather())
        idle_cpu, began = cpu_of(process.pid), time.monotonic()
        steps = SCENARIOS[scenario]
        names = [None, "Bob"] if len(steps) == 1 else ["Alice", "Bob"]
        callers = [Caller(listening, "rtvi" if bot == "rtvi" else "twilio", port, str(i + 1), names[i]) for i in range(len(steps))]
        reports = await asyncio.gather(*(c.run(s) for c, s in zip(callers, steps)))
        # The calls are over once the bot has written what was said.
        for _ in range(100):
            if sum("context" in l for l in journal) == len(steps):
                break
            await asyncio.sleep(0.1)
        await asyncio.sleep(0.3)
        cpu, seconds, peak = cpu_of(process.pid) - idle_cpu, time.monotonic() - began, peak_of(process.pid)
        alive = process.returncode is None
        log = fetch(port, "/log")
        if alive:
            process.send_signal(signal.SIGTERM)
        status = await asyncio.wait_for(process.wait(), 15)
        reader.cancel()
        return {"callers": reports, "journal": journal, "log": log, "cpu": round(cpu, 3), "seconds": round(seconds, 1), "peak_kb": peak, "alive": alive, "status": status}
    finally:
        if process and process.returncode is None:
            process.kill()
        fakes.stdin.close()
        await fakes.wait()


if __name__ == "__main__":
    bot, scenario, _, *command = sys.argv[1:]
    print(json.dumps(asyncio.run(run(bot, scenario, command))))
