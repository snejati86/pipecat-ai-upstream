"""Runs a bot against the fake providers and callers, and gathers what everyone saw.

usage: python3 tools/oracle/bots_run.py <bot> <scenario> -- <command that starts the bot> [args]

Starts `fake_providers.py`, the bot with its environment pointed at it, and the scenario's callers. Prints one JSON object:
what each caller heard, the bot's journal, what the providers were asked, the bot's CPU time, and `late_ms`: how long the
machine kept any of them waiting in the worst fifth of a second. The conversation is in real time, so that tells whether it was one.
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

TELL_ME = say("What did I just ask you?")
CLOSE = {"hangup": "close"}


def stall(service, secs):
    return {"control": {"stall": service, "secs": secs}}


def message(kind, data=None, **more):
    return {"send": {"label": "rtvi-ai", "type": kind, "id": kind, **({} if data is None else {"data": data}), **more}}


SCENARIOS |= {
    # Text that is hard to cut and to pronounce, and an answer without any.
    "small-print": [[HEAR, say("Read me the small print."), HEAR, say("Say nothing."), {"sleep": 1.5}, TELL_ME, HEAR, CLOSE]],
    # A call without an argument, one of a function that does not exist, two at once, and one after some words.
    "misuse": [[HEAR, say("What is the weather on Mars?"), HEAR, say("Do something odd."), {"sleep": 4}, TELL_ME, HEAR, CLOSE]],
    "calls": [[HEAR, say("Compare two cities."), HEAR, say("Look it up while you talk."), HEAR, TELL_ME, HEAR, CLOSE]],
    # The caller speaks again while a provider takes its time with an answer.
    **{f"slow-{s}": [[HEAR, stall(s, 4), say("Tell me a long story."), {"sleep": 1.6}, say("Thank you."), HEAR, {"sleep": 2}, TELL_ME, HEAR, CLOSE]] for s in ("openai", "anthropic", "cartesia", "elevenlabs", "realtime")},
    # The caller speaks while the model is still writing the answer.
    "slow-words": [[HEAR, {"control": {"pace": 0.15}}, say("Tell me a long story."), {"hear_ms": 500}, say("Thank you."), {"control": {"pace": 0.004}}, HEAR, TELL_ME, HEAR, CLOSE]],
    "slow-deepgram": [[HEAR, stall("deepgram", 2.5), say("What is the weather in Lisbon?"), HEAR, TELL_ME, HEAR, CLOSE]],
    "barge-goodbye": [[HEAR, say("Goodbye."), {"hear_ms": 400}, say("Wait, stop."), {"until_closed": 12}]],
    # The connection goes once the voice detector has asked for the words, and before they have come.
    "lose-words": [[HEAR, stall("deepgram", 3), say("Hello?"), {"sleep": 1}, {"control": {"drop": "deepgram"}}, {"sleep": 7}, say("Thank you."), HEAR, CLOSE]],
    "lose-elevenlabs-speaking": [[HEAR, say("Tell me a long story."), {"hear_ms": 1000}, {"control": {"drop": "elevenlabs"}}, {"sleep": 6}, say("Thank you."), HEAR, CLOSE]],
    "barge-greeting": [[{"hear_ms": 700}, say("Thank you."), HEAR, TELL_ME, HEAR, CLOSE]],
    "odd-messages": [[HEAR, {"raw": "not json"}, {"raw": "[]"}, {"raw": "{}"}, {"raw": json.dumps({"event": "mark", "mark": {"name": "x" * 3_000_000}})}, {"raw": '{"event": "mark", "mark": {"name": "x"}}'}, {"raw": '{"event": "media", "media": {"payload": "%%%"}}'},
                      {"raw": '{"event": "dtmf", "dtmf": {"digit": "5"}}'}, {"raw": '{"event": "dtmf", "dtmf": {"digit": "Z"}}'}, {"sleep": 0.5}, say("Thank you."), HEAR, CLOSE]],
    "odd-app-messages": [[HEAR, {"raw": "not json"}, {"raw": [255, 255, 255]}, {"raw": []}, {"raw": [34, 3, 10, 1, 123]}, message("no-such-type"), message("client-message", {"t": "custom", "d": {"n": 1}}),
                          message("client-ready"), {"send": {"type": "x"}}, {"sleep": 0.5}, say("Thank you."), HEAR, CLOSE]],
    "typed": [[HEAR, message("send-text", {"content": "Thank you."}), HEAR, message("send-text", {"content": "Wait, stop.", "options": {"run_immediately": False, "audio_response": False}}), {"sleep": 1}, TELL_ME, HEAR, message("disconnect-bot"), {"until_closed": 5}]],
    "refuse-openai": [[{"sleep": 2}, say("Hello?"), {"sleep": 2}, CLOSE]],
    "refuse-cartesia": [[{"until_closed": 10}]],
    "refuse-elevenlabs": [[{"until_closed": 10}]],
    "refuse-twilio": [[HEAR, say("Goodbye."), {"until_closed": 10}]],
    "sushi": [[HEAR, say("Sushi for me, please."), HEAR, say("How long does it take?"), HEAR, say("Far too many rolls."), HEAR, say("No, change it."), HEAR, say("I would like a pizza."), HEAR, CLOSE]],
    "barge-order": [[{"hear_ms": 700}, say("I would like a pizza."), HEAR, say("A large pepperoni, please."), {"hear_ms": 700}, say("Yes, that is right."), {"until_closed": 15}]],
}
BEFORE = {
    "refuse-deepgram": {"fail": "deepgram", "status": 401, "times": 99}, "refuse-openai": {"fail": "openai", "status": 401, "times": 99}, "refuse-cartesia": {"fail": "cartesia", "status": 401, "times": 99},
    "refuse-elevenlabs": {"fail": "elevenlabs", "status": 403, "times": 99}, "refuse-twilio": {"fail": "twilio", "status": 404, "times": 99},
}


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


class Lateness:
    """Watches how long processes are kept waiting: for a processor, as the kernel counts, and this one also by its own work."""

    WINDOW, EVERY = 0.2, 0.02

    def __init__(self, *pids):
        self.pids = [*pids, os.getpid()]
        self.worst = {"loop": 0}  # All there is to say of a call that is over before the first look.

    def waited(self, pid):
        try:
            return int(Path(f"/proc/{pid}/schedstat").read_text().split()[1]) / 1e6
        except (OSError, IndexError):
            return 0.0  # It has ended, or this is no Linux.

    async def watch(self):
        before = []
        while True:
            now = [*map(self.waited, self.pids), 0.0]
            asked = time.monotonic()
            before = [*before, now][-round(self.WINDOW / self.EVERY):]
            await asyncio.sleep(self.EVERY)
            now[-1] = (time.monotonic() - asked - self.EVERY) * 1000
            for name, was, is_ in zip(("providers", "bot", "callers", "loop"), before[0], now):
                self.worst[name] = max(self.worst.get(name, 0), round(is_ - (0 if name == "loop" else was)))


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
        lateness = Lateness(fakes.pid, process.pid)
        watching = asyncio.create_task(lateness.watch())
        idle_cpu, began = cpu_of(process.pid), time.monotonic()
        steps = SCENARIOS[scenario]
        names = [None, "Bob"] if len(steps) == 1 else ["Alice", "Bob"]
        callers = [Caller(listening, "rtvi" if bot == "rtvi" else "twilio", port, str(i + 1), names[i]) for i in range(len(steps))]
        reports = await asyncio.gather(*(c.run(s) for c, s in zip(callers, steps)))
        watching.cancel()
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
        return {"callers": reports, "journal": journal, "log": log, "cpu": round(cpu, 3), "seconds": round(seconds, 1), "peak_kb": peak, "alive": alive, "status": status, "late_ms": lateness.worst}
    finally:
        if process and process.returncode is None:
            process.kill()
        fakes.stdin.close()
        await fakes.wait()


if __name__ == "__main__":
    bot, scenario, _, *command = sys.argv[1:]
    print(json.dumps(asyncio.run(run(bot, scenario, command))))
