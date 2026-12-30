"""Keeps a bot busy for a long time, with good and hostile callers and providers at once, and watches what it holds on to.

usage: python3 tools/oracle/bots_soak.py <bot> [--minutes n] [--callers n] [--rounds n] [--seed n] [--spoil share] [-- <command that starts the bot> [args]]

The time is cut into rounds. In each, callers play scenarios of `bots_run.py` over and over, strangers send nonsense, and
providers fail, stall, disconnect and send nonsense. Between the rounds everyone hangs up, and after a while the bot's memory,
open files, sockets, threads and CPU time are measured with nobody there; then one caller has to have a conversation without a
fault. Prints a line for each round. Exits with 1 if the bot died, lost a call's end, held on to files, or failed a caller at rest.
"""
import argparse, asyncio, json, os, random, re, sys, tempfile, time
from collections import Counter, deque
from pathlib import Path

from bots_caller import Caller
from bots_check import build
from bots_run import HERE, SCENARIOS, environment, fetch
from bots_spoil import spoil, spoil_bytes
from live_peer import Closed, MiniWs

PLAYS = {
    "cascade": ["talk", "barge", "hangup", "drop", "small-print", "misuse", "calls", "slow-openai", "slow-cartesia", "barge-greeting", "slow-words", "big-problem", "small-problem"],
    "rtvi": ["talk", "barge", "drop", "calls", "slow-elevenlabs", "typed", "odd-app-messages", "misuse", "big-problem"],
    "realtime": ["talk", "barge", "hangup", "drop", "misuse", "calls", "slow-realtime", "barge-greeting", "barge-goodbye"],
    "flow": ["order", "hangup", "sushi", "barge-order"],
}
SERVICES = {"cascade": ["deepgram", "openai", "cartesia", "twilio"], "rtvi": ["deepgram", "anthropic", "elevenlabs"], "realtime": ["realtime", "twilio"], "flow": ["deepgram", "openai", "cartesia", "twilio"]}
REST = 25  # Seconds after a round until the bot has to be at rest: every goodbye and idle connection has its limit.


class SpoiltCaller(Caller):
    """Sends nonsense now and then."""

    def __init__(self, r, share, *args, **more):
        super().__init__(*args, **more)
        self.r, self.share = r, share

    def connection(self, *args):
        ws, r, share = super().connection(*args), self.r, self.share
        plain = ws.frame

        def frame(op, data, fin=True):
            if op in (1, 2) and r.random() < share:
                op, data = spoil(r, op, data)
            return plain(op, data, fin)

        ws.frame = frame
        return ws


def of(pid):
    """What a process holds, by /proc."""
    status = dict(l.split(":", 1) for l in Path(f"/proc/{pid}/status").read_text().splitlines())
    files = Counter()
    for f in Path(f"/proc/{pid}/fd").iterdir():
        try:
            files[re.sub(r"\d+", "", os.readlink(f)).split(":")[0]] += 1
        except OSError:
            pass
    t = Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()
    return {"rss_kb": int(status["VmRSS"].split()[0]), "peak_kb": int(status["VmHWM"].split()[0]), "threads": int(status["Threads"]), "files": dict(files), "cpu": (int(t[11]) + int(t[12])) / os.sysconf("SC_CLK_TCK")}


async def stranger(r, port):
    """Someone who connects and does not behave."""
    how = r.randrange(8)
    reader, writer = await asyncio.open_connection("127.0.0.1", port, limit=1 << 22)
    try:
        if how == 0:  # Says nothing.
            await asyncio.sleep(r.uniform(0, 8))
            return "silence"
        if how == 1:  # No HTTP.
            writer.write(bytes(r.randrange(256) for _ in range(r.randrange(1, 5000))))
            await asyncio.wait_for(reader.read(), 15)
            return "noise"
        request = b"GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==\r\n\r\n"
        if how == 2:
            writer.write(spoil_bytes(r, request))
            await asyncio.sleep(r.uniform(0, 3))
            return "a spoilt handshake"
        writer.write(request)
        if how == 3:  # Leaves in the middle of the handshake.
            return "a handshake for nothing"
        await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 15)
        ws = MiniWs(reader, writer, True)
        if how == 4:  # Frames that are none.
            writer.write(bytes(r.randrange(256) for _ in range(r.randrange(1, 3000))))
        elif how == 5:  # A frame said to be huge.
            writer.write(bytes([0x81, 0xFF]) + (r.choice([2**64 - 1, 2**63, 2**40, 10**7])).to_bytes(8, "big") + b"abcd" * 100)
        elif how == 6:
            start = {"event": "start", "sequenceNumber": "1", "streamSid": "MZx", "start": {"streamSid": "MZx", "accountSid": "AC1", "callSid": "CAx", "customParameters": {"caller_name": "Eve"}, "mediaFormat": {"encoding": "audio/x-mulaw", "sampleRate": 8000, "channels": 1}}}
            for m in ({"event": "connected", "protocol": "Call", "version": "1.0.0"}, start, {"event": "media", "media": {"payload": "////"}}):
                op, data = spoil(r, 1, json.dumps(m).encode()) if r.random() < 0.5 else (1, json.dumps(m).encode())
                writer.write(ws.frame(op, data))
            await asyncio.sleep(r.uniform(0, 6))
        else:  # Never reads, though it is told much.
            for m in ({"event": "connected"}, {"event": "start", "start": {"streamSid": "MZy", "callSid": "CAy"}, "streamSid": "MZy"}):
                writer.write(ws.frame(1, json.dumps(m).encode()))
            for _ in range(200):
                writer.write(ws.frame(9, b"p" * 125))
            reader._transport.pause_reading()
            await asyncio.sleep(r.uniform(5, 30))
        return ["spoilt frames", "a huge frame", "a spoilt call", "deafness"][how - 4]
    finally:
        if r.random() < 0.5:
            writer.transport.abort()
        writer.close()


async def main(args, command):
    r = random.Random(args.seed)
    pipe = asyncio.subprocess.PIPE
    fakes = await asyncio.create_subprocess_exec(sys.executable, str(HERE / "fake_providers.py"), stdin=pipe, stdout=pipe)
    port = json.loads(await fakes.stdout.readline())["port"]
    errors = open(Path(tempfile.gettempdir()) / f"soak-{args.bot}-{os.getpid()}.err", "w+")
    bot = await asyncio.create_subprocess_exec(*command, stdin=asyncio.subprocess.DEVNULL, stdout=pipe, stderr=errors, env={**os.environ, **environment(port)}, limit=1 << 26)
    listening = json.loads(await asyncio.wait_for(bot.stdout.readline(), 60))["port"]
    ended, frames, odd_errors, recent = Counter(), 0, Counter(), deque(maxlen=30)

    async def gather():
        nonlocal frames
        while line := await bot.stdout.readline():
            frames += 1
            m = json.loads(line)
            recent.append(line.decode().strip()[:300])
            if "context" in m:
                ended[m["call"]] += 1
            if "error" in m:
                odd_errors[re.sub(r"\d+", "N", m["error"])[:90]] += 1

    reading = asyncio.create_task(gather())
    kind = "rtvi" if args.bot == "rtvi" else "twilio"
    began, sid, faults, tally = time.monotonic(), 0, [], Counter()
    control = lambda what: asyncio.to_thread(fetch, port, "/control", json.dumps(what).encode())

    async def caller(until):
        nonlocal sid
        while time.monotonic() < until and bot.returncode is None:
            sid += 1
            mine, play, hostile = str(sid), r.choice(PLAYS[args.bot]), r.random() < 0.3
            steps = [s for s in SCENARIOS[play][0] if "control" not in s or "pace" in s["control"]]
            c = SpoiltCaller(r, args.spoil if hostile else 0.0, listening, kind, port, mine, r.choice([None, "Bob"]))
            try:
                report = await asyncio.wait_for(c.run(steps), 150)
                tally["spoilt" if hostile else "fair", "well" if report["problem"] is None else "badly"] += 1
            except (OSError, AssertionError, asyncio.IncompleteReadError, Closed) as e:
                tally["spoilt" if hostile else "fair", type(e).__name__] += 1
            except asyncio.TimeoutError:
                faults.append(f"call {mine} ({play}) hung")

    async def strangers(until):
        while time.monotonic() < until and bot.returncode is None:
            try:
                tally["stranger", await stranger(r, listening)] += 1
            except (OSError, asyncio.IncompleteReadError, asyncio.TimeoutError, asyncio.LimitOverrunError) as e:
                tally["stranger", type(e).__name__] += 1
            await asyncio.sleep(r.uniform(0, 1.5))

    async def trouble(until):
        await control({"spoil": args.spoil})
        while time.monotonic() < until and bot.returncode is None:
            s = r.choice(SERVICES[args.bot])
            await control(r.choice([{"drop": s}, {"stall": s, "secs": r.uniform(1, 8)}, {"fail": s, "status": r.choice([400, 401, 429, 500, 503]), "times": r.randrange(1, 3)}, {"forget": True}]))
            await asyncio.sleep(r.uniform(1, 12))
        await control({"spoil": 0, "forget": True})

    try:
        for n in range(args.rounds + 1):
            if n:
                until = time.monotonic() + args.minutes * 60 / args.rounds
                await asyncio.gather(*(caller(until) for _ in range(args.callers)), *(strangers(until) for _ in range(3)), trouble(until))
            for s in SERVICES[args.bot]:
                await control({"fail": s, "times": 0, "status": 0})  # Forgotten at the next request, which it lets pass.
            await control({"pace": 0.004})
            await asyncio.sleep(REST if n else 1)
            if bot.returncode is not None:
                break
            a = of(bot.pid)
            await asyncio.sleep(10)
            b = of(bot.pid)
            sid += 1
            alone = await Caller(listening, kind, port, str(sid), None).run(SCENARIOS["order" if args.bot == "flow" else "talk"][0])
            if alone["problem"]:
                faults.append("\n  ".join([f"round {n}: a caller at rest: {alone['problem']}", *recent]))
            await asyncio.sleep(1)
            line = {"round": n, "minutes": round((time.monotonic() - began) / 60, 1), **{k: b[k] for k in ("rss_kb", "peak_kb", "threads", "files")}, "cpu": b["cpu"], "cpu_at_rest": round(b["cpu"] - a["cpu"], 2), "calls": sid, "journalled": len(ended), "lines": frames}
            print(json.dumps(line), flush=True)
            if n == 0:
                first = b["files"]
            elif b["files"] != first:
                faults.append(f"round {n}: open files at rest: {b['files']}, at first {first}")
            if b["cpu"] - a["cpu"] > 0.2:
                faults.append(f"round {n}: {b['cpu'] - a['cpu']:.2f} s of CPU in 10 s at rest")
        if bot.returncode is not None:
            faults.append(f"the bot ended with {bot.returncode}")
        twice = [c for c, k in ended.items() if k > 1 and re.fullmatch(r"CA\d+|app-\d+", c)]
        if kind == "twilio" and args.spoil == 0:
            missing = [i for i in range(1, sid + 1) if f"CA{i}" not in ended]
            if missing:
                faults.append(f"calls without an end: {missing}")
        if twice and args.spoil == 0:
            faults.append(f"calls that ended twice: {twice}")
    finally:
        if bot.returncode is None:
            bot.kill()
        await bot.wait()
        reading.cancel()
        fakes.stdin.close()
        await fakes.wait()
    errors.seek(0)
    said = Counter(re.sub(r"\d+", "N", l.strip())[:160] for l in errors)
    print(json.dumps({"tally": {" ".join(k): v for k, v in sorted(tally.items())}, "stderr": said.most_common(12), "errors": odd_errors.most_common(25)}, indent=1, ensure_ascii=False))
    for f in faults:
        print("FAULT", f)
    return 1 if faults else 0


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("bot", choices=PLAYS)
    p.add_argument("--minutes", type=float, default=30)
    p.add_argument("--callers", type=int, default=6)
    p.add_argument("--rounds", type=int, default=6)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--spoil", type=float, default=0.01)
    own, _, command = " ".join(sys.argv[1:]).partition(" -- ")
    args = p.parse_args(own.split())
    with tempfile.TemporaryDirectory() as folder:
        sys.exit(asyncio.run(main(args, command.split() or [build(args.bot, folder)])))
