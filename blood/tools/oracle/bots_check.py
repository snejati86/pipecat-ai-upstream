"""Runs a bot through its scenarios and compares each with what upstream's bot did, as recorded in testdata/bots.

usage: python3 tools/oracle/bots_check.py [--once] <bot> [<scenario> ...]
       python3 tools/oracle/bots_check.py <bot> [<scenario> ...] -- <command that starts the bot> [args]
       python3 tools/oracle/bots_check.py --record <bot> [<scenario> ...] -- <command that starts upstream's bot> [args]

Without a command it builds and runs bots.<bot>.main. Two scenarios run at a time, however many of these scripts do.
Without any named, all of the bot's do. Prints the differences and exits with 1 if there are any.

The conversations go on in real time, so a machine that keeps the callers, the providers or the bot waiting plays another one
than was recorded. Only a run that went differently while that was measured (`late_ms` of bots_run.py above LATE) is done again,
at most TRIES times in all, or never with --once. Standard error tells of each, with the differences, and at the end how
many there were. A run that goes differently on a machine that kept up fails at once. A recording is made when two runs in a
row were the same.
"""
import asyncio, fcntl, json, os, shutil, subprocess, sys, tempfile
from pathlib import Path

from bots_compare import differences, digest
from bots_run import run

DATA = Path(__file__).resolve().parents[2] / "testdata" / "bots"
SCENARIOS = {
    "cascade": ["talk", "barge", "two", "small-problem", "big-problem", "lose-deepgram", "lose-cartesia", "lose-cartesia-speaking", "refuse-deepgram", "hangup", "drop",
                "small-print", "misuse", "calls", "slow-openai", "slow-cartesia", "lose-words", "barge-greeting", "odd-messages", "refuse-openai", "refuse-twilio"],
    "rtvi": ["talk", "barge", "two", "small-problem", "big-problem", "lose-elevenlabs", "drop",
             "calls", "slow-elevenlabs", "lose-elevenlabs-speaking", "typed", "odd-app-messages"],
    "realtime": ["talk", "barge", "two", "big-problem", "lose-realtime",
                 "misuse", "calls", "slow-realtime", "slow-words", "barge-greeting", "barge-goodbye"],
    "flow": ["order", "hangup", "sushi", "barge-order"],
}
# An app's messages take much space, and are much the same in every scenario.
TELL_MESSAGES = {"talk", "barge", "lose-elevenlabs", "typed", "odd-app-messages"}
SLOTS = 2
TRIES = 3
LATE = 300  # Milliseconds in a fifth of a second and more: the callers' voices have gaps by then.
PAUSE = 10  # Seconds after the first try, and as many more after each other.


async def main(record, bot, scenarios, command):
    again = []
    want = {} if record else json.loads((DATA / f"{bot}.json").read_text())

    async def one(scenario):
        """What the bot did when it did as expected, or what it did last. A recording is expected to be reproducible."""
        expected, result = want.get(scenario), None
        for attempt in range(8 if record else TRIES):
            slot = await free_slot()
            try:
                played = await run(bot, scenario, command)
            finally:
                slot.close()
            late, result = max(played["late_ms"].values()), digest(played)
            result.pop("strict", None)
            if scenario not in TELL_MESSAGES:
                result["messages"] = []
            if expected and not differences(expected, result):
                return result
            if record:
                expected = result
                continue
            if late < LATE or attempt + 1 == TRIES:
                break
            again.append(scenario)
            what = "\n".join(f"  {name}: {l}" for name, lines in differences(expected, result).items() for l in lines)
            print(f"{bot} {scenario} went differently while the machine was {late} ms late, trying again:\n{what}", file=sys.stderr)
            await asyncio.sleep(PAUSE * (attempt + 1))
        if record:
            sys.exit(f"{bot} {scenario} went differently each time")
        return result

    runs = dict(zip(scenarios, await asyncio.gather(*map(one, scenarios))))
    if record:
        DATA.mkdir(parents=True, exist_ok=True)
        path = DATA / f"{bot}.json"
        known = json.loads(path.read_text()) if path.exists() else {}
        lines = [f"{json.dumps(s)}: {json.dumps(r, ensure_ascii=False)}" for s, r in sorted({**known, **runs}.items())]
        path.write_text("{\n" + ",\n".join(lines) + "\n}\n")
        return 0
    print(f"{bot}: {len(again)} of {len(runs) + len(again)} runs were done again: {', '.join(again) or 'none'}", file=sys.stderr)
    failed = 0
    for scenario, got in runs.items():
        for name, lines in differences(want[scenario], got).items():
            failed = 1
            print(f"== {bot} {scenario}: {name}")
            for l in lines:
                print("  " + l)
    return failed


async def free_slot():
    """Wait until fewer than SLOTS conversations are going on, on this machine. Close what this returns after it."""
    while True:
        for n in range(SLOTS):
            slot = open(Path(tempfile.gettempdir()) / f"pipecat-bots-{n}.lock", "w")
            try:
                fcntl.flock(slot, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return slot
            except OSError:
                slot.close()
        await asyncio.sleep(0.2)


def build(bot, folder):
    """Compile the bot. Its path."""
    blood = os.environ.get("BLOOD") or shutil.which("blood") or str(Path.home() / ".blood" / "bin" / "blood")
    out = str(Path(folder) / bot)
    done = subprocess.run([blood, "build", f"bots.{bot}.main", "--dev", "-o", out], cwd=DATA.parents[1], capture_output=True, text=True)
    if done.returncode:
        sys.exit(f"{bot} does not build:\n{done.stdout}{done.stderr}")
    return out


if __name__ == "__main__":
    args = sys.argv[1:]
    end = args.index("--") if "--" in args else len(args)
    names = [a for a in args[:end] if a not in ("--record", "--once")]
    if "--once" in args[:end]:
        TRIES = 1
    with tempfile.TemporaryDirectory() as folder:
        command = args[end + 1 :] or [build(names[0], folder)]
        status = asyncio.run(main("--record" in args[:end], names[0], names[1:] or SCENARIOS[names[0]], command))
    sys.exit(status)
