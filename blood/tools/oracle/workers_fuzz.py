#!/usr/bin/env python3
"""Plays random worker scenarios through upstream Pipecat, in the form of `workers_scenarios.py`.

Usage: python tools/oracle/workers_fuzz.py [seed] [count] > testdata/workers/fuzz.json
(a Python with upstream pipecat installed). `pipecat/workers/scenario_tests.blood` replays them.
"""

import asyncio
import json
import random
import sys

import workers_scenarios as W

NAMES = ["a", "b", "c", "d"]
JOBS = ["echo", "urgent", "raise", "decline", "stream", "work", "work_in_turn", "other", None]


def generate(rng):
    present, children, asked, steps, clock = [], [], 0, [], 0
    # Upstream's `stop` pauses to cancel a timeout, and what its own requests to itself do meanwhile depends on the
    # event loop: a scenario has either timeouts or requests of a worker to itself.
    timeouts = rng.random() < 0.6
    settled = []  # requests whose workers were all there, by the order they were asked in
    for name in NAMES[: rng.randint(1, 3)]:
        steps.append(["add", name, rng.random() < 0.8])
        present.append(name)
    steps.append(["run", rng.random() < 0.5])
    for _ in range(rng.randint(4, 14)):
        who = rng.choice(present)
        op = rng.choices(
            ["request", "context", "context_fail", "add", "add_child", "activate", "deactivate", "watch", "cancel_group",
             "request_update", "report_error", "advance", "end", "cancel", "end_worker", "cancel_worker", "stop",
             "runner_end", "runner_cancel"],
            [9, 5, 1, 1, 2, 3, 2, 2, 3, 2, 1, 5, 0.3, 0.3, 1, 1, 0.7, 0.3, 0.3],
        )[0]
        reason = rng.choice([None, "", "why"])
        if op in ("request", "context", "context_fail"):
            if op != "request" and any(s[0].startswith("context") and s[1] == who for s in steps):
                op = "request"  # the replay keeps one context for each worker
            others = [n for n in present if n != who or not timeouts]
            targets = rng.sample(others, rng.randint(min(1, len(others)), min(3, len(others))))
            if rng.random() < 0.1:
                targets.append(rng.choice([n for n in NAMES + ["z"] if n not in targets and n != who]))
            # Never the length of a job, so that no two timers meet.
            timeout = rng.choice([None, 0.0, 0.3337, 0.7713, 1.1191]) if timeouts else None
            payload = rng.choice([None, {}, {"x": 1}])
            if all(t in present for t in targets) and timeout != 0.0:
                settled.append(asked)
            asked += 1
            steps.append([op, who, targets, rng.choice(JOBS), payload, timeout, rng.random() < 0.7])
        elif op == "add":
            name = rng.choice(NAMES)
            steps.append([op, name, rng.random() < 0.8])
            present += [] if name in present else [name]
        elif op == "add_child":
            new = [n for n in ["k", "l", "m"] if n not in present]
            if new:
                steps.append([op, who, new[0], rng.random() < 0.8])
                present.append(new[0])
        elif op == "activate":
            steps.append([op, who, rng.choice(present), rng.choice([None, {"m": 1}]), rng.random() < 0.4])
        elif op in ("deactivate", "watch"):
            steps.append([op, who, rng.choice(present + ["d"])])
        elif op in ("cancel_group", "request_update"):
            # Requests made before one that waits keep their number.
            if settled and settled == list(range(asked)):
                n = rng.choice(settled)
                owner = [s[1] for s in steps if s[0] in ("request", "context", "context_fail")][n]
                steps.append([op, owner, n, reason if op == "cancel_group" else rng.choice(present)])
        elif op == "report_error":
            steps.append([op, who, "oops"])
        elif op == "advance":
            steps.append([op, rng.choice([0.0101, 0.2503, 0.6007, 1.3009])])
        elif op == "stop":
            steps.append([op, who])
        elif op in ("runner_end", "runner_cancel"):
            steps.append([op, reason])
        else:
            steps.append([op, who, reason])
    steps.append(["advance", 7.0])
    return steps


def main():
    seed = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    count = int(sys.argv[2]) if len(sys.argv) > 2 else 150
    out = {}
    for i in range(seed, seed + count):
        W.VirtualSelector.now = 0.0
        loop = W.VirtualLoop()
        asyncio.set_event_loop(loop)
        played = loop.run_until_complete(asyncio.wait_for(W.play(generate(random.Random(i))), 1000))
        loop.close()
        # A worker added once the session is over has no task manager, so that requests with a timeout fail inside it.
        if not W.broken:
            out[f"seed {i}"] = played
    json.dump(out, sys.stdout, separators=(",", ":"))
    print()


if __name__ == "__main__":
    main()
