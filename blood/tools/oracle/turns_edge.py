"""Record upstream's UserTurnController in the cases turns_controller.py leaves out.

They are zero and very long waits, whitespace transcripts, audio labelled with a user, late VAD stops, strategies
replaced in the middle of a turn, and other combinations of strategies.

Run from blood/: python tools/oracle/turns_edge.py > testdata/turns/edge.txt
"""

import random
import sys

import turns_controller as base
from turns_lib import ERRORS, run_virtual

HEARD = ["  ", "\u3000", "", "Hey", "pipecat", "ok", "bot", "你好小助手", "a b", "a b c d e", "It's  fine"]
# Waits that are never due at the same time as another, since nothing says which then goes first.
START = ["vad", "trans", "trans:f", "min:0:i", "min:4:i", "wake:0.8302:1", "wake:5.2:0", "ext", "vad:q"]
STOP = [
    "speech:0:w", "speech:0:n", "speech:1.7:w", "turn:w", "turn:n", "ext:0:w", "ext:0.9:w", "ext:0.3:n", "eager:1.1:n",
    "eager:0.4:x", "cls:0:0:0.2703", "cls:0.7:1.9:2.4", "cls:6.3:9.1:0.6", "llm:0:0", "llm:0.6:7.3", "extc",
]
OPS = [
    "vad", "vad", "vad", "vad", "tr", "tr", "trf", "trf", "trs", "tri", "fin", "stt", "uaudio", "uaudio", "audio", "vadlate",
    "mark", "mark", "answer", "answer", "prop+", "prop-", "user+", "user-", "eager", "commit", "cancel", "eagercancel",
    "bot+", "bot-", "botspk", "userspk", "start", "update",
]


def some(rng, options, most):
    """Up to `most` strategies. One classifier answers them all, so only one of them may ask it.

    A wake phrase strategy goes first and a classifier strategy last, since upstream reports a phrase and asks a
    question from tasks of their own.
    """
    while True:
        chosen = rng.sample(options, rng.randrange(1, most + 1))
        chosen.sort(key=lambda s: -1 if s.startswith("wake") else s.startswith("cls"))
        if sum(s.startswith(("cls", "wake")) for s in chosen) < 2:
            return ",".join(chosen)


def fuzz(rng):
    start, stop = some(rng, START, 3), some(rng, STOP, 3)
    config = (start, stop, rng.choice(["first", "all"]), rng.choice(["first", "all"]), rng.choice(["0.9701", "2.3303", "7.7707"]))
    base.TEXTS = HEARD + ["hello", "Hello there.", "hey pipecat"]
    steps = [(0, "stt", rng.choice(["0", "0.35", "2.05"]))]
    ops = rng.sample(OPS, 9) + ["vad", "vad", "tr", "trf"]
    ended = False
    for at, op, arg in base.random_steps(rng, ops, 28):
        if op == "uaudio":
            arg = rng.choice(["1", "2", "2", "3", "0"])
        elif op == "vadlate":
            arg = rng.choice(["0.2,0", "0.2,0.6", "0.5,3"])
        elif op == "update":
            arg = some(rng, START, 2) + ";" + some(rng, STOP, 2)
        elif op == "stt":
            arg = rng.choice(["0", "0.2", "0.75", "2.05"])
        if op in ("vad-", "vadlate") and not vad_open(steps):
            continue
        steps.append((at, op, arg))
        if not ended and rng.random() < 0.01:
            ended = True
            steps.append((at, "end", ""))
    return config, steps


def vad_open(steps):
    """Whether VAD hears the user. Upstream leaks a timer when VAD stops twice, which the port doesn't."""
    last = [op for _, op, _ in steps if op in ("vad+", "vad-", "vadlate")]
    return bool(last) and last[-1] == "vad+"


FIRST_ALL = ("first", "all")
SCRIPTED = [
    # Audio that a transport labels with its user reaches the turn analyzer.
    (("vad", "turn:w", *FIRST_ALL, "9"), "0 stt 0.35;101 vad+;202 trf hi;303 vad- 0.2;404 uaudio 1"),
    (("vad", "turn:w", *FIRST_ALL, "9"), "0 stt 0.35;101 vad+;202 uaudio 2;303 trf hi;404 vad- 0.2"),
    # Waits too long to count in nanoseconds.
    (("vad,trans", "speech:0.5:w", *FIRST_ALL, "inf"), "0 stt inf;101 vad+;202 tr hi;303 vad- 0.2;9904 fin"),
    (("vad,trans", "turn:w", *FIRST_ALL, "1e300"), "0 stt 1e300;101 vad+;202 audio 2;303 vad- 0.2;404 tr hi;9904 fin"),
    (("wake:inf:0", "speech:inf:w", *FIRST_ALL, "2.5"), "0 stt 0.35;101 trf hey pipecat"),
    (("ext", "eager:inf:n", *FIRST_ALL, "inf"), "101 prop+;202 eager hi;303 trf hi;404 prop-"),
    # A Turkish recognizer's dotted and dotless i.
    (("wake:4.1:0", "speech:0.5:w", *FIRST_ALL, "9"), "101 trf hey p\u0130pecat"),
    (("wake:4.1:0", "speech:0.5:w", *FIRST_ALL, "9"), "101 trf Hey P\u0131PECAT now"),
]


def main():
    count = int(sys.argv[1]) if len(sys.argv) > 1 else 120
    rng = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 77)
    cases = []
    for config, script in SCRIPTED:
        steps = [(line.split(" ", 2) + [""])[:3] for line in script.split(";")]
        cases.append((config, [(int(at), op, arg) for at, op, arg in steps]))
    cases += [fuzz(rng) for _ in range(count)]
    out = []
    for config, steps in cases:
        out.append("case|" + "|".join(config))
        out += run_virtual(lambda loop: base.run_case(loop, config, steps))
    if ERRORS:
        sys.exit("".join(ERRORS))
    print("\n".join(out))


if __name__ == "__main__":
    main()
