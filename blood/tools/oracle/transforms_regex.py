"""Record what Python's `re` finds, for the port's own engine: random patterns on random texts.

Run with the Python that has upstream installed: python transforms_regex.py [count] [seed]
Writes testdata/transforms/regex.json. Offsets are UTF-8 bytes; -1 is a group that took no part.
"""

import json
import random
import re
import signal
import sys
import warnings
from pathlib import Path

warnings.simplefilter("ignore")
count = int(sys.argv[1]) if len(sys.argv) > 1 else 700
rng = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 7)
OUT = Path(__file__).resolve().parents[2] / "testdata" / "transforms" / "regex.json"
ALPHABET = "aabbBkKK\u212asSſiIıİ1٣²_ -.é\u00c9\nσςΣ"
ATOMS = ["a", "b", "k", "i", "s", "S", "σ", "é", "1", ".", r"\w", r"\d", r"\s", r"\W", r"\D", r"\S", "[ab]", "[^a]",
         "[a-k]", "[^\\W\\d_]", "[A-Z]", r"[\s.-]", r"\.", "-", "_", "[\u0130k]", r"[^\s\w]"]
ANCHORS = ["^", "$", r"\b", r"\B", r"\A", r"\Z"]
# Which captures Python keeps when it repeats a group that can match nothing depends on how it is built,
# so those groups are not repeated here, and a repeat of a group is never possessive.
GROUP_QUANTIFIERS = ["", "", "", "*", "+", "?", "*?", "+?", "??", "{2}", "{1,2}", "{0,2}?", "{1,}"]
QUANTIFIERS = ["", "", "", "", "*", "+", "?", "*?", "+?", "??", "{2}", "{1,2}", "{0,2}?", "{1,}", "?+", "*+", "++"]


def repeat(group):
    try:
        can_be_empty = re.compile(group).match("") is not None
    except re.error:  # It refers to a group outside it.
        can_be_empty = True
    return group + ("" if can_be_empty else rng.choice(GROUP_QUANTIFIERS))


def pattern(depth, state, fixed=False):
    arms = []
    for _ in range(1 if fixed else rng.choice([1, 1, 1, 2, 3])):
        parts = []
        for _ in range(rng.randint(1, 3)):
            kind = rng.random()
            if kind < 0.65 or depth == 0:
                parts.append(rng.choice(ATOMS) + ("" if fixed else rng.choice(QUANTIFIERS)))
            elif kind < 0.72:
                parts.append(rng.choice(ANCHORS))
            elif fixed:
                parts.append("a")
            elif kind < 0.84:
                state["n"] += 1
                n = state["n"]
                parts.append(repeat("(" + pattern(depth - 1, state) + ")"))
                state["closed"].append(n)
            elif kind < 0.90:
                parts.append(repeat("(?:" + pattern(depth - 1, state) + ")"))
            elif kind < 0.92:
                parts.append(rng.choice(["(?=", "(?!"]) + pattern(depth - 1, state) + ")")
            elif kind < 0.94:
                parts.append(rng.choice(["(?<=", "(?<!"]) + pattern(1, state, True) + ")")
            elif kind < 0.96:
                parts.append(rng.choice(["(?i:", "(?-i:", "(?>"]) + pattern(depth - 1, state) + ")")
            elif state["closed"]:
                parts.append("\\" + str(rng.choice(state["closed"])) + "(?:)")
        arms.append("".join(parts))
    return "|".join(arms)


def too_slow(*_):
    raise TimeoutError


signal.signal(signal.SIGALRM, too_slow)
cases = []
while len(cases) < count:
    source = pattern(2, {"n": 0, "closed": []})
    flags = rng.choice([0, 0, re.I, re.I, re.M, re.S])
    try:
        compiled = re.compile(source, flags)
    except re.error:
        continue
    texts = []
    for text in ["".join(rng.choice(ALPHABET) for _ in range(rng.randint(0, 14))) for _ in range(3)]:
        # Leave out the few patterns that take exponential time.
        signal.setitimer(signal.ITIMER_REAL, 0.02)
        try:
            list(compiled.finditer(text)), compiled.fullmatch(text)
        except TimeoutError:
            continue
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
        at = lambda i: -1 if i < 0 else len(text[:i].encode())
        found = [[at(p) for g in range(compiled.groups + 1) for p in m.span(g)] for m in compiled.finditer(text)]
        full = compiled.fullmatch(text)
        texts.append({"text": text, "found": found, "full": [at(p) for g in range(compiled.groups + 1) for p in full.span(g)] if full else None})
    cases.append({"pattern": source, "ignore": bool(flags & re.I), "multi": bool(flags & re.M), "all": bool(flags & re.S), "texts": texts})
OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text(json.dumps(cases, ensure_ascii=False, separators=(",", ":")) + "\n")
print(len(cases), OUT.stat().st_size)
