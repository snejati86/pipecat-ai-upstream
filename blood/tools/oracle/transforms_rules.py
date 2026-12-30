"""Record what `replace_text` does with random rules, many of them no valid pattern, and `pronunciation_transform` with
random words, for transforms/rules_tests.blood.

Run with the Python that has upstream installed: python transforms_rules.py [count] [seed]
Writes testdata/transforms/rules.json. A rule's `out` is null when Python refuses the rule.
"""

import asyncio
import json
import random
import re
import signal
import sys
import warnings
from pathlib import Path

from loguru import logger

logger.remove()
warnings.simplefilter("ignore")

from pipecat.utils.text.transforms.pronunciations import pronunciation_transform
from pipecat.utils.text.transforms.replacements import replace_text

COUNT = int(sys.argv[1]) if len(sys.argv) > 1 else 330
rng = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 4)
OUT = Path(__file__).resolve().parents[2] / "testdata" / "transforms" / "rules.json"

PIECES = ["a", "b", "1", "(", ")", "(", ")", "[", "]", "[^", "|", "*", "+", "?", "{2}", "{,2}", "{1,}", "{", "}", "{,}", "{2,1}", ",", "-", "a-c", "^", "$", ".", "\\", "\\b", "\\B", "\\d", "\\w",
          "\\S", "\\1", "\\2", "\\10", "\\0", "\\012", "\\141", "\\400", "\\8", "\\x61", "\\x6", "\\u0061", "\\U00000061", "\\n", "\\-", "\\]", "\\q", "\\A", "\\Z", "(?:", "(?=", "(?!", "(?<=", "(?<!",
          "(?>", "(?i)", "(?m)", "(?si)", "(?i:", "(?-i:", "(?m-i:", "(?i-i:", "(?P<x>", "(?P<y>", "(?P=x)", "(?P<1>", "(?P<>", "(?#c)", "(?", "(?)", "(?-i)", "(?:)", "()", "(a)", "(b|a)", "K", "é", " ", "#"]  # fmt: skip
# Patterns whose reading is easy to get wrong, each with a replacement.
CHOSEN = [
    ("a(?#c)*", "z"), ("{2}", "z"), ("a*{2}", "z"), ("(?:)*{2}", "z"), ("a**", "z"), ("a*?+", "z"), ("\\012", "z"), ("[\\101]", "z"), ("\\400", "z"),
    ("(a)\\10", "z"), ("[\\d-a]", "z"), ("[a-\\d]", "z"), ("(?P<x>a)(?P<x>b)", "z"), ("(?P<>a)", "z"), ("(?P<1>a)", "z"), ("(?i)(?m)^A", "z"),
    ("(?#c)(?i)A", "z"), ("a(?i)b", "z"), ("(?)a", "z"), ("(?-i)a", "z"), ("(?i-i:a)", "z"), ("(?-i:a)", "z"), ("\\U00110000", "z"), ("\\x6", "z"),
    ("(a)(?<=\\1)b", "z"), ("(?<=(a)\\1)b", "z"), ("(?<=(?:){,})b", "z"), ("(?<=,\\A(){,}(?>))a", "z"), ("(?<=a*)b", "z"), ("(?<=a|bc)b", "z"),
    ("(a)", "\\g<+1>"), ("(a)", "\\g<1>\\1"), ("(a)", "\\g<01>"), ("(a)|b", "[\\1]"), ("(?P<x>a)", "\\g<x>x"), ("a", "\\400"), ("$", "z"), ("", "z"),
]  # fmt: skip
TEMPLATES = ["\\1", "\\2", "\\g<1>", "\\g<x>", "\\g<0>", "\\g<01>", "\\g<+1>", "\\g<y>", "\\g<", "\\g", "\\g<>", "\\0", "\\07", "\\101", "\\400", "\\18", "\\n", "\\\\", "\\.", "\\q", "$1", "é", "z", "z", "\\", "\\x41"]
TEXT = "aabbAB1c-]{},^ \nKké\x01a2"
WORDS = ["data", "Data", "data plan", "Σίγμα", "ΣΊΓΜΑΣ", "straße", "İzmir", "ısı", "C++", "a.b", "co-op", "x", "ſun", "naïve", "123", "", " pad ", "日本", "e"]


def too_slow(*_):
    raise TimeoutError


signal.signal(signal.SIGALRM, too_slow)


def rule(r):
    pattern = "".join(r.choices(PIECES, k=r.randint(1, 6)))
    # Close what is open most of the time, so that most patterns say something.
    if r.random() < 0.8:
        pattern += ")" * max(0, pattern.count("(") - pattern.count(")"))
    if pattern.count("[") > pattern.count("]") and r.random() < 0.8:
        pattern += "]"
    return pattern, "".join(r.choices(TEMPLATES, k=r.randint(0, 2)))


def replaced(r, given=None):
    pattern, to = given or rule(r)
    if re.search(r"\(\?[a-zA-Z]*[aLx]", pattern):
        return replaced(r)  # STATUS.md lists these as not taken.
    texts = ["".join(r.choices(TEXT, k=r.randint(0, 10))) for _ in range(2)]
    try:
        # Python reads a replacement when it first replaces something.
        re._compile_template(re.compile(pattern), to)
        transform = replace_text([(pattern, to)])
    except (re.error, IndexError, OverflowError):
        return {"pattern": pattern, "to": to, "texts": [], "out": None}
    signal.setitimer(signal.ITIMER_REAL, 0.05)
    try:
        out = [asyncio.run(transform(t, "*")) for t in texts]
    except TimeoutError:
        return replaced(r)
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
    return {"pattern": pattern, "to": to, "texts": texts, "out": out}


def pronounced(r):
    words = {w: r.choice(["ipa", "x!", "ə", "?"]) for w in r.sample(WORDS, r.randint(0, 6))}
    said = lambda w, ipa: None if "!" in ipa else "" if ipa == "?" else f"<{w}|{ipa}>"
    transform = pronunciation_transform(words, said)
    text = ""
    for _ in range(r.randint(1, 7)):
        w = r.choice(WORDS)
        text += r.choice([w, w.upper(), w.lower(), w.title()]) + r.choice([" ", " ", "-", ", ", "", "_", "\n"])
    return {"words": [list(w) for w in words.items()], "text": text, "out": asyncio.run(transform(text, "*"))}


rules = [replaced(rng, given) for given in CHOSEN] + [replaced(rng) for _ in range(COUNT)]
data = {"rules": rules, "pronounced": [pronounced(rng) for _ in range(COUNT // 4)]}
OUT.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n")
print(sum(x["out"] is not None for x in rules), len(rules), OUT.stat().st_size)
