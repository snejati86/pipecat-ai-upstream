"""Record how upstream reads expression tags and perception signals.

Run from blood/: python -W ignore tools/oracle/aggregators_expression.py > testdata/aggregators/expression.txt

Each line is a JSON list: ["strip", text, words] or ["merge", merged, reading, result, formatted result]. Takes the
number of random cases of each and a seed as arguments.
"""

import json
import random
import sys

from pipecat.expressive.formatter import strip_expression_tags
from pipecat.expressive.perception import PerceptionSignal, format_perception, merge_perception

PIECES = [
    "<<", ">>", "[[", "]]", "^^", "<", ">", "[", "]", "^", ":", " ", "  ", "\t", "\n", ".", ",", "!", "，", "。", ")", "...",
    "warm", "soft tone", "laugh", "pause 200", "react:", "react: oh ", "slow:", "A B 7", "It's", "back", "é", "你好", "-", "/", "'",
    "<<warm>>", "[[laugh]]", "^^back^^", "<<slow: A B 7>>", "<<slow: a ^^b^^ c>>", "[[react: no way]]", " up.", "Hi ", "_x",
]
FIXED = [
    "", "<<warm>> It's [[laugh]] ^^back^^ up.", "Hi [[laugh]], there.", "Bye <<warm", "It's ^^back up", "<<neutral: hey>> you",
    "a [[pause 300]] b", "[[laugh]]. Sure", "<<calm>>\n\nFine <<", "<<soft tone: one two", "2 << 3 >> 1", "a[[laugh]]b",
]
NAMES = ["tone", "speech_rate", "energy"]
LABELS = ["neutral", "warm", "frustrated", "sad"]


def signal(rng):
    name = rng.choice(NAMES)
    number = rng.choice([rng.random(), round(rng.random(), 2), rng.random() * 10 ** rng.randrange(-7, 9), 0.0, 0.125, 0.5, 100000.0])
    if name == "tone":
        return PerceptionSignal(name=name, labels=[(rng.choice(LABELS), rng.choice([number % 1, 0.5])) for _ in range(rng.randrange(1, 4))])
    return PerceptionSignal(name=name, value=number)


def plain(signals):
    return [{"name": s.name, "labels": [list(p) for p in s.labels], "value": s.value} for s in signals]


def main():
    count = int(sys.argv[1]) if len(sys.argv) > 1 else 120
    rng = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 7)
    texts = FIXED + ["".join(rng.choice(PIECES) for _ in range(rng.randrange(1, 12))) for _ in range(count)]
    for text in texts:
        print(json.dumps(["strip", text, strip_expression_tags(text)]))
    for _ in range(count):
        a, b = ([signal(rng) for _ in range(rng.randrange(0, 4))] for _ in range(2))
        out = merge_perception(a, b)
        print(json.dumps(["merge", plain(a), plain(b), plain(out), format_perception(out)]))


if __name__ == "__main__":
    main()
