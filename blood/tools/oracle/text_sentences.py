#!/usr/bin/env python3
"""Record sentence boundaries from sentencex and upstream's match_endofsentence.

Usage: text_sentences.py SENTENCEX_SOURCE_DIR [RANDOM_CASES] [SEED]

Writes testdata/text/segments.json ([language, text, byte offset after each segment]) and
testdata/text/sentence_ends.json ([language or null, text, byte offset]). Inputs are the texts of
sentencex's own fixtures, and random mixtures of the fragments most likely to be cut wrongly.
"""

import json
import random
import sys
from pathlib import Path

from pipecat.utils.string import match_endofsentence
from sentencex import segment

OUT = Path(__file__).resolve().parents[2] / "testdata/text"
LANGUAGES = (
    "am ar bg bn ca da de el en es fi fr gu hi hy it ja kk kn ml mr my nl pa pl pt ru sk ta te tr uk "
    "zh ko he fa sv zh-tw nb cs ur xx de-DE pt_BR"
).split()
WORDS = """Hello Dr Mr Mrs Prof U.S U.S.A St a.m p.m Jan etc e.g i.e No vs Inc Ltd J R I A in ft oz Ph.D B.C w.e.f
the then The He She It But And did Did Tom Next next we 7 12 3.14 2024 79 $29.95 1,000 7.Bg5 Yahoo Yum x é École
z.B bzw März April Mai Sr Sra Dott dott l'art Dr.Smith foo@bar.com a.b@c.d.org https://example.com/a.b www.x.io
привет Он он г т.е д.р іде ї मि डॉ है यह రూ రూ. ரூ திரு 你好 我们 です ます 田中 สวัสดี հետ Մենք کیا نعم შემდეგ
çok ışık Öğle şu İyi don't wasn't Jones' James's **bold** _it_ *Hi my_var 2*3 <b>x</b> <spell>St.</spell> 😀 I'm I’m
(see e.g. this) [1] [12] « » ' " ` `` '' “ ” ‘ ’ „ “ 「 」 『 』 《 》 ( ) [ ] （ ） 【 】 : , ; - — – … • * + 1. 2. 3)
a) b) i. ii. iii) (1) (a) (iv) A. b. No. Str. Cad. V. X. Fig. pp. !Kung""".split()
ENDS = [".", ".", ".", ".", "!", "?", "...", "…", ". . .", "! !", "?!", "!?", " .", " !", ";", ":", "。", "？", "！", "।", "؟", "۔",
        "։", "။", "።", "．", "｡", ".'", '."', ".”", "?»", ".)", ".*", "!**", "'.", '".', ",", "", "", "", ""]
GAPS = [" ", " ", " ", " ", " ", " ", "", "  ", "\n", "\n\n", "\t", "\n  ", "\r\n", "\u00a0", "\u3000"]


def fixtures(source):
    cases = []
    for path in sorted((source / "tests").glob("*.txt")):
        language = "en" if path.stem == "lists" else path.stem
        for block in path.read_text(encoding="utf-8").split("==="):
            block = "\n".join(l for l in block.splitlines() if not l.lstrip().startswith("#"))
            text = block.split("---")[0].strip()
            if text and len(text) < 2000:
                cases.append((language, text))
    return cases


def mixtures(rng, count, texts):
    cases = []
    vocabulary = WORDS + [w for _, t in texts for w in t.split()[:12]]
    for _ in range(count):
        language = rng.choice(LANGUAGES + ["en"] * 12)
        if rng.random() < 0.3:  # Splice two fixtures at random points.
            (language, a), (_, b) = rng.choice(texts), rng.choice(texts)
            a, b = a[-120:], b[:120]
            text = a[: rng.randint(0, len(a))] + rng.choice(ENDS) + rng.choice(GAPS) + b[rng.randint(0, len(b)) :]
        else:
            text = ""
            for _ in range(rng.randint(1, 14)):
                text += rng.choice(WORDS if rng.random() < 0.7 else vocabulary)
                text += rng.choice(ENDS) + rng.choice(GAPS)
        cases.append((language, text))
    return cases


def size(text):
    return len(text.encode())


def main():
    source, count = Path(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 700
    rng = random.Random(int(sys.argv[3]) if len(sys.argv) > 3 else 1)
    texts = fixtures(source)
    cases = texts + mixtures(rng, count, texts)
    long = "\n\n".join(f"Paragraph {i} by Dr. Jones. It ends here." + " More words." * 40 for i in range(30))
    cases += [("en", long), ("en", "\n\n" * 3), ("en", ""), ("en", " "), ("en", "a" * 10_300 + ". Next one.")]
    segments, ends = [], []
    for language, text in cases:
        at, offsets = 0, []
        for part in segment(language, text):
            at = size(text[: text.index(part, len(text.encode()[:at].decode()))]) + size(part)
            offsets.append(at)
        segments.append([language, text, offsets])
    for language, text in mixtures(rng, count, texts) + texts:
        choice = None if language == "en" and rng.random() < 0.5 else language
        ends.append([choice, text, size(text[: match_endofsentence(text, language=choice)])])
        cut = text[: rng.randint(0, len(text))]
        ends.append([choice, cut, size(cut[: match_endofsentence(cut, language=choice)])])
    for name, rows in (("segments", segments), ("sentence_ends", ends)):
        lines = ",\n".join(json.dumps(row, ensure_ascii=False) for row in rows)
        (OUT / f"{name}.json").write_text(f"[\n{lines}\n]\n", encoding="utf-8")


if __name__ == "__main__":
    main()
