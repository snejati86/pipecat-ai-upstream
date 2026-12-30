#!/usr/bin/env python3
"""Record upstream's results for hostile text: random characters rather than plausible sentences.

Usage: text_hostile.py SENTENCEX_SOURCE_DIR [CASES] [SEED]

Writes testdata/text/hostile_{sentence_ends,aggregators,markdown,functions}.json, with the rows that
text_sentences.py, text_aggregators.py, text_markdown.py and text_functions.py describe. It covers what
those leave out: separators and control characters of every kind, texts over sentencex's 10 KB limit
that start with blank lines, delimiters that overlap or are also punctuation, patterns taken out at the
moment they complete, and placeholders of Python-Markdown's own in its input.
"""

import asyncio
import json
import random
import re
import sys
import warnings

from loguru import logger
from pipecat.utils.string import compile_phrase_pattern, match_endofsentence
from pipecat.utils.text.speakers import SPEAKER_TAG

import text_aggregators
import text_markdown
from text_sentences import LANGUAGES, OUT, WORDS, size

SPACES = [" ", " ", " ", " ", "\n", "\n\n", "\t", "\r", "\r\n", "\x1c", "\x1f", "\x0b", "\x0c", "\x85", "\u2028", "\u2029",
          "\u200b", "\u200c", "\ufeff", "\u3000", "\u00a0", "  "]
CHARACTERS = list("""abIiAZz019.!?;:,'"`*_-()[]{}<>@/|%+&#~=\\""") + list(
    "…。？！；．｡।॥؟؛۔؏၊။។៕།༎։።፧፨၏՞՜՛‼⁇⁈⁉‽«»‘’‚“”‛„‟‹›《》「」『』〈〉（）［］【】〔〕〖〗•◦▪①ªº–—éßİıſÅщЩіїґç中あア한ك١३\u0301\u0903😀\x00₂½Ⅳⅳʰ"
)
FRAGMENTS = ["Mr.", "Dr.", "U.S.", "a.m.", "p.m.", "No.", "St.", "e.g.", "vs.", "1.", "2.", "a.", "b.", "ii.", "iv)", "(1)", "(a)", "I.",
             "J.", "[12]", "The", "He", "Tom", "Yahoo!", "l'", "z.B.", "März", "3.14", "``", "''", "...", ". . .", "! ?", "https://x.y",
             "a@b.co", "'t", "'s", "**", "__", "On", "Jan.", "5", "at 6 p.m.", "- ", "* ", "1) ", "१."]
PAIRS = [("<t>", "</t>"), ("<t", "t>"), ("*", "*"), ("**", "**"), ("_", "_"), ("[", "]"), ("[[", "]]"), ("aa", "a"), ("é", "é"), (".", "."),
         ("!", "?"), ("a", "ab"), ("<think>", "</think>"), ("  ", " "), ("\n", "\n"), ("。", "."), ("(*", "*)"), ("中文", "文中"),
         ("```", "```"), ("$", "$$")]
STREAMED = list("aAbBéß中文I19.!?;…。।*_*_\"'“”(-<>/[]") + ["Dr.", "Hi", "I.", "St.", "**", "1.", "Do", "The", "aa", "U.S.", "Hello.", "</", "<t"]
MARKS = list("*_`[]()<>!#-+= \n\t|\\&;:\"'~1.aXé§/?0^{}\r\x0c\x1c\u2028\u00a0\x02\x03\x00中😀")
MARKDOWN = ["\n\n", "    ", "\n    ", "\n- ", "\n1. ", "\n> ", "```", "~~~", "***", "___", "---", "===", "\n#", "## ", "<div>", "</div>", "<b>",
            "</b>", "<!--", "-->", "<table>", "</table>", "|---|", "| a | b |\n|---|---|\n| 1 | 2 |", "&amp;", "&#x41;", "&#1", "&#;", "&lt;",
            "[a]: b", "[a](b)", "http://", "https://", "<http://a.b>", "§NUM§", "1. ", "  \n", "aaaaa", "<br>", "<p>", "</p>", "<script>",
            "<?php", "?>", "<![CDATA[", "]]>", "\\*", "**a**", "*a*", "`a`", '<a id="b">', "\x02wzxhzdk:0\x03", "\x02klzzwxh:0001\x03", "\x02amp\x03"]


def join(rng, bits, most):
    return "".join(rng.choice(bits) for _ in range(rng.randint(1, most)))


def sentence_text(rng):
    shape = rng.random()
    if shape < 0.3:
        bits = ["a", "A", ".", "'", '"', " ", "(", ")", "\n"] + rng.sample(CHARACTERS, 3)
    elif shape < 0.5:
        bits = FRAGMENTS + [" "] * 30 + WORDS + [". ", "! ", "? "] * 8
    else:
        bits = rng.sample(CHARACTERS, 12) + rng.sample(FRAGMENTS, 8) + rng.sample(SPACES, 3) + [" ", " ", ",", ".", ". "]
    return join(rng, bits, rng.choice([4, 10, 25, 60]))


def long_text(rng):
    paragraph = lambda: rng.choice(["é", "a", "é ", "中", "word "]) * rng.randint(6000, 8000)
    lead = rng.choice(["\n\n", "\n\n\n\n", " \n\n", "é\n\n", "\n \n\n\n"])
    ending = rng.choice(['. Next "Dr. S', "é. Next", '. She said, "Dr. S', "! "])
    return lead + paragraph() + ending + rng.choice(["\n\n", "\n", " "]) + sentence_text(rng)


def aggregator_row(rng):
    kind = rng.choice(["simple", "skip", "skip", "pattern", "pattern", "pattern"])
    pairs = [] if kind == "simple" else rng.sample(PAIRS, rng.randint(0, 4))
    bits = rng.sample(STREAMED, 12) + [" "] * 4 + rng.sample(SPACES, 2) + [".", "!"] + [d for p in pairs for d in p] * 2 + [p[0][:1] for p in pairs]
    if kind == "pattern":
        pairs = [[rng.choice("wxyz"), s, e, rng.choice(["remove", "keep", "aggregate"]), rng.random() < 0.7] for s, e in pairs]
    operations = []
    for _ in range(rng.randint(1, 3)):
        chunks = text_aggregators.split(rng, join(rng, bits, 40), rng.choice(["whole", "characters", "random"]))
        operations += [["add", chunk] for chunk in chunks]
        operations += rng.choice([[["flush", ""]], [["interrupt", ""]], [["language", rng.choice(["hi", "de", "", "auto"])]], [["add", ""]], []])
    mode = rng.choice(["sentence", "sentence", "sentence", "token"])
    language = rng.choice([None, "en", "ja", "hy", "el", "fr"])
    return asyncio.run(text_aggregators.run([kind, mode, language, pairs, [*operations, ["flush", ""]]]))


def markdown_rows(rng):
    bits = rng.sample(MARKS, 8) + rng.sample(MARKDOWN, 6) + ["a", " ", "\n"]
    text = lambda: join(rng, bits, rng.choice([5, 12, 30, 90]))
    source, tables = text(), rng.random() < 0.4
    texts = [text() for _ in range(rng.choice([1, 1, 3, 5]))]
    if rng.random() < 0.2:
        texts.insert(rng.randint(0, len(texts)), "!interrupt")
        texts += ["!reset", text()]
    settings = "".join(c for c in "cts" if rng.random() < 0.6)
    return [
        ["html", source, tables, text_markdown.html(source, tables)],
        ["filter", settings, texts, asyncio.run(text_markdown.run(settings, texts))],
    ]


def removed_as_completed_rows():
    """Patterns whose last delimiter is taken out while a sentence end waits for its next character."""
    rows = []
    for start, end, text in (("*", "*", "笑。*ha*下一句。 "), ("!a", "*", "!a*Next one. Then "), ("_", "_", "Hé! _x_ Next. é"), ("!a", "_", "!a_")):
        chunks = [["add", c] for c in text]
        for operations in ([["add", text]], chunks):
            row = ["pattern", "sentence", "en", [["x", start, end, "remove", True]], [*operations, ["flush", ""]]]
            rows.append(asyncio.run(text_aggregators.run(row)))
    return rows


def cut_reference_rows():
    """A character reference with no number, which makes Python's HTML parser start again part way."""
    rows = []
    for text in (">\na&#1&#;</blockquote>", "x\ny &#7 &#; <b>z</b> w", "a\n&#1&#;<div>b</div>\n\nc"):
        rows.append(["html", text, False, text_markdown.html(text, False)])
        rows.append(["filter", "s", [text], asyncio.run(text_markdown.run("s", [text]))])
    return rows


def function_rows():
    rows = []
    # Every pair of characters that `re` treats as equal only when it ignores case.
    letters = [chr(c) for c in range(0x250) if chr(c).isalpha()] + [chr(c) for c in range(0x345, 0x588)]
    letters += [chr(c) for c in [*range(0x1C80, 0x1C89), *range(0x1E00, 0x2000), 0x2126, 0x212A, 0x212B, 0xA64A, 0xA64B, 0xFB05, 0xFB06]]
    every = "".join(letters)
    for letter in letters:
        for other in re.findall(re.escape(letter), every, re.IGNORECASE):
            if other != letter:
                match = compile_phrase_pattern(letter).search(other)
                rows.append(["phrase", [letter, other], [str(size(other[:p])) for p in match.span()] if match else []])
    for digits in ("0", "07", "१२", "1٣", *(chr(c) for c in range(128, 0x20000) if chr(c).isdecimal())):
        text = f"a<s{digits}>b</s{digits}>"
        rows.append(["speaker_numbers", [text], [str(int(m[2])) for m in SPEAKER_TAG.finditer(text)]])
    return rows


def main():
    logger.remove()
    warnings.simplefilter("ignore")
    count = int(sys.argv[2]) if len(sys.argv) > 2 else 500
    rng = random.Random(int(sys.argv[3]) if len(sys.argv) > 3 else 1)
    cases = [("en", '\n\n' + "é" * 6000 + '. She said, "Dr. Smith is here." Next')]
    cases += [("en", long_text(rng)) for _ in range(max(6, count // 100))]
    cases += [(rng.choice([*LANGUAGES, *["en"] * 10]), sentence_text(rng)) for _ in range(count)]
    files = {
        "sentence_ends": [[l, t, size(t[: match_endofsentence(t, language=l)])] for l, t in cases],
        "aggregators": removed_as_completed_rows() + [aggregator_row(rng) for _ in range(count)],
        "markdown": cut_reference_rows() + [row for _ in range(count) for row in markdown_rows(rng)],
        "functions": function_rows(),
    }
    for name, rows in files.items():
        lines = ",\n".join(json.dumps(row, ensure_ascii=False) for row in rows)
        (OUT / f"hostile_{name}.json").write_text(f"[\n{lines}\n]\n", encoding="utf-8")


if __name__ == "__main__":
    main()
