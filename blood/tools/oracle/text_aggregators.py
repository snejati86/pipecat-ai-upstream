#!/usr/bin/env python3
"""Record what upstream's text aggregators release as text streams in.

Usage: text_aggregators.py SENTENCEX_SOURCE_DIR [CASES] [SEED]

Writes testdata/text/aggregators.json, rows of [kind, mode, language, delimiters, operations,
results]. Each text is streamed whole, a character at a time, and in random chunks. An operation is
["add", text] or [name, argument]; each has one list of results: the text, type and full match of
every piece released, then the UTF-8 size of the buffered text and its type. Pattern matches reported to handlers are
listed first, as "@", the number of pieces already released, text, type and full match.
"""

import asyncio
import json
import random
import sys
from pathlib import Path

from loguru import logger
from pipecat.utils.text.base_text_aggregator import TextType
from pipecat.utils.text.pattern_pair_aggregator import MatchAction, PatternPairAggregator
from pipecat.utils.text.simple_text_aggregator import SimpleTextAggregator
from pipecat.utils.text.skip_tags_aggregator import SkipTagsAggregator

from text_sentences import ENDS, GAPS, OUT, fixtures, mixtures, size

PAIRS = [("<think>", "</think>"), ("**", "**"), ("<spell>", "</spell>"), ("`", "`"), ("```", "```"), ("«", "»"), ("<a>", "</b>"), ("(", ")")]
WRITTEN = """Hi there Dr. Do Douglas I St 3.14 é 中文です。 नमस्ते! **bold** *it!* _Wow!_ "Hi." we're. U.S. a.m. Ո՞վ <break/>
1. 2. !Kung ?! ... (x). < <t </ * ** ` `` 'No.' **Note:** *Oklahoma!*.""".split()


def compose(rng, delimiters, prose):
    bits = [*WRITTEN, *[d for pair in delimiters for d in pair] * 5, *[d[: max(1, len(d) // 2)] for pair in delimiters for d in pair]]
    text = ""
    for _ in range(rng.randint(1, 14)):
        text += rng.choice(bits) if rng.random() < 0.85 else rng.choice(prose)[:40]
        text += rng.choice(["", "", rng.choice(ENDS)]) + rng.choice(["", rng.choice(GAPS)])
    return text


def split(rng, text, how):
    if how == "whole":
        return [text]
    chunks, at = [], 0
    while at < len(text):
        step = 1 if how == "characters" else rng.choice([1, 2, 3, 4, 6, 10, 25])
        chunks.append(text[at : at + step])
        at += step
    return chunks


async def run(row):
    kind, mode, language, delimiters, operations = row
    options = {"aggregation_type": TextType(mode), "language": language}
    released, matches, results = [], [], []
    if kind == "simple":
        aggregator = SimpleTextAggregator(**options)
    elif kind == "skip":
        aggregator = SkipTagsAggregator([tuple(d) for d in delimiters], **options)
    else:
        aggregator = PatternPairAggregator(**options)

        async def handler(m):
            matches.extend(["@", str(len(released)), m.text, str(m.type), m.full_match])

        for name, start, end, action, watched in delimiters:
            aggregator.add_pattern(name, start, end, action=MatchAction[action.upper()])
            if watched:
                aggregator.on_pattern_match(name, handler)
    for name, argument in operations:
        released.clear()
        matches.clear()
        if name == "add":
            async for piece in aggregator.aggregate(argument):
                released.append(piece)
        elif name == "flush":
            piece = await aggregator.flush()
            released.extend([piece] if piece else [])
        elif name == "interrupt":
            await aggregator.handle_interruption()
        else:
            aggregator.set_language(argument)
        out = list(matches)
        for piece in released:
            out += [piece.text, str(piece.type), getattr(piece, "full_match", "")]
        results.append([*out, str(size(aggregator.text.text)), str(aggregator.text.type)])
    return [*row, results]


def main():
    logger.remove()
    source, count = Path(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 200
    rng = random.Random(int(sys.argv[3]) if len(sys.argv) > 3 else 1)
    cases = mixtures(rng, count, fixtures(source))
    prose = [t for _, t in cases]
    rows = []
    for language, text in cases:
        kind = rng.choice(["simple", "skip", "skip", "pattern", "pattern", "pattern"])
        mode = rng.choice(["sentence", "sentence", "token"])
        if kind == "simple" and rng.random() < 0.9:
            mode = "sentence"
        language = rng.choice([language, None, "en"])
        pairs = rng.sample(PAIRS, rng.randint(0, 3))
        if kind == "simple":
            pairs = []
        if kind != "simple" or rng.random() < 0.5:
            text = compose(rng, pairs, prose)
        if kind == "pattern":
            pairs = [[f"type{i % 3}", s, e, rng.choice(["remove", "keep", "aggregate"]), rng.random() < 0.7] for i, (s, e) in enumerate(pairs)]
        for how in ("whole", "characters", "random"):
            operations = [["add", chunk] for chunk in split(rng, text, how)]
            if rng.random() < 0.15:
                at = rng.randint(0, len(operations))
                operations.insert(at, rng.choice([["interrupt", ""], ["language", "hi"], ["flush", ""]]))
            operations.append(["flush", ""])
            if how == "random":
                operations += [["add", text[:20]], ["flush", ""]]
            rows.append(asyncio.run(run([kind, mode, language, pairs, operations])))
    lines = ",\n".join(json.dumps(r, ensure_ascii=False) for r in rows)
    (OUT / "aggregators.json").write_text(f"[\n{lines}\n]\n", encoding="utf-8")


if __name__ == "__main__":
    main()
