#!/usr/bin/env python3
"""Record what upstream's text helpers return.

Usage: text_functions.py SENTENCEX_SOURCE_DIR [CASES] [SEED]

Writes testdata/text/functions.json, rows of [function, [arguments], [results]], all strings.
Offsets are converted from code points to UTF-8 bytes; pipecat/text/function_tests.blood makes the
same calls.
"""

import json
import random
import sys
import unicodedata
from pathlib import Path

from pipecat.utils import string as st
from pipecat.utils.text import alnum_utils as al
from pipecat.utils.text import markup_utils as mk
from pipecat.utils.text import phonemes as ph
from pipecat.utils.text import speakers as sp
from pipecat.utils.text.tagged_llm_text_parser import TaggedLLMTextParser
from pipecat.utils.text.word_count import count_spoken_words
from pipecat.utils.text.word_timestamp_utils import merge_punct_tokens

from text_sentences import OUT, fixtures, mixtures, size

BITS = """< > </ /> <a> </a> <break/> <[happy]> <500.0> <#0.5#> < > <= << <! <? &lt; <é> <ß b> <s1> </s12> <s> <sx>
word Word don’t “Hi” – — É é ñ Å İ ı ß ﬁ ǅ 中文 です カ ﾞ 한국 ١٢ ² ½ Ⅷ x1 1,000 ... ! 。 ¿ - ' " _ * ** __ *** a_b `x`
ʼ ḗ e\u0301 o\u0308\u0301 \u0301 ไทย न्न 😀 \x00 \x00\x00 a\x00b""".split() + [" ", " ", " ", " ", "  ", "\n", "\t", "\u00a0", "\x1c"]
IPA = """ˈ ˌ t͡s t͜s t͡ʃ d͡ʒ ʧ ʤ ʦ ʣ tʃ dʒ aɪ aʊ ɔɪ oʊ eɪ a e i o u y æ ɑ ɒ ɔ ə ɚ ɛ ɜ ɝ ɪ ʊ ʌ ɐ ᵻ ː ˑ : . ' g ɡ p b t k
\u0303 \u0329 ẽ ã õ \u0361 / [ ] n̩ l r s z h m""".split() + [" "]
# Assigned characters; the marks and the sigmas come up often, as their results depend on their neighbours.
UNICODE = [chr(c) for c in range(0x3400) if unicodedata.category(chr(c)) not in ("Cn", "Cs")]
UNICODE += [c for c in UNICODE if unicodedata.combining(c)] * 4 + list("ΣσςİIı\u0307\u0323가각ᄀ각ﬁ\U0001d15e𞤀") * 60 + list("aeoAEO.' ") * 80
PHRASES = ["hey pipecat", "Hey  Pipecat!", "小助手", "你好 pipecat", "ok", "É cole", "k", "ſ", "ﬆ x", "สวัสดี", "", "c++", "straße", "ΣΑΣ"]


def mix(rng, bits, most):
    return "".join(rng.choice(bits) for _ in range(rng.randint(0, most)))


def offsets(text, position):
    return "" if position is None else str(size(text[:position]))


def main():
    source, count = Path(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 60
    rng = random.Random(int(sys.argv[3]) if len(sys.argv) > 3 else 1)
    rows = []

    def row(name, args, results):
        rows.append([name, args, [str(r) for r in results]])

    names = ["en", "EN", " en-US ", "pt_BR", "zh-TW", "auto", "AUTO ", "", " ", "-x", "fr", "İt", "auto-x", "-", "yue_HK"]
    for name in names:
        row("language", [name], [st.resolve_sentence_tokenizer_language(name), st.is_automatic_language(name)])

    prose = [t for _, t in mixtures(rng, count, fixtures(source))]
    for i in range(count):
        text = mix(rng, BITS, 12)
        row("emphasis", [text], st.open_emphasis_runs(text))
        row("emphasis", [prose[i]], st.open_emphasis_runs(prose[i]))

        tags = rng.sample([("<a>", "</a>"), ("**", "**"), ("spell(", ")"), ("«", "»"), ("<a", ">")], rng.randint(0, 3))
        text = mix(rng, [x for t in tags for x in t] + ["x", "é", "<", "*", " "], 8)
        current = rng.choice([None, *tags])
        start = rng.randint(0, len(text)) if rng.random() < 0.3 else 0
        found, at = st.parse_start_end_tags(text, tags, current, start)
        index = lambda tag: "" if tag is None else str(tags.index(tag))
        row("tags", [text, index(current), offsets(text, start), *[x for t in tags for x in t]], [index(found), offsets(text, at)])
        candidates = [t[0] for t in tags]
        n = st.longest_trailing_partial_match(text, candidates)
        row("partial", [text, *candidates], [size(text[len(text) - n :])])

        parts = [(mix(rng, ["a", "é", " ", "\n", ".", "中"], 3), rng.random() < 0.5) for _ in range(rng.randint(0, 5))]
        joined = st.concatenate_aggregated_text([st.TextPartForConcatenation(t, s) for t, s in parts])
        row("concatenate", [("+" if s else "-") + t for t, s in parts], [joined])

        text = "".join(rng.choice(UNICODE) for _ in range(rng.randint(1, 8)))
        row("unicode", [text], [text.lower(), unicodedata.normalize("NFD", text), unicodedata.normalize("NFC", text)])

        phrase = rng.choice(PHRASES)
        variants = [phrase, phrase.upper(), phrase.lower(), phrase.replace(" ", ""), " ".join(phrase), phrase.title(), "K", "s", "ß", "ς"]
        text = mix(rng, [*variants, " ", ", ", "x", "我", "é"], 5)
        match = st.compile_phrase_pattern(phrase).search(text)
        row("phrase", [phrase, text], [offsets(text, p) for p in match.span()] if match else [])

        for text in (mix(rng, BITS, 10), mix(rng, BITS, 18)):
            places = range(len(text) + 1)
            for fragment in (False, True):
                ends = [offsets(text, mk.markup_end(text, p, fragment=fragment)) for p in places[:-1]]
                row("markup_end", [text, str(fragment)], ends)
            row("strip_markup", [text], [mk.strip_markup(text), mk.strip_complete_markup(text), mk.has_markup(text)])
            row("raw_offsets", [text], [offsets(text, mk.raw_offset_after_clean_chars(text, p)) for p in places])
            row("markup_runs", [text], mk.split_markup_runs(text))
            row("fold", [text], [al.strip_trailing_punctuation(text), al.fold_typography(text), al.fold_for_matching(text)])
            row("alnum", [text], [al.alnum_only(text), al.has_alnum(text)])
            start = rng.randint(0, len(text))
            for name, advance in (("chars", al.advance_by_chars), ("alnums", al.advance_by_alnums)):
                ends = [offsets(text, advance(text, start, n)) for n in range(6)]
                row("advance_" + name, [text, offsets(text, start)], ends)
            row("speaker_tags", [text], [
                x for m in sp.SPEAKER_TAG.finditer(text)
                for x in (offsets(text, m.start()), offsets(text, m.end()), m[0].startswith("</"))
            ])
            row("words", [text], [count_spoken_words(text)])
        row("words", [prose[i]], [count_spoken_words(prose[i])])

        ipa = mix(rng, IPA, 9)
        if rng.random() < 0.2:
            ipa = rng.choice(["/%s/", "[%s]", " /%s/ "]) % ipa
        phones = ph.ipa_phones(ipa)
        row("phonemes", [ipa], [ph.normalize_ipa(ipa), *phones, "", *ph.stress_before_vowels(phones), ""] + [ph.is_ipa_vowel(p) for p in phones])

        words = [(mix(rng, BITS, 3), n * 0.5, *([n * 0.5 + 0.25] if rng.random() < 0.6 else [])) for n in range(rng.randint(0, 6))]
        merged = merge_punct_tokens(words)
        flat = lambda ws: [x for w in ws for x in (w[0], str(w[1]), str(w[2]) if len(w) > 2 else "")]
        row("merge", flat(words), flat(merged))

        open_tag, close_tag = rng.choice([("<think>", "</think>"), ("[é", "é]"), ("<t>", "x")])
        text = mix(rng, [" ", "", "\n", "x"], 2) + rng.choice([open_tag, open_tag, open_tag[:2], ""])
        text += mix(rng, [open_tag, close_tag, close_tag, close_tag[:2], "Hi ", "é", " ", "<", "\n"], 7)
        parser, args, results = TaggedLLMTextParser(open_tag, close_tag), [open_tag, close_tag], []
        for _ in range(2):
            at = 0
            while at < len(text):
                step = rng.choice([1, 1, 2, 3, 5, 9])
                args.append(text[at : at + step])
                results += [f"{c.kind.name}:{c.text}" for c in parser.parse_next_chunk(text[at : at + step])] + ["-"]
                at += step
            finish = rng.choice(["flush", "reset"])
            args.append(f"!{finish}")
            results += [f"{c.kind.name}:{c.text}" for c in getattr(parser, finish)()] + ["-"]
        row("thoughts", args, results)
    for people in (["Ana"], ["Ana", "Bo"], ["A", "B", "C"], []):
        row("instructions", people, [sp.speaker_instructions(people)])

    lines = ",\n".join(json.dumps(r, ensure_ascii=False) for r in rows)
    (OUT / "functions.json").write_text(f"[\n{lines}\n]\n", encoding="utf-8")


if __name__ == "__main__":
    main()
