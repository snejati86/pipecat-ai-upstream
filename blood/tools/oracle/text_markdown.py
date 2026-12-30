#!/usr/bin/env python3
"""Record what upstream's MarkdownTextFilter returns.

Usage: text_markdown.py [CASES] [SEED]

Writes testdata/text/markdown.json: rows of ["html", text, tables, html], the output of
Python-Markdown with its attributes removed, and rows of ["filter", settings, texts, results], texts
passed one after another to one filter. Settings are the letters c, t and s for filtering code,
tables and repeated sequences, and - for a disabled filter; the texts "!interrupt" and "!reset"
stand for those calls.
"""

import asyncio
import json
import random
import re
import sys
import warnings

from markdown import Markdown

from pipecat.utils.text.markdown_text_filter import MarkdownTextFilter

from text_sentences import OUT

PIECES = """# ## ### ####### # * ** *** _ __ ___ ` `` ``` ~~~ - + 1. 2. 10. ١. > >> | || |- |--| :-: --- *** ___ === - - - * * *
[ ] ( ) [a] [a](b) [a](b "t") [a](<b c> 't') [a][b] [b]: [b]:http://x.com 'title' [a](b(c)d) ![a](b) ![a][b] ![a] [a]( \\ \\* \\_ \\` \\[ \\\\ \\| \\<
< > <b> </b> <br> <br/> <div> </div> <p> </p> <span class="a"> </span> <a href='x>y'> <!-- c --> <!-- --> <? x ?> <!DOCTYPE html> <![CDATA[x]]>
<script> </script> <table> </table> <TABLE> </TABLE> <td> <hr> <hr/> <pre> </pre> <code> <1 <=> a<b a>b </ </> <! <div <x@y.z> <http://a.b/c> <me@example.com>
& &amp; &nbsp; &lt; &#38; &#x26; &copy; &; &#; &a http://x.y/z https://x.y § §NUM§ é 中文 word Word two you're "quoted" 3*4 my_var snake_case_name
**bold** *it* _it_ __bold__ ***both*** `code` ``a`b`` **a*b* c**d *a **b** c* _a __b__ c_ **no* a*b*c a_b_c .***. !!!!! ..... ===== aaaaa a. (*x*) *x*, **Note:**""".split()
BREAKS = [" "] * 9 + [""] * 7 + ["\n"] * 6 + ["  \n", "\n\n", "\n\n", "\n    ", "\n\t", "\n  ", "\n\n    ", "\n\n\t", "   ", "\t", "\r\n", "\n \n", "\u00a0"]
BLOCKS = """| A | B |
|---|:-:|
| 1 | `x|y` |
~a|b
-|-
1|2|3
~|x|
|-|
|1|
~- one
- two
    - three
~1. one
2. two

   more
~* a

    code
~```python
x = 1
```
~> quote
> more
~Title
===
~Title
-----
~# Head #
~### Head
~<div>
raw *x*
</div>
~    code
~***
~\\| not | table
~* # H
text
~1. a

2. b
~[b]: http://x.com "T"
~* a
* b

* c""".split("~")


def compose(rng):
    text = ""
    for _ in range(rng.randint(1, 9)):
        if rng.random() < 0.2:
            text += rng.choice(["\n", "\n\n", ""]) + rng.choice(BLOCKS) + rng.choice(["\n", "\n\n", ""])
        else:
            text += rng.choice(PIECES) + rng.choice(BREAKS)
    return text


def html(text, tables):
    out = Markdown(extensions=["tables"] if tables else []).convert(text)
    return re.sub(r"<(a|img|th|td)( (?:href|title|alt|src|style)=\"[^\"<>]*\")+", r"<\1", out)


async def run(settings, texts):
    markdown = MarkdownTextFilter(MarkdownTextFilter.InputParams(
        enable_text_filter="-" not in settings, filter_code="c" in settings, filter_tables="t" in settings,
        filter_repeated_sequences="s" in settings,
    ))
    results = []
    for text in texts:
        if text == "!interrupt":
            await markdown.handle_interruption()
        elif text == "!reset":
            await markdown.reset_interruption()
        results.append(text if text.startswith("!") and text in ("!interrupt", "!reset") else await markdown.filter(text))
    return results


def main():
    warnings.simplefilter("ignore")
    count = int(sys.argv[1]) if len(sys.argv) > 1 else 700
    rng = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 1)
    rows = []
    for _ in range(count):
        text, tables = compose(rng), rng.random() < 0.4
        # Raw HTML is copied through unchanged, so only simple Markdown attributes are taken out of both.
        rows.append(["html", text, tables, html(text, tables)])
        texts = [compose(rng) for _ in range(rng.choice([1, 1, 1, 3, 6]))]
        if len(texts) > 1:
            source = "".join(texts)
            size = rng.choice([3, 8, 20])
            if rng.random() < 0.5:
                texts = [source[i : i + size] for i in range(0, len(source), size)]
            if rng.random() < 0.3:
                at = rng.randint(0, len(texts))
                texts[at:at] = ["!interrupt"]
                if rng.random() < 0.6:
                    at = rng.randint(at + 1, len(texts))
                    texts[at:at] = ["!reset"]
        settings = "".join(c for c in "cts" if rng.random() < 0.6) + ("-" if rng.random() < 0.02 else "")
        rows.append(["filter", settings, texts, asyncio.run(run(settings, texts))])
    lines = ",\n".join(json.dumps(r, ensure_ascii=False) for r in rows)
    (OUT / "markdown.json").write_text(f"[\n{lines}\n]\n", encoding="utf-8")


if __name__ == "__main__":
    main()
