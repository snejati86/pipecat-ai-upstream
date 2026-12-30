"""Record what upstream's transforms write in random made-up languages, for transforms/custom_tests.blood.

Run with the Python that has upstream installed: python transforms_custom.py [languages] [texts of each] [seed]
Writes testdata/transforms/custom.json. Units, currencies and genders are written as their place in upstream's enums.
"""

import asyncio
import json
import random
import re
import sys
from datetime import datetime
from pathlib import Path

from loguru import logger

logger.remove()

from pipecat.transcriptions.language import Language
from pipecat.utils.text.transforms import (
    email_to_speech,
    expand_abbreviations,
    expand_currency,
    expand_numbers,
    expand_ordinals,
    expand_percentages,
    expand_units,
    normalize_acronyms,
    normalize_dates,
    normalize_times,
)
from pipecat.utils.text.transforms.languages import (
    CURRENCY_SYMBOLS,
    Currency,
    CurrencyName,
    EmailWords,
    Gender,
    Noun,
    PluralCategory,
    SpokenLanguage,
    TemperatureScale,
    TransformCategory,
    Unit,
    register_language,
)

LANGUAGES = int(sys.argv[1]) if len(sys.argv) > 1 else 8
TEXTS = int(sys.argv[2]) if len(sys.argv) > 2 else 9
rng = random.Random(int(sys.argv[3]) if len(sys.argv) > 3 else 3)
OUT = Path(__file__).resolve().parents[2] / "testdata" / "transforms" / "custom.json"

TRANSFORMS = {
    "expand_numbers": expand_numbers(digit_cutoff=None),
    "expand_numbers(2025)": expand_numbers(),
    "expand_percentages": expand_percentages(),
    "expand_percentages(zeros)": expand_percentages(read_trailing_zeros=True),
    "expand_currency": expand_currency,
    "expand_units": expand_units,
    "email_to_speech": email_to_speech,
    "normalize_dates": normalize_dates,
    "normalize_times": normalize_times,
    "expand_ordinals": expand_ordinals,
    "expand_abbreviations": expand_abbreviations,
    "normalize_acronyms": normalize_acronyms,
}
CURRENCIES, UNITS, GENDERS = list(Currency), list(Unit), list(Gender)


def some(r, xs, least=0):
    return r.sample(xs, r.randint(least, len(xs)))


def noun(r, stem):
    if r.random() < 0.3:
        return {"one": stem, "other": stem, "gender": r.choice([-1, 0, 1]), "few": ""}
    return {"one": stem, "other": stem + r.choice(["s", "a", "ja"]), "gender": r.choice([-1, -1, 0, 1]), "few": r.choice(["", "", stem + "y"])}


def language(r):
    """The attributes of a language, as the test reads them."""
    decimal, group = r.choice([(".", ","), (",", "."), (",", " "), (".", "'"), (",", "'"), (".", " "), ("·", ","), ("٫", "٬")])
    return {
        "grammar": r.random() < 0.6, "decimal": decimal, "group": group,
        "mixes_separators": r.random() < 0.3, "lakh_grouping": r.random() < 0.3,
        "point": "pt", "minus": "mi nus", "to": r.choice(["til", "a", "to"]), "percent": r.choice(["pct", "%"]), "percent_before": r.random() < 0.5,
        "symbols": r.choice([[], [["$", 1]], [["₺", 6], ["¢¢", 0]]]), "codes": [[c, r.randrange(7)] for c in some(r, ["kr", "kr.", "EUR", "US$", "Fr", "MX$", "R$", "TL", "zł"])],
        "currencies": [[c, noun(r, w), noun(r, "ct") if r.random() < 0.7 else None] for c, w in some(r, list(enumerate(["dol", "peso", "euro", "pund", "yen", "rupi", "lira"])), 2)],
        "scale_words": some(r, [["mio", "<mio>"], ["tusen", "<tusen>"], ["mio plus", "<mp>"]]),
        "scale_abbreviations": some(r, [["m", "<mil>"], ["mrd", "<mrd>"], ["k", "<k>"]]),
        "currency_linker": r.choice(["", "", "de", "d'"]), "cents_joiner": r.choice(["", "og"]), "symbol_after": r.random() < 0.7,
        "space_grouped_amounts": r.random() < 0.4, "alternate_decimal": r.choice([None, None, ".", ","]),
        "units": [[u, noun(r, f"u{u}")] for u in some(r, list(range(len(UNITS))), 12)],
        "unit_abbreviations": some(r, [["seg", 27], ["t", 25], ["mn", 26], ["min", 1], ["l", 23], ["g/m", 15], ["µm", 3]]),
        "spaced_units": some(r, [1, 6, 15, 23, 30]), "per": r.choice(["", "per", "i"]), "scales": some(r, [[0, "Cels"], [1, "Fahr"]]),
        "email": [r.choice(["at", ""]), "dot", "us", "da-sh", "plus"], "domains": some(r, [["com", "kom"], ["x", "eks"], ["my-site", "mysite"]]),
        "day_first": r.random() < 0.5, "date_separators": r.choice(["/-", "/", ".", "./-", "-./", "^-", "]/", "/. "]), "time_separators": r.choice([":", ":.", ".", "h:", "-:", "."]),
        "ordinal_marks": r.sample([[".", -1], ["º", 0], ["ª", 1], [".º", 0], ["e", -1], ["-ci", -1], ["er.", 0]], r.randint(1, 6)), "roman_ordinals": r.random() < 0.6,
        "abbreviations": [[a, noun(r, a.lower() + "x")] if r.random() < 0.5 else [a, a.lower() + " said"] for a in some(r, ["EU", "ALV", "f.eks.", "TL", "EUR", "A", "kr", "dr"], 1)],
        "suffix_marks": some(r, ["'", "’", ":", "-", "·"]),
    }  # fmt: skip


def as_noun(n):
    return Noun(n["one"], n["other"], gender=None if n["gender"] < 0 else GENDERS[n["gender"]], few=n["few"] or None)


def flag(b):
    return "+" if b else "-"


def as_class(spec):
    attrs = {
        "language": Language.FI, "categories": frozenset(TransformCategory),
        "currency_symbols": {**CURRENCY_SYMBOLS, **{s: CURRENCIES[c] for s, c in spec["symbols"]}},
        "currency_codes": {s: CURRENCIES[c] for s, c in spec["codes"]},
        "currency_names": {CURRENCIES[c]: CurrencyName(as_noun(u), as_noun(s) if s else None) for c, u, s in spec["currencies"]},
        "unit_names": {UNITS[u]: as_noun(n) for u, n in spec["units"]},
        "unit_abbreviations": {a: UNITS[u] for a, u in spec["unit_abbreviations"]},
        "spaced_units": frozenset(UNITS[u] for u in spec["spaced_units"]),
        "temperature_scales": {list(TemperatureScale)[s]: n for s, n in spec["scales"]},
        "email_words": EmailWords(*spec["email"], domains=dict(spec["domains"])),
        "ordinal_marks": {m: None if g < 0 else GENDERS[g] for m, g in spec["ordinal_marks"]},
        "abbreviations": {a: n if isinstance(n, str) else as_noun(n) for a, n in spec["abbreviations"]},
        "scale_words": dict(spec["scale_words"]), "scale_abbreviations": dict(spec["scale_abbreviations"]),
        "suffix_marks": frozenset(spec["suffix_marks"]),
        "cardinal": lambda s, n: f"<{n}>",
        "say_date": lambda s, d: f"<{d.day}/{d.month}/{d.year}>",
        "say_time": lambda s, h, m: f"<{h}h{m}>",
        "say_ordinal": lambda s, n, g, b: f"<{n}th{'' if g is None else g.value[0]}{flag(b)}>",
    }  # fmt: skip
    for name in ("decimal", "group", "mixes_separators", "lakh_grouping", "point", "minus", "to", "percent", "percent_before", "currency_linker", "cents_joiner",
                 "symbol_after", "space_grouped_amounts", "alternate_decimal", "per", "day_first", "date_separators", "time_separators", "roman_ordinals"):  # fmt: skip
        attrs[name] = spec[name]
    if spec["grammar"]:
        attrs |= {
            "count": lambda s, n, g: f"<{n}{'' if g is None else g.value[0]}>",
            "plural_category": lambda s, n, f="": PluralCategory.ONE if n == 1 else PluralCategory.FEW if n in (2, 3) and not f else PluralCategory.OTHER,
            "spell_quantity": lambda s, w, f, n: None if w == 7 else f"<q{w}|{f}|{n.one}>",
            "spell_range_start": lambda s, n, noun: None if n == 7 else f"<s{n}|{noun.one}>",
            "range_word": lambda s, following: f"to[{following or ''}]",
            "say_percent_range": lambda s, low, high, word: None if "7" in low else f"({low} {word} {high})%%",
            "precedes_noun": lambda s, following: following is not None and following[:1].islower(),
            "attach_suffix": lambda s, words, suffix, n: f"{words}[{suffix}:{n.one if n else ''}]",
            "is_sure": lambda s, c, x: "no" not in (x.before, x.after) and (c is not TransformCategory.TIMES or x.suffix != "x"),
        }  # fmt: skip
    return type("Custom", (SpokenLanguage,), attrs)


def wire(spec):
    """The attributes as the test decodes them: each table is a list of objects."""
    keyed = lambda table: [{"key": k, "of": v} for k, v in table]
    placed = lambda table: [{"of": u, "name": n} for u, n in table]
    return {
        **spec, "symbols": keyed(spec["symbols"]), "codes": keyed(spec["codes"]), "unit_abbreviations": keyed(spec["unit_abbreviations"]),
        "ordinal_marks": keyed(spec["ordinal_marks"]), "currencies": [{"of": c, "name": u, "subunit": s} for c, u, s in spec["currencies"]],
        "units": placed(spec["units"]), "scales": [{"key": n, "of": s} for s, n in spec["scales"]],
        "abbreviations": [{"key": a, "said": n if isinstance(n, str) else "", "name": None if isinstance(n, str) else n} for a, n in spec["abbreviations"]],
    }  # fmt: skip


WORDS = "no at x saa klo y and de og til a to am PM mio tusen plus kr pt".split() + ["", "", "É", "ß", "\n"]


def text(r, spec):
    d, g = spec["decimal"], spec["group"]
    nouns = [n for _, u, _ in spec["currencies"] for n in (u["one"], u["other"])]
    symbols = [*CURRENCY_SYMBOLS, *(s for s, _ in spec["symbols"]), *(c for c, _ in spec["codes"])]
    units = ["km", "m", "g", "L", "V", "v", "in", "h", "hr", "HR", "min", "s", "sec", "ms", "°C", "°f", "° C", "°", "m²", "km/h", "g/s", "m / min", "kWh", "lbs", "MB/s", "hours", "seconds", *(a for a, _ in spec["unit_abbreviations"])]  # fmt: skip
    # A made-up language can write "" for a mark, which upstream then can't split by.
    marks = [m for m, _ in spec["ordinal_marks"]]

    def number():
        n = r.choice([str(r.randint(0, 40)), str(r.randint(0, 9999)), str(r.choice([0, 1, 1, 2, 7, 60, 100, 2025, 2026])), f"{r.randint(1, 10**7):,}".replace(",", r.choice([g, g, ".", ",", " ", "\u00a0"])), "1,00,000".replace(",", g), "007", "٣", "1" * 25])
        if r.random() < 0.3:
            n += r.choice([d, d, d, ".", ","]) + r.choice(["5", "50", "05", "00", "0", "125", "500", "0085", "7"])
        return r.choice(["", "", "", "", "", "", "-", "−", d]) + n

    out = []
    for _ in range(r.randint(1, 6)):
        kind = r.randrange(16)
        dash = r.choice(["-", "–", " - ", "-", " -"])
        tail = r.choice(["", "", "", " "])
        if kind == 0:
            p = number() + (dash + number() if r.random() < 0.4 else "")
        elif kind == 1:
            p = r.choice(symbols) + tail + number() + (r.choice(["", dash + number(), dash + r.choice(symbols) + number()]))
        elif kind == 2:
            p = number() + (r.choice([dash, tail + r.choice(symbols) + dash]) + number() if r.random() < 0.3 else "") + tail + r.choice(symbols)
        elif kind == 3:
            p = r.choice(symbols) + number() + r.choice([" mio", " tusen", "m", "k", "mrd", " mio tusen", " MIO", " mio plus"]) + (" " + r.choice(nouns) if r.random() < 0.4 else "")
        elif kind == 4:
            p = r.choice(symbols) + r.choice(["1", "2", number()]) + " " + (spec["currency_linker"] + " " if r.random() < 0.5 else "") + r.choice([*nouns, *(c for c, _ in spec["codes"])])
        elif kind == 5:
            p = number() + " mio " + r.choice(symbols)
        elif kind == 6:
            p = r.choice(["%", "% ", "-%", ""]) + number() + (dash + r.choice(["", "%"]) + number() if r.random() < 0.4 else "") + r.choice(["%", " %", "", "%"])
        elif kind in (7, 8):
            p = number() + (r.choice(["", " m", "km"]) + dash + number() if r.random() < 0.35 else "") + tail + r.choice(units)
        elif kind == 9:
            p = f"{r.randint(0, 9)}{tail}{r.choice(['h', 'hr', 't', 'hours'])} {r.randint(0, 70)}{r.choice(['m', 'min', 'mn', ' m'])}" + r.choice(["", f" {r.randint(0, 70)}s", f" {r.randint(0, 59)}seg", " 5 seconds"])
        elif kind == 10:
            s = r.choice(spec["date_separators"] + "/-.")
            p = r.choice([f"{r.randint(0, 32)}{s}{r.randint(0, 13)}{s}{r.choice([2023, 1999, 2024])}", f"2024-{r.randint(0, 13):02}-{r.randint(0, 31):02}", "2023-02-29", "0000-01-01"])
        elif kind == 11:
            time = lambda: f"{r.randint(0, 25)}{r.choice(spec['time_separators'] + ':.')}{r.choice([0, 0, 5, 30, 61]):02}"
            p = time() + (dash + time() if r.random() < 0.4 else "") + r.choice(["", "", " am", " PM", " a.m."])
        elif kind == 12:
            p = r.choice([str(r.randint(0, 40)), "XIV", "IIII", "MCM", "VI", str(r.randint(0, 99999))]) + r.choice(marks + ["."])
        elif kind == 13:
            p = r.choice(["ana.b+c_d-e@my-site.x.com", "A@B.COM", "x@y.z", "kr@eur.com-x"])
        elif kind == 14:
            p = r.choice(["EU", "ALV", "f.eks.", "TL", "XIV.", "EUR", "KM", "dr", "API", "kr"])
        else:
            p = r.choice(["1.2.3", "v1.5", "Q3-5", "1-2-3", "+/-5%", "...5", "3:1", "1:2:3", "5²", "$", "%", "°"])
        if r.random() < 0.25:
            p += r.choice(["'", "’", ":", "-", "·"]) + r.choice(["n", "lla", "x", "é", "1"])
        out += [p, r.choice([" ", " ", " ", ", ", ". ", "", ")"]), r.choice(WORDS), " "]
    return "".join(out).strip(" ")


def main():
    groups = []
    for i in range(LANGUAGES):
        spec = language(rng)
        if i == 0:
            # "$" is given again, for a currency the language doesn't name.
            names = noun(rng, "dol"), noun(rng, "ct")
            spec |= {"symbols": [["$", 1]], "currencies": [[CURRENCIES.index(CURRENCY_SYMBOLS["$"]), *names]]}
        register_language(as_class(spec))
        cases = []
        for _ in range(TEXTS):
            name = "expand_currency" if i == 0 else rng.choice(list(TRANSFORMS))
            given = text(rng, spec) + (" $5 no" if i == 0 else "")
            try:
                out = asyncio.run(TRANSFORMS[name](given, "*", Language.FI))
            except Exception as e:  # Upstream drops the text.
                print("raised", type(e).__name__, e, name, repr(given))
                continue
            cases.append([name, given] if out == given else [name, given, out])
        groups.append({"language": wire(spec), "cases": cases})
    OUT.write_text(json.dumps(groups, ensure_ascii=False, separators=(",", ":")) + "\n")
    print(sum(len(g["cases"]) for g in groups), OUT.stat().st_size)


main()
