"""Record what upstream's text transforms write, for transforms/recorded_tests.blood.

Run with the Python that has upstream installed:
    python transforms_text.py <upstream tests directory> [texts per transform and language] [seed]
Writes testdata/transforms/{harvested,en,es,tr,free}.json. `harvested` has the texts of upstream's own tests, a
sixth of them unless more random texts than usual are asked for; the others have random ones. A case is [text, written], or [text] when it is left unchanged.
"""

import ast
import asyncio
import json
import random
import sys
from pathlib import Path

from loguru import logger

logger.remove()

from pipecat.utils.text.transforms import (
    VoiceFormatter,
    email_to_speech,
    expand_abbreviations,
    expand_currency,
    expand_numbers,
    expand_ordinals,
    expand_percentages,
    expand_phone_numbers,
    expand_units,
    normalize_acronyms,
    normalize_dates,
    normalize_times,
    replace_text,
)
from pipecat.utils.text.transforms.strip_markdown import StripMarkdown

TESTS = Path(sys.argv[1])
COUNT = int(sys.argv[2]) if len(sys.argv) > 2 else 28
rng = random.Random(int(sys.argv[3]) if len(sys.argv) > 3 else 5)
OUT = Path(__file__).resolve().parents[2] / "testdata" / "transforms"

EVERYTHING = dict(expand_numbers=True, normalize_times=True, expand_ordinals=True, expand_abbreviations=True)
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
    "voice_formatter": VoiceFormatter(),
    "voice_formatter(all)": VoiceFormatter(**EVERYTHING),
}
# Those that don't ask the language.
FREE = {
    "expand_phone_numbers": expand_phone_numbers,
    "strip_markdown": StripMarkdown(),
    "strip_markdown(urls)": StripMarkdown(strip_urls=False),
    "replace_text": replace_text([(r"\bDr\.", "Doctor"), (r"(\w+)-(?P<b>\w+)", r"\g<b> \1\\"), (r"\bvs\b", "versus"), (r"x*", "-")]),
}
LOCALES = {
    "en": [None, "en", "en-GB"],
    "es": ["es", "es-MX", "es-AR", "es-PA"],
    "tr": ["tr"],
}
WORDS = {
    "en": "at by from to until the my we users people network phone version ratio hours pm am a.m. p.m. Patient page miles away and or pound of coffee off today pounds dollars".split(),
    "es": "a las la de desde hasta mi padre personas libras euros dólares pesos y en el piso puesto mayo horas minutos pm el tomo casa de pesos entre hoy Juan millas años".split(),
    "tr": "saat saatinde tarih tarihinde kat taksit gün kişi arası arasında lira liraya bin Taksit katında sırada ve ile için Ali yüzyıl dolar bugün hafta".split(),
}
SUFFIXES = {"en": ["st", "nd", "rd", "th", "'s", "x"], "es": ["º", ".º", "ª", ".ª", "er", ".er"], "tr": ["'te", "'den", "’yi", "'si", "'inki", "'lik", "'m", "'niz", "'dakiler", "'yken", "'ye", "'nin", "'la", "'nde", "'sinden", ".", "."]}
MARKS = ["$", "€", "£", "¥", "₹", "₺", "US$", "MX$", "Rs ", "Rs. ", "USD ", "TL ", "C$", "$"]
AFTER = ["€", " €", " $", " USD", " TL", " EUR", " US$", " MXN", " £", " ₺", " GBP", "₺"]
SCALES = {
    "en": [" million", " billion", "k", "m", "bn", " lakh", " lakh crore", " thousand", "x", "cr", " Million"],
    "es": [" mil", " millones", " millón", " billones", " millon", " mil millones", " Millones"],
    "tr": [" bin", " milyon", " milyar", " trilyon", " Bin"],
}
UNITS = "km kms m cm mm mi ft in yd kg g mg lb lbs oz l L ml mph kph kmh kb MB GB TB Hz kHz MHz GHz hr hrs h min mins sec secs s ms V v kW kWh cm² m² km² m³ °C °F ° °c km/h m/s MB/s mi/hour kg/min dk sn sa lt gr M G HR MIN g/L".split()
EMAILS = ["ana@x.es", "a.b_c-d+e@my-site.com.tr", "INFO@ACME.COM", "x@1234567890.org", "a@b"]
OTHER = ["API", "HTTP", "XIV.", "XIX.", "IIII.", "EU:n", "KDV'li", "TL'ye", "Dr.", "Prof. Ali", "vb.", "AB'nin", "NATO'ya", "ABD", "IBAN'ı", "COVID-19", "1.2.3", "v1.5", "192.168.1.1",
         "Q3", "2.ºB", "John 3:16", "1-2-3", "+/-5", "...5", "٣", "5²", "123-456-7890", "(555) 123-4567", "INR 3.1", "**bold**", "2*3", "004512", "the 1", "KDV’si"]


def digits(r):
    kind = r.random()
    if kind < 0.35:
        return str(r.randint(0, 40))
    if kind < 0.6:
        return str(r.choice([1, 1, 2, 21, 31, 100, 101, 121, 200, 201, 500, 1000, 1001, 2023, 2026, r.randint(0, 10**4), r.randint(0, 10**7)]))
    if kind < 0.8:
        n = r.choice([r.randint(1000, 99999), r.randint(10**5, 10**10), 1000, 21000, 1000000])
        return f"{n:,}".replace(",", r.choice([",", ".", " ", "\u00a0", ",", "."]))
    if kind < 0.84:
        return r.choice(["1,00,000", "12,34,567", "0", "00", "007", "1" * 24, "1" * 25, str(r.randint(10**12, 10**20))])
    return str(r.randint(0, 999))


def number(r):
    n = digits(r)
    if r.random() < 0.3:
        n += r.choice(".,.,") + r.choice(["5", "50", "05", "00", "99", "0", "125", "500", "0085", "10", str(r.randint(0, 999))])
    if r.random() < 0.04:
        n = r.choice(".,") + n
    return n


def piece(r, lang):
    sign = r.choice(["", "", "", "", "", "-", "−"])
    dash = r.choice(["-", "–", " - ", "-"])
    kind = r.randint(0, 15)
    if kind == 0:
        return sign + number(r)
    if kind == 1:
        return number(r) + dash + number(r)
    if kind == 2:
        return sign + r.choice(MARKS) + number(r) + (r.choice(SCALES[lang]) if r.random() < 0.35 else "")
    if kind == 3:
        mark = r.choice(MARKS)
        return mark + number(r) + dash + (mark if r.random() < 0.4 else "") + number(r) + (r.choice(SCALES[lang]) if r.random() < 0.4 else "")
    if kind == 4:
        return sign + number(r) + (r.choice(SCALES[lang]) if r.random() < 0.3 else "") + r.choice(AFTER)
    if kind == 5:
        after = r.choice(AFTER)
        return number(r) + (after if r.random() < 0.3 else "") + dash + number(r) + after
    if kind == 6:
        return sign + number(r) + r.choice(["%", " %", "%"])
    if kind == 7:
        return r.choice([number(r) + dash + number(r) + "%", "%" + number(r), "%" + number(r) + "-" + number(r), "-%" + number(r), "% " + number(r), number(r) + "%-" + number(r) + "%"])
    if kind == 8:
        return sign + number(r) + r.choice(["", " ", ""]) + r.choice(UNITS)
    if kind == 9:
        return sign + number(r) + dash + number(r) + r.choice(["", " "]) + r.choice(UNITS)
    if kind == 10:
        return r.choice([f"{r.randint(0, 3)}h {r.randint(0, 70)}m", f"{r.randint(0, 9)}m {r.randint(0, 70)}s", f"{r.randint(1, 3)}hr {r.randint(0, 59)}min {r.randint(0, 59)}sec", f"{r.randint(1, 9)}m {r.randint(1, 59)} seconds", f"{r.randint(1, 3)} hour {r.randint(0, 59)}m"])
    if kind == 11:
        d, m, y = r.randint(0, 32), r.randint(0, 13), r.choice([1999, 2000, 2023, 1900, 1066, 2005, 9999, 0, 100])
        s = r.choice("/-./-.")
        return r.choice([f"{y:04}-{m:02}-{d:02}", f"{d:02}{s}{m:02}{s}{y:04}", f"{m}{s}{d}{s}{y:04}"])
    if kind == 12:
        s = r.choice("::.")
        one = lambda: f"{r.randint(0, 25)}{s}{r.choice([0, 0, 5, 30, r.randint(0, 62)]):02}"
        return one() + (dash + one() if r.random() < 0.3 else "")
    if kind == 13:
        return str(r.choice([r.randint(0, 40), r.randint(0, 99999)])) + r.choice(SUFFIXES[lang])
    if kind == 14:
        return r.choice(EMAILS)
    return r.choice(OTHER)


def text(r, lang):
    out = ""
    for _ in range(r.randint(1, 4)):
        if r.random() < 0.6:
            out += r.choice(WORDS[lang]) + r.choice([" ", " ", " ", ""])
        out += piece(r, lang)
        if r.random() < 0.2:
            out += r.choice(SUFFIXES[lang])
        out += r.choice([" ", " ", " ", ", ", ". ", "", ") ", "/"])
    if r.random() < 0.5:
        out += r.choice(WORDS[lang])
    return out


MARKDOWN = ["*", "**", "***", "_", "__", "`", "``", "```", "~~", "#", "## ", "\n", "\n", "- ", "> ", ">", "---", " ", " ", "word", "a", "2", "3", "[", "](", ")", "![", "http://x.y/(z)", "(", "]", "\\", "\\*", "\r\n", "* ", "\t", "+ ", "~~~", ".", "init", "é"]
PHONES = ["(", ")", "-", ".", " ", "+", "1", "555", "123", "4567", "1234567890", "$", "x", "٣", "800"]


def harvest():
    """Every text in upstream's own tests of the transforms."""
    found = {}
    names = ["test_text_transform_language.py", "test_text_transform_language_en.py", "test_text_transform_language_es.py", "test_text_transform_language_tr.py", "test_voice_formatting.py"]
    for name in names:
        lang = name[-5:-3] if name[-6] == "_" and len(name) > 34 else None
        for node in ast.walk(ast.parse((TESTS / name).read_text())):
            if isinstance(node, ast.Constant) and isinstance(node.value, str) and any(c.isdigit() or c in "*_`#@~[" or c.isupper() for c in node.value):
                if len(node.value) < 200 and "\x00" not in node.value:
                    found.setdefault(node.value, set()).update([lang] if lang else ["en", "es", "tr"])
    return found


def run(transform, given, language):
    try:
        out = asyncio.run(transform(given, "*", language))
    except TypeError:
        out = asyncio.run(transform(given, "*"))
    return [given] if out == given else [given, out]


def write(name, groups):
    path = OUT / f"{name}.json"
    path.write_text(json.dumps(groups, ensure_ascii=False, separators=(",", ":")) + "\n")
    print(name, sum(len(g["cases"]) for g in groups), path.stat().st_size)


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    loop_free = []
    for lang, locales in LOCALES.items():
        groups = []
        for name, transform in TRANSFORMS.items():
            for locale in locales:
                cases = [run(transform, text(rng, lang), locale) for _ in range(COUNT * 3 // len(locales))]
                groups.append({"transform": name, "language": locale, "cases": cases})
        write(lang, groups)
    for name, transform in FREE.items():
        pieces = PHONES if "phone" in name else MARKDOWN + (["Dr.", "vs", "x-y"] if name == "replace_text" else [])
        texts = ["".join(rng.choices(pieces, k=rng.randint(1, 14))) for _ in range(COUNT * 6)]
        loop_free.append({"transform": name, "language": None, "cases": [run(transform, t, None) for t in texts]})
    write("free", loop_free)

    # Upstream's texts go through the formatters, and whatever changes one through the transform that does.
    groups = {}
    for given, langs in harvest().items():
        for lang in sorted(langs):
            if COUNT <= 28 and rng.random() > 0.17:
                continue
            for name, transform in {**TRANSFORMS, **FREE}.items():
                if name in ("expand_numbers", "expand_percentages(zeros)", "voice_formatter"):
                    continue
                locale = None if name in FREE else lang
                case = run(transform, given, locale)
                if len(case) == 2 or name == "voice_formatter(all)":
                    cases = groups.setdefault((name, locale), {})
                    cases[given] = case
    write("harvested", [{"transform": n, "language": l, "cases": list(c.values())} for (n, l), c in groups.items()])


main()
