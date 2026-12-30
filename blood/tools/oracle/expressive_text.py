"""Record how upstream reads, formats and teaches expression, for expressive/recorded_tests.blood.

Run with the Python that has upstream installed:
    python expressive_text.py [count] [seed]
Writes testdata/expressive/text.json. Offsets are in bytes, as the port's are.
"""

import asyncio
import json
import random
import sys
from dataclasses import asdict
from pathlib import Path

from loguru import logger

from pipecat.adapters.tts.base_expression_adapter import BaseExpressionAdapter, delivery_tags
from pipecat.expressive.expression import (
    CORE_DELIVERY,
    CORE_SOUNDS,
    SPEED_DELIVERY,
    DeliveryScope,
    ExpressionCapabilities,
    ExpressionDelivery,
    ExpressionSound,
    ExpressionTerm,
)
from pipecat.expressive.formatter import (
    ExpressionFormatter,
    Pause,
    Reaction,
    Sound,
    Text,
    strip_expression_tags,
)
from pipecat.expressive.instructions import (
    expression_instructions,
    expression_policy_warning,
    perception_turn_completion_instructions,
)
from pipecat.expressive.perception import (
    PerceptionCapabilities,
    PerceptionSignal,
    PerceptionTerm,
    format_perception,
    merge_perception,
)
from pipecat.expressive.policy import ExpressionGuidance, ExpressionPolicy
from pipecat.expressive.spoken import SpokenExpression

COUNT = int(sys.argv[1]) if len(sys.argv) > 1 else 90
rng = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 1)
OUT = Path(__file__).resolve().parents[2] / "testdata" / "expressive"

warnings = []
logger.remove()
logger.add(lambda m: warnings.append(m.record["message"]), level="WARNING")

terms = [ExpressionTerm(n) for n in ("happy", "calm", "my mood", "laughs", "")]
CAPABILITIES = [
    None,
    ExpressionCapabilities(),
    ExpressionCapabilities(
        sounds=[ExpressionTerm("laughter"), ExpressionTerm("sigh", "to sigh")],
        delivery=[ExpressionTerm("calm", "to be calm"), ExpressionTerm("happy"), *SPEED_DELIVERY],
        pause_range_ms=(100, 1000),
        emphasis=True,
        service_vocabulary={
            ExpressionDelivery.WARM: ["content", "happy"],
            ExpressionSound.LAUGH: ["laughter"],
            ExpressionSound.CHUCKLE: ["laughter"],
        },
    ),
    ExpressionCapabilities(
        sounds=[ExpressionTerm("laughs"), ExpressionTerm("calm")],
        delivery=[ExpressionTerm("whispers", "in a whisper"), ExpressionTerm("calm"), ExpressionTerm("laughs")],
        allows_free_text_sounds=True,
        allows_free_text_delivery=True,
        reactions=True,
        service_vocabulary={ExpressionDelivery.WHISPERING: ["whispers"], ExpressionSound.LAUGH: ["laughs"]},
    ),
    ExpressionCapabilities(
        sounds=[ExpressionTerm("breath")],
        delivery=[ExpressionTerm("calm"), ExpressionTerm("slow"), ExpressionTerm("excited")],
        emphasis=True,
        pause_range_ms=(0, 3000),
        delivery_scope=DeliveryScope.SENTENCE,
    ),
]


class Adapter(BaseExpressionAdapter):
    """Marks up everything, so that each argument it's given shows."""

    def __init__(self, capabilities):
        self._capabilities = capabilities

    def capabilities(self):
        return self._capabilities

    def format_text(self, text, delivery, previous_delivery):
        before = "-" if previous_delivery is None else ",".join(previous_delivery)
        return text if delivery == previous_delivery else f"<{before}|{','.join(delivery)}> {text}"

    def request_settings(self, delivery):
        return {"delivery": list(delivery)}

    def format_end(self, delivery):
        return f" </{','.join(delivery)}>"

    def format_sound(self, name):
        return f"  <sound {name}> "

    def format_reaction(self, words):
        return f" <react {words}> "

    def format_pause(self, duration_ms):
        return f" <pause {duration_ms}>\t"


NAMES = ["warm", "calm", "happy", "laugh", "laughs", "sigh", "chuckle", "slow", "neutral", "whispering", "my  mood", "excited", "breath", " calm ", "", "/x", "é", "emphasis", "pause 5"]
WORDS = ["Hi", " there", ", ", ". ", "!", "؟", "？ ", " ", "  ", "\t", "\n", "it's", " up", " 42", " drop ", "x", "é", "日本", "a < b", "^", "<b>", "[s]", ":", "(", ")", "…", "'", "\\"]
# Spaces, digits, letters and marks beyond ASCII, and tags cut short.
WORDS += ["Hi","\u2028","\x1c","\xa0","\u3000 ","e\u0301","\u0130stanbul","\u0661\u0662\u0663\u0664\u0665","\u017forry","SORRY","apolog\u0131ze","\r\n","\n","\t\t","\U0001f600","\u0e01\u0e33","\uff11\uff12\uff13\uff14\uff15","Slow\xa0down","A-B-7-4-","a@b.c.d-e_f","1 2-3 4 5.","12345,6","2345","x\u20ac12345","\u00bd","\u2160\u2161","AB\u0661CD","K","\u0300","  ","\u200b","\x00","\x85","one-more time","oh","ZERO","\u212a1ABC",",","\u060c x",") ","\uff1f\uff01","\u3002","drop","x","<","]","[","^^","\n<<a","<<a: b\n","\u0964"]
PIECES = ["<<\n","[[a ","<<a:","<<a: ","<< ","[[react: x","^^^","^^^^","<<<x>>>","[[[y]]]","<<:x>>","<<a::b>>","[[pause  5]]","[[ pause 5 ]]","[[react:x]]","<<\u0661>>","<<\xa0calm\xa0>>","<<calm:\tx>>","<<", ">>", "[[", "]]", "^^", "pause", "react:", "slow:"]


def unit(r):
    out = ""
    for _ in range(r.randint(1, 7)):
        kind = r.random()
        if kind < 0.45:
            out += r.choice(WORDS)
        elif kind < 0.6:
            out += f"<<{r.choice(NAMES)}>>"
        elif kind < 0.72:
            out += f"[[{r.choice(NAMES)}]]"
        elif kind < 0.77:
            out += f"[[pause {r.choice(['50', '400', '9999', '٣', '1x', '0'])}]]"
        elif kind < 0.81:
            out += f"[[react:{r.choice(['oh no', ' ha ', '', ' <x', 'a\tb'])}]]"
        elif kind < 0.89:
            out += f"<<{r.choice(NAMES)}: {r.choice(['A B 7', 'A ^^B^^ 7', '^^A^^', ' ', 'a^^b', 'ü^^é^^'])}>>"
        elif kind < 0.95:
            out += f"^^{r.choice(['back up', 'é', ' ', 'a<<b'])}^^"
        else:
            out += r.choice(PIECES)
    return out


def at(text, i):
    return len(text[:i].encode())


def described(s, text):
    where = f"{at(text, s.start)}-{at(text, s.end)}"
    if isinstance(s, Text):
        return f"text '{s.text}' {'+'.join(s.delivery)} {where} span {'+'.join(s.span)}"
    if isinstance(s, Sound):
        return f"sound '{s.name}' {where}"
    if isinstance(s, Pause):
        return f"pause {s.duration_ms} {where}"
    assert isinstance(s, Reaction)
    return f"react '{s.words}' {where}"


def reported(sound):
    return f"{sound[0].value} '{sound[1]}'" if sound else "-"


def said(result):
    delivery, sounds = result
    return f"{'-' if delivery is None else '+'.join(delivery)}: {', '.join(map(reported, sounds))}"


async def prepare(words, text_type):
    return None if words.strip() == "drop" else words.replace("x", " xx")


def trim(words):
    return words.lstrip("\n") or None


def conversation(r):
    which = r.randrange(len(CAPABILITIES))
    adapter = Adapter(CAPABILITIES[which])
    formatter = ExpressionFormatter(lambda: adapter, owner="tts")
    spoken = SpokenExpression()
    steps, raw = [], []
    for _ in range(r.randint(1, 3)):
        kind = r.choice(["sentence", "sentence", "token"])
        text, whole = unit(r), r.random() < 0.15
        warnings.clear()
        op = r.choice(["", "", "", "restate", "reset"])
        if op == "restate":
            formatter.restate_delivery()
        elif op == "reset":
            formatter.reset()
        segments = formatter.parse(text, whole=whole)
        request = asyncio.run(formatter.format(segments, kind, prepare, trim))
        spans = [
            f"{at(text, s.start)}-{at(text, s.end)} {'-' if s.delivery is None else '+'.join(s.delivery)} {reported(s.sound)}"
            for s in request.spans
        ]
        steps.append(
            {
                "op": op, "text": text, "kind": kind, "whole": whole,
                "segments": [described(s, text) for s in segments],
                "shown": ExpressionFormatter.shown_text(segments, kind),
                "request": request.text, "spans": spans,
                "settings": "+".join(request.settings["delivery"]), "warnings": list(warnings),
            }
        )  # fmt: skip
        spoken.add(text, request.spans)
        raw += text.split(" ")
    asked = []
    for word in raw:
        kind = r.random()
        if kind < 0.75:
            word = r.choice([word, word, word, "nowhere", word[1:]])
            asked.append({"ask": "spoken", "text": word, "said": said(spoken.spoken(word))})
        elif kind < 0.97:
            asked.append({"ask": "markup", "text": "", "said": reported(spoken.spoken_markup())})
        else:
            asked.append({"ask": "unreported", "text": "", "said": said((None, spoken.unreported()))})
    asked.append({"ask": "unreported", "text": "", "said": said((spoken.delivery, spoken.unreported()))})
    return {"capabilities": which, "steps": steps, "asked": asked}


def capabilities_json(c):
    if c is None:
        return None
    out = asdict(c)
    out["delivery_scope"] = c.delivery_scope.value
    return out


def policy(r):
    if r.random() < 0.25:
        return None
    lines = [*ExpressionGuidance, "Never laugh.", "Be brief."]
    delivery = [*CORE_DELIVERY, "neutral", "my mood", "whispering", "happy"]
    sounds = [*CORE_SOUNDS, "yelp", "laughs"]
    pick = lambda xs, most: [str.__str__(x) for x in r.sample(xs, r.randint(0, most))]
    return {
        "guidance": pick(lines, 3),
        "delivery": pick(delivery, 5) if r.random() < 0.6 else None,
        "sounds": pick(sounds, 4) if r.random() < 0.5 else None,
    }


def perception_terms(r):
    names = ["tone", "rate", "energy"]
    return [
        PerceptionTerm(r.choice(names), r.choice(["", "How it sounds.", "A measure..."]), r.choice([[], ["sad"], ["sad", "happy"], ["happy", "calm"]]))
        for _ in range(r.randint(0, 3))
    ]


def taught(r):
    which, given, perceived = r.randrange(len(CAPABILITIES)), policy(r), perception_terms(r)
    built = None
    if given:
        presets = {str(g): g for g in ExpressionGuidance}
        built = ExpressionPolicy(**{**given, "guidance": [presets.get(g, g) for g in given["guidance"]]})
    return {
        "capabilities": which, "policy": given, "perception": [asdict(t) for t in perceived],
        "taught": expression_instructions(CAPABILITIES[which], built, perception=PerceptionCapabilities(perceived)),
        "warning": expression_policy_warning(CAPABILITIES[which], built),
    }  # fmt: skip


def number(r):
    return r.choice([1000005.0,2000005.0,3000015.0,999999.5,999998.5,100000.5,0.00012345650,1.5e300,5e-324,-1.005,0.00009999995,1e6,123456.5,0.015,0.045,1.115,float(r.randint(0,10**8))/2**r.randint(0,30),0.0, 1.0, 0.5, 0.125, 0.005, 0.7, 2.675, r.random(), r.random(), round(r.random(), 2), r.uniform(-1e3, 1e8), 10 ** r.uniform(-9, 20)])


def signals(r):
    out = []
    for _ in range(r.randint(0, 3)):
        name = r.choice(["tone", "rate", "energy"])
        if r.random() < 0.6:
            out.append(PerceptionSignal(name, labels=[(r.choice(["sad", "happy", "calm"]), number(r)) for _ in range(r.randint(1, 3))]))
        else:
            out.append(PerceptionSignal(name, value=number(r)))
    return out


def perceived(r):
    earlier, reading = signals(r), signals(r)
    first, second = perception_terms(r), perception_terms(r)
    return {
        "earlier": [asdict(s) for s in earlier], "reading": [asdict(s) for s in reading],
        "written": format_perception(reading), "merged": [asdict(s) for s in merge_perception(earlier or None, reading)],
        "first": [asdict(t) for t in first], "second": [asdict(t) for t in second],
        "both": [asdict(t) for t in PerceptionCapabilities(first).merge(PerceptionCapabilities(second)).signals],
    }  # fmt: skip


def named(r):
    which = r.choice([i for i, c in enumerate(CAPABILITIES) if c])
    name = r.choice([*NAMES, *ExpressionDelivery, *ExpressionSound])
    c = CAPABILITIES[which]
    return {"capabilities": which, "name": name, "delivery": c.delivery_name(name), "sound": c.sound_name(name)}


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    data = {
        "capabilities": [capabilities_json(c) for c in CAPABILITIES],
        "conversations": [conversation(rng) for _ in range(COUNT)],
        "stripped": [[t, strip_expression_tags(t)] for t in (unit(rng) for _ in range(COUNT // 2))],
        "taught": [taught(rng) for _ in range(COUNT // 8)],
        "perceived": [perceived(rng) for _ in range(COUNT // 2)],
        "named": [named(rng) for _ in range(COUNT // 2)],
        "tags": delivery_tags(["slow", "emphasis", "calm"], {"slow": "slowly"}),
        "turn_completion": perception_turn_completion_instructions("+", "~", "-"),
    }
    path = OUT / "text.json"
    path.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n")
    print(path.stat().st_size)


main()
