"""Record what upstream's classifiers make of damaged replies, for pipecat/classifiers/fuzz_tests.blood.

    python tools/oracle/classifiers_fuzz.py [cases per provider] [seed]

Uses the scripted transport of classifiers.py. Each case takes a good reply and damages it: odd values, missing keys,
broken bytes, other encodings, huge numbers and unusual `Retry-After` headers.
"""

import asyncio
import copy
import json
import random
import sys

import classifiers as oracle
from loguru import logger

from pipecat.classifiers.base_classifier import ClassifierError
from pipecat.classifiers.llm.classifier import LLMClassifier

ODD = [
    None, True, False, 0, 1, -1, 0.5, 1.0, 1e300, 1e19, 2.5, -0.0, 5e-324, 2**63 - 1, 2**63, 2**64 - 1, 2**64, 2**70, "", "a", "b", "0", "1",
    "0.5", "1e3", " 7 ", "7\n", "1_0", "+4", "-4", "12.0", "12.50", ".5", "5.", "0x1", "nan", "inf", "1e400", "é", "a'b\"c", "\u2003 3", "null",
    [], [1], ["a"], {}, {"a": 1}, {"message": "deep"}, {"value": "a", "probability": 0.5}, [{"value": "a", "probability": "0.5"}], [[]], "refusal",
]  # fmt: skip
NAMES = ["q", "it's", "é", 'say "hi"', "a.b"]
MIXED = ("Y", "P", "R")
KINDS = {"Y": "yes", "P": "pick", "R": "rate"}
COUNTS = {
    "zoom": ("input_units", "output_units"),
    "google": ("total_input_tokens", "total_output_tokens"),
}


def paths(value, at=()):
    yield at
    items = value.items() if isinstance(value, dict) else enumerate(value) if isinstance(value, list) else ()
    for k, v in items:
        yield from paths(v, (*at, k))


def damage(rng, body):
    """The body with one to three values replaced, added or taken away."""
    body = copy.deepcopy(body)
    for _ in range(rng.choice([0, 1, 1, 1, 2, 3])):
        places = [p for p in paths(body) if p]
        if not places:
            break
        *way, key = rng.choice(places)
        node = body
        for k in way:
            node = node[k]
        what = rng.random()
        if what < 0.15:
            del node[key]
        elif what < 0.25 and isinstance(node, list):
            node.insert(rng.randrange(len(node) + 1), rng.choice([copy.deepcopy(node[key]), rng.choice(ODD)]))
        else:
            node[key] = copy.deepcopy(rng.choice(ODD))
    return body


def garble(rng, text):
    """The text's bytes with something wrong, or in another encoding."""
    raw = text.encode()
    kind = rng.randrange(10)
    at = rng.randrange(len(raw) + 1)
    if kind == 0:
        return raw[:at]
    if kind == 1:
        return raw[:at] + rng.choice([b"\xff", b"\xc3", b"\x00", b"\n", b"\t", b"\x0b", b",", b'"', b"\\", b"\\ud800", b"}"]) + raw[at:]
    if kind == 2:
        return b"\xef\xbb\xbf" + raw
    if kind == 3:
        return text.encode(rng.choice(["latin-1", "cp1252"]), "replace")
    if kind == 4:
        return raw + rng.choice([b" \n", b"x", b"{}", b"\x00", b"\xff", b"\xc2\xa0"])
    if kind == 5:
        return raw.replace(b"0.", rng.choice([b".", b"00.", b"-0.", b"0.0e+", b"0x"]), 1)
    if kind == 6:
        return b" \r\n\t" + raw
    if kind == 7:
        return raw.replace(b'"q"', b'"q":1,"q"', 1)
    if kind == 8:
        return raw.replace("\\é".encode(), b"").replace(b'"type"', b'"t\\u0079pe"')
    return b"[" * rng.choice([5, 90]) + raw + b"]" * 5


def reply_case(rng, provider):
    labels = rng.sample(MIXED, rng.choice([1, 1, 2, 3]))
    names = rng.sample(NAMES, len(labels))
    questions = {n: oracle.LABELS[l]["q"] for n, l in zip(names, labels)}
    answers = {n: oracle.answer(provider, KINDS[l]) for n, l in zip(names, labels)}
    first, second = COUNTS.get(provider, ("input_tokens", "output_tokens"))
    usage = {first: rng.choice([3, 12, *ODD]), second: rng.choice([1, 0, *ODD])}
    if provider == "zoom":
        usage["details"] = {"cached_input_tokens": rng.choice([0, 2, *ODD])}
    body = damage(rng, oracle.wrap(provider, answers, usage))
    step = oracle.ok(body)
    if rng.random() < 0.3:
        del step["body"]
        step["hex"] = garble(rng, oracle.compact(body)).hex()
    return questions, [step]


ERRORS = [
    {"error": {"message": "why"}}, {"error": "why"}, {"message": "top"}, {"detail": {"message": "deep"}}, {"detail": "é"},
    {"code": "E1", "message": "m", "param": "p"}, {"errors": [{"message": "one"}, {"message": "two"}]},
]  # fmt: skip
WAITS = ["1", "0.0004", "0.0006", "0", "-0", "1e-4", "1e300", "inf", "-inf", "nan", "0_1", "0x1", "", " ", "\t0.5", "1,2", "Wed, 21 Oct 2015 07:28:00 GMT", "1.9999", "2.00001"]


def failure_step(rng):
    body = damage(rng, rng.choice(ERRORS))
    headers = {"Content-Type": "application/json"}
    if rng.random() < 0.5:
        headers["Retry-After"] = rng.choice(WAITS)
    if rng.random() < 0.15:
        headers["retry-after-ms"] = rng.choice(["0.4", "0.6", "250.5", "1e300", "inf", "nan", "-0.4", ""])
    step = {"status": rng.choice([400, 401, 429, 429, 429, 500, 503, 503, 529]), "headers": headers, "body": oracle.compact(body)}
    if rng.random() < 0.3:
        step["hex"] = garble(rng, step.pop("body")).hex()
    return step


def fuzz_case(rng, provider):
    questions, steps = reply_case(rng, provider)
    base = {"provider": provider, "inputs": oracle.inputs_for(provider)}
    if rng.random() < 0.65:
        return {**base, "state": "x", "questions": questions, "steps": steps}
    steps = [failure_step(rng) for _ in range(rng.choice([1, 1, 2]))] + rng.choice([[], steps])
    if rng.random() < 0.3:
        return {"provider": provider, "connect": True, "steps": steps}
    return {**base, "state": "x", "questions": questions, "steps": steps}


def untold(case):
    """Whether google-genai would sleep past its timeout, which the scripted clock doesn't run, or connect to garbled text."""
    if case["provider"] != "google":
        return False
    if case.get("connect") and any(b"\xff" in b or b"\xc3" in b or b"\xe9" in b for b in (bytes.fromhex(s.get("hex", "")) for s in case["steps"])):
        return True
    return any(h.get("Retry-After") in ("1e300",) or h.get("retry-after-ms") == "1e300" for h in (s.get("headers", {}) for s in case["steps"]))


def edges():
    """The cases that the port once got wrong, whatever the seed."""
    q = {"q": oracle.LABELS["Y"]["q"]}
    out = []
    for provider in oracle.PROVIDERS:
        first, second = COUNTS.get(provider, ("input_tokens", "output_tokens"))

        def add(*steps, provider=provider):
            out.append({"provider": provider, "inputs": oracle.inputs_for(provider), "state": "x", "questions": q, "steps": list(steps)})

        def body(usage, provider=provider):
            return oracle.wrap(provider, {"q": oracle.answer(provider, "yes")}, usage)

        good = oracle.ok(body({first: 1, second: 1}))
        # Sums of tokens past 64 bits, whole numbers in text, and floats that are too large.
        add(oracle.ok(body({first: 2**64 - 1, second: 2**64 - 1})))
        for text in ("1e3", "12.00", " 1_0 ", 1e19):
            add(oracle.ok(body({first: text, second: 1})))
        # Bodies that aren't UTF-8 or start with a byte order mark.
        raw = good["body"].encode()
        for data in (raw[:-1] + b',"x":"\xff"}', b"\xef\xbb\xbf" + raw):
            add({"status": 200, "headers": {"Content-Type": "application/json"}, "hex": data.hex()})
            add({"status": 400, "headers": {"Content-Type": "application/json"}, "hex": data[:-1].hex() + b',"error":{"message":"why"}}'.hex()})
        # Waits that no clock holds, and shorter than a millisecond.
        for wait in ("inf", "1e300", "0.0004", "1.9999"):
            add({"status": 429, "headers": {"Retry-After": wait}, "body": "{}"}, good)
    return out


def llm_reply(rng):
    labels = rng.sample(MIXED, rng.choice([1, 1, 2]))
    names = rng.sample(NAMES, len(labels))
    answers = {}
    for n, l in zip(names, labels):
        shares = {k: rng.choice([rng.random(), round(rng.random(), 2)]) for k in (("a", "b") if l == "P" else "012")}
        answers[n] = {"probability": rng.random()} if l == "Y" else {"choice": "b", "probabilities": shares} if l == "P" else {"probabilities": shares}
    body = damage(rng, answers)
    if len(body) == 1 and isinstance(body, dict) and rng.random() < 0.3:
        body = next(iter(body.values()))
    text = json.dumps(body, ensure_ascii=rng.random() < 0.5, indent=rng.choice([None, 1]))
    if rng.random() < 0.2:
        at = rng.randrange(len(text) + 1)
        text = text[:at] + rng.choice(["`", "```", "{", "}", "\n", "\\", '"', "\x00"]) + text[at:]
    before, after = rng.choice([("", ""), ("```json\n", "\n```"), ("```", "```"), ("Here: ", " Done."), ("```JSON\n", "```"), ("````json\n", "\n````"), ("``` json ", "```"), ("\u00a0{", "}")])
    return {n: oracle.LABELS[l]["q"] for n, l in zip(names, labels)}, before + text + after


async def llm_case(rng):
    questions, reply = llm_reply(rng)
    c = LLMClassifier(llm=oracle.FakeLLM(reply))
    try:
        results = await c.ask("x", {n: oracle.question(q) for n, q in questions.items()})
        want = {"answers": {n: oracle.result_of(r) for n, r in results.items()}}
    except ClassifierError as e:
        want = {"error": str(e)}
    except Exception as e:  # an error upstream doesn't handle
        want = {"escaped": type(e).__name__}
    return {"questions": questions, "reply": reply, "want": want}


async def main():
    count, seed = (int(a) for a in (sys.argv[1:] + ["6", "11"][len(sys.argv) - 1 :]))
    logger.remove()
    rng = random.Random(seed)
    cases = [c for c in edges() if not untold(c)]
    for provider in oracle.PROVIDERS:
        for _ in range(count):
            case = fuzz_case(rng, provider)
            if not untold(case):
                cases.append(case)
    await oracle.record("fuzz", cases)
    oracle.write("llm_fuzz", [await llm_case(rng) for _ in range(count * 8)])


if __name__ == "__main__":
    asyncio.run(main())
