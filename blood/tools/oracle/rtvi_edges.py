#!/usr/bin/env python3
"""Hostile client messages and rarer pushes, through upstream's RTVI processor and observer.

usage: <python with pipecat installed> tools/oracle/rtvi_edges.py testdata/rtvi [factor] [seed]

Writes `processor_edges.jsonl` and `observer_edges.jsonl`, in the form `rtvi.py` writes. Where that script damages valid
messages, this one builds every field of every message from random parts.
"""
import asyncio, copy

import rtvi as O
from rtvi import F, R, RF, RTVI, X, msg
from pipecat.expressive.perception import PerceptionCapabilities, PerceptionSignal, PerceptionTerm
from pipecat.processors.aggregators.llm_context import LLMContext, LLMSpecificMessage

ODD = ["\x00", "\x1b", "\x7f", "\x85", "\xa0", "\xad", "\u0301", "\u200b", "\u2028", "\u3000", "\ue000", "\ufeff", "\uffff", "\U0001f600", "\U000e0001",
       "'", '"', "\\", "\n", "\t", "é", "漢", "a", "b c", "1", "{", "$x"]
# Past the longest integer Python reads. Not in the recording, for its size: `validation_tests.blood` has these.
LONG = ["0" * 4300, "0" * 4301, "1" * 4301] if O.FACTOR > 1 else []
SPACES = ["", " ", "\t", "\n", "\x0b", "\x1f", "\x85", "\xa0", "\u2003", "\u200b"]


def text():
    return "".join(R.choice(ODD) for _ in range(R.choice([0, 1, 3, 8, 14, 25, 26, 40])))


def number():
    return R.choice([0, -0.0, -1, 7, 1.0, -1.0, -2.5, 1e-300, 1e15, 2.0**53, 1e18, 1e19, -9.3e18, 123456789.125, 1.5e300, 10**25, -(10**19), 2**63 - 1, 2**64, 3e-5])


def int_text():
    body = R.choice(["0", "7", "007", "1_000", "1__0", "12_", "_3", "٣", "５", "1e3", "0b1", "9" * 19, "9" * 30, "", "1 2", "4.0", "4.00", "4.01", "4.", ".0", "4._0", "4_.0", "4.0.0",
                     "NaN", "inf", "0_0", "00_1.0", "0__1", "0_.0", "0_", "0." , "0.0", *LONG])
    return R.choice(SPACES) + R.choice(["", "", "-", "+", "--", "+-", "- "]) + body + R.choice(SPACES)


def flag_text():
    word = R.choice(["true", "t", "yes", "y", "on", "1", "false", "f", "no", "n", "off", "0", "", "10", "00", "truth", "ﬀ", "ONE"])
    return R.choice([str.lower, str.upper, str.title])(word) + R.choice(["", "", "", " "])


def junk(depth=0):
    x = R.random()
    if x < 0.12: return None
    if x < 0.2: return R.random() < 0.5
    if x < 0.4: return number()
    if x < 0.5: return int_text()
    if x < 0.55: return flag_text()
    if x < 0.75 or depth > 2: return text()
    if x < 0.87: return [junk(depth + 1) for _ in range(R.randint(0, 3))]
    return {R.choice([text(), "ref", "type", "text", "a.b"]): junk(depth + 1) for _ in range(R.randint(0, 3))}


def fields(rate, **makers):
    """An object of these fields, `rate` of which are junk or missing, and sometimes one more."""
    out = {}
    names = list(makers)
    if R.random() < 0.2: R.shuffle(names)
    for k in names:
        if R.random() < rate: out[k] = junk()
        elif R.random() >= rate / 2: out[k] = makers[k]()
    if R.random() < 0.15: out[R.choice(["more", text(), "id"])] = junk()
    return out


def maybe(make):
    return lambda: R.choice([None, make()])


def some(make, n=3):
    return lambda: [make() for _ in range(R.randint(0, n))]


def int_like():
    return R.choice([number, int_text, lambda: R.randint(0, 99), lambda: True])()


def flag_like():
    return R.choice([flag_text(), True, False, 0, 1, 1.0, 0.0, -0.0, 2, -1, 0.5, 1e30, 10**30])


def base64_text():
    return "".join(R.choice(["A", "Z", "a", "z", "0", "9", "+", "/", "=", "=", " ", "\n", "-", "_", "é", "Q", "g", "w"][: R.choice([10, 10, 18])]) for _ in range(R.randint(0, 13)))


def node(rate, depth=0):
    def make():
        kids = {} if depth > 2 else {"children": maybe(some(node(rate, depth + 1), 2))}
        return fields(rate, ref=text, role=text, name=maybe(text), value=maybe(text), state=maybe(some(text)), level=maybe(int_like), colcount=maybe(int_like), rowcount=maybe(int_like), **kids)
    return make


def message(rate):
    """The data of some message, and its type."""
    options = lambda: fields(rate, run_immediately=lambda: False, audio_response=flag_like, custom_options=maybe(lambda: {"a": junk()}))
    source = lambda: fields(rate, type=lambda: R.choice(["bytes", "url"]), **R.choice([
        {"bytes": base64_text, "width": maybe(lambda: R.randint(0, 9)), "height": maybe(lambda: R.randint(0, 9))}, {"url": text},
        {"bytes": lambda: R.choice(["data:", "data:x;base64,", "data:base64,base64,", "Data:x;base64,"]) + base64_text()}, {"bytes": text, "url": text}]))
    file = lambda: fields(rate, format=lambda: R.choice(["image/png", "image/", "Image/png", "text/plain", text()]), name=maybe(text), source=source)
    selection = lambda: fields(rate, ref=text, text=text, start_offset=maybe(int_like), end_offset=maybe(int_like))
    tree = lambda: fields(rate, root=node(rate), captured_at=int_like, selection=maybe(selection))
    rates = lambda: {"sampleRate": lambda: R.choice([8000, "16000", 16000.0, True]), "numChannels": lambda: R.choice([1, 2, "1", True])}
    kinds = {
        "client-ready": lambda: fields(rate, version=version, about=lambda: {"library": text()}),
        "client-message": lambda: fields(rate, t=text, d=junk),
        "ui-event": lambda: fields(rate, event=text, payload=junk),
        "ui-snapshot": lambda: fields(rate, tree=tree),
        "ui-cancel-job-group": lambda: fields(rate, job_id=text, reason=maybe(text)),
        "llm-function-call-result": lambda: fields(rate, function_name=text, tool_call_id=text, arguments=lambda: {"a": junk()}, result=lambda: R.choice([text(), {"r": junk()}])),
        "send-text": lambda: fields(rate, content=text, options=maybe(options)),
        "send-file": lambda: fields(rate, content=text, file=file, options=options),
        "raw-audio": lambda: fields(rate, base64Audio=base64_text, **rates()),
        "raw-audio-batch": lambda: fields(rate, base64AudioBatch=some(base64_text), **rates()),
        "dtmf": lambda: fields(rate, buttons=some(lambda: R.choice(list("0123456789#*") if R.random() > rate else ["10", "A", 1, None, "", "* "]))),
    }
    kind = R.choice(list(kinds))
    return kind, kinds[kind]()


def version():
    part = lambda: R.choice(["", "", "", "+", "-", " "]) + R.choice(["0", "1", "2", "2", "2", "3", "5", "02", "1_1", "x", "9" * 18, "", *(n for n in LONG if n[0] == "0")]) + R.choice(["", "", "", "", "\n", " ", "\u2003", "\u200b"])
    return ".".join(part() for _ in range(R.choice([3, 3, 3, 3, 1, 2, 4])))


def in_range(m):
    """Whether counts fit what the port's frames hold: STATUS.md lists what happens to the others."""
    data = m.get("data")
    if not isinstance(data, dict): return True
    values = [data.get("sampleRate"), data.get("numChannels")]
    if isinstance(data.get("file"), dict) and isinstance(data["file"].get("source"), dict): values += [data["file"]["source"].get(k) for k in ("width", "height")]
    for v in values:
        try: n = int(v)
        except (TypeError, ValueError, OverflowError): continue
        if not 0 <= n < 2**63: return False
    return True


def session_cases():
    for _ in range(20 * O.FACTOR):
        rate = R.choice([0, 0.05, 0.05, 0.2])
        steps = [{"m": m} for m in (msg(*message(rate), id=text()) for _ in range(3)) if in_range(m)]
        if R.random() < 0.2: steps.append({"m": R.choice([lambda: fields(0.3, label=lambda: "rtvi-ai", type=text, id=text, data=junk), junk])()})
        yield {"steps": steps}


HARPER = F.TranscriptionSpeaker(label="漢 é", number=-7)
VERSIONS = [[2, 2, -1], [2, 3, -5], [2, 4, 0], [2, 5, 0], [2, 4, 10**6], [2, -1, 9], [1, 0, 0], [1, 9, 9], [0, 9, 0], [3, 0, 0], [-1, 0, 0]]


def seconds():
    return R.choice([0.0, 1e-5, 1.5e-7, 0.1 + 0.2, 1e16, 123456789.0, 1 / 3, 2.5e-3, -0.0])


def metrics():
    name, model = R.choice(["LLM", "é#0"]), R.choice([None, "", "m"])
    usage = X.LLMTokenUsage(prompt_tokens=0, completion_tokens=R.randint(0, 9), total_tokens=2**40, cache_read_input_tokens=R.choice([None, 0, 4]), cache_creation_input_tokens=R.choice([None, 5]),
                            input_audio_tokens=R.choice([None, 6]), output_audio_tokens=R.choice([None, 7]), cache_read_input_audio_tokens=R.choice([None, 8]))
    pool = [X.TTFBMetricsData(processor=name, model=model, value=seconds()), X.TTFAMetricsData(processor=name, model=model, ttfa=seconds(), ttfb=seconds(), leading_silence=seconds()),
            X.TTFATMetricsData(processor=name, model=model, ttfat=seconds(), ttfb=seconds(), thinking_time=seconds()), X.ProcessingMetricsData(processor=name, model=model, value=seconds()),
            X.LLMUsageMetricsData(processor=name, model=model, value=usage), X.STTUsageMetricsData(processor=name, model=model, value=X.STTUsage(audio_seconds=seconds())),
            X.TTSUsageMetricsData(processor=name, model=model, value=R.randint(0, 9)), X.TextAggregationMetricsData(processor=name, value=seconds())]
    return F.MetricsFrame(data=[R.choice(pool) for _ in range(R.randint(0, 9))])


def context():
    part = lambda: R.choice([{"type": "text", "text": text()}, {"type": "image_url"}, {"text": junk()}, text(), "a text b", ["text"], [["text"]], [], {}, None, 3, True])
    content = R.choice([text(), [part() for _ in range(R.randint(0, 3))], junk()])
    last = R.choice([{"role": "user", "content": content}, {"role": "user", "content": content}, {"content": content}, LLMSpecificMessage(llm="google", message={"role": "user", "content": "s"}),
                     {"role": R.choice(["User", "developer", "system", None]), "content": "x"}])
    return F.LLMContextFrame(context=LLMContext(messages=[{"role": "user", "content": "before"}] * R.randint(0, 1) + [last]))


def heard(readers):
    """A transcription through some processors, some of which read it, pushed on more than once by some."""
    make = R.choice([F.TranscriptionFrame, F.InterimTranscriptionFrame])
    f = make(text=text(), user_id=text(), timestamp="t", speaker=R.choice([None, HARPER]))
    f.perception = R.choice([None, [PerceptionSignal("s", [(text(), seconds())], value=seconds())]])
    way = ["STT"] + R.sample(["Reader", "LLM", "TTS", "Eval"], R.randint(1, 4)) + ["End"]
    return [(f, a, b) for a, b in zip(way, way[1:]) for _ in range(R.choice([1, 1, 1, 2]))]


def speech():
    """Segments, their words and their progress, in any order that may come, or may not."""
    made, out = [], []
    kinds = ["sentence", "word", "token", "backchannel", "expression_sound", "expression_pause", "code", "漢", "*"]
    for _ in range(R.randint(1, 4)):
        said, kind = R.choice(["Hi there.", " ", "\u2003", "", text(), "<b/>"]), R.choice(kinds)
        what = R.random()
        if what < 0.45:
            made.append((O.aggregated(said, kind, spoken=R.random() < 0.8, speaker=R.choice([None, HARPER]), skip=R.choice([None, None, False, True]), keep=R.random() < 0.2), kind))
            out.append((made[-1][0], "OutputTransport"))
        elif what < 0.75:
            segment, kind = (R.choice(made)[0].id, R.choice([kind, "word"])) if made and R.random() < 0.7 else (None, kind)
            out.append((O.tts(said, kind, segment, R.choice([None, ["warm", "é"]]), R.choice([None, HARPER]), R.choice([None, False])), "OutputTransport"))
        elif made:
            f, kind = R.choice(made)
            out.append((O.progress(f.id, kind, R.choice(["", "Hi", text()]), R.choice(["", "", " there.", text()]), R.choice([None, ["warm"]]), None), "OutputTransport"))
        x = R.random()
        if x < 0.2: out.append((F.BotStartedSpeakingFrame(), "LLM"))
        elif x < 0.3: out.append((F.BotStoppedSpeakingFrame(), "LLM"))
        elif x < 0.45: out.append((F.InterruptionFrame(), "LLM"))
    return out + out[: R.randint(0, 1)]


def observer_cases():
    for _ in range(12 * O.FACTOR):
        pushes, at, seen = [], 0, set()
        readers = R.sample(["Reader", "LLM", "TTS"], R.choice([0, 0, 1, 1, 2]))
        for name in readers:
            pushes.append((F.PerceptionMetadataFrame(service_name=name, perception=PerceptionCapabilities(signals=[PerceptionTerm("tone", "how")])), name, "End", False, True, 0))
        for _ in range(R.randint(3, 8)):
            x = R.random()
            at += R.randint(0, 900) * 1_000_000
            if x < 0.2: pushes.append(("client", R.random() < 0.8, R.choice(VERSIONS)))
            elif x < 0.28: pushes.append((R.choice(["ignore", "heed"]), R.choice(["Eval", "LLM", "OutputTransport", "STT"])))
            else:
                if x < 0.6: plan = [(f, s, "End") for f, s in speech()]
                elif x < 0.7: plan = heard(readers)
                elif x < 0.78: plan = [(F.LLMTextFrame(text=R.choice([text(), "Dr", ". ", "?!", "。", " 3.5", "Hi. "])), "LLM", "TTS") for _ in range(R.randint(1, 6))]
                elif x < 0.86: plan = [(context(), "LLM", "End")]
                elif x < 0.92: plan = [(metrics(), "LLM", "End")]
                else:
                    f, s = O.one_off()
                    plan = [(f, s, "End"), (f, "TTS", "End")]
                for f, s, d in plan:
                    if R.random() < 0.03: f.broadcast_sibling_id = 1
                    pushes.append((f, s, d, R.random() < 0.08, f.id not in seen, at))
                    seen.add(f.id)
        params = O.random_params()
        if R.random() < 0.5: params["skip_text_types"] = R.sample(["code", "sentence", "word", "backchannel", "*", "漢"], R.randint(0, 3))
        yield {"params": params}, pushes


async def main():
    with open(O.OUT / "processor_edges.jsonl", "w") as f:
        for case in session_cases(): f.write(O.dumps(await O.run_session(case)) + "\n")
    with open(O.OUT / "observer_edges.jsonl", "w") as f:
        for case, pushes in observer_cases(): f.write(O.dumps(await O.run_observer(case, pushes)) + "\n")


if __name__ == "__main__": asyncio.run(main())
