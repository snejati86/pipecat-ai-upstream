"""Record upstream's tone tagger, for expressive/tagger_recorded_tests.blood.

Run with the Python that has upstream installed. Packages upstream only needs to download and run a model are stood in
for where they're missing:
    python expressive_tagger.py [count] [seed]
Writes testdata/expressive/tagger.json. No model is loaded: the network's answers are random. Offsets are in bytes, as
the port's are.
"""

import asyncio
import json
import random
import sys
from dataclasses import asdict
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import numpy as np
from loguru import logger

for name in ("huggingface_hub", "huggingface_hub.utils", "huggingface_hub.errors", "onnxruntime", "tokenizers"):
    if name.partition(".")[0] in sys.modules and hasattr(sys.modules[name.partition(".")[0]], "__file__"):
        continue
    try:
        __import__(name)
    except ImportError:
        sys.modules[name] = MagicMock()

import pipecat.frames.frames as F
from pipecat.clocks.system_clock import SystemClock
from pipecat.expressive.expression import (
    CORE_DELIVERY,
    CORE_SOUNDS,
    SPEED_DELIVERY,
    ExpressionCapabilities,
    ExpressionTerm,
)
from pipecat.expressive.perception import PerceptionSignal
from pipecat.expressive.policy import ExpressionGuidance, ExpressionPolicy
from pipecat.expressive.processors.tone_tagger import processor as tagger_processor
from pipecat.expressive.processors.tone_tagger._input import (
    Layout,
    Message,
    TurnContext,
    encode,
    fold,
)
from pipecat.expressive.processors.tone_tagger._labels import (
    BREATH_KINDS,
    LabelSpace,
    ReplyRenderer,
    SentenceLabels,
    Span,
)
from pipecat.expressive.processors.tone_tagger.model import PipecatToneTaggerModel
from pipecat.expressive.processors.tone_tagger.processor import PipecatToneTagger
from pipecat.processors.frame_processor import FrameDirection, FrameProcessorSetup
from pipecat.utils.asyncio.task_manager import TaskManager

COUNT = int(sys.argv[1]) if len(sys.argv) > 1 else 38
rng = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 1)
OUT = Path(__file__).resolve().parents[2] / "testdata" / "expressive"
logger.remove()

str_of = str.__str__
DELIVERY, SOUNDS, KINDS = [[str_of(x) for x in xs] for xs in (CORE_DELIVERY, CORE_SOUNDS, BREATH_KINDS)]
CAPABILITIES = [
    ExpressionCapabilities(allows_free_text_delivery=True, allows_free_text_sounds=True, emphasis=True),
    ExpressionCapabilities(sounds=[ExpressionTerm("laugh"), ExpressionTerm("deep breath"), ExpressionTerm("big sigh")], delivery=[ExpressionTerm("calm"), ExpressionTerm("cheerful"), *SPEED_DELIVERY]),
    ExpressionCapabilities(emphasis=True, sounds=[ExpressionTerm("breath")], delivery=[ExpressionTerm("warm")]),
]  # fmt: skip
SERVICES = ["ElevenLabsTTSService#0", "tts", "MyFishCartesia", "MINIMAX"]
WORDS = ["Hi", "I'm", "sorry", "so", "Sorry,", "code", "AB12CD", "A-B-7-4", "555 0100 22", "me@x.io", "$12,345.67", "12345", "seven", "Q", "two", "7Q2", "slower", "Slow down", "say that again", "didn't get it", "apologise", "one more time", "éa", "日本", "…", "(ok)", "K", "x_y", "1 2 3 4 5", "123-456-789", "a b c d", "zero oh one", "\t", "is", "the"]
# Spaces, digits, letters and marks beyond ASCII, and tags cut short.
WORDS += ["Hi","\u2028","\x1c","\xa0","\u3000 ","e\u0301","\u0130stanbul","\u0661\u0662\u0663\u0664\u0665","\u017forry","SORRY","apolog\u0131ze","\r\n","\n","\t\t","\U0001f600","\u0e01\u0e33","\uff11\uff12\uff13\uff14\uff15","Slow\xa0down","A-B-7-4-","a@b.c.d-e_f","1 2-3 4 5.","12345,6","2345","x\u20ac12345","\u00bd","\u2160\u2161","AB\u0661CD","K","\u0300","  ","\u200b","\x00","\x85","one-more time","oh","ZERO","\u212a1ABC"]


def sentence(r, most=9):
    return " ".join(r.choice(WORDS) for _ in range(r.randint(0 if r.random() < 0.05 else 1, most)))


def heard(r):
    if r.random() < 0.3:
        return None
    out = []
    for _ in range(r.randint(1, 3)):
        name = r.choice(["emotion", "emotion", "tone", "sarcasm", "rate"])
        if name in ("emotion", "tone") and r.random() < 0.9:
            labels = r.sample(["neutral", "happy", "amused", "surprised", "sad", "afraid", "angry", "disgusted", "contemptuous", "odd"], r.randint(1, 5))
            out.append(PerceptionSignal(name, labels=[(x, round(r.random(), r.choice([1, 2, 5]))) for x in labels]))
        else:
            out.append(PerceptionSignal(name, value=r.choice([0.5, 0.7, r.random()]) if r.random() < 0.9 else None))
    return out


def policy(r):
    lines = [*ExpressionGuidance, ExpressionGuidance.BREATHE, "Be brief.", "No jokes."]
    offered = lambda names: [str_of(x) for x in r.sample(names, r.randint(0, len(names)))]
    return ExpressionPolicy(
        guidance=r.sample(lines, r.randint(0, 4)),
        delivery=offered([*DELIVERY, "cheerful", "neutral"]) if r.random() < 0.3 else None,
        sounds=offered([*SOUNDS, *KINDS, "big sigh"]) if r.random() < 0.3 else None,
    )


def vocabulary(r):
    given = {"warm": ["cheerful", "calm"], "sigh": ["big sigh"], "breath": ["gasps"], "exhale": ["out", "deep breath"], "calm": ["neutral"]}
    return {k: v for k, v in given.items() if r.random() < 0.3}


def at(text, i):
    return len(text[:i].encode()) if 0 <= i <= len(text) else 10_000


def labels(r, text):
    n = len(text)

    def place():
        if r.random() < 0.6 and text.strip():
            word = r.choice(text.split())
            start = text.index(word)
            return start, start + len(word)
        return r.randint(0, n), r.randint(0, n + 1)

    either = lambda names, p: r.choice(names) if r.random() < p else None
    return SentenceLabels(
        delivery=either([*DELIVERY, "odd"], 0.5),
        spans=[Span(*place(), r.choice(["slow", "slow", "fast", "warm", "odd"])) for _ in range(r.randint(0, 3))],
        emphasis=[place() for _ in range(r.randint(0, 3))],
        sound_before=either([*SOUNDS, "breath", "breath", *KINDS, "odd"], 0.6),
        sound_after=either([*SOUNDS, "odd"], 0.3),
    )


def shown_labels(s, text):
    spans = ",".join(f"{at(text, x.start)}-{at(text, x.end)}:{x.delivery}" for x in s.spans)
    emphasis = ",".join(f"{at(text, a)}-{at(text, b)}" for a, b in s.emphasis)
    return f"{s.delivery or '-'}|{spans}|{emphasis}|{s.sound_before or '-'}|{s.sound_after or '-'}"


def shown_space(s):
    pairs = lambda d: ",".join(f"{str_of(k)}={str_of(v)}" for k, v in d.items())
    return f"{pairs(s.deliveries)}|{pairs(s.sounds)}|{pairs(s.breaths)}|{s.emphasis}|{s.tts}"


def policy_json(p):
    return {"guidance": [str_of(g) for g in p.guidance], "delivery": p.delivery, "sounds": p.sounds}


def signals_json(signals):
    return [{"name": s.name, "labels": s.labels, "value": s.value} for s in signals or []]


def shown_signals(signals):
    return "; ".join(f"{s.name} {','.join(f'{x}={c:.3f}' for x, c in s.labels)} {'-' if s.value is None else f'{s.value:.3f}'}" for s in signals or [])


def written(r):
    """A label space, the text a model reads for a sentence, and a reply's sentences with random labels as tags."""
    which, chosen, names, service = r.randrange(3), policy(r), vocabulary(r), r.choice(SERVICES)
    space = LabelSpace.resolve(CAPABILITIES[which], chosen, service, names)
    layout = Layout(context_turns=r.randint(0, 3), earlier=r.randint(0, 2), custom_guidance=r.random() < 0.5, state=r.random() < 0.8, previous_tags=r.random() < 0.5)
    messages, raw = [], []
    for _ in range(r.randint(0, 5)):
        role, text, how = r.choice(["user", "assistant"]), sentence(r), heard(r)
        raw.append({"user": role == "user", "text": text, "heard": signals_json(how if role == "user" else None)})
        messages.append(Message(role, text, fold(how) if role == "user" else None))
    earlier, said = [sentence(r) for _ in range(r.randint(0, 3))], sentence(r)
    before = None if r.random() < 0.3 else [labels(r, "a b") for _ in range(r.randint(0, 3))]
    turn = TurnContext(messages, space, chosen, before)
    first, second, start = encode(turn, earlier, said, layout)
    renderer, sentences = ReplyRenderer(space), []
    for _ in range(r.randint(1, 3)):
        text = sentence(r)
        chosen_labels = labels(r, text)
        # The offsets are in the sentence as rendered, without the space around it.
        sentences.append([text, shown_labels(chosen_labels, text.strip()), renderer.render(text, chosen_labels)])
    return {
        "capabilities": which, "policy": policy_json(chosen), "vocabulary": [[k, v] for k, v in names.items()], "service": service,
        "space": shown_space(space), "layout": {k: v for k, v in asdict(layout).items()}, "messages": raw,
        "folded": [shown_signals(m.heard) for m in messages], "earlier": earlier, "sentence": said,
        "previous": None if before is None else [shown_labels(b, "a b") for b in before],
        "first": first, "second": second, "start": len(second[:start].encode()), "sentences": sentences,
    }  # fmt: skip


def decoded(r):
    """What random answers of the network are as labels."""
    space = LabelSpace.resolve(CAPABILITIES[r.randrange(3)], policy(r), "", {})
    model = object.__new__(PipecatToneTaggerModel)
    kinds = ["none", *DELIVERY]
    sounds = ["none", *SOUNDS]
    model.config = {
        "deliveries": kinds, "sounds": sounds,
        "sound_bias": r.choice([{}, {"breath": [[5, -1.0], [None, 0.5]], "laugh": [[1, 2.0], [3, 0.25], [None, -1.5]]}]),
    }  # fmt: skip
    text = sentence(r)
    offsets, i = [None] * r.randint(0, 2), 0
    while i < len(text):
        end = min(len(text), i + r.randint(1, 5))
        offsets.append((i, end))
        i = end
    offsets.append(None)
    number = lambda: round(r.uniform(-3, 3), 1)
    token = lambda: r.choice([[1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 1.0], [number(), number(), number()]])
    heads = [
        [number() for _ in kinds], [number() for _ in sounds], [number() for _ in sounds],
        [token() for _ in range(len(offsets) + 1)], [token() for _ in range(len(offsets) + 1)], [number()],
    ]  # fmt: skip
    found = model._decode([np.array(h) for h in heads], offsets, text, space)
    return {
        "space": shown_space(space), "config": model.config, "text": text,
        "places": [None if o is None else [at(text, o[0]), at(text, o[1])] for o in offsets],
        "heads": heads[:5], "breath": heads[5][0], "labels": shown_labels(found, text),
    }  # fmt: skip


class Model:
    """Labels each sentence from a list, in turn, or fails."""

    def __init__(self, answers, cap, kinds):
        self.answers, self.breaths_per_reply, self.breath_kinds, self.asked = answers, cap, kinds, []

    def tag(self, turn, earlier, text):
        answer = self.answers[len(self.asked) % len(self.answers)]
        before = "-" if turn.previous is None else "/".join(shown_labels(s, "") for s in turn.previous)
        said = "/".join(f"{m.role} {m.text}" for m in turn.messages)
        self.asked.append(f"{text} after {'/'.join(earlier)} in {said} with {shown_signals(turn.heard)} then {before}")
        if answer is None:
            raise RuntimeError("boom")
        return SentenceLabels(answer[0], [], [], answer[1], answer[2])


async def call(r):
    """A call through the processor, with a model that answers from a list."""
    either = lambda names, p: r.choice(names) if r.random() < p else None
    answers = [
        None if r.random() < 0.1 else (either(["calm", "warm"], 0.5), either(["breath", "breath", "laugh"], 0.7), either(["laugh"], 0.2))
        for _ in range(r.randint(1, 5))
    ]  # fmt: skip
    cap = r.choice([None, None, 1, 2])
    kinds = r.choice([{}, {"light breath": 0.59, "deep breath": 0.36, "exhale": 0.05}, {"exhale": 1.0, "light breath": 2.5}])
    names, chosen, on = vocabulary(r), policy(r), r.random() < 0.93
    model = Model(answers, cap, kinds)

    async def load(key, opener):
        return model

    tagger_processor.load_shared_model = load
    tagger = PipecatToneTagger(vocabulary=names, name="PipecatToneTagger")
    pushed = []

    async def push(frame, direction=FrameDirection.DOWNSTREAM):
        way = "down" if direction is FrameDirection.DOWNSTREAM else "up"
        text = f" {frame.text}" if isinstance(frame, F.AggregatedTextFrame) else f" {frame.error}" if isinstance(frame, F.ErrorFrame) else ""
        pushed.append(f"{way} {type(frame).__name__}{text}")

    tagger.push_frame = push
    worker = SimpleNamespace(app_resources=None, turn_tracking_observer=None)
    await tagger.setup(FrameProcessorSetup(clock=SystemClock(), task_manager=TaskManager(), pipeline_worker=worker, enable_expressive_conversation=on, expression_policy=chosen))
    steps = []
    plan = r.choices(["start", "text", "end", "user", "typed", "bot", "cancel", "interrupt", "tts", "speech end"], [5, 12, 4, 2, 1, 2, 1, 1, 1, 0.5], k=r.randint(5, 30))
    for kind in ["begin", *(["tts"] if r.random() < 0.9 else []), *plan]:
        step = {"kind": kind, "text": "", "heard": [], "flag": False, "which": 0}
        if kind == "begin":
            frame = F.StartFrame()
        elif kind == "start":
            frame = F.LLMFullResponseStartFrame()
        elif kind == "text":
            step["text"] = r.choice(["One. ", "Two is", " more.", " Three! F", "our? ", "Fi ve\t x. ","\u0130\x1cx. ","\u3002\xa0B!","[[laugh]] C. ","<<a","^^","\n\nD.\n","e.g. 3.5 Dr. X. ", "<<calm: A. B.>>", " \n", "日本。"])
            step["flag"] = r.random() < 0.05
            frame = F.LLMTextFrame(step["text"])
            frame.skip_tts = True if step["flag"] else None
        elif kind == "end":
            frame = F.LLMFullResponseEndFrame()
        elif kind == "user":
            how = heard(r)
            step |= {"text": sentence(r, 3), "heard": signals_json(how), "flag": r.random() < 0.4}
            frame = F.LLMContextUserTurnFrame(text=step["text"], timestamp="", perception=how, speculation=step["flag"])
        elif kind == "typed":
            step["text"] = sentence(r, 3)
            frame = tagger_processor.RTVISendTextFrame(msg_id="1", text=step["text"])
        elif kind == "bot":
            step["text"] = sentence(r, 3)
            frame = F.LLMContextAssistantTurnFrame(text=step["text"], timestamp="")
        elif kind == "cancel":
            frame = F.UserTurnResponseCancelFrame()
        elif kind == "interrupt":
            frame = F.InterruptionFrame()
        elif kind == "speech end":
            frame = F.TTSStoppedFrame()
        else:
            step["which"] = r.choice([0, 0, 0, 1, 2, 3])
            expression = CAPABILITIES[step["which"]] if step["which"] < 3 else None
            frame = F.TTSMetadataFrame(service_name="tts", expression=expression)
        await tagger.process_frame(frame, FrameDirection.DOWNSTREAM)
        for way in ("down", "up"):
            step[way] = "\n".join(p for p in pushed if p.startswith(way + " ") and "RTVI" not in p)
        pushed = []
        steps.append(step)
    return {
        "answers": answers, "cap": cap, "kinds": list(map(list, kinds.items())), "vocabulary": [[k, v] for k, v in names.items()],
        "policy": policy_json(chosen), "on": on, "steps": steps, "asked": model.asked,
    }  # fmt: skip


def drawn(r):
    seed = r.choice(["", "\0a", sentence(r), sentence(r, 60), "Hi.\nMy order is late."])
    weights = [r.random() for _ in range(r.randint(1, 4))]
    python = random.Random(seed)
    return {"seed": seed, "weights": weights, "numbers": [python.random() for _ in range(3)], "choices": python.choices(range(len(weights)), weights, k=1) + [python.choices(range(len(weights)), weights)[0] for _ in range(400)][-3:]}


async def main():
    capabilities = []
    for c in CAPABILITIES:
        out = asdict(c)
        out["delivery_scope"] = c.delivery_scope.value
        capabilities.append(out)
    data = {
        "capabilities": capabilities,
        "written": [written(rng) for _ in range(COUNT)],
        "decoded": [decoded(rng) for _ in range(COUNT)],
        "calls": [await call(rng) for _ in range(COUNT // 2)],
        "drawn": [drawn(rng) for _ in range(COUNT // 3)],
    }
    path = OUT / "tagger.json"
    path.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n")
    print(path.stat().st_size)


asyncio.run(main())
