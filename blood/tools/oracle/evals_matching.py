#!/usr/bin/env python3
"""Record how upstream plays scripts and matches their expectations.

usage: <python with pipecat installed> tools/oracle/evals_matching.py testdata/evals [full]

Writes `matching.json`: scripts played by upstream's driver, matcher, event stream and judge against a
scripted bot, on a virtual clock. Each case has the script, what the bot does after each input, the
judge's answers, and what came of it: the inputs, the progress, and the result with its trace.

Every time is a multiple of 1/512 s, which floats hold exactly, and no two things happen at once.
"""
import asyncio, dataclasses, hashlib, json, pathlib, random, sys, time

sys.dont_write_bytecode = True

from loguru import logger

logger.remove()

from pipecat.classifiers.base_classifier import BaseClassifier, ChoiceResult, ClassifierError, YesNoResult
from pipecat.evals import script_driver
from pipecat.evals.events import EvalEventStream
from pipecat.evals.judge import EvalJudge
from pipecat.evals.results import EvalTrace
from pipecat.evals.script import _parse_script
from pipecat.evals.script_driver import EvalScriptDriver

rng = random.Random(11)
now = 1000.0
time.monotonic = lambda: now
script_driver.SEND_AFTER_POLL_S = 1 / 512


class Loop(asyncio.SelectorEventLoop):
    """A loop whose clock jumps to the next thing that is due: the bot's doing first, then a timer."""

    def __init__(self):
        super().__init__()
        self.due = []
        real = self._selector.select

        def select(timeout=None):
            global now
            events = real(0)
            if timeout is not None and timeout <= 0:
                return events
            until = None if timeout is None else self._scheduled[0]._when
            if self.due and (until is None or self.due[0][0] <= until):
                at, action = self.due.pop(0)
                now = at
                action()
                # Let what the action woke run before anything else.
                self.call_soon(lambda: None)
            else:
                assert until is not None, "nothing left to wait for"
                now = until
            return events

        self._selector.select = select

    def time(self):
        return now


class Classifier(BaseClassifier):
    def __init__(self, answers):
        super().__init__()
        self.script, self.used = list(answers), 0

    async def _ask(self, state, questions, inputs=()):
        answer = self.script[self.used] if self.used < len(self.script) else "out of answers"
        self.used += 1
        if isinstance(answer, str):
            raise ClassifierError(answer)
        out = {}
        for n, q in questions.items():
            if not hasattr(q, "options"):
                out[n] = YesNoResult(probability=answer[0][0])
                continue
            p = {o: answer[0][j] for j, o in enumerate(q.options)}
            best = max(p, key=lambda o: p[o])
            out[n] = ChoiceResult(choice=best, probabilities=p, confidence=p[best])
        return out, None


def finish(coro):
    try:
        coro.send(None)
    except StopIteration:
        return
    raise RuntimeError("suspended")


class Client:
    """The bot's side: every input but an image sets off the bot's next doings."""

    def __init__(self, case, stream, loop):
        self.case, self.stream, self.loop, self.inputs, self.group = case, stream, loop, [], 0
        self.has_user_tts = case["speaks"]
        self.offset = 0

    def react(self):
        if self.group >= len(self.case["bot"]):
            return
        # The start of the eighth of a second we are in.
        start = int(now * 8) / 8
        for eighths, act in self.case["bot"][self.group]:
            self.offset += 1
            assert self.offset < 64
            self.loop.due.append((start + eighths / 8 + self.offset / 512, lambda act=act: self.do(act)))
        self.loop.due.sort(key=lambda d: d[0])
        self.group += 1

    def do(self, act):
        s = self.stream
        kind = act[0]
        if kind == "rtvi":
            event = s.rtvi_message_to_event(act[1])
            if event is not None:
                finish(s.append(event))
        elif kind == "heard":
            s.bot_segment_started()
        elif kind == "unheard":
            s.bot_segment_ended()
        elif kind == "transcribed":
            s.bot_segment_transcribed()
        elif kind == "opened":
            s.bot_turn_started()
        elif kind == "closed":
            finish(s.bot_turn_stopped(act[1]))
        elif kind == "left":
            s.bot_ended()
            finish(s.append({"type": "bot_ended"}))
        elif kind == "broke":
            s.harness_failed(act[1])
            finish(s.append({"type": "harness_error", "text": act[1]}))

    async def send_image(self, path):
        self.inputs.append(["image", str(path)])

    async def send_text(self, text):
        self.inputs.append(["text", text])
        self.react()

    async def say(self, text):
        self.inputs.append(["speak", text])
        self.react()

    async def say_with_pauses(self, parts):
        self.inputs.append(["parts", list(parts)])
        self.react()

    async def play(self, path):
        self.inputs.append(["play", str(path)])
        self.react()

    async def send_dtmf(self, keys):
        self.inputs.append(["keys", keys])
        self.react()


async def play(case, loop):
    scenario = _parse_script(json.loads(json.dumps(case["script"])), pathlib.Path("/s/x.yaml"))
    trace = EvalTrace()
    trace.start()
    stream = EvalEventStream(bot_audio=case["bot_audio"], trace=trace)
    classifier = Classifier(case["answers"])
    judge = EvalJudge(classifier) if case["judge"] else None
    progress = []

    async def note(p):
        progress.append(list(dataclasses.astuple(p)))

    client = Client(case, stream, loop)
    driver = EvalScriptDriver(scenario=scenario, default_timeout_ms=case["timeout"], client=client, stream=stream, judge=judge, trace=trace, progress=note)
    started = now
    client.react()
    failures = await driver.run()
    result = driver.result(failures=failures, duration_ms=int((now - started) * 1000), events_seen=stream.events_seen, debug_log=trace.lines)
    case["answers"] = case["answers"][: classifier.used]
    # What the bot would have done later is of no account.
    case["bot"] = case["bot"][: client.group]
    return {"inputs": client.inputs, "progress": progress, "result": dataclasses.asdict(result)}


WORDS = ["Hello there!", "Let me check.", "The total  is $12.50", "Four", "It's sunny in Zürich.", "one\nmoment", "Sorry, no table left", "Goodbye"]


def rtvi(kind, data=None):
    return ["rtvi", {"type": kind, **({} if data is None else {"data": data})}]


def call():
    return rng.choice([
        {"function_name": "book", "arguments": {"time": "6 pm", "people": 2}}, {"function_name": "book", "arguments": {"time": "7 pm"}},
        {"function_name": "lookup", "arguments": {}}, {"function_name": "lookup", "arguments": {"q": None, "deep": {"a": [1, True]}}}, {"tool_call_id": "x"},
    ])


def reply(audio):
    """What a bot does for one reply, some of it cut or out of place now and then."""
    t, out = rng.randint(1, 8), []

    def add(act, wait=(0, 4)):
        nonlocal t
        t += rng.randint(*wait)
        out.append([t, act])

    if rng.random() < 0.15:
        add(rtvi("bot-interrupted" if rng.random() < 0.5 else "user-started-speaking"))
    if rng.random() < 0.9:
        add(rtvi("bot-llm-started"))
    if rng.random() < 0.35:
        add(rtvi("llm-function-call-in-progress", call()))
        if rng.random() < 0.5:
            add(rtvi("llm-function-call-stopped", {**call(), "tool_call_id": "c1", "cancelled": rng.random() < 0.5, "result": rng.choice([None, "ok"])}))
    if rng.random() < 0.2:
        add(rtvi("server-message", rng.choice(["done", {"done": True, "ä": 1}, None])))
    if rng.random() < 0.3:
        entries = [{"processor": rng.choice(["LLM#0", "STT#1"]), "value": rng.choice([0, 0.25, 1.5])} for _ in range(rng.randint(0, 2))]
        add(rtvi("metrics", {rng.choice(["ttfb", "processing"]): entries, "tokens": [{"processor": "LLM#0", "total": 7}]} if rng.random() < 0.7 else {}))
    if rng.random() < 0.25:
        add(rtvi("flow-node-entered", {"node": rng.choice(["start", "book.verify"])}))
    if rng.random() < 0.3:
        raw = rng.choice(["✓ Sure thing", "○", " ○ and more", "well ✓", "", "✓ a ✓ b"])
        add(rtvi("bot-llm-marker", {"text": "✓" if "✓" in raw else "○", "kind": rng.choice(["complete", "short", "long", "silent", None]), "raw": raw, "markers": ["✓", "○", "◐"]}))
    sentences = [rng.choice(WORDS) for _ in range(rng.randint(0, 3))]
    for s in sentences:
        add(rtvi("bot-llm-text", {"text": s}))
    if audio and sentences:
        add(rtvi("bot-started-speaking"))
        if rng.random() < 0.9:
            add(["heard"])
            add(["opened"], (0, 1))
        for s in sentences:
            add(rtvi("bot-tts-text", {"text": s}))
    if rng.random() < 0.95:
        add(rtvi("bot-llm-stopped"))
    if audio and sentences:
        for i, s in enumerate(sentences):
            if i:
                add(["heard"])
            add(["unheard"])
            if rng.random() < 0.5:
                add(["transcribed"], (1, 6))
                add(["closed", s if rng.random() < 0.9 else ""])
                if i + 1 < len(sentences):
                    add(["opened"])
            else:
                add(["transcribed"], (1, 6))
        if rng.random() < 0.9:
            add(rtvi("bot-stopped-speaking"), (0, 12))
        if rng.random() < 0.8:
            add(["closed", " ".join(sentences)], (0, 20))
    if rng.random() < 0.1:
        add(["left"], (0, 12))
    if rng.random() < 0.05:
        add(["broke", "the STT is gone"], (0, 12))
    return out


def expectation(audio):
    e = {}
    kind = rng.choice(["response"] * 7 + ["function_call"] * 3 + ["llm_marker", "metrics", "flow_node", "server_message", "bot_started_speaking", "llm_started", "function_call_stopped", "response", "user_transcription"])
    e["event"] = kind
    if rng.random() < 0.4:
        e["within_ms"] = 125 * rng.choice([2, 8, 40, 120, 160])
    if kind != "llm_marker" and rng.random() < 0.12:
        e["absent"] = True
        return e
    if rng.random() < 0.2:
        e["check_from"] = "turn_start"
    if kind in ("response", "server_message", "flow_node"):
        r = rng.random()
        if r < 0.3:
            e["text_contains"] = rng.choice(["total is", "Four", "sunny in  Zürich", "check", "done", "book"])
        if rng.random() < 0.15:
            e["text_excludes"] = rng.choice(["Sorry", "no table", "Goodbye"])
        if rng.random() < 0.2:
            e["text_matches"] = rng.choice([r"\bcheck\b", ["(?i)HELLO", r"\d"], r"^book[.]", "."])
        if kind == "response" and rng.random() < 0.6:
            e["eval"] = rng.choice(["answers the question", "greets"])
            if rng.random() < 0.2:
                e["allow_continue"] = rng.random() < 0.5
    elif kind in ("function_call", "function_call_stopped"):
        if rng.random() < 0.3:
            e["calls"] = [{"name": "book"}, {"name": "lookup", **({"args": {"q": None}} if rng.random() < 0.5 else {})}]
        elif rng.random() < 0.8:
            e["name"] = rng.choice(["book", "book", "lookup", "cancel"])
            if rng.random() < 0.5:
                e["args"] = rng.choice([{"time": "6 pm"}, {"time": "7 pm", "people": 2}, {}, {"cancelled": True}])
        if kind == "function_call" and rng.random() < 0.3:
            e["eval"] = "books a sensible time"
    elif kind == "llm_marker":
        if rng.random() < 0.6:
            e["marker"] = rng.choice(["complete", "short", "long", "incomplete", "silent"])
        for key, values in (("marker_first", [True, False]), ("markers", [0, 1, 2]), ("text_after", [True, False])):
            if rng.random() < 0.4:
                e[key] = rng.choice(values)
    elif kind == "metrics":
        if rng.random() < 0.6:
            e["metric"] = rng.choice(["ttfb", "processing", "tokens"])
        if rng.random() < 0.4:
            e["processor"] = rng.choice(["LLM", "STT"])
    return e


def likely(audio, group):
    """An expectation that something of the bot's will meet."""
    said = [a[1]["data"]["text"] for _, a in group if a[0] == "rtvi" and a[1]["type"] == "bot-llm-text"]
    seen = [a[1] for _, a in group if a[0] == "rtvi"]
    e = {}
    message = rng.choice(seen) if seen else {"type": ""}
    data = message.get("data") or {}
    kind = message["type"]
    if kind == "llm-function-call-in-progress" and data.get("function_name"):
        e = {"event": "function_call", "name": data["function_name"]}
        if rng.random() < 0.5:
            e["args"] = dict(list(data["arguments"].items())[:1])
        if rng.random() < 0.4:
            e["eval"] = "books a sensible time"
    elif kind == "bot-llm-marker":
        e = {"event": "llm_marker", "text_after": rng.random() < 0.7}
        if data["kind"]:
            e["marker"] = data["kind"]
    elif kind == "metrics" and data:
        e = {"event": "metrics", "metric": rng.choice(list(data))}
    elif kind == "flow-node-entered":
        e = {"event": "flow_node", "text_matches": "^" + data["node"][:3]}
    elif kind == "server-message":
        e = {"event": "server_message"}
    elif kind in ("bot-llm-started", "bot-stopped-speaking"):
        e = {"event": {"bot-llm-started": "llm_started"}.get(kind, "bot_stopped_speaking")}
    if not e and said:
        e = {"event": "response"}
        r = rng.random()
        if r < 0.5:
            e["text_contains"] = rng.choice(said)[:12]
        if r > 0.3:
            e["eval"] = "answers the question"
        if rng.random() < 0.2:
            e["text_matches"] = [r"\w{2}"]
    if not e:
        return expectation(audio)
    if rng.random() < 0.3:
        e["check_from"] = "turn_start"
    e["within_ms"] = 125 * rng.choice([80, 160, 240])
    return e


def turn(audio, speaks, bot, state):
    t = {}
    r = rng.random()
    if r < 0.62:
        t["user"] = rng.choice(["What's the total?", "Hi", "Book a table \"now\""])
        if speaks and rng.random() < 0.2:
            t["user"] = ["Well", {"pause_ms": 500}, "go on"]
    elif r < 0.75:
        t["dtmf"] = rng.choice(["12#", 5])
    if t and rng.random() < 0.3:
        t["send_after"] = {"delay_ms": 125 * rng.randint(1, 12), **({"event": rng.choice(["bot_started_speaking", "llm_started", "function_call", "vad_user_started_speaking"])} if rng.random() < 0.8 else {})}
    if t:
        state["group"] += 1
    group = bot[state["group"]] if state["group"] < len(bot) else []
    t["expect"] = [likely(audio, group) if rng.random() < 0.8 else expectation(audio) for _ in range(rng.randint(1, 3))]
    return t


def make():
    audio = rng.random() < 0.6
    speaks = rng.random() < 0.4
    n = rng.randint(1, 4)
    bot, state = [reply(audio) for _ in range(rng.randint(n, n + 1))], {"group": 0}
    turns = [turn(audio, speaks, bot, state) for _ in range(n)]
    script = {"name": "case", "turns": turns}
    if rng.random() < 0.5:
        script["stop_on_failure"] = False
    if speaks:
        script["user"] = {"modality": "audio", "speech": {"service": "cartesia", "voice": "v"}}
    if audio:
        script["bot"] = {"modality": "audio"}
    answers = []
    for _ in range(20):
        lead = rng.choice([0, 0, 0, 1, 1, 2])
        shares = [0.1, 0.05, 0.12]
        shares[lead] = 0.8
        answers.append("it timed out" if rng.random() < 0.06 else [shares])
    return {
        "script": script, "bot": bot, "bot_audio": audio, "speaks": speaks,
        "judge": rng.random() < 0.95, "timeout": 125 * rng.choice([40, 120]), "answers": answers,
    }


full = len(sys.argv) > 2
out, kinds, refused = [], {}, 0
# What the first 55 don't have, each of which adds the next case that does.
rare = [] if full else ["judge said no ", "judge_no_verdict"]
while len(out) < (800 if full else 55) or rare:
    case = make()
    if sum(len(b) for b in case["bot"]) >= 60:
        continue
    loop = Loop()
    asyncio.set_event_loop(loop)
    now = 1000.0
    try:
        case["want"] = loop.run_until_complete(play(case, loop))
    except ValueError as e:
        refused += 1
        if refused < 5:
            print("refused:", e, file=sys.stderr)
        continue
    finally:
        loop.close()
    if len(out) >= 55 and not full:
        found = [r for r in rare if r in json.dumps(case["want"])]
        if not found:
            continue
        rare = [r for r in rare if r not in found]
    result = case["want"]["result"]
    for f in result["failures"]:
        kinds[f["kind"]] = kinds.get(f["kind"], 0) + 1
    kinds["passed turns"] = kinds.get("passed turns", 0) + sum(t["status"] == "passed" for t in result["turns"])
    if not full:
        # The trace and the events are long: of most cases only a hash is kept.
        if len(out) >= 6:
            for key in ("debug_log", "events_seen", "bot_metrics"):
                result[key] = hashlib.sha256(json.dumps(result[key], ensure_ascii=False).encode()).hexdigest()[:16]
            case["want"]["progress"] = len(case["want"]["progress"])
        # These only repeat the turns'.
        del result["failures"]
    out.append(case)
print(len(out), "cases,", refused, "refused;", kinds)
text = "[\n" + ",\n".join(json.dumps(c, ensure_ascii=False, separators=(",", ":")) for c in out) + "\n]\n"
(pathlib.Path(sys.argv[1]) / "matching.json").write_text(text, encoding="utf-8")
