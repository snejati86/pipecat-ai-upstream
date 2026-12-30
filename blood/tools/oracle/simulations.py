#!/usr/bin/env python3
"""Record what upstream's simulations do.

usage: <python with pipecat installed> tools/oracle/simulations.py <pipecat checkout> testdata/simulations

Writes `scenarios.json` (what the parser makes of simulations and rubrics, and their summaries), `runs.json` (what
`EvalSimulationDriver` makes of scripted conversations, on a virtual clock: those of upstream's own tests and random
ones), `judge.json` (what `EvalJudge.evaluate_run` asks and decides over a scripted classifier and explainer), and
`wire.json` (the messages `EvalSimulationSession` sends a bot, and its results, with a scripted persona).
"""
import asyncio, copy, json, pathlib, random, selectors, sys, time, types, warnings

sys.dont_write_bytecode = True
warnings.simplefilter("ignore")

from loguru import logger

logger.remove()

from pipecat.classifiers.base_classifier import BaseClassifier, ChoiceResult, ClassifierError, YesNoResult
from pipecat.evals import client as client_module
from pipecat.evals import simulation_driver as driver_module
from pipecat.evals.events import EvalEventStream
from pipecat.evals.judge import EvalJudge, JudgeVerdict, RunVerdicts
from pipecat.evals.persona import END_CALL_SCHEMA, EvalPersona
from pipecat.evals.results import EvalTrace
from pipecat.evals.session import EvalSessionParams
from pipecat.evals.simulation import EvalRubric, _parse_simulation, describe_simulation
from pipecat.evals.simulation_session import EvalSimulationSession

RNG = random.Random(20)

# Scenarios

MINIMAL = {
    "name": "capital_curious", "persona": "A curious traveler.", "goal": "Learn the capital of Germany.",
    "simulator": {"service": "openai", "model": "gpt-4o-mini"}, "success": "the bot said the capital of Germany is Berlin",
}

METRICS = [
    [{"name": "politeness", "criterion": "stayed courteous"}, {"name": "accuracy", "criterion": "no invented facts", "min_score": 0.8}],
    [{"measure": "latency", "max_value": 2}, {"name": "quick", "measure": "turns", "min_value": 1, "max_value": 6}],
    [{"measure": "mood", "max_value": 1}], [{"measure": "turns"}], [{"measure": "turns", "max_value": 3, "min_score": 1}],
    [{"name": "both", "criterion": "x", "measure": "turns", "max_value": 3}],
    [{"name": "a", "criterion": "x", "min_score": 2}], [{"name": "a", "criterion": "x"}, {"name": "a", "criterion": "y"}],
    [{"measure": "function_calls", "calls": ["book_table", {"name": "send_confirmation", "args": {"channel": "sms"}}]},
     {"name": "hands_off", "measure": "function_calls", "calls": []}],
    [{"measure": "function_calls"}], [{"measure": "function_calls", "calls": ["book_table"], "max_value": 1}],
    [{"measure": "function_calls", "calls": [{"args": {"a": 1}}]}], [{"measure": "turns", "max_value": 3, "calls": []}],
    [{"name": "politeness"}], [{"criterion": "x"}], ["x"], "x", {"a": 1}, [], None, 5,
    [{"measure": "turns", "min_value": 5, "max_value": 2}], [{"measure": "turns", "min_value": True}], [{"measure": "turns", "max_value": "3"}],
    [{"measure": "words", "max_value": -1}], [{"name": " a ", "criterion": " b "}], [{"name": "", "criterion": "b"}], [{"name": "a", "criterion": ""}],
    [{"name": "a", "criterion": "b", "min_score": "1"}], [{"name": "a", "criterion": "b", "min_score": 0}], [{"name": "a", "criterion": "b", "min_score": True}],
    [{"name": "a", "criterion": 5}], [{"measure": "duration", "min_value": 0.5}], [{"measure": "function_calls", "calls": "x"}],
    [{"measure": "function_calls", "calls": [{"name": "x", "args": 5}]}], [{"measure": "function_calls", "calls": [""]}],
    [{"measure": "function_calls", "calls": [{"name": "x", "args": None}]}], [{"measure": 5, "max_value": 1}], [{"name": 7, "measure": "turns", "max_value": 1}],
]

VALUES = {
    "name": ["", " x ", 5, None], "persona": ["", " \n", ["a"]], "goal": ["", None, " g "], "success": ["", 0, " s "],
    "simulator": [None, {}, [], "x", ["a"], {"model": "m"}, {"service": "OpenAI"}, {"service": "ollama"}, {"factory": "a.b"}, {"service": "groq", "model": "z"}, {"model": None}],
    "metrics": METRICS,
    "user": [None, {}, "text", {"modality": "text"}, {"modality": "audio"}, {"modality": "audio", "speech": {"service": "kokoro", "voice": "af_heart"}},
             {"modality": "Audio"}, {"modality": "video"}, {"speech": {"service": "kokoro"}}, {"modality": "text", "speech": {}}, {"modality": "audio", "speech": "x"}, {"modality": 5}],
    "judge": [None, {}, "x", {"modality": "text"}, {"modality": "audio", "transcription": {"service": "moonshine"}}, {"modality": "audio"}, {"modality": "x"},
              {"eval": {"service": "ollama", "model": "m"}}, {"eval": {"model": "m", "extra": {"a": 1}}}, {"eval": 5}, {"eval": {}}, {"eval": {"factory": "a.b"}},
              {"modality": "audio", "transcription": 5}, {"eval": {"service": "openai"}}, {"service": "ollama"}],
    "client_functions": [None, {}, {"where": {"result": {"city": "Oslo"}}}, {"where": {"result": 5, "delay_ms": 20}}, {"where": {}}, {"where": {"result": 1, "delay_ms": -1}},
                         {"where": 5}, [], "x", {"where": {"result": 1, "delay_ms": 1.5}}, {"where": {"result": None}}, {"a": {"result": 1}, "b": {"result": 2}}, {"": {"result": 1}}],
    "max_turns": [0, 5, -1, "5", True, 2.0, None, 1.5], "max_duration_s": [-1, 42, 0, 1.5, "3", True, None, 1e9],
    "max_silence_s": [-1, 42, 0.25, "3", None], "runs": [0, 3, None, "x"], "trigger_disconnect": [True, False, "yes", None, 1],
}


def describe_metric(m):
    return [m.name, m.criterion, m.min_score, m.measure, m.min_value, m.max_value, None if m.calls is None else [[c.name, c.args] for c in m.calls]]


def attempt(make):
    try:
        return make()
    except ValueError as e:
        return {"error": str(e)}
    except Exception as e:
        return None


def parsed(data):
    s = _parse_simulation(copy.deepcopy(data), "t.yaml")
    try:
        plain, color = describe_simulation(s), describe_simulation(s, color=True) if len(data) == 5 else None
    except Exception:
        plain = color = None
    return {
        "name": s.name, "persona": s.persona, "goal": s.goal, "success": s.success, "simulator": s.simulator, "metrics": [describe_metric(m) for m in s.metrics],
        "judge": s.judge, "bot_audio": s.bot_audio, "transcriber": s.transcriber, "user_audio": s.user_audio, "user_speech": s.user_speech,
        "client_functions": [[n, f.result, f.delay_ms] for n, f in s.client_functions.items()], "max_turns": s.max_turns, "max_duration_s": s.max_duration_s,
        "max_silence_s": s.max_silence_s, "runs": s.runs, "trigger_disconnect": s.trigger_disconnect, "plain": plain, "color": color,
    }


def rubric(data):
    r = EvalRubric.from_dict(copy.deepcopy(data), source="r.yaml")
    return {"name": r.name, "success": r.success, "metrics": [describe_metric(m) for m in r.metrics], "judge": r.judge}


def scenarios():
    datas = [MINIMAL] + [{k: v for k, v in MINIMAL.items() if k != key} for key in MINIMAL]
    for key, values in VALUES.items():
        datas += [{**MINIMAL, key: v} for v in values]
    for _ in range(40):
        d = dict(MINIMAL)
        for key in RNG.sample(list(VALUES), 3):
            d[key] = RNG.choice(VALUES[key])
        datas.append(d)
    rubrics = [{"name": "r", "success": "done"}, {"success": "done"}, {"name": "r"}, {"name": "r", "success": "done", "persona": "x"}]
    rubrics += [{"name": "r", "success": "done", "metrics": m} for m in METRICS] + [{"name": "r", "success": "s", "judge": j} for j in VALUES["judge"]]
    out = {"simulations": [], "rubrics": []}
    for kind, items, make in (("simulations", datas, parsed), ("rubrics", rubrics, rubric)):
        for data in items:
            got = attempt(lambda: make(data))
            if got is not None:
                out[kind].append({"data": data, "want": got})
    return out


# A clock that jumps to whatever is next

class Jumping(selectors.DefaultSelector):
    loop = None

    def select(self, timeout=None):
        if timeout:
            self.loop.now += timeout
        return super().select(0)


class VirtualLoop(asyncio.SelectorEventLoop):
    def __init__(self):
        selector = Jumping()
        selector.loop = self
        self.now = 1000.0
        super().__init__(selector)
        self._clock_resolution = 1e-9

    def time(self):
        return self.now


def virtually(make):
    loop, real = VirtualLoop(), time.monotonic
    time.monotonic = lambda: loop.now
    try:
        return loop.run_until_complete(make())
    finally:
        time.monotonic = real
        loop.close()


async def settle():
    for _ in range(12):
        await asyncio.sleep(0)


# Runs

class Judge:
    """Answers from a script, as the fake of upstream's tests."""

    def __init__(self, script):
        self.script, self.lines, self.asked = script, [], None

    async def close(self):
        pass

    def add_user_message(self, text):
        self.lines.append(["user", text])

    def add_assistant_message(self, text):
        self.lines.append(["assistant", text])

    def add_tool_call(self, text):
        self.lines.append(["tool", text])

    async def evaluate_run(self, criteria, success):
        self.asked = {"lines": self.lines, "criteria": [[k, v] for k, v in criteria.items()], "success": success}
        n = sum(1 for role, _ in self.lines if role == "assistant")
        # A bot turn is one message here, as the driver joins them.
        verdict = lambda v, about: JudgeVerdict(verdict=v, reason=f"because {about}", raw_response="", confidence=0.75, probabilities={"yes": 0.75, "no": 0.25})
        script = self.script["turns"]
        turns = {k: [verdict((script[i] if i < len(script) else {}).get(k, "yes"), c) for i in range(n)] for k, c in criteria.items()}
        return RunVerdicts(goal=verdict(self.script["goal"], success), turns=turns)


class LLM:
    def __init__(self):
        self.handlers = {}

    def register_function(self, name, handler, **kwargs):
        self.handlers[name] = handler


async def drive(run):
    scenario = _parse_simulation(copy.deepcopy(run["scenario"]), "t.yaml")
    trace = EvalTrace()
    stream = EvalEventStream(bot_audio=scenario.bot_audio, trace=trace)
    trace.start()
    llm, held, progress = LLM(), [], []
    state = {"hung_up": None, "cut_off": False}
    began = time.monotonic()

    async def hang_up():
        if state["hung_up"] is None:
            state["hung_up"] = round(time.monotonic() - began, 3)

    async def cut_off():
        state["cut_off"] = stream.persona_asked_at is not None

    async def report(event):
        held.append(event)

    async def on_progress(p):
        progress.append([p.status, p.text, p.turn] if hasattr(p, "text") else [p.status, "", p.turn])

    judge = Judge(run["judge"]) if run["judge"] else None
    fake = types.SimpleNamespace(hang_up=hang_up, cut_off_persona=cut_off, report_end_call=report)
    driver = driver_module.EvalSimulationDriver(
        simulation=scenario, persona=EvalPersona(scenario.persona, scenario.goal, llm), client=fake, stream=stream, judge=judge, trace=trace, progress=on_progress
    )

    async def play():
        for op in run["ops"]:
            await asyncio.sleep(began + op[0] - time.monotonic())
            kind = op[1]
            if kind == "bot":
                event = stream.rtvi_message_to_event({"label": "rtvi-ai", "type": op[2], "data": op[3]})
                if event is not None:
                    await stream.append(event)
            elif kind == "event":
                await stream.append(dict(op[2]))
            elif kind == "claim":
                async def reply(result, *, properties=None):
                    pass
                await llm.handlers["end_call"](types.SimpleNamespace(arguments=op[2], result_callback=reply))
            elif kind == "release":
                if held:
                    await stream.append(held.pop(0))
            elif kind == "harness":
                stream.harness_failed(op[2])
                await stream.append({"type": "harness_error", "text": op[2]})
            elif kind == "ended":
                stream.bot_ended()
                await stream.append({"type": "bot_ended"})
            elif kind == "turn_stopped":
                await stream.bot_turn_stopped(op[2])
            else:
                if kind == "persona_answered":
                    # As the relay does with every frame of the persona's.
                    stream.touch()
                getattr(stream, kind)()
            await settle()

    task = asyncio.create_task(play())
    failures = await driver.run()
    ended = time.monotonic()
    task.cancel()
    r = driver.result(failures=failures, duration_ms=int(round((ended - began) * 1000)), events_seen=stream.events_seen, debug_log=trace.lines)
    return {
        "hung_up": state["hung_up"], "cut_off": state["cut_off"], "progress": progress, "judged": judge.asked if judge else None, "result": result_of(r),
        "failures": [[f.event_name, f.kind, f.reason, f.turn_index] for f in failures],
    }


def result_of(r):
    probabilities = lambda p: [[k, v] for k, v in p.items()]
    return {
        "succeeded": r.succeeded, "passed": r.passed, "failure": r.failure, "reason": r.reason, "error": r.error, "turns": r.turns, "ended_by": r.ended_by,
        "end_call": r.end_call, "duration_ms": r.duration_ms, "messages": r.messages, "conversation": r.conversation, "events_seen": r.events_seen,
        "debug_log": r.debug_log, "confidence": r.confidence, "probabilities": probabilities(r.probabilities), "failure_kind": r.failure_kind, "bot_metrics": r.bot_metrics,
        "metrics": [
            [m.name, m.score, m.passed, m.reason, m.min_score, m.value, m.failure_kind, m.criterion, [[v.verdict, v.reason] for v in m.verdicts]] for m in r.metrics
        ],
    }


BASE = {
    "name": "capital", "persona": "A traveler.", "goal": "Learn the capital of Germany.", "simulator": {"service": "openai"},
    "success": "the bot said Berlin", "max_turns": 10, "max_duration_s": 5.0,
}
AUDIO = {"user": {"modality": "audio", "speech": {"service": "kokoro"}}, "judge": {"modality": "audio", "transcription": {"service": "moonshine"}}}
JUDGED = {"goal": "yes", "turns": []}


def said(text):
    return ["event", {"type": "llm_response", "text": text}]


def heard(text):
    return ["event", {"type": "response", "text": text}]


def turn(text):
    return ["event", {"type": "persona_turn", "text": text}]


def called(name, args):
    return ["event", {"type": "function_call", "name": name, "args": args}]


def ends(success=True, reason="done"):
    return [["claim", {"success": success, "reason": reason}], ["release"]]


def bot(type, data=None):
    return ["bot", type, data]


def says(text, cut=()):
    return [bot("bot-llm-started"), bot("bot-started-speaking"), ["bot_turn_started"], *[bot(c) for c in cut], bot("bot-stopped-speaking"), ["turn_stopped", text]]


CUT = ("user-started-speaking", "bot-interrupted")


def script(*steps):
    """Operations at 50 ms from each other, a number being a longer pause."""
    at, ops = 0.05, []
    for s in steps:
        if isinstance(s, (int, float)):
            at = round(at + s, 3)
        else:
            ops.append([at, *s])
            at = round(at + 0.05, 3)
    return ops


def named_runs():
    calls = lambda *c, **k: {"measure": "function_calls", "calls": list(c), **k}
    yield "end_call ends the run", BASE, JUDGED, script(said("Hi, how can I help?"), turn("What's the capital of Germany?"), said("Berlin."), *ends(True, "got it"))
    yield "a metric below its min_score", {**BASE, "metrics": [{"name": "polite", "criterion": "is polite", "min_score": 0.8}, {"name": "brief", "criterion": "is brief"}]}, \
        {"goal": "yes", "turns": [{"polite": "no"}, {"brief": "no"}]}, script(said("What?"), turn("Hello?"), said("Berlin."), *ends())
    yield "measures", {**BASE, "metrics": [{"measure": "turns", "max_value": 1}, {"measure": "duration", "max_value": 60}, {"measure": "words", "max_value": 2},
        {"measure": "latency", "max_value": 0.01}, {"name": "slow", "measure": "latency", "min_value": 0.01, "max_value": 9}]}, JUDGED, \
        script(said("Hi there."), turn("One."), 0.2, bot("bot-llm-started"), bot("bot-llm-text", {"text": "Berlin it "}), bot("bot-llm-text", {"text": "is, of course."}), bot("bot-llm-stopped"), turn("Two."), said("Ok."), *ends())
    yield "a measurement without a value", {**BASE, "metrics": [{"measure": "latency", "max_value": 2}, {"measure": "words", "max_value": 2}]}, JUDGED, script(turn("Hello?"), *ends(False, "nobody"), 15.0)
    yield "a measured zero", {**BASE, "metrics": [{"measure": "turns", "max_value": 0}]}, JUDGED, script(said("Bye."), *ends())
    yield "words in Chinese", {**BASE, "metrics": [{"measure": "words", "max_value": 4}]}, JUDGED, script(said("柏林是首都。"), *ends())
    booked = [called("book", {"time": "7pm", "party": 2}), called("notify", {}), said("Booked."), *ends()]
    for wanted in (["book", "notify"], [{"name": "book", "args": {"time": "7pm"}}, "notify"], [{"name": "book", "args": {"time": "8pm"}}, "notify"], ["book"], [], ["book", "notify", "pay"]):
        yield f"calls {wanted}", {**BASE, "metrics": [calls(*wanted)]}, JUDGED, script(turn("Seven for two."), *booked)
    yield "no call was wanted or made", {**BASE, "metrics": [calls()]}, JUDGED, script(said("Hi."), *ends())
    yield "a cancelled call", {**BASE, "metrics": [calls("book")]}, JUDGED, script(turn("Seven."), called("book", {"n": 1}), called("book", {"n": 2}),
        bot("llm-function-call-stopped", {"function_name": "book", "tool_call_id": "c2", "cancelled": True}), bot("llm-function-call-stopped", {"function_name": "book", "tool_call_id": "c1", "cancelled": False, "result": {"ok": True}}), said("Done."), *ends())
    yield "segments join into turns", {**BASE, "metrics": [{"name": "polite", "criterion": "is polite"}]}, JUDGED, script(said("Hello."), said("How can I help?"), turn("Book it."), said("One moment."), called("book", {}), said("Done."), turn("Thanks."), said("Bye."), *ends())
    yield "the turn cap", {**BASE, "max_turns": 2}, JUDGED, script(said("a"), turn("1"), said("b"), turn("2"), said("c"))
    yield "the bot hangs up", BASE, JUDGED, script(said("Bye."), ["ended"])
    yield "last words before hanging up", {**BASE, **AUDIO}, JUDGED, script(heard("Hello."), turn("Hi."), ["bot_turn_started"], ["bot_segment_started"], ["bot_segment_ended"], ["ended"], 0.3, ["bot_segment_transcribed"], ["turn_stopped", "Goodbye then."])
    yield "last words that never come", {**BASE, **AUDIO}, JUDGED, script(heard("Hello."), turn("Hi."), ["bot_turn_started"], ["ended"])
    yield "the clock", {**BASE, "max_duration_s": 0.5}, JUDGED, script(said("Hi."))
    yield "only persona turns count", {**BASE, "max_turns": 1}, JUDGED, script(said("a"), said("b"), said("c"), turn("d"))
    yield "no judge", {**BASE, "metrics": [{"measure": "turns", "max_value": 5}, {"name": "x", "criterion": "y"}]}, None, script(said("a"), *ends())
    yield "the reply to the last line", BASE, JUDGED, script(said("Is that all correct?"), turn("Yes, all correct."), *ends(), 0.1, said("Great, you're all set."))
    for cap in (10, 1):
        yield f"a hang-up while the last line is spoken, {cap}", {**BASE, **AUDIO, "max_turns": cap}, JUDGED, script(heard("Anything else?"), ends()[0], 0.1, turn("No, goodbye!"), ends()[1], 0.1, heard("Goodbye!"))
    yield "the wait counts from the line's end", {**BASE, "max_duration_s": 90}, JUDGED, script(said("All correct?"), bot("user-started-speaking"), turn("Yes, thanks, goodbye."), *ends(), 16.0, bot("user-stopped-speaking"), 14.0, said("Goodbye!"))
    yield "a long closing reply", {**BASE, "max_duration_s": 90}, JUDGED, script(said("All correct?"), turn("Yes, goodbye."), *ends(), bot("bot-started-speaking"), 17.0, bot("bot-stopped-speaking"), 12.0, said("Safe travels!"))
    yield "no closing reply", {**BASE, "max_duration_s": 90, "max_silence_s": 60}, JUDGED, script(said("All correct?"), turn("Yes, bye."), *ends())
    yield "a hang-up on the bot's line", BASE, JUDGED, script(said("Hello?"), turn("Wrong number."), said("No problem, goodbye."), *ends(False, "wrong number"))
    yield "a line cut short is judged", {**BASE, **AUDIO}, JUDGED, script(turn("Open late on Fridays?"), *says("Yes, on Fridays we're open a bit later, from", CUT), bot("user-stopped-speaking"), *says("Sorry, I missed that."), *ends())
    yield "a line talked over is judged", {**BASE, **AUDIO}, JUDGED, script(turn("What are your hours?"), *says("We're open Monday to Friday, nine to", CUT), turn("Just the weekend."), bot("user-stopped-speaking"), *says("Ten to four."), *ends())
    yield "a reply cut before it was spoken", {**BASE, **AUDIO}, JUDGED, script(turn("Hours?"), bot("bot-llm-started"), bot("bot-llm-text", {"text": "We're open"}), *[bot(c) for c in CUT], bot("bot-llm-stopped"), bot("user-stopped-speaking"), *says("Sorry?"), *ends())
    yield "a closing reply starts over", {**BASE, **AUDIO}, JUDGED, script(*says("Your table is booked."), turn("Great, bye!"), *ends(), 0.1, *says("You're welcome! Your table for four is", CUT), bot("user-stopped-speaking"), 0.1, *says("See you Friday!"))
    yield "a lull", {**BASE, "max_silence_s": 0.5}, JUDGED, script(said("Hi."))
    yield "a lull with a turn unanswered", {**BASE, "max_silence_s": 0.5, "metrics": [{"measure": "latency", "max_value": 0.3}, {"name": "l2", "measure": "latency", "max_value": 9}]}, JUDGED, script(turn("Hi."), said("Hm?"), turn("Hello?"))
    yield "activity keeps a lull away", {**BASE, "max_silence_s": 0.4}, JUDGED, script(turn("Hi."), bot("bot-llm-started"), *[x for i in range(8) for x in (0.2, bot("bot-llm-text", {"text": f"{i} "}))], bot("bot-llm-stopped"), *ends())
    yield "waiting on the persona is not silence", {**BASE, "max_silence_s": 0.3, "max_duration_s": 9}, JUDGED, script(said("Hi."), ["persona_asked"], 1.5, ["persona_answered"], turn("Hello."), said("Yes?"), *ends())
    yield "a persona reply that never comes", {**BASE, "max_duration_s": 90}, JUDGED, script(said("Hi."), ["persona_asked"])
    yield "the clock while the persona owes a reply", {**BASE, "max_duration_s": 2}, JUDGED, script(said("Hi."), ["persona_asked"])
    yield "a harness error", BASE, JUDGED, script(said("Hi."), ["harness", "OLLamaLLMService error: 401"])
    yield "no verdict on the goal", BASE, {"goal": "none", "turns": []}, script(said("Hi."), *ends())
    yield "the goal missed", BASE, {"goal": "no", "turns": []}, script(said("Hi."), *ends())
    for i, turns in enumerate([[{"polite": "no"}], [{"polite": "none"}], []]):
        yield f"metric kinds {i}", {**BASE, "metrics": [{"name": "polite", "criterion": "is polite", "min_score": 1}]}, {"goal": "yes", "turns": turns}, script(said("Hi."), *ends())
    yield "nothing for a metric to judge", {**BASE, "metrics": [{"name": "polite", "criterion": "is polite", "min_score": 1}]}, JUDGED, script(turn("Hello?"), ["ended"])
    everything = [
        ("bot-output", {"output_type": "backchannel", "spoken_status": "completed", "text": "mm", "spoken_progress": {"accumulated_text": "mhm"}}), ("bot-output", {"output_type": "backchannel", "spoken_status": "started", "text": "mm"}),
        ("bot-output", {"output_type": "backchannel", "spoken_status": "completed", "text": "uh"}), ("user-input", {"input_type": "backchannel", "text": "yeah"}), ("user-input", {"input_type": "transcription", "text": "hm", "final": False}),
        ("user-input", {"input_type": "transcription", "text": "Hello.", "final": True}), ("metrics", {"ttfb": [{"value": 0.2}], "processing": []}), ("metrics", None), ("server-message", {"b": 1, "a": "é"}), ("server-message", "plain"), ("server-message", None),
        ("flow-node-entered", {"node": "greet", "flow": "f"}), ("llm-function-call-in-progress", {"function_name": "f", "tool_call_id": "1", "arguments": {"x": 1}}), ("llm-function-call-in-progress", {}), ("llm-function-call-stopped", {"function_name": "f", "tool_call_id": "1"}),
        ("bot-tts-text", {"text": "Hi"}), ("vad-user-started-speaking", None), ("vad-user-stopped-speaking", None), ("user-stopped-speaking", None), ("bot-llm-stopped", None), ("unknown", {"a": 1}), ("bot-transcription", {"text": "x"}),
    ]
    yield "every message, text", {**BASE, "max_duration_s": 9}, JUDGED, script(*[bot(*e) for e in everything], *ends())
    yield "every message, audio", {**BASE, **AUDIO, "max_duration_s": 9}, JUDGED, script(*[bot(*e) for e in everything], *ends())


WORDS = ["Berlin", "it's", "seven", "o'clock", "\"yes\"", "né?", "ok", "table", "7pm.", "你好"]


def words():
    return " ".join(RNG.choice(WORDS) for _ in range(RNG.randint(0, 5)))


def random_run():
    audio = RNG.random() < 0.4
    scenario = {**BASE, **(AUDIO if audio else {}), "max_turns": RNG.randint(1, 6), "max_duration_s": RNG.choice([3.0, 8.0, 40.0]), "max_silence_s": RNG.choice([0.7, 2.5, 30])}
    pool = [{"name": "polite", "criterion": "is polite", "min_score": RNG.choice([None, 0.5, 1])}, {"measure": "turns", "max_value": 2}, {"measure": "latency", "max_value": 0.4}, {"measure": "words", "max_value": 4},
            {"measure": "duration", "min_value": 0.5}, {"measure": "function_calls", "calls": RNG.choice([["f"], [], [{"name": "f", "args": {"x": 1}}, "g"]])}]
    scenario["metrics"] = [{k: v for k, v in m.items() if v is not None} for m in RNG.sample(pool, RNG.randint(0, 4))]
    ops, at, claimed = [], 0.0, 0
    for _ in range(RNG.randint(3, 25)):
        # Odd milliseconds, so that nothing falls on the instant a wait ends.
        at = round(at + RNG.choice([RNG.randint(1, 300), RNG.randint(1, 300), RNG.randint(300, 3000)]) / 1000, 3)
        op = RNG.choice([
            lambda: heard(words()) if audio else said(words()), lambda: turn(words() or "Hm."), lambda: turn("Yes."), lambda: called(RNG.choice("fg"), {"x": RNG.randint(1, 2)}),
            lambda: bot("llm-function-call-stopped", {"function_name": RNG.choice("fg"), "tool_call_id": "c", "cancelled": RNG.random() < 0.5}),
            lambda: bot("bot-llm-started"), lambda: bot("bot-llm-text", {"text": words()}), lambda: bot("bot-llm-stopped"), lambda: bot("bot-started-speaking"), lambda: bot("bot-stopped-speaking"),
            lambda: bot("user-started-speaking"), lambda: bot("user-stopped-speaking"), lambda: bot("bot-interrupted"), lambda: ["persona_asked"], lambda: ["persona_answered"],
            lambda: ["bot_turn_started"], lambda: ["turn_stopped", words()], lambda: ["bot_segment_started"], lambda: ["bot_segment_ended"], lambda: ["bot_segment_transcribed"], lambda: ["claim", {"success": RNG.random() < 0.5, "reason": words()}],
            lambda: ["touch"], lambda: ["ended"] if RNG.random() < 0.3 else ["touch"], lambda: ["harness", "boom"] if RNG.random() < 0.2 else ["touch"],
        ])()
        if op[0] == "claim":
            claimed += 1
            if claimed > 1:
                continue
        ops.append([at, *op])
        if op[0] == "claim":
            at = round(at + RNG.randint(1, 200) / 1000, 3)
            ops.append([at, "release"])
    turns = [{"polite": RNG.choice(["yes", "no", "none"])} for _ in range(6)]
    return scenario, {"goal": RNG.choice(["yes", "yes", "no", "none"]), "turns": turns}, ops


def runs():
    todo = [dict(name=n, scenario=s, judge=j, ops=o) for n, s, j, o in named_runs()]
    for i in range(75):
        s, j, o = random_run()
        todo.append(dict(name=f"random {i}", scenario=s, judge=j, ops=o))
    for run in todo:
        run["want"] = virtually(lambda: drive(run))
        if run["name"].startswith("random"):
            # Most of the file otherwise. The conversation and the log tell the same.
            del run["want"]["result"]["events_seen"], run["want"]["result"]["messages"]
    return todo


# The judge

class Classifier(BaseClassifier):
    """Answers from `answers`: the goal's probability under "", and each turn's distributions under its reply."""

    def __init__(self, case):
        super().__init__()
        self.case, self.asked, self.fails = case, [], dict(case["fails"])

    async def _ask(self, state, questions, inputs=()):
        reply = state.get("latest_bot_reply", "")
        described = [[n, q.instructions, None if not hasattr(q, "options") else [[k, v] for k, v in q.options.items()]] for n, q in questions.items()]
        self.asked.append({"state": copy.deepcopy(state), "questions": described})
        if self.fails.get(reply, 0) > 0:
            self.fails[reply] -= 1
            raise ClassifierError(self.case["error"])
        if not reply:
            if self.case.get("wrong"):
                return {"answer": self.picked([0.9, 0.1, 0.0])}, None
            return {"answer": YesNoResult(probability=self.case["goal"])}, None
        given = self.case["turns"][reply]
        return {n: self.picked(given[n]) for n in questions}, None

    @staticmethod
    def picked(p):
        named = dict(zip(("meets", "fails", "not_applicable"), p))
        best = max(named, key=named.get)
        return ChoiceResult(choice=best, probabilities=named, confidence=named[best])


class Explainer:
    def __init__(self, responses):
        self.responses, self.calls = list(responses), []
        self.settings = types.SimpleNamespace(model="fake-model")

    async def run_inference(self, context, max_tokens=None, system_instruction=None, response_schema=None):
        self.calls.append({"messages": copy.deepcopy(context.get_messages()), "system": system_instruction, "max_tokens": max_tokens, "schema": response_schema})
        response = self.responses.pop(0)
        if response is None:
            raise RuntimeError("the provider said no")
        return response


async def judge_case(case):
    classifier = Classifier(case)
    explainer = None if case["explainer"] is None else Explainer(case["explainer"])
    judge = EvalJudge(classifier, explainer=explainer, explain_below=case["explain_below"], max_tokens=case["max_tokens"])
    for role, text in case["lines"]:
        {"user": judge.add_user_message, "assistant": judge.add_assistant_message, "tool": judge.add_tool_call}[role](text)
    got = await judge.evaluate_run(dict(case["criteria"]), case["success"])
    show = lambda v: [v.verdict, v.reason, v.confidence, [[k, p] for k, p in v.probabilities.items()]]
    return {"asked": classifier.asked, "explained": explainer.calls if explainer else [], "goal": show(got.goal), "turns": [[n, [show(v) for v in vs]] for n, vs in got.turns.items()]}


def judge_cases():
    talk = [["user", "Book a table at six."], ["tool", 'book({"time": "6pm"})'], ["assistant", "Let me check."], ["assistant", "Done, six o'clock."], ["user", "Thanks."], ["assistant", "You're welcome."]]
    first, second = "Let me check. Done, six o'clock.", "You're welcome."
    base = {"lines": talk, "criteria": [["polite", "is polite"]], "success": "a table is booked", "goal": 0.95, "fails": [], "error": "boom",
            "turns": {first: {"polite": [0.9, 0.1, 0.0]}, second: {"polite": [0.1, 0.9, 0.0]}}, "explainer": None, "explain_below": 0.75, "max_tokens": 200}
    full = '{"goal": "booked", "turns": {"polite": {"1": "warm", "2": "curt"}}}'
    changes = [
        {}, {"criteria": [], "turns": {first: {}, second: {}}}, {"goal": 0.2}, {"wrong": True}, {"fails": [[first, 2]]}, {"fails": [["", 2]]}, {"fails": [["", 1], [second, 1]]},
        {"fails": [["", 2]], "error": "401: invalid key sk-proj-abcdefghijklmnopqrstuvwxyz123456"}, {"lines": []}, {"lines": [["tool", "book()"], ["user", "Hi"]]},
        {"explainer": ['{"turns": {"polite": {"2": "curt"}}}']}, {"explainer": [full], "explain_below": 2}, {"explainer": [], "explain_below": 0, "turns": {first: {"polite": [0.5, 0.1, 0.4]}, second: {"polite": [0.3, 0.1, 0.6]}}},
        {"explainer": ['{"turns": {"polite": {"1": "thanked the caller"}}}', None], "explain_below": 0.95, "turns": {first: {"polite": [0.6, 0.4, 0.0]}, second: {"polite": [0.3, 0.1, 0.6]}}},
        {"goal": 0.6, "explainer": ['{"goal": "booked", "turns": {"polite": {}}}', full]}, {"goal": 0.6, "explainer": [None, None]}, {"goal": 0.6, "explainer": ["", "no idea"]},
        {"explain_below": 2, "explainer": ['Sure:\n```json\n{"goal": {"reason": " nested "}, "turns": {"POLITE": {"bot turn 1": "a } brace \\" in it", "Turn 2": 5}}}\n``` {"x": 1}']},
        {"explain_below": 2, "explainer": ['{"goal": ["x"], "turns": {"polite": {"none": "x", "1": null, "2": " "}}}', '{"turns": {"polite": {"2": "late"}}}']},
        {"explain_below": 2, "explainer": ['{"goal": "g", "turns": []}', '{"goal": "h", "turns": {"polite": "x"}}']}, {"explain_below": 2, "explainer": ["{broken", "[1]"]},
        {"explain_below": 2, "explainer": ['{"goal": "g", "turns": {"polite": {"1": "a", "2": "b"}, "Polite": {"1": "c"}}}', full], "max_tokens": 900},
        {"criteria": [["a", "ends without a stop"], ["b", "asks?  "]], "turns": {first: {"a": [0.2, 0.5, 0.3], "b": [0.8, 0.1, 0.1]}, second: {"a": [0.9, 0.05, 0.05], "b": [0.4, 0.4, 0.2]}}, "explainer": ['{"turns": {"a": {"1": "x"}, "b": {"2": "y"}}}'], "explain_below": 0.7},
        {"criteria": [["c%d" % i, "is %d!" % i] for i in range(6)], "turns": {t: {"c%d" % i: [0.0, 1.0, 0.0] for i in range(6)} for t in (first, second)}, "explainer": ["{}", "{}"]},
        {"fails": [[first, 2], ["", 2]], "explainer": ['{"turns": {"polite": {"2": "curt"}}}']},
    ]
    cases = [{**base, **c} for c in changes]
    for c in cases:
        c["want"] = virtually(lambda: judge_case(c))
    for c in cases[2:-3]:
        # The questions differ from the first case's in nothing.
        c["want"]["asked"] = [{"reply": a["state"].get("latest_bot_reply", "")} for a in c["want"]["asked"]]
        for e in c["want"]["explained"]:
            del e["system"]
    return cases


# A whole session against a scripted bot

async def session_case(case):
    import websockets
    from pipecat.frames.frames import LLMContextFrame, LLMFullResponseEndFrame, LLMFullResponseStartFrame, LLMTextFrame
    from pipecat.processors.aggregators.llm_context import LLMContext
    from pipecat.services.llm_service import FunctionCallFromLLM, LLMService
    from pipecat.services.settings import LLMSettings

    got, contexts, replies, path = [], [], [list(r) for r in case["replies"]], []

    class Persona(LLMService):
        def __init__(self):
            super().__init__(settings=LLMSettings(model="fake"))

        async def process_frame(self, frame, direction):
            await super().process_frame(frame, direction)
            if not isinstance(frame, LLMContextFrame):
                await self.push_frame(frame, direction)
                return
            contexts.append(json.loads(json.dumps(frame.context.get_messages())))
            text, call = replies.pop(0)
            # An LLM takes its time, which settles who comes first.
            await asyncio.sleep(0.05)
            await self.push_frame(LLMFullResponseStartFrame())
            if text:
                await self.push_frame(LLMTextFrame(text))
            await asyncio.sleep(0.02)
            if call is not None:
                await self.run_function_calls([FunctionCallFromLLM(function_name="end_call", tool_call_id="c1", arguments=call, context=frame.context)])
            await self.push_frame(LLMFullResponseEndFrame())

    async def serve(ws):
        path.append(ws.request.path)
        plays = [list(p) for p in case["bot"]]
        async for text in ws:
            message = json.loads(text)
            got.append(message)
            kind = message["data"].get("t", "") if message["type"] == "client-message" else message["type"]
            if kind == "eval-cancel":
                await ws.close()
            if kind not in ("client-ready", "send-text", "llm-function-call-result") or not plays:
                continue
            for reply in plays.pop(0):
                if reply == "close":
                    await ws.close(4000, "gone")
                else:
                    await ws.send(json.dumps({"label": "rtvi-ai", "id": "b", **reply}))
                    if reply["type"] == "bot-ready":
                        # Let the harness's side of the handshake go first.
                        await asyncio.sleep(0.05)

    server = await websockets.serve(serve, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    scenario = _parse_simulation(copy.deepcopy(case["scenario"]), "t.yaml")
    judge = Judge(case["judge"]) if case["judge"] else None
    session = EvalSimulationSession(scenario, f"ws://127.0.0.1:{port}{case['path']}", params=EvalSessionParams(connect_timeout_s=2, bot_ready_timeout_s=2), persona_llm=Persona(), judge=judge)
    r = await session.run()
    server.close()
    want = result_of(r)
    # Times differ from run to run.
    for e in want["events_seen"]:
        e.pop("at", None)
        e.pop("started_at", None)
    want["debug_log"] = [line[8:].replace(str(port), "PORT") for line in want["debug_log"] if "error" not in line.lower()]
    del want["duration_ms"]
    return {"path": path[0], "sent": got, "contexts": contexts, "result": want}


def wire():
    ready = {"type": "bot-ready", "data": {"version": "2.5.0", "about": {}}}
    say = lambda t: [{"type": "bot-llm-started"}, {"type": "bot-llm-text", "data": {"text": t}}, {"type": "bot-llm-stopped"}]
    call = lambda name, args: {"type": "llm-function-call-in-progress", "data": {"function_name": name, "tool_call_id": "t1", "arguments": args}}
    done = lambda name: {"type": "llm-function-call-stopped", "data": {"function_name": name, "tool_call_id": "t1", "cancelled": False, "result": 5}}
    cases = [
        dict(name="a call", path="", scenario=BASE, judge=JUDGED, replies=[["What's the capital of Germany?", None], ["Thanks, bye!", {"success": True, "reason": "got it"}]],
             bot=[[ready, *say("Hi, how can I help?")], say("Berlin."), say("Goodbye.")]),
        dict(name="hanging up without a word", path="?a=1", scenario={**BASE, "trigger_disconnect": True}, judge=JUDGED, replies=[["", {"success": False, "reason": "wrong number"}]], bot=[[ready, *say("Pizza place.")]]),
        dict(name="a call of the client's", path="/x", scenario={**BASE, "client_functions": {"where": {"result": {"city": "Oslo"}}}}, judge=None, replies=[["Where am I?", None], ["Ok, bye.", {"success": True, "reason": "known"}], ["", None]],
             bot=[[ready, *say("Hi.")], [*say("Let me check."), call("where", {"precise": True})], [done("where"), *say("In Oslo.")], say("Bye.")]),
        dict(name="held while a function runs", path="", scenario=BASE, judge=None, replies=[["Book it.", None], ["", {"success": True, "reason": "booked"}]],
             bot=[[ready, *say("Hi.")], [call("book", {}), *say("One moment."), done("book"), *say("Booked.")]]),
        dict(name="the bot hangs up", path="", scenario=BASE, judge=JUDGED, replies=[["Hello?", None], ["Never sent.", None]], bot=[[ready, *say("Hi.")], [*say("Bye."), "close"]]),
        dict(name="closed before ready", path="", scenario=BASE, judge=JUDGED, replies=[], bot=[["close"]]),
        dict(name="never ready", path="", scenario=BASE, judge=JUDGED, replies=[], bot=[]),
    ]
    for c in cases:
        c["want"] = asyncio.run(session_case(c))
    return cases


def persona():
    p = EvalPersona("A curious traveler.", "Learn the capital of Germany.", LLM())
    return {"instruction": p.instruction, "end_call": {"name": END_CALL_SCHEMA.name, "description": END_CALL_SCHEMA.description, "properties": END_CALL_SCHEMA.properties, "required": END_CALL_SCHEMA.required}}


def main():
    out = pathlib.Path(sys.argv[2])
    out.mkdir(parents=True, exist_ok=True)
    for name, make in (("scenarios", lambda: {**scenarios(), "persona": persona()}), ("runs", runs), ("judge", judge_cases), ("wire", wire)):
        (out / f"{name}.json").write_text(json.dumps(make(), ensure_ascii=False, separators=(",", ":")) + "\n")


if __name__ == "__main__":
    main()
