#!/usr/bin/env python3
"""Record more of what upstream's simulations do: cases of the verifier's, over the harness of `simulations.py`.

usage: <python with pipecat installed> tools/oracle/simulations_more.py testdata/simulations [size] [seed]

Writes `more.json`: scenarios with their summaries whatever blocks they have, runs with odd texts and numbers, whole
runs judged over explainers that answer in every wrong way, and the judges that `EvalJudge.from_config` builds.
"""
import copy, json, pathlib, random, sys

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import simulations as base
from pipecat.classifiers.llm.classifier import LLMClassifier
from pipecat.evals.judge import EvalJudge
from pipecat.evals.simulation import EvalRubric, _parse_simulation, describe_simulation

R = random.Random(int(sys.argv[3]) if len(sys.argv) > 3 else 9)
SIZE = float(sys.argv[2]) if len(sys.argv) > 2 else 1.0

TEXTS = ["ok", " \u00a0padded\u2003", "two  words\tand\nlines", "it's \"both\"", "back\\slash", "\u3000", "né 😀", "\x1cfs\x1f", "\u200bzero", "", " ", "a\r\nb", "\x7f", "日本語です", "{goal} {persona}", "don't"]


def number():
    x = R.choice([R.random(), R.uniform(0, 10), R.uniform(0, 1e7), 10 ** R.uniform(-7, 12), float(R.randint(1, 3000000)), R.randint(1, 2000000), 0.5, 1e6, 999999.5, 123456.5, 0.0001, 0.00001])
    return round(x, R.randint(0, 6)) if R.random() < 0.3 else x


def block():
    return R.choice([
        {"service": R.choice(["ollama", "OLLAMA", "openai", "whisper", "moonshine", "cartesia", None, 5])}, {"model": R.choice(["m", "", None, 5])}, {"factory": R.choice(["a.b", "", None])},
        {"service": "kokoro", "voice": R.choice(["af", "", None])}, {"service": "x", "model": "y", "voice": "z"}, {}, {"service": "Ollama", "model": ""},
    ])


def scenario():
    d = {**base.MINIMAL, "goal": R.choice(TEXTS) + "goal", "name": R.choice(TEXTS), "persona": R.choice(TEXTS) + "x", "simulator": block()}
    if R.random() < 0.8:
        d["max_duration_s"], d["max_silence_s"] = number(), number()
    if R.random() < 0.6:
        d["user"] = {"modality": "audio", "speech": block()}
    if R.random() < 0.7:
        d["judge"] = R.choice([{"modality": "audio", "transcription": block(), "eval": block()}, {"eval": block()}])
    if R.random() < 0.3:
        d["client_functions"] = {R.choice(TEXTS): R.choice([{"result": {}}, {"result": "", "delay_ms": 0}, {"result": "x", "delay_ms": 1e3}, {"result": {"a": 1}, "delay_ms": 12, "zz": 1, "é": 2, "b": 3}, {"result": "x", "delay_ms": None}, [], {"result": [1]}])}
    if R.random() < 0.4:
        d["metrics"] = [R.choice([
            {"name": R.choice(TEXTS), "criterion": "c"}, {"criterion": "c", "measure": None, "name": "n"}, {"measure": "turns", "min_value": 0, "max_value": None, "name": None}, {"measure": "latency", "min_value": None, "max_value": 0},
            {"measure": R.choice(TEXTS), "max_value": 1}, {"name": "a", "criterion": "c", "min_score": number()}, {"name": "a", "criterion": "c", "min_score": None}, {"measure": "function_calls", "calls": [{"name": "x", "args": {}}, "y"], "name": "it's"},
            {"measure": "turns", "max_value": 1, "min_score": None}, {"measure": "words", "max_value": 1, "calls": None}, {"measure": "function_calls", "calls": [], "min_value": None},
        ]) for _ in range(R.randint(1, 3))]
    return d


def parsed(data):
    s = _parse_simulation(copy.deepcopy(data), "t.yaml")
    # `parsed` of the other script describes some scenarios only.
    return {**base.parsed(data), "plain": describe_simulation(s), "color": describe_simulation(s, color=True)}


ARGS = [{"x": 1}, {"x": 1.0}, {"x": True}, {"x": "it's"}, {"x": None}, {}, {"x": [1, {"a": None}], "y": "\n"}, {"x": 1, "y": 1.5e300}, {"x": 0.1}, {"é": "\"q\""}]


def odd_run():
    """A run of the other script's, with texts and arguments of ours put in."""
    s, j, ops = base.random_run()
    s["metrics"] = [m for m in s["metrics"] if m.get("measure") != "function_calls"]
    if R.random() < 0.7:
        s["metrics"].append({"name": "calls", "measure": "function_calls", "calls": [R.choice(["f", {"name": R.choice("fg"), "args": R.choice(ARGS)}]) for _ in range(R.randint(0, 2))]})
    s["metrics"] += [{"name": f"m{i}", "measure": R.choice(["duration", "latency", "words"]), R.choice(["min_value", "max_value"]): number()} for i in range(R.randint(0, 2))]
    s["max_duration_s"] = R.choice([3.0, 8.0, 40.0, 61.5, 200.0])
    for op in ops:
        if op[1] == "event" and "text" in op[2] and R.random() < 0.5:
            op[2]["text"] = R.choice(TEXTS)
        if op[1] == "event" and op[2]["type"] == "function_call":
            op[2]["args"] = R.choice(ARGS)
            if R.random() < 0.2:
                op[2]["name"] = None
        if op[1] == "claim" and R.random() < 0.6:
            op[2] = R.choice([{}, {"success": 1}, {"success": "no", "reason": 5}, {"reason": None}, {"success": [], "reason": "it's"}, {"reason": {"a": True}}])
        if op[1] == "bot" and op[2] == "bot-llm-stopped" and R.random() < 0.3:
            op[2], op[3] = R.choice([("llm-function-call-stopped", {"cancelled": 1}), ("llm-function-call-stopped", {"function_name": "f", "result": None, "cancelled": "yes"}), ("metrics", {"a": 1}),
                                     ("server-message", [1, 2.0, None]), ("server-message", 0), ("flow-node-entered", {}), ("bot-output", {"output_type": "backchannel", "spoken_status": "completed", "spoken_progress": None}), ("user-input", {"input_type": "transcription", "final": 1})])
    return s, j, ops


def reason():
    return R.choice(["fine", " spaced ", "", None, 5, ["x"], {"reason": "nested"}, {"reason": ""}, "has } and { and \\ and \"", "né", True, 0])


def answer(names, turns):
    """What an explainer might say: asked or not, in the right shape or not."""
    out = {}
    if R.random() < 0.6:
        out["goal"] = reason()
    if R.random() < 0.8:
        out["turns"] = {R.choice([n, n.upper(), "other"]): R.choice([{R.choice([str(t), f"bot turn {t}", f"{t} of 9", "none", "0" + str(t), "99999999999999999999999"]): reason() for t in range(1, turns + 1)}, "x", None, {}]) for n in names}
    text = json.dumps(out, ensure_ascii=R.random() < 0.5, indent=R.choice([None, 2]))
    return R.choice([text] * 4 + [f"```json\n{text}\n```", f"```\n{text}\n```\nmore", f"Sure! {text} {{}}", text[:-1], "", "[]", f"[{text}]", None, "{" + text, text + "}"])


def judge_case(goal=None, explain_below=None):
    count = R.randint(1, 4)
    lines, replies = [], []
    for i in range(count):
        lines += [[R.choice(["user", "tool"]), R.choice(TEXTS)] for _ in range(R.randint(0, 2))]
        if lines and lines[-1][0] == "assistant" or not lines and i:
            continue
        lines.append(["assistant", f"reply {i}"])
    kept = [l for l in lines if l[1].strip()]
    for i, l in enumerate(kept):
        if l[0] == "assistant":
            if i and kept[i - 1][0] == "assistant":
                replies[-1] += " " + l[1]
            else:
                replies.append(l[1])
    names = R.sample(["polite", "On topic", "é", "brief"], R.randint(0, 3))

    def spread():
        a, b = sorted((R.random(), R.random()))
        return [round(a, 3), round(b - a, 3), round(1 - b, 3)]

    case = {
        "lines": kept, "criteria": [[n, R.choice(["is so", "is so? ", "never!", " is "])] for n in names], "success": R.choice(["done", "it's done."]), "goal": round(R.random(), 3) if goal is None else goal,
        "fails": [[r, R.randint(1, 2)] for r in [""] + replies if R.random() < 0.15], "error": R.choice(["boom", "it's 401", ""]), "turns": {r: {n: spread() for n in names} for r in replies},
        "explainer": [answer(names, len(replies)), answer(names, len(replies))], "explain_below": R.choice([0.75, 0, 2, 0.5]) if explain_below is None else explain_below, "max_tokens": R.choice([200, 900]),
    }
    return case


def judges():
    """What `from_config` makes of a `judge.eval` block."""
    configs = [None, {}, {"explain_below": 0}, {"explain_below": 2}, {"explain_below": "0.5"}, {"explain_below": True}, {"explainer": False}, {"explainer": None}, {"explainer": {}}, {"explainer": 0}, {"explainer": {"model": "why"}},
               {"model": "m", "explainer": {}}, {"model": "m", "extra": {"seed": 1}}, {"model": "m", "endpoint": "http://gpu:1/v1", "explainer": {"service": "ollama", "extra": {"seed": 2}}}, {"service": "groq"}, {"explainer": {"service": "groq"}},
               {"model": "", "extra": None}, {"classifier": "ignored"}, {"explain_below": "x"}, {"explain_below": None}, {"allow_continue": False}]

    def shown(llm):
        s = llm._settings
        return {"model": s.model, "extra": s.extra, "url": str(llm._client.base_url)}

    def made(config):
        j = EvalJudge.from_config(copy.deepcopy(config))
        assert isinstance(j.classifier, LLMClassifier)
        return {"classifier": shown(j.classifier.llm), "explainer": shown(j._explainer.service) if j._explainer else None, "explain_below": j._explain_below}

    out = []
    for c in configs:
        try:
            out.append({"config": c, "want": made(c)})
        except (ValueError, TypeError) as e:
            out.append({"config": c, "want": {"error": str(e)}})
    return out


YES = {"goal": "yes", "turns": []}
# What puts a lull off without an event leaves the wait under way as it is: it runs out when it would have.
WAITS = [
    ("a wait under way for the closing reply", {**base.MINIMAL, "max_silence_s": 30}, YES, [[0.05, "bot", "user-started-speaking", None], [0.1, "event", {"type": "llm_response", "text": "Hello"}],
        [0.15, "event", {"type": "function_call", "name": "f", "args": {}}], [0.18, "bot", "llm-function-call-stopped", {"function_name": "f", "tool_call_id": "c", "cancelled": True}],
        [0.2, "event", {"type": "persona_turn", "text": "Hi"}], [0.3, "claim", {"success": True, "reason": "done"}], [0.4, "release"],
        [4.25, "event", {"type": "function_call", "name": "g", "args": {"x": 1}}], [4.36, "touch"]]),
    ("a wait under way for the persona's answer", {**base.MINIMAL, "max_silence_s": 0.7}, YES, [[0.2, "bot", "bot-llm-started", None], [0.5, "persona_asked"], [0.6, "bot", "bot-llm-stopped", None], [6.4, "persona_answered"]]),
]


class Driver(base.driver_module.EvalSimulationDriver):
    """Keeps the last one made, for what the other script does not ask it."""

    last = None

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        Driver.last = self


def main():
    base.driver_module.EvalSimulationDriver = Driver
    base.RNG.seed(R.random())
    out = {"simulations": [], "runs": [], "judge": [], "judges": judges()}
    for _ in range(int(14 * SIZE)):
        data = scenario()
        got = base.attempt(lambda: parsed(data))
        if got is not None:
            out["simulations"].append({"data": data, "want": got})
    odd = [(f"odd {i}", *odd_run()) for i in range(int(4 * SIZE))]
    for name, s, j, ops in WAITS + odd:
        run = dict(name=name, scenario=s, judge=j, ops=ops)
        run["want"] = base.virtually(lambda: base.drive(run))
        run["timeline"] = [[l["role"], l["content"], l["evidence"]] for l in Driver.last.timeline()]
        run["tool_calls"] = Driver.last.tool_calls()
        out["runs"].append(run)
    # The goal is sure, so that nobody asks why; the explainer says so all the same.
    unasked = {**judge_case(0.95, 0.75), "lines": [["user", "Hi"], ["assistant", "What?"]], "criteria": [["polite", "is polite"]], "fails": [], "turns": {"What?": {"polite": [0.0, 1.0, 0.0]}},
               "explainer": ['{"goal": "booked", "turns": {"polite": {"1": "curt"}}}']}
    for case in [unasked, {**unasked, "goal": 0.6, "fails": [["", 2]]}, {**unasked, "goal": 0.6, "error": "", "fails": [["", 2]]}] + [judge_case() for _ in range(int(4 * SIZE))]:
        got = base.attempt(lambda: base.virtually(lambda: base.judge_case(case)))
        if got is not None:
            out["judge"].append({**case, "want": got})
    path = pathlib.Path(sys.argv[1]) / "more.json"
    path.write_text(json.dumps(out, ensure_ascii=False, separators=(",", ":")) + "\n")
    print({k: len(v) for k, v in out.items()}, path.stat().st_size)


if __name__ == "__main__":
    main()
