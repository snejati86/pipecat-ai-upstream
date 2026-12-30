#!/usr/bin/env python3
"""Record what upstream's judge asks and concludes.

usage: <python with pipecat installed> tools/oracle/evals_judge.py testdata/evals

Writes `judge.json`: conversations judged with a scripted classifier and explainer. Each case has the
steps, what the classifier and explainer were asked, and the verdicts.
"""
import asyncio, hashlib, json, pathlib, random, sys

sys.dont_write_bytecode = True

from loguru import logger

logger.remove()

from pipecat.classifiers.base_classifier import BaseClassifier, ChoiceResult, ClassifierError, YesNoResult
from pipecat.evals.judge import EvalJudge

rng = random.Random(7)


class Classifier(BaseClassifier):
    """Gives the scripted answers in turn, and notes the questions."""

    def __init__(self, answers):
        super().__init__()
        self.script, self.asked = list(answers), []

    async def _ask(self, state, questions, inputs=()):
        self.asked.append({"state": state, "questions": [
            [n, q.instructions, list(getattr(q, "options", {}).items())] for n, q in questions.items()]})
        answer = self.script.pop(0)
        if isinstance(answer, str):
            raise ClassifierError(answer)
        out = {}
        for i, (n, q) in enumerate(questions.items()):
            if not hasattr(q, "options"):
                out[n] = YesNoResult(probability=answer[0][0])
                continue
            p = {o: answer[i][j] for j, o in enumerate(q.options)}
            best = max(p, key=lambda o: p[o])
            out[n] = ChoiceResult(choice=best, probabilities=p, confidence=p[best])
        return out, None


class Service:
    def __init__(self, answers):
        self.script, self.asked = list(answers), []

    async def run_inference(self, context, max_tokens=None, system_instruction=None, response_schema=None):
        self.asked.append({"messages": context.get_messages(), "schema": response_schema, "max_tokens": max_tokens})
        answer = self.script.pop(0) if self.script else None
        if answer is None:
            raise RuntimeError("no answer")
        return answer


def verdict(v):
    return {"verdict": v.verdict, "reason": v.reason, "confidence": v.confidence, "probabilities": [[k, p] for k, p in v.probabilities.items()]}


async def run(case):
    classifier, service = Classifier(case["answers"]), Service(case["reasons"])
    options = dict(case["options"])
    judge = EvalJudge(classifier, explainer=service if case["explainer"] else None, **options)
    results = []
    for step in case["steps"]:
        kind = step[0]
        if kind == "user":
            judge.add_user_message(step[1])
        elif kind == "bot":
            judge.add_assistant_message(step[1])
        elif kind == "tool":
            judge.add_tool_call(step[1])
        elif kind == "reply":
            results.append(verdict(await judge.evaluate(step[1], allow_continue=step[2])))
        elif kind == "call":
            results.append(verdict(await judge.evaluate_call(step[1], step[2], step[3])))
        else:
            r = await judge.evaluate_run(dict(step[1]), step[2])
            results.append({"goal": verdict(r.goal), "turns": [[n, [verdict(v) for v in vs]] for n, vs in r.turns.items()]})
    await judge.close()
    return {**case, "asked": classifier.asked, "explained": service.asked, "results": results}


TEXTS = ["Hello there.", "Four", "  ", "Let me check", "It's “sunny” in Zürich!", "one moment", "", "The total is $12.50?", 'He said "go"', "Done \\o/ {x}"]
CRITERIA = ["greets the user", "states the price.", "when asked, apologises!", " asks something? ", "says four", ""]
ERRORS = ["it timed out", "401 from Authorization: Bearer sk-abcdefghijklmnopqrstuvwxyz123456", "no route"]


def share():
    a, b = rng.random(), rng.random()
    return [round(a, 3), round(b, 3), round(rng.random() * 0.8, 3)]


def reason_text(n):
    return rng.choice([
        '{"reason": "It said so."}', '```json\n{"reason": " Spaced. "}\n```', "It is plain text. ", '{"reason": ""}', '{"reason": 3}', "", "{broken", 'Sure: {"reason": "a } brace"} ok', None,
        '{"goal": "No goal", "turns": {"PRICE": {"1": "one", "bot turn 2": "two", "3": 3}, "tone": {"2": " t2 "}}}', '{"goal": {"reason": "nested"}, "turns": {"price": {"1": "", "3": "three"}, "Tone": {"1": "x", "turn 2.": "y", "3": "z"}}}',
        '{"turns": {"price": "nope"}, "goal": null}',
    ])


cases = []
for i in range(110):
    steps = []
    for _ in range(rng.randint(1, 9)):
        steps.append([rng.choice(["user", "bot", "bot", "tool"]), rng.choice(TEXTS)])
        if rng.random() < 0.35:
            steps.append(["reply", rng.choice(CRITERIA), rng.choice([None, None, True, False])])
        if rng.random() < 0.15:
            steps.append(["call", "book", rng.choice([None, {}, {"time": "6 pm", "n": 2, "é": [1.5, None, True]}]), rng.choice(CRITERIA)])
        if rng.random() < 0.1:
            steps.append(list(steps[-1]))
    if i % 2:
        names = rng.choice([[], [["price", "states the price"]], [["price", "when asked, states it"], ["Tone", "is kind"]]])
        steps.append(["run", names, rng.choice(CRITERIA)])
        if rng.random() < 0.3:
            steps.append(list(steps[-1]))
    answers = [rng.choice(ERRORS) if rng.random() < 0.15 else [share(), share()] for _ in range(60)]
    options = {}
    if rng.random() < 0.3:
        options["explain_below"] = rng.choice([0, 0.4, 1.5])
    if rng.random() < 0.3:
        options["allow_continue"] = False
    if rng.random() < 0.2:
        options["max_tokens"] = rng.choice([50, 1000])
    cases.append({"options": options, "explainer": rng.random() < 0.8, "steps": steps, "answers": answers, "reasons": [reason_text(i) for _ in range(20)]})


async def main():
    out = []
    for c in cases:
        done = await run(c)
        # Keep only the answers that were used.
        done["answers"] = done["answers"][: len(done["asked"])]
        done["reasons"] = done["reasons"][: len(done["explained"])]
        if len(out) >= 6:
            # What was asked is long: of most cases only its hash is kept.
            for key in ("asked", "explained"):
                done[key] = hashlib.sha256(json.dumps(done[key], ensure_ascii=False).encode()).hexdigest()[:16]
        out.append(done)
    return out


done = asyncio.run(main())
folder = pathlib.Path(sys.argv[1])
text = "[\n" + ",\n".join(json.dumps(c, ensure_ascii=False, separators=(",", ":")) for c in done) + "\n]\n"
(folder / "judge.json").write_text(text, encoding="utf-8")
print(len(done), "cases,", len(text), "bytes")
