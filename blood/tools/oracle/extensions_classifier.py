"""Record upstream's `LLMClassifier`: what it asks the LLM, and what it makes of replies.

    python -I tools/oracle/extensions_classifier.py testdata/extensions/classifier.json

`cases` holds the state and questions, the message, system instruction and schema given to the LLM, and [reply, answers or
error] pairs. `voicemail` is the question of `VoicemailDetector`.
"""

import asyncio
import json
import sys
from types import SimpleNamespace

from pipecat.classifiers.base_classifier import (
    ChoiceQuestion,
    ChoiceResult,
    ClassifierError,
    ScoreQuestion,
    YesNoQuestion,
    YesNoResult,
)
from pipecat.classifiers.llm.classifier import LLMClassifier
from pipecat.extensions.voicemail.voicemail_detector import VOICEMAIL_QUESTION

YES_NO = {"kind": "yes_no", "instructions": "Is it a voicemail?"}
YES_NO_MORE = {**YES_NO, "yes": "a greeting is played", "no": "a person speaks"}
CHOICE = {"kind": "choice", "instructions": "Which department?", "options": [["billing", "money"], ["support", None], ["sales", ""]]}
SCORE = {"kind": "score", "instructions": "How angry?", "levels": ["calm", "annoyed", "furious"]}

YES_NO_REPLIES = [
    '{"q": {"probability": 0.97}}', '{"probability": 0.4}', '```json\n{"q": {"probability": 1.5}}\n```', "```{\"q\": {\"probability\": -1}}``` done",
    'Sure: {"q": {"probability": "0.25"}} there', '{"q": {"probability": " 0.5 "}}', '{"q": {"probability": true}}', '{"q": {"probability": null}}',
    '{"q": {"probability": "high"}}', '{"q": 1}', '{"q": {}}', "", "no idea", "}{", "{", '{"q": {"probability": 0.5}', '{"other": 1}', "```\nnothing\n```",
    '{"q": {"probability": 1e-3}}', '{"q": null}', "```json {\"q\": {\"probability\": 0.1}} ``` and ```{}```",
]
CHOICE_REPLIES = [
    '{"q": {"choice": "billing", "probabilities": {"billing": 0.9, "support": 0.1}}}', '{"q": {"choice": "sales"}}', '{"choice": "support", "probabilities": []}',
    '{"q": {"choice": "refunds"}}', '{"q": {"probabilities": {"billing": 1}}}', '{"q": {"choice": 3}}', '{"q": {"choice": null}}',
    '{"q": {"choice": "sales", "probabilities": {"sales": "x", "billing": 7}}}',
]
SCORE_REPLIES = [
    '{"q": {"probabilities": {"0": 0.1, "1": 0.7, "2": 0.2}}}', '{"q": {"probabilities": {"0": 1, "1": 1}}}', '{"q": {"probabilities": {}}}', '{"q": {}}',
    '{"q": {"probabilities": {"2": "0.5", "5": 1}}}',
]
BOTH_REPLIES = ['{"a": {"probability": 0.5}, "b": {"choice": "billing", "probabilities": {"billing": 1}}}', '{"a": {"probability": 0.5}}', '{"probability": 0.5}']


def question(q):
    if q["kind"] == "yes_no":
        return YesNoQuestion(instructions=q["instructions"], yes=q.get("yes"), no=q.get("no"))
    if q["kind"] == "choice":
        return ChoiceQuestion(instructions=q["instructions"], options=dict(q["options"]))
    return ScoreQuestion(instructions=q["instructions"], levels=q["levels"])


def answer(result):
    if isinstance(result, YesNoResult):
        return ["yes_no", result.probability]
    if isinstance(result, ChoiceResult):
        return ["choice", result.choice, list(result.probabilities.values()), result.confidence]
    return ["score", result.score, [level.probability for level in result.levels], result.confidence]


async def record(state, questions, replies):
    seen = {}
    current = [None]

    async def run_inference(context, max_tokens=None, system_instruction=None, response_schema=None):
        seen.update(message=context.get_messages()[0]["content"], instructions=system_instruction, schema=response_schema)
        return current[0]

    classifier = LLMClassifier(llm=SimpleNamespace(run_inference=run_inference, settings=SimpleNamespace(model="m")))
    out = []
    for reply in replies:
        current[0] = reply
        try:
            results = await classifier.ask(state, {name: question(q) for name, q in questions})
            out.append([reply, [answer(r) for r in results.values()]])
        except ClassifierError as e:
            out.append([reply, str(e)])
    return {"state": state, "questions": questions, **seen, "replies": out}


async def main():
    data = {
        "cases": [
            await record("Hi, leave a message.", [["q", YES_NO]], YES_NO_REPLIES),
            await record("Hi", [["q", YES_NO_MORE]], YES_NO_REPLIES[:1]),
            await record("My bill is wrong", [["q", CHOICE]], CHOICE_REPLIES),
            await record("Grr", [["q", SCORE]], SCORE_REPLIES),
            await record("x", [["a", YES_NO], ["b", CHOICE]], BOTH_REPLIES),
        ],
        "voicemail": {
            "kind": "choice",
            "instructions": VOICEMAIL_QUESTION.instructions,
            "options": [list(o) for o in VOICEMAIL_QUESTION.options.items()],
        },
    }
    json.dump(data, open(sys.argv[1], "w"), ensure_ascii=False, separators=(",", ":"))


asyncio.run(main())
