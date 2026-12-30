#!/usr/bin/env python3
"""Records how upstream's UI worker and backend contract take input that a client or another process made up.

Usage: python tools/oracle/llm_workers_hostile.py > testdata/llm_workers/hostile.json
(a Python with upstream pipecat installed). `pipecat/llm_workers/hostile_tests.blood` compares.
"""

import asyncio
import json
import random
import sys
from types import SimpleNamespace

from loguru import logger

logger.remove()

from pipecat.classifiers.base_classifier import BaseClassifier, ChoiceQuestion, ChoiceResult, YesNoResult
from pipecat.pipeline.llm_with_backend import BackendConnector
from pipecat.pipeline.llm_with_backend.predictive_delegation.predictive_delegation import _render_for_classifier
from pipecat.workers.llm import backend_llm_worker as backend
from pipecat.workers.ui.ui_worker import UIWorker

rng = random.Random(977)


def score(text):
    return (sum(text.encode()) * 7 % 11) / 10


class Steady(BaseClassifier):
    """Answers by the bytes of what it is asked, as the test's classifier does."""

    def __init__(self):
        super().__init__()
        self.asked = []

    @property
    def model(self):
        return None

    async def _ask(self, *args, **kwargs):
        raise NotImplementedError

    async def yes_no(self, state, questions, **kwargs):
        self.asked.append([state, [["yes_no", k, q.instructions, q.yes, q.no] for k, q in questions.items()]])
        return {k: YesNoResult(probability=score(k + q.instructions)) for k, q in questions.items()}

    async def choice(self, state, questions, **kwargs):
        ((key, q),) = questions.items()
        self.asked.append([state, [["choice", key, q.instructions, [[o, d] for o, d in q.options.items()]]]])
        picked = list(q.options)[len(state["utterance"].encode()) % len(q.options)]
        return {key: ChoiceResult(choice=picked, probabilities={}, confidence=score(picked))}


ODD = [None, "", 5, 0, 1.5, True, False, [], ["x"], {}, {"k": "v"}, " padded ", "é\n"]


def node(depth, refs):
    n = {}
    if rng.random() < 0.9:
        n["role"] = rng.choice(["button", "list", "textbox", "checkbox", None, 3])
    if rng.random() < 0.95:
        n["ref"] = f"e{next(refs)}" if rng.random() < 0.85 else rng.choice(["e1", *ODD])
    if rng.random() < 0.9:
        n["name"] = rng.choice(["Milk", "Check out", 'a "quoted" one', "Été", *ODD[:4]])
    if rng.random() < 0.3:
        n["value"] = rng.choice(["typed", *ODD])
    if rng.random() < 0.4:
        n["state"] = rng.choice([["focused"], ["offscreen", None, 4, ""], None, "odd", {}, False])
    for key in ("level", "colcount", "rowcount"):
        if rng.random() < 0.15:
            n[key] = rng.choice([0, -1, 10**25, *ODD])
    if depth < 3 and rng.random() < 0.75:
        n["children"] = [node(depth + 1, refs) if rng.random() < 0.9 else rng.choice(ODD) for _ in range(rng.randint(0, 4))]
    return n


async def screens():
    out = []
    for _ in range(110):
        snapshot = {"root": node(0, iter(range(1, 999)))}
        if rng.random() < 0.6:
            snapshot["selection"] = rng.choice([{"ref": "e1", "text": rng.choice(["some text", "\u00a0 \n", *ODD])}, {"ref": rng.choice(ODD), "text": "a"}, *ODD])
        payload = {}
        payload["action"] = rng.choice(["find", "check", "select", "list", "selection", "click", "scroll_to", "highlight", "select_text", "fill", "set_input_value"] * 2 + ["toString", *ODD])
        if rng.random() < 0.8:
            payload["target"] = rng.choice(["the milk", "checkbox", "None", "button", "3", *ODD])
        if rng.random() < 0.5:
            payload["value"] = rng.choice(["Mars", *ODD])
        sent, commands, classifier = [], [], Steady()

        async def respond(job_id, response, status="completed"):
            sent.append([str(status), response])

        async def command(name, body=None):
            commands.append([name, body.model_dump()])

        w = object.__new__(UIWorker)
        w._name, w._latest_snapshot, w._classifier = "ui", snapshot, classifier
        w.send_job_response, w.send_command = respond, command
        await w._screen_job(SimpleNamespace(job_id="j", payload=payload))
        out.append([snapshot, payload, classifier.asked, commands, sent[0]])
    return out


async def cancels():
    out = []
    payloads = [{"job_id": a, "reason": b} for a in ("j1", *ODD) for b in rng.sample(ODD, 3)] + [{"job_id": "j1"}, {}, None, "x", [1]]
    for payload in payloads:
        asked = []

        async def request(job_id, *, reason=None):
            asked.append([job_id, reason])
            return True

        w = object.__new__(UIWorker)
        w._name, w.request_cancel_job_group = "ui", request
        await w._handle_cancel_job_event(SimpleNamespace(payload=payload))
        out.append([payload, asked])
    return out


def tool_calls():
    out = []
    for phase in ("started", "in_progress", "result", "cancelled", "paused", "", None, 0, 7, "Result"):
        for is_final in ("-", None, 0, "no"):
            payload = {"type": "tool_call", "phase": phase, "function_name": rng.choice(["f", None, 5]), "tool_call_id": rng.choice(["c", 7, None])}
            payload["arguments"] = rng.choice([None, {}, {"a": [1.0, 1e30, None, True, {"b": "it's \"so\""}]}, {"t": "tab\t\x1b\u200b\U0001f600"}])
            if is_final != "-":
                payload["is_final"] = is_final
            call = backend.BackendToolCall.from_payload(payload)
            out.append([payload, call.function_name, call.tool_call_id, call.is_final, type(call.to_frame()).__name__, BackendConnector().render_tool_call(call)])
    return out


def events():
    out = []
    for kind in ("-", "output", "tool_call", "idle", "error", "attached", "nonsense", *ODD):
        if isinstance(kind, (list, dict)):
            continue
        payload = {"text": rng.choice(["t", *ODD]), "error": rng.choice(["down", *ODD])}
        if kind != "-":
            payload["type"] = kind
        e = backend._event_from_payload(payload)
        out.append([payload, None if e is None else type(e).__name__, getattr(e, "text", getattr(e, "error", None))])
    return out


def conversations():
    out = []
    for _ in range(40):
        messages = []
        for _ in range(rng.randint(0, 16)):
            m = {"role": rng.choice(["user", "assistant", "developer", "tool", "system"])}
            if rng.random() < 0.9:
                m["content"] = rng.choice(["Hi", "Backend: Done.", "Backend (note): n", "Backend (thinking): t", "Backend:no", [{"type": "text", "text": "x"}], None, ""])
            if m["role"] == "assistant" and rng.random() < 0.5:
                m["tool_calls"] = rng.choice([None, [], [{"function": {"name": "delegate"}}, {"id": "1"}], [{"function": {"name": "other"}}]])
            messages.append(m)
        out.append([messages, _render_for_classifier(messages)])
    return out


def splits():
    pieces = [">>", ">>>", " >> ", "\t", "\n", "\r\n", "\u2028", "\x0b", "\x85", "word", "é", ">", "\n\n", "\n >>", "a >>b\n"]
    texts = ["".join(rng.choice(pieces) for _ in range(rng.randint(1, 9))).strip() for _ in range(200)]
    return [[t, *backend._split_spoken(t)] for t in texts]


async def main():
    json.dump(
        {"screens": await screens(), "cancels": await cancels(), "tool_calls": tool_calls(), "events": events(), "conversations": conversations(), "splits": splits()},
        sys.stdout, ensure_ascii=False, separators=(",", ":"),
    )


asyncio.run(main())
