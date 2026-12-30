#!/usr/bin/env python3
"""Records what upstream Pipecat's worker helpers say and render.

Usage: python tools/oracle/llm_workers.py > testdata/llm_workers/oracle.json
(a Python with upstream pipecat installed). `pipecat/llm_workers/oracle_tests.blood` compares.
"""

import asyncio
import inspect
import json
import random
import sys
from types import SimpleNamespace

from loguru import logger

logger.remove()

import pipecat.pipeline.llm_with_backend.prompts as prompts
from pipecat.frames.frames import LLMServiceKind
from pipecat.pipeline.llm_with_backend import (
    BackendConnector,
    ExplicitBackendRequestStrategy,
    TranscriptBackendRequestStrategy,
)
from pipecat.pipeline.llm_with_backend.connector import ConnectorContext
from pipecat.pipeline.llm_with_backend.predictive_delegation.predictive_delegation import (
    _render_for_classifier,
)
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.workers.llm import backend_llm_worker as backend
from pipecat.workers.ui.ui_prompts import UI_STATE_PROMPT_GUIDE
from pipecat.workers.ui.ui_worker import UIWorker

rng = random.Random(11)


def constants():
    names = [n for n in dir(prompts) if n.isupper() and isinstance(getattr(prompts, n), str)]
    out = {n: getattr(prompts, n) for n in names}
    for n in ("BACKEND_PAIRING_INSTRUCTION", "TRANSCRIPT_REQUEST_INSTRUCTION", "EXPLICIT_REQUEST_INSTRUCTION"):
        out[n] = getattr(backend, n)
    out["UI_STATE_PROMPT_GUIDE"] = UI_STATE_PROMPT_GUIDE
    out["EXPLICIT_REQUEST_DESCRIPTION"] = ExplicitBackendRequestStrategy.tool_parameters["request"]["description"]
    return out


def splits():
    pieces = [">>", ">> ", " >>", "\t>>", "\n", "\n\n", "Done.", "a >> b", "Note", " ", ">", "\n>>x", "\r\n", "\u00a0", "é"]
    texts = ["", ">>", ">>>>", ">> a\n>> b", "note\n >> spoken\n\t>>more", "x >> y"]
    texts += ["".join(rng.choice(pieces) for _ in range(rng.randint(1, 7))) for _ in range(80)]
    texts = [t.strip() for t in texts]
    return [[t, *backend._split_spoken(t)] for t in texts]


def instructions():
    out = []
    for kind in (LLMServiceKind.CASCADE, LLMServiceKind.REALTIME):
        for pairing in (None, "Before {strategy} \nafter ", "Plain"):
            c = BackendConnector(**({} if pairing is None else {"frontend_pairing_instruction": pairing}))
            c.bind(ConnectorContext(backend_name="b", frontend_kind=kind))
            t = c.tool
            out.append([kind.name, pairing, c.frontend_instruction, t.description, t.properties, t.required])
    return out


MESSAGES = [
    {"role": "system", "content": "You are helpful."},
    {"role": "user", "content": "what's the weather"},
    {"role": "user", "content": [{"type": "text", "text": "what is this"}, {"type": "image_url", "image_url": {"url": "x"}}]},
    {"role": "user", "content": ""},
    {"role": "assistant", "content": "Let me look."},
    {"role": "assistant", "content": None, "tool_calls": [{"id": "1", "type": "function", "function": {"name": "delegate", "arguments": "{}"}}]},
    {"role": "assistant", "content": "On it", "tool_calls": [{"id": "2", "type": "function", "function": {"name": "look", "arguments": "{}"}}]},
    {"role": "tool", "tool_call_id": "1", "content": "{}"},
    {"role": "developer", "content": "Backend: It rains.\n\n" + prompts.BACKEND_MESSAGE_RELAY_INSTRUCTION},
    {"role": "developer", "content": "Backend (note): looking"},
    {"role": "developer", "content": "Backend (working): f(a=1)"},
    {"role": "developer", "content": "Something else"},
]


async def requests():
    """Several delegations on one conversation that grows, or starts over."""
    runs = []
    for _ in range(25):
        strategy = TranscriptBackendRequestStrategy()
        messages, steps = [], []
        for _ in range(rng.randint(1, 5)):
            if rng.random() < 0.15:
                messages = []
            messages = messages + [rng.choice(MESSAGES) for _ in range(rng.randint(0, 5))]
            params = SimpleNamespace(context=LLMContext(list(messages)), arguments={})
            steps.append([list(messages), await strategy.compose_request(params)])
        runs.append(steps)
    explicit = []
    for value in ("Book a taxi", "  padded \n", "", None, 5, True):
        params = SimpleNamespace(arguments={"request": value})
        explicit.append([value, await ExplicitBackendRequestStrategy().compose_request(params)])
    return runs, explicit


def for_classifier():
    out = []
    for _ in range(25):
        messages = [rng.choice(MESSAGES) for _ in range(rng.randint(0, 20))]
        out.append([messages, _render_for_classifier(messages)])
    return out


def tool_calls():
    out = []
    for arguments in ({}, None, {"path": "a.py", "n": 3, "f": 1.5, "on": True, "none": None}, {"s": "it's", "l": [1, "x"], "d": {"k": "v"}, "u": "é\n"}):
        for phase in ("started", "in_progress", "result", "cancelled"):
            call = backend.BackendToolCall(phase, "read", "c1", arguments=arguments, result={"ok": 1})
            message = BackendConnector().render_tool_call(call)
            out.append([call.to_payload(), message])
    return out


def outputs():
    out = []
    for payload in (
        {"text": "hello"}, {"text": None}, {}, {"text": 5, "is_thought": 1, "prefers_spoken": 0}, {"text": "x", "is_thought": "", "prefers_spoken": "no"},
        {"text": "t", "is_thought": True}, {"text": "", "is_thought": True},
    ):
        o = backend.BackendOutput.from_payload(payload)
        out.append([payload, o.to_payload(), BackendConnector().render_output(o)])
    return out


def node(depth):
    n = {}
    if rng.random() < 0.9:
        n["role"] = rng.choice(["button", "list", "textbox", "checkbox", "generic"])
    if rng.random() < 0.9:
        n["ref"] = rng.choice([f"e{rng.randint(1, 99)}", "", None, 5])
    if rng.random() < 0.8:
        n["name"] = rng.choice(["Milk", "Check out", "", None, 7, 'a "quoted" one', "Été"])
    if rng.random() < 0.3:
        n["value"] = rng.choice(["typed", "", None, 4])
    if rng.random() < 0.4:
        n["state"] = rng.choice([["focused"], ["offscreen", "disabled"], [None, "", "selected"], None, "odd"])
    for key in ("level", "colcount", "rowcount"):
        if rng.random() < 0.15:
            n[key] = rng.choice([0, 1, 12, "3", None, True, 1.5])
    if depth < 3 and rng.random() < 0.7:
        n["children"] = [node(depth + 1) if rng.random() < 0.95 else rng.choice([None, "x"]) for _ in range(rng.randint(0, 3))]
    return n


def screens():
    out = []
    selections = [None, "x", {"ref": "e1", "text": "some text"}, {"ref": "e1", "text": "  \n"}, {"ref": "", "text": "a"}, {"ref": "e2"}, {"ref": "e3", "text": " padded "}]
    for i in range(60):
        snapshot = {"root": node(0) if rng.random() < 0.95 else rng.choice([None, "x"])}
        if rng.random() < 0.6:
            snapshot["selection"] = rng.choice(selections)
        if i == 0:
            snapshot = {}
        w = SimpleNamespace(_latest_snapshot=snapshot)
        elements = UIWorker._named_elements(w)
        w._named_elements = lambda e=elements: e
        selection = UIWorker.selection.fget(w)
        out.append([snapshot, UIWorker.render_ui_state(w), [[e.ref, e.role, e.name, e.state, e.value] for e in elements], list(selection) if selection else None])
    return out


async def main():
    runs, explicit = await requests()
    json.dump(
        {
            "constants": constants(), "splits": splits(), "instructions": instructions(), "transcripts": runs, "explicit": explicit,
            "classifier": for_classifier(), "tool_calls": tool_calls(), "outputs": outputs(), "screens": screens(),
        },
        sys.stdout, ensure_ascii=False, separators=(",", ":"),
    )


asyncio.run(main())
