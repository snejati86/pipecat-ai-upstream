"""Records what upstream's `RealtimeContextSync` has a service do, for `pipecat/openai_realtime/context_sync_tests.blood`.

The service is a stand-in for providers of every kind: the options say what its conversation can do. The scripts are
random, and written while they run, so that edits are of what the context holds.

Run with upstream's Python environment, from anywhere:  python realtime_context_sync.py [cases seed]
With no arguments it writes `testdata/openai_realtime/sync.json`. With them it prints that many cases.

Steps are those of `realtime_harness.py` but "server", and:

    ["started"] ["ended"] ["speech", item]   what a service tells the sync
    ["call", id] ["result", id, value, is_final, run_llm] ["cancel", id, run_llm]
"""

import asyncio
import copy
import json
import random
import sys
from pathlib import Path
from unittest.mock import patch

from openai_realtime import say
from realtime_harness import World

import pipecat.frames.frames as F
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services import realtime_context_sync as module

OUT = Path(__file__).parents[2] / "testdata" / "openai_realtime"


def text_of(m):
    return m["tool_calls"][0]["id"] if "tool_calls" in m else m["content"]


class SyncWorld(World):
    def __init__(self, options):
        super().__init__("")
        self.o = options
        self.items = iter(range(1, 10**6))
        self.warned = []
        known = {k: v for k, v in options.items() if k not in ("can_delete", "can_insert")}
        s = self.sync = module.RealtimeContextSync(service_name="Service", **known)
        s.add_event_handler("on_seed_session", self.seed)
        s.add_event_handler("on_append_messages", self.append)
        s.add_event_handler("on_send_function_call_result", self.note("result"))
        s.add_event_handler("on_cancel_function_call", self.note("cancel"))
        s.add_event_handler("on_request_response", self.note("respond"))
        if options.get("can_delete", True):
            s.add_event_handler("on_delete_provider_item", self.note("delete"))
        if options.get("can_insert", True):
            s.add_event_handler("on_insert_message", self.insert)

    def note(self, what):
        async def handler(sync, *args):
            self.log.append([what, *copy.deepcopy(args)])

        return handler

    def make_item(self, m):
        """Every message gets an item but those with a question mark, and function calls an item for each message."""
        call = m["tool_calls"][0]["id"] if "tool_calls" in m else m.get("tool_call_id")
        if call:
            self.sync.record_function_call_provider_item(f"i{next(self.items)}", call)
        elif "?" not in m["content"]:
            self.sync.record_provider_item(f"i{next(self.items)}", m)

    async def seed(self, sync):
        messages = sync.current_context.get_messages()
        self.log.append(["seed", copy.deepcopy(messages)])
        self.set_up()

    def set_up(self):
        for m in self.sync.current_context.get_messages():
            self.make_item(m)
        self.sync.conversation_set_up()

    async def append(self, sync, messages, run_llm):
        self.log.append(["append", copy.deepcopy(messages), run_llm])
        if sync.conversation_is_set_up:
            for m in messages:
                self.make_item(m)

    async def insert(self, sync, m, after):
        self.log.append(["insert", copy.deepcopy(m), after])
        self.make_item(m)

    async def step(self, step):
        kind, down = step[0], FrameDirection.DOWNSTREAM
        if kind == "frame":
            f = self.build_frame(step[1], step[2])
            await self.sync.handle_frame(f, down)
            self.pushed(f, "down")
        elif kind == "context":
            await self.sync.handle_frame(F.LLMContextFrame(context=self.context), FrameDirection.UPSTREAM if step[1] == "up" else down)
        elif kind == "attach":
            await self.sync.handle_frame(F.LLMContextRealtimeAttachFrame(context=self.context), down)
        elif kind == "say":
            self.context.add_message(copy.deepcopy(step[1]))
        elif kind == "written":
            m = copy.deepcopy(step[1])
            self.context.add_message(m)
            await self.sync.handle_frame(F.LLMContextRealtimeMessageWrittenFrame(message=m, provider_item_ids=step[2]), down)
        elif kind == "apply":
            for p in self.edits:
                self.context.apply_realtime_patch(p)
            self.edits = []
        elif kind == "started":
            self.sync.response_started()
        elif kind == "ended":
            self.sync.session_ended()
        elif kind == "setup":
            if self.sync.current_context is not None:
                self.set_up()
        elif kind == "speech":
            self.sync.record_user_speech_provider_item(step[1])
        elif kind in ("call", "result", "cancel"):
            if kind == "call":
                f = F.FunctionCallInProgressFrame(function_name="f", tool_call_id=step[1], arguments={}, cancel_on_interruption=step[2])
                self.sync.record_function_call_provider_item(f"i{next(self.items)}", step[1])
            elif kind == "result":
                f = F.FunctionCallResultFrame(function_name="f", tool_call_id=step[1], arguments={}, result=step[2], properties=F.FunctionCallResultProperties(is_final=step[3], run_llm=step[4]))
            else:
                f = F.FunctionCallCancelFrame(function_name="f", tool_call_id=step[1], run_llm=step[2])
            await self.sync.handle_pushed_frame(f, down)
            self.pushed(f, "down")
            self.log.pop()

    def take_step(self):
        reasons = [w.split("changes the context only: ")[-1].split(". The provider's")[0] if "context only" in w else "opening system message" for w in self.warned]
        self.warned.clear()
        out = [list(self.log), reasons, self.sync.has_unanswered_content, copy.deepcopy(self.sync.current_context.get_messages()) if self.sync.current_context else None]
        self.log.clear()
        # The messages of a conversation are long, so they are only here where they changed.
        same = out[3] == getattr(self, "last", None)
        self.last = out[3]
        return json.loads(json.dumps(out[:3] if same else out))


def next_steps(rng, w, state):
    """A few steps to go on with."""
    n = lambda: next(state["n"])
    text_ = lambda: f"T{n()}{rng.choice(['.', '.', '.', '?'])}"
    message = lambda: say(rng.choice(["user", "user", "assistant", "developer", "system"]), text_())
    run = lambda: rng.choice([True, False, None])
    sync = w.sync
    base = sync.current_context or (sync._attached_context if sync._attached_context else None)
    held = copy.deepcopy(sync._current_messages(sync._context or sync._attached_context)) if base else []

    def edit():
        new = list(held)
        for _ in range(rng.choice([1, 1, 2])):
            what = rng.choice(["remove", "remove", "tail", "insert", "insert", "end", "rewrite", "empty", "first"])
            at = rng.randrange(len(new) + 1)
            if what == "remove":
                del new[at : at + rng.choice([1, 1, 2])]
            elif what == "tail":
                new = new[: max(0, len(new) - rng.choice([1, 2]))]
            elif what == "insert":
                new[at:at] = [message() for _ in range(rng.choice([1, 1, 2]))]
            elif what == "end":
                new.append(message())
            elif what == "rewrite" and new:
                new[at - 1] = message()
            elif what == "empty" and rng.random() < 0.3:
                new = [message()]
            elif what == "first":
                new.insert(0, message())
        return [["frame", "LLMMessagesUpdateFrame", {"messages": new, "run_llm": run()}]]

    def call():
        c = f"c{n()}"
        state["calls"].append(c)
        return [["call", c, rng.random() < 0.5]]

    def result():
        if not state["calls"]:
            return []
        c, final = rng.choice(state["calls"]), rng.random() < 0.7
        if final:
            state["calls"].remove(c)
        return [["result", c, rng.choice([1, None, {"a": "é"}]), final, run()]]

    def cancel():
        return [["cancel", state["calls"].pop(), rng.random() < 0.5]] if state["calls"] else []

    def hear():
        item = f"s{n()}"
        state["speech"].append(item)
        return [["speech", item]]

    def write():
        if not state["speech"]:
            return []
        ids = [state["speech"].pop(0)]
        if state["speech"] and rng.random() < 0.3:
            ids.append(state["speech"].pop(0))
        steps = [["written", say("user", f"T{n()}."), ids]]
        if rng.random() < 0.2:
            steps.append(["written", say("assistant", f"T{n()}."), ids])
        return steps

    context = lambda: ["context", rng.choice(["up", "down"])]
    options = [
        (8, edit), (2, call), (3, result), (1, cancel), (3, hear), (3, write), (3, lambda: [context()]), (5, lambda: [["apply"], context()]), (2, lambda: [["say", message()], context()]), (1, lambda: [["started"]]),
        (0.3, lambda: [["ended"], ["setup"]]), (0.3, lambda: [["ended"]]), (2, lambda: [["frame", "LLMMessagesAppendFrame", {"messages": [message() for _ in range(rng.choice([1, 1, 2]))], "run_llm": run()}]]),
        (1, lambda: [["frame", "LLMMessagesTransformFrame", {"keep_last": rng.randrange(5), "run_llm": run()}]]),
    ]
    return rng.choices([o for _, o in options], [x for x, _ in options])[0]()


async def record(rng, name):
    o = {}
    for key, chance in [("can_insert", 0.35), ("can_delete", 0.15)]:
        if rng.random() < chance:
            o[key] = False
    for key in ["removes_from_end_only", "inserts_after_an_item_only", "function_call_results_trigger_response"]:
        if rng.random() < 0.3:
            o[key] = True
    if rng.random() < 0.3:
        o["cannot_add_roles"] = rng.choice([["assistant"], ["user", "assistant"], ["developer"]])
    w = SyncWorld(o)
    state = {"n": iter(range(1, 10**6)), "calls": [], "speech": []}
    script, want = [], []
    with patch.object(module.logger, "warning", w.warned.append):
        steps = [["say", say(rng.choice(["system", "user"]), f"M{i}.")] for i in range(rng.randrange(0, 4))]
        if rng.random() < 0.3:
            steps += [["attach"]]
        else:
            steps += [["context", "up"]]
        for _ in range(rng.randrange(6, 16)):
            for s in steps:
                script.append(s)
                await w.step(json.loads(json.dumps(s)))
                want.append(w.take_step())
            steps = next_steps(rng, w, state)
    return {"name": name, "options": o, "script": script, "want": want}


async def main():
    count, seed = (int(x) for x in sys.argv[1:3]) if len(sys.argv) > 1 else (40, 11)
    rng = random.Random(seed)
    cases = [await record(rng, f"{seed}/{i}") for i in range(count)]
    out = "[\n" + ",\n".join(json.dumps(c, ensure_ascii=False, separators=(",", ":")) for c in cases) + "\n]\n"
    if len(sys.argv) > 1:
        print(out)
    else:
        (OUT / "sync.json").write_text(out)


if __name__ == "__main__":
    asyncio.run(main())
