#!/usr/bin/env python3
"""Run scripted conversations through upstream's FlowManager and record what it does.

usage: <python with pipecat installed> tools/oracle/flows_runs.py testdata/flows

Writes `runs.json`: a library of nodes and handlers described as data, and scripts. A script's steps
each have a log of the frames queued, the handlers called and the errors raised. The pipeline is a
list: a `sink` step brings the frames in it to its end. Some scripts are written here, and the rest
are generated.
"""
import asyncio, json, pathlib, random, sys
from unittest.mock import Mock

from loguru import logger

logger.remove()

import warnings

warnings.simplefilter("ignore")

import pipecat.flows.manager as manager_module
from pipecat.flows import (
    NO_RESPONSE,
    TRANSITION_IN_YAML,
    ContextStrategy,
    ContextStrategyConfig,
    Flow,
    FlowConfig,
    FlowManager,
    FlowsFunctionSchema,
)
from pipecat.flows.actions import ActionFinishedFrame, FunctionActionFrame
from pipecat.frames.frames import *
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.frameworks.rtvi.frames import RTVIFlowNodeEnteredFrame

CONTEXT = [{"role": "user", "content": "it's me"}, {"role": "assistant", "content": None, "tool_calls": [{"id": "1", "n": 1.0, "ok": True}]}]


def msg(text):
    return [{"role": "developer", "content": text}]


# What a handler does, in order: keep `set` in the state, move to `goto`, fail with `fail`; then return
# `result` (or, with `bare`, only that) and `next`.
HANDLERS = {
    "look": {"bare": True, "result": {"n": 1}},
    "store": {"set": {"name": "Al", "order": {"size": "L"}}, "result": "kept", "next": "stay"},
    "hush": {"result": {"q": True}, "next": "quiet"},
    "to_b": {"next": "b"},
    "to_c": {"result": {"id": 7}, "next": "c"},
    "to_lost": {"result": 1, "next": "lost"},
    "to_talk": {"result": None, "next": "talk"},
    "to_wait": {"result": [], "next": "wait"},
    "fails": {"fail": "no luck"},
    "yaml": {"result": 1, "next": "yaml"},
    "jump": {"goto": "c", "result": "jumped", "next": "stay"},
    "jump_lost": {"goto": "lost", "result": "jumped", "next": "stay"},
    "jump_talk": {"goto": "talk", "result": "jumped", "next": "b"},
    "bad_direct": {"bare": True, "result": {"n": 1}},
    "help": {"result": "help", "next": "stay"},
    "menu": {"next": "a"},
    "note": {},
    "note_fails": {"fail": "bad note"},
    "note_jumps": {"goto": "b"},
    "note_jumps_lost": {"goto": "lost"},
    "note_stores": {"set": {"noted": True}},
    "inline": {"set": {"inline": 1}},
    "inline_fails": {"fail": "bad inline"},
    "inline_jumps": {"goto": "c"},
}
DIRECT = ["to_c", "bad_direct", "hush"]


def fn(name, **more):
    return {"name": name, **more}


def act(kind, handler=None, **fields):
    return {"type": kind, **({"handler": handler} if handler else {}), **fields}


NODES = {
    "a": {"role_message": "Be kind.", "task_messages": msg("a"), "metadata": {"step": 1},
          "functions": [fn("look"), fn("store"), fn("to_b", metadata={"exit": "b"}), fn("to_c"), fn("hush"), fn("fails"), fn("to_talk")]},
    "b": {"task_messages": msg("b") + msg("b2"), "functions": [fn("to_c", metadata={"exit": "c"}), fn("jump"), fn("to_wait"), fn("yaml"), fn("menu")], "respond_immediately": False,
          "post_actions": [act("tts_say", text="after b"), act("note", "note")]},
    "c": {"task_messages": msg("c"), "context_strategy": "reset", "functions": [fn("to_b"), fn("to_lost"), fn("jump_lost"), fn("bad_direct"), fn("to_talk")], "parent": "p"},
    "lost": {"task_messages": msg("lost"), "pre_actions": [act("nobody")]},
    "talk": {"task_messages": msg("talk"), "functions": [fn("jump_talk"), fn("to_b"), fn("look")],
             "pre_actions": [act("tts_say", text="one"), act("tts_say", text="two", append_text_to_context=False), act("note", "note", x=1)],
             "post_actions": [act("function", "inline"), act("tts_say", text="bye")]},
    "wait": {"task_messages": msg("{{ name }} {{ order.size }}"), "render_placeholders": True, "role_message": "R {{name}}",
             "pre_actions": [act("tts_say", text="hi {{ name }}"), act("function", "inline_jumps"), act("custom", "note_stores", text="{{ name }}")], "functions": [fn("to_c")]},
    "plain": {"task_messages": msg("{{ name }}"), "role_messages": msg("old role"), "post_actions": [act("tts_say"), act("function"), act("note", "note")]},
    "both": {"task_messages": [], "role_messages": msg("old role"), "role_message": "new role", "functions": []},
    "end": {"task_messages": msg("end"), "pre_actions": [act("tts_say", text="so")], "post_actions": [act("end_conversation", text="goodbye", append_text_to_context=False), act("note", "note")]},
    "end2": {"task_messages": msg("end2"), "respond_immediately": False, "post_actions": [act("end_conversation")]},
    "fail1": {"task_messages": msg("f"), "pre_actions": [act("tts_say", text="oh"), act("flaky", "note_fails"), act("tts_say", text="never")]},
    "fail2": {"task_messages": msg("f"), "post_actions": [act("function", "inline_fails"), act("tts_say", text="still")]},
    "fail3": {"task_messages": msg("f"), "pre_actions": [act("", None)]},
    "nest": {"task_messages": msg("nest"), "pre_actions": [act("hop", "note_jumps"), act("tts_say", text="n")], "functions": [fn("to_c")]},
    "nest_lost": {"task_messages": msg("nest"), "pre_actions": [act("hop2", "note_jumps_lost")]},
    "late": {"task_messages": msg("late"), "respond_immediately": False, "post_actions": [act("function", "inline_jumps"), act("tts_say", text="z")]},
    "sum": {"task_messages": msg("sum"), "context_strategy": {"prompt": "Sum up."}, "functions": [fn("to_b")]},
    "sum_role": {"task_messages": msg("sum"), "context_strategy": {"prompt": "Sum up."}, "role_messages": msg("role")},
}
GLOBALS = [fn("help"), fn("menu", metadata={"g": 1})]

FLOW = {
    "initial_node": "start",
    "nodes": {
        "start": {"role_message": "You are {{ who }}.", "task_messages": msg("start {{ who }}"), "metadata": {"m": [1]},
                  "functions": [{"name": "pick", "transition_to": {"field": "s", "cases": {"ok": "check", "true": "done", "3": "start"}, "default": "start"}, "metadata": {"f": 1}},
                                {"name": "go", "transition_only": True, "description": "Go on.", "transition_to": "check", "metadata": {"t": 1}},
                                {"name": "keep"}, {"name": "strict", "transition_to": {"field": "s", "cases": {"a": "done"}}}]},
        "check": {"flow": "verify", "return_to": "again"},
        "again": {"flow": "verify", "return_to": "done"},
        "done": {"task_messages": msg("bye \\{{ who }}"), "context_strategy": "reset", "respond_immediately": False,
                 "pre_actions": [{"type": "tts_say", "text": "ok {{ who }}"}, {"type": "log", "handler": "note", "text": "{{ who }}"}], "post_actions": [{"type": "end_conversation", "text": "bye {{ who }}"}]},
    },
    "global_functions": [{"name": "restart", "transition_to": "check"}],
    "flows": {"verify": {"initial_node": "ask", "nodes": {
        "ask": {"task_messages": msg("ask"), "functions": [{"name": "answer", "transition_to": {"field": "s", "cases": {"ok": "return", "no": "ask"}}}]},
        "extra": {"task_messages": msg("extra {{ nobody }}"), "functions": [{"name": "answer", "transition_to": "return"}]}}}},
}
# Each call of a flow's tool answers with its arguments' `r` and `next`.
FLOW_TOOLS = ["pick", "keep", "strict", "restart", "answer"]


class Run:
    def __init__(self, script):
        self.script, self.log, self.queue = script, [], []
        self.in_progress, self.settle, self.waiting = set(), {}, []
        self.answer, self.timed_out = None, None
        self.worker = Mock()
        self.worker.queue_frame = self.queue_frame
        self.worker.queue_frames = self.queue_frames
        self.worker.event_handler = lambda name: lambda f: setattr(self, "reached", f)
        context = LLMContext(messages=json.loads(json.dumps(CONTEXT))) if script.get("context", True) else None
        user, assistant = Mock(), Mock()
        user._context = context
        type(assistant).has_function_calls_in_progress = property(lambda _: bool(self.in_progress))
        pair = Mock()
        pair.user.return_value, pair.assistant.return_value = user, assistant
        llm = Mock()
        llm.run_inference = self.run_inference
        self.flow = None
        if script["kind"] == "flow":
            self.flow = Flow(FlowConfig.model_validate(FLOW), handlers=self.flow_handlers())
            globals_ = self.flow.global_functions
        else:
            globals_ = [self.function(f) for f in GLOBALS] if script.get("globals") else []
        self.m = FlowManager(llm=llm, context_aggregator=pair, worker=self.worker, context_strategy=strategy(script.get("strategy")), global_functions=globals_)
        for k, v in script.get("state", {}).items():
            self.m.state[k] = v
        self.m.add_event_handler("on_node_entered", self.entered)
        # Upstream waits for this even when no action has ever started, such as after a `tts_say`
        # without text, and then waits forever. The port goes on, as upstream does once an action has ended.
        self.m._action_manager._ongoing_actions_finished_event.set()
        self.tools = {}

    # The pipeline.
    async def queue_frame(self, frame):
        self.log.append(self.shown(frame))
        self.queue.append(frame)

    async def queue_frames(self, frames):
        for f in frames:
            await self.queue_frame(f)

    def shown(self, f):
        match f:
            case LLMUpdateSettingsFrame():
                return ["settings", f.delta.system_instruction]
            case LLMMessagesAppendFrame():
                return ["append", json.loads(json.dumps(f.messages))]
            case LLMMessagesUpdateFrame():
                return ["update", json.loads(json.dumps(f.messages))]
            case LLMSetToolsFrame():
                tools = f.tools.standard_tools if f.tools else []
                self.tools = {**self.tools, **{t.name: t.handler for t in tools}}
                return ["tools", [t.name for t in tools]]
            case LLMRunFrame():
                return ["run"]
            case TTSSpeakFrame():
                return ["say", f.text, f.append_to_context]
            case EndFrame():
                return ["end"]
            case ActionFinishedFrame() | FunctionActionFrame():
                return ["mark"]
            case RTVIFlowNodeEnteredFrame():
                return ["rtvi", f.data.model_dump(exclude_none=True)]
        raise TypeError(f)

    # Handlers.
    async def behave(self, name):
        b = HANDLERS[name]
        self.m.state.update(b.get("set", {}))
        if "goto" in b:
            await self.m.set_node_from_config(self.node(b["goto"]))
        if "fail" in b:
            raise RuntimeError(b["fail"])
        return b

    def tool(self, name):
        async def run(args, flow_manager):
            self.log.append(["call", name, dict(args)])
            b = await self.behave(name)
            if b.get("bare"):
                return b["result"]
            to = b["next"]
            return b.get("result"), {"stay": None, "quiet": NO_RESPONSE, "yaml": TRANSITION_IN_YAML}.get(to) if to in ("stay", "quiet", "yaml") else self.node(to)

        return run

    def action(self, name):
        async def run(action, flow_manager):
            shown = {k: v for k, v in action.items() if k != "handler"}
            self.log.append(["action", name, shown])
            await self.behave(name)

        return run

    async def entered(self, m, e):
        self.log.append(["entered", {k: v for k, v in e.__dict__.items() if v is not None}, sorted(m.state)])

    def flow_handlers(self):
        def make(name):
            async def body(flow_manager, r, next):
                self.log.append(["call", name, {"r": r, "next": next}])
                if next == "node":
                    return r, {"task_messages": []}
                if next == "bare":
                    return r
                return r, {"none": None, "quiet": NO_RESPONSE, "yaml": TRANSITION_IN_YAML}[next]

            scope = {"body": body, "Any": object}
            exec(f"async def {name}(flow_manager, r: dict, next: str):\n    '''Do {name}.'''\n    return await body(flow_manager, r, next)\n", scope)
            return scope[name]

        return {**{n: make(n) for n in FLOW_TOOLS}, "note": self.action("note")}

    def function(self, f):
        handler = self.tool(f["name"])
        if f["name"] in DIRECT:
            scope = {"handler": handler}
            exec(f"async def {f['name']}(flow_manager, x: int = 0):\n    '''D {f['name']}.'''\n    return await handler(({{}} if x == 0 else {{'x': x}}), flow_manager)\n", scope)
            return scope[f["name"]]
        return FlowsFunctionSchema(name=f["name"], description="d", properties={}, required=[], handler=handler, metadata=f.get("metadata"))

    def node(self, name):
        if self.flow:
            return self.flow.node(name)
        n = json.loads(json.dumps(NODES[name]))
        n["name"] = name
        if "functions" in n:
            n["functions"] = [self.function(f) for f in n["functions"]]
        for key in ("pre_actions", "post_actions"):
            for a in n.get(key, []):
                if "handler" in a:
                    a["handler"] = self.action(a["handler"])
        if "context_strategy" in n:
            n["context_strategy"] = strategy(n["context_strategy"])
        return n

    async def run_inference(self, context, system_instruction):
        self.log.append(["inference", [m["content"] for m in context.get_messages()], system_instruction])
        self.answer = asyncio.get_running_loop().create_future()
        return await self.answer

    async def wait_for(self, coro, timeout):
        self.timed_out = asyncio.get_running_loop().create_future()
        task = asyncio.ensure_future(coro)
        await asyncio.wait([task, self.timed_out], return_when=asyncio.FIRST_COMPLETED)
        self.timed_out, late = None, self.timed_out
        self.answer = None
        if late.done():
            task.cancel()
            raise TimeoutError
        return task.result()

    # Steps.
    def spawn(self, coro):
        async def watch():
            try:
                await coro
            except Exception as e:
                self.log.append(["error", type(e).__name__ if type(e).__name__ in ("FlowError", "FlowTransitionError", "FlowInitializationError") else "FlowError", str(e)])

        self.waiting.append(asyncio.ensure_future(watch()))

    async def call(self, name, args, call_id):
        self.in_progress.add(call_id)

        async def result(value, *, properties=None):
            self.log.append(["result", call_id, json.loads(json.dumps(value)), properties.run_llm if properties else None])
            self.settle[call_id] = properties.on_context_updated if properties else None

        p = Mock()
        p.arguments, p.result_callback = args, result
        await self.tools[name](p)

    async def step(self, s):
        self.log = []
        op = s[0]
        if op == "init":
            self.spawn(self.m.initialize(self.node(s[1]) if s[1] else None))
        elif op == "node":
            self.spawn(self.m.set_node_from_config(self.node(s[1])))
        elif op == "call":
            self.spawn(self.call(s[1], s[2], s[3]))
        elif op == "settle":
            self.in_progress.discard(s[1])
            after = self.settle.pop(s[1])
            if after:
                self.spawn(after())
        elif op == "cancel":
            self.in_progress.discard(s[1])
            self.settle.pop(s[1], None)
        elif op == "sink":
            frames, self.queue = self.queue, []
            for f in frames:
                if isinstance(f, (ActionFinishedFrame, FunctionActionFrame)):
                    self.spawn(self.reached(self.worker, f))
                    await self.quiet()
        elif op == "bot":
            self.spawn(self.reached(self.worker, BotStoppedSpeakingFrame()))
        elif op == "summary":
            self.answer.set_result(s[1])
        elif op == "timeout":
            self.timed_out.set_result(None)
        elif op == "register":
            self.m.register_action(s[1], self.action(s[2]))
        await self.quiet()
        return {"do": s, "log": self.log, "at": self.m.current_node, "ongoing": self.m._action_manager._ongoing_actions_count}

    async def quiet(self):
        for _ in range(60):
            await asyncio.sleep(0)

    def close(self):
        for t in self.waiting:
            t.cancel()


def strategy(s):
    if s is None:
        return None
    if isinstance(s, dict):
        return ContextStrategyConfig(strategy=ContextStrategy.RESET_WITH_SUMMARY, summary_prompt=s["prompt"])
    return ContextStrategyConfig(strategy=ContextStrategy(s))


async def play(script, steps):
    r = Run(script)
    manager_module.asyncio = type("A", (), {"wait_for": staticmethod(r.wait_for)})
    out = [await r.step(s) for s in steps]
    r.close()
    return {**script, "steps": out}


async def generate(rng, script):
    r = Run(script)
    manager_module.asyncio = type("A", (), {"wait_for": staticmethod(r.wait_for)})
    out, calls = [], 0
    names = list(r.flow._nodes) if r.flow else list(NODES)
    first = "start" if r.flow else rng.choice([None, "a", "a", "talk", "b", *names])
    out.append(await r.step(["init", first]))
    for _ in range(rng.randrange(4, 12)):
        choices = ["sink"] * 3 + ["bot"] * 2 + ["node"]
        if r.m._current_functions:
            choices += ["call"] * 6
        choices += ["settle"] * (5 * len(r.settle)) + ["cancel"] * len(r.settle)
        if r.answer is not None and not r.answer.done():
            choices += ["summary"] * 4 + ["timeout"] * 2
        op = rng.choice(choices)
        if op == "node":
            s = [op, rng.choice(names)]
        elif op == "call":
            calls += 1
            name = rng.choice(sorted(r.m._current_functions))
            args = {}
            if r.flow and name != "go":
                value = rng.choice([{"s": "ok"}, {"s": "ok"}, {"s": True}, {"s": "TRUE"}, {"s": 3}, {"s": "no"}, {"s": None}, {"t": 1}, {"s": "a"}, "ok", None, [1]])
                args = {"r": value, "next": rng.choice(["yaml"] * 7 + ["quiet", "none", "node", "bare"])}
            s = [op, name, args, f"c{calls}"]
        elif op in ("settle", "cancel"):
            s = [op, rng.choice(sorted(r.settle))]
        elif op == "summary":
            s = [op, rng.choice(["They met.", "", None])]
        else:
            s = [op]
        out.append(await r.step(s))
    r.close()
    return {**script, "steps": out}


SCRIPTS = [
    ({}, [["node", "a"], ["init", None], ["node", "a"], ["init", "b"]]),
    ({"globals": True}, [["init", "a"], ["call", "to_b", {}, "c1"], ["settle", "c1"], ["bot"], ["sink"], ["bot"], ["call", "menu", {}, "c2"], ["settle", "c2"]]),
    # Two calls at once: the last one to choose a node wins, once both are over.
    ({}, [["init", "a"], ["call", "to_b", {}, "c1"], ["call", "to_c", {}, "c2"], ["settle", "c1"], ["settle", "c2"]]),
    ({}, [["init", "a"], ["call", "to_b", {}, "c1"], ["call", "look", {}, "c2"], ["settle", "c1"], ["settle", "c2"], ["call", "to_c", {}, "c3"], ["settle", "c3"]]),
    ({}, [["init", "a"], ["call", "to_b", {}, "c1"], ["cancel", "c1"], ["call", "look", {}, "c2"], ["settle", "c2"], ["call", "to_c", {}, "c3"], ["settle", "c3"]]),
    ({}, [["init", "talk"], ["bot"], ["sink"], ["sink"], ["bot"], ["sink"]]),
    # A node that fails brings back what the last one had yet to do.
    ({}, [["init", "b"], ["node", "lost"], ["bot"], ["sink"]]),
    ({}, [["init", "b"], ["node", "fail1"], ["bot"], ["sink"], ["bot"], ["sink"], ["bot"]]),
    ({}, [["init", "b"], ["node", "nest_lost"], ["bot"], ["sink"]]),
    ({}, [["init", "b"], ["node", "nest"], ["bot"], ["sink"], ["bot"]]),
    ({}, [["init", "lost"], ["init", "a"]]),
    ({}, [["init", "end"], ["sink"], ["bot"], ["node", "a"], ["bot"]]),
    ({}, [["init", "end2"], ["bot"], ["node", "talk"], ["sink"], ["sink"]]),
    ({"state": {"name": "Bo", "order": {"size": 2}}}, [["init", "wait"], ["sink"], ["sink"], ["sink"], ["bot"]]),
    ({}, [["init", "wait"], ["init", "a"], ["node", "wait"]]),
    ({}, [["init", "a"], ["register", "tts_say", "note"], ["node", "talk"], ["sink"]]),
    ({}, [["init", "a"], ["register", "note", "note_fails"], ["node", "talk"], ["sink"], ["node", "plain"]]),
    ({"strategy": {"prompt": "P"}}, [["init", "a"], ["summary", "S"], ["node", "b"], ["timeout"], ["node", "both"]]),
    ({"strategy": {"prompt": "P"}, "context": False}, [["init", "a"]]),
    ({}, [["init", "sum"], ["summary", None], ["node", "sum_role"], ["summary", "S"], ["node", "sum"], ["node", "a"], ["timeout"]]),
    ({"strategy": "reset"}, [["init", "a"], ["node", "both"], ["node", "plain"], ["node", "plain"]]),
]


async def main(out):
    rng = random.Random(11)
    runs = [await play({"kind": "nodes", **s}, steps) for s, steps in SCRIPTS]
    for i in range(80):
        s = {"kind": "nodes"}
        if rng.random() < 0.4:
            s["globals"] = True
        if rng.random() < 0.3:
            s["strategy"] = rng.choice(["reset", "append", {"prompt": "P"}, {"prompt": "P"}])
        if rng.random() < 0.6:
            s["state"] = {"name": "Bo", "order": {"size": 2}}
        runs.append(await generate(rng, s))
    for i in range(40):
        runs.append(await generate(rng, {"kind": "flow", "state": {"who": rng.choice(["Ann", 5, {"a": "b"}])}}))
    data = {"context": CONTEXT, "handlers": HANDLERS, "direct": DIRECT, "nodes": NODES, "globals": GLOBALS, "flow": FLOW, "flow_tools": FLOW_TOOLS, "runs": runs}
    pathlib.Path(out, "runs.json").write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n")


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
