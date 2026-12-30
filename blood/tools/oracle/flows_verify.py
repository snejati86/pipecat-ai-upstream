#!/usr/bin/env python3
"""A second set of flow cases, written while checking the port against upstream.

usage: <python with pipecat installed> tools/oracle/flows_verify.py testdata/flows/more.json [scale]

Writes scalars, YAML and JSON documents, placeholders and conversations in the forms `flows.py` and
`flows_runs.py` record them in. `scale` multiplies the number of generated ones.
"""
import asyncio, json, pathlib, random, sys
from unittest.mock import Mock

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).parent))

import yaml

import flows
import flows_runs
from pipecat.flows import FlowConfig, FlowManager

HAND_DOCS = [
    # More than one merge key, of which PyYAML takes all.
    "x: &x {role_message: X, respond_immediately: no}\ny: &y {role_message: Y}\ninitial_node: a\nnodes: {a: {<<: *x, <<: *y, task_messages: []}}\n",
    "initial_node: a\nnodes:\n  p: &x {role_message: X, respond_immediately: no, task_messages: []}\n  q: &y {role_message: Y, task_messages: []}\n  a:\n    <<: *x\n    <<: *y\n  b:\n    <<: [*y, *x]\n    <<: *x\n",
    "initial_node: a\nnodes: {a: {<<: 5, task_messages: []}}\n",
    "initial_node: a\nnodes: {a: {<<: [5], task_messages: []}}\n",
    "initial_node: a\nnodes: {a: {<<: [], task_messages: []}}\n",
    "initial_node: a\nnodes: {a: {'<<': {role_message: r}, task_messages: []}}\n",
    "initial_node: a\nnodes: {a: {task_messages: [], <<: {role_message: r, task_messages: 5}}}\n",
    # A string that starts with a NUL is a string.
    'initial_node: "\\0a"\nnodes: {"\\0a": {task_messages: [{role: "\\0", content: "\\0x"}], metadata: {"\\0k": "\\0v"}}}\n',
    'initial_node: "\\0inf"\nnodes: {"\\0inf": {task_messages: [], pre_actions: [{type: c, "\\0k": "\\0v"}]}}\n',
    "initial_node: a\nnodes: {a: {task_messages: [], metadata: {i: .inf}}}\n",
    "initial_node: a\nnodes: {a: {task_messages: [], respond_immediately: .inf}}\n",
    "initial_node: a\nnodes: {a: {task_messages: [], respond_immediately: .nan, metadata: {n: .nan}}}\n",
    "initial_node: a\nnodes: {a: {task_messages: [], respond_immediately: 0b1}}\n",
    "initial_node: a\nnodes: {a: {task_messages: [], respond_immediately: 1.0, metadata: 2020-01-01}}\n",
    "- initial_node: a\n", "null\n", "5\n", "--- \n...\n", "# only\n",
    "initial_node: a\nnodes: {a: {task_messages: []}}\n...\n",
    "%YAML 1.1\n---\ninitial_node: a\nnodes: {a: {task_messages: []}}\n",
    "{\"initial_node\": \"a\", \"nodes\": {\"a\": {\"task_messages\": []}}}",
    "initial_node: a\nnodes:\n\ta: {task_messages: []}\n",
    "initial_node: a b  # c\nnodes: {a b: {task_messages: [], role_message: x#y}}\n",
    "initial_node: a\nnodes:\n  a:\n    task_messages: []\n    role_message: one\n      two\n\n      three\n",
    "initial_node: a\nnodes:\n  a:\n    task_messages: []\n    role_message: |-\n      one\n      two\n\n",
    "initial_node: a\nnodes:\n  a:\n    task_messages: []\n    role_message: >+\n      one\n        two\n      three\n\n",
    "initial_node: a\nnodes:\n  a:\n    task_messages: []\n    role_message: \"one\\n\n      two \\\n      three \\u00e9\\x41\"\n",
    "initial_node: a\nnodes:\n  a:\n    task_messages: []\n    role_message: 'it''s\n\n      two'\n",
    "initial_node: a\nnodes: {a: {task_messages: [], role_message: !!int 5}}\n",
    "initial_node: a\nnodes: {a: {task_messages: [], metadata: {a: !!float 5, b: !!int '7', c: !!bool 'yes', d: !!null ''}}}\n",
    "initial_node: a\nnodes: {a: {task_messages: [], functions: [{name: f, transition_to: {field: s, cases: {1.50: a, 1e3: a, 1e+3: a, -0.0: a, ~: a, True: a, 'true': a, 0x10: a}}}]}}\n",
    "initial_node: a\nnodes: {a: {task_messages: [], functions: [{name: f, transition_to: {field: s, cases: {}}}]}}\n",
    "initial_node: a\nnodes: {a: {task_messages: [], functions: [{name: f, transition_to: {field: s, cases: {x: a}, default: ''}}]}}\n",
    "initial_node: ''\nnodes: {'': {task_messages: [], functions: [{name: f, transition_to: ''}, {name: '', transition_to: {field: '', cases: {x: ''}, default: ''}}]}}\n",
    "initial_node: a\nnodes: {a: {task_messages: [], pre_actions: [{type: '', handler: ''}, {type: function, handler: ''}]}}\n",
    "initial_node: a\nnodes: {a: {task_messages: [], pre_actions: [{type: tts_say, handler: ''}]}}\n",
    "initial_node: a\nflows: {}\nnodes: {a.b: {task_messages: []}, a: {task_messages: []}}\n",
    "initial_node: a\nnodes: {a: {flow: s, return_to: ''}}\nflows: {s: {initial_node: x, nodes: {x: {task_messages: []}}}}\n",
    "initial_node: a\nnodes: {a: {flow: ''}}\nflows: {'': {initial_node: x, nodes: {x: {task_messages: []}}}}\n",
    "initial_node: a\nnodes: {a: {flow: s, respond_immediately: true, task_messages: [], functions: []}}\nflows: {s: {initial_node: x, nodes: {x: {task_messages: []}}}}\n",
    "initial_node: a\nnodes: {a: &a {task_messages: [], metadata: {self: *a}}}\n",
    "initial_node: a\nnodes: {a: &x {task_messages: []}, b: *x, c: &x {task_messages: [], role_message: r}, d: *x}\n",
    "? initial_node\n: a\n? nodes\n: {a: {task_messages: []}}\n",
    "initial_node: a\nnodes: {a: {task_messages: [], role_message: https://x.y/z:1}}\n",
    "initial_node: a\nnodes: {a: {task_messages: [], metadata: {a: 1:59:59:59:59:59:59:59:59:59:59:59:59}}}\n",
    "initial_node: a\nnodes: {a: {task_messages: [], metadata: {a: 0xffffffffffffffffffff, b: 0b11111111111111111111111111111111111111111111111111111111111111111111, c: 07777777777777777777777777, d: -0x1}}}\n",
    # Eight levels of a mapping merged with itself: nothing in it, but it doubles each time.
    "a0: &a0 {}\n" + "".join(f"a{i}: &a{i} {{<<: [*a{i-1}, *a{i-1}]}}\n" for i in range(1, 9)),
]
HAND_JSON = [
    "", "nul", "[]", "null", "{\"initial_node\": \"a\"", "{\"initial_node\": \"a\", \"initial_node\": \"b\", \"nodes\": {\"b\": {\"task_messages\": []}, \"b\": {\"task_messages\": [], \"role_message\": \"r\"}}}",
    '{"initial_node": "\\u0000a", "nodes": {"\\u0000a": {"task_messages": [{"role": "\\u0000", "content": "\\u0000x"}], "metadata": {"\\u0000k": "\\u0000v"}}}}',
    '{"initial_node": "a", "nodes": {"a": {"task_messages": [], "\\u0000x": 1}}}',
    '{"initial_node": "a", "nodes": {"a": {"task_messages": [], "respond_immediately": 1e0, "metadata": {"n": 1.50, "m": -0, "k": 1E5, "b": 123456789012345678901234567890}}}}',
    '{"initial_node": "a", "nodes": {"a": {"task_messages": [], "respond_immediately": 1e400}}}',
    '{"initial_node": "a", "nodes": {"a": {"task_messages": [], "respond_immediately": 100000000000000000000}}}',
    '{"initial_node": "a", "nodes": {"a": {"task_messages": [], "respond_immediately": " true"}}}',
    '{"initial_node": "\\ud83d\\ude00", "nodes": {"\\ud83d\\ude00": {"task_messages": [], "role_message": "\\u00e9"}}}',
]


def finite(v):
    """`v` with infinities and NaN, which JSON has not, as text."""
    if isinstance(v, dict):
        return {k: finite(x) for k, x in v.items()}
    if isinstance(v, list):
        return [finite(x) for x in v]
    return str(v) if isinstance(v, float) and v - v != 0 else v


def scalar_texts(r, n):
    pools = ["0123456789_:.", "01_xXbBfF-", "-+.0123456789eE_", "0123456789-: tTzZ.+", "yYnNoOfFtTrRuUeEsSaAlL~", ":0159."]
    for _ in range(n):
        yield "".join(r.choice(p) for p in [r.choice(pools)] for _ in range(r.randrange(1, r.choice([4, 8, 14, 24]))))


def scalars(r, scale):
    fixed = ["1" + ":59" * 12, "1" + ":59" * 9, "1" + ":0" * 40, "1" + ":59" * 12 + ".5", "9" * 400 + ".0", "9" * 30 + ":1", "0x" + "f" * 30, "0b" + "1" * 80, "-0x" + "f" * 17, "0" + "7" * 30, "-00", "-0b0", "1e+400", "1.0e+400", "1.5e-400", "0_", "0b_1", "1_:30",
             "2020-13-45", "1:1_0", "1_1:10", "1_1:10.1_1", "._1", ".1_", "1._", "12345678901234567890.5", "0.1e+22", "1.0e+16", "1.0e-5", "123456789012345680.0", "0.0001", "0.00001", "+.inf", "--1", "+-1", "1 2", "1:30:"]
    rows = []
    for t in dict.fromkeys(fixed + list(scalar_texts(r, 60 * scale))):
        t = t.strip()
        text = "- " + t
        try:
            v = yaml.safe_load(text)
        except (yaml.YAMLError, ValueError, OverflowError):
            continue
        if isinstance(v, list) and len(v) == 1 and (not isinstance(v[0], (dict, list))):
            rows.append([t, type(v[0]).__name__, str(v[0])])
    return rows


SNIPPETS = ["yes", "No", "1", "1.0", "0", "~", "x", "'x'", "2020-01-02", "0x1", "1:30", "\"\"", "[]", "{}", "[1, a]", "{a: 1}", "{1: a}", "{yes: b}", ".inf", "&k v", "!!str 1", "!!str yes", "a", "b", "return", "s", "append", "reset", "{field: s, cases: {on: a}}",
            "{field: s, cases: {1: b, '1': a}}", "{field: s, cases: {1: b, 1.0: a}, default: ~}", "{field: 1, cases: [a]}", "{cases: {a: a}}", "{<<: {field: s}, cases: {FALSE: b}}", "function", "tts_say", "5.", "-1", "off", "T", "\"y \""]
FIELDS = {
    "top": ["initial_node", "nodes", "flows", "global_functions", "zz"],
    "node": ["task_messages", "role_message", "functions", "pre_actions", "post_actions", "context_strategy", "respond_immediately", "metadata", "flow", "return_to", "zz", "yes", "3", "~"],
    "function": ["name", "transition_only", "description", "transition_to", "metadata", "on", "2.0"],
    "action": ["type", "handler", "text", "append_text_to_context", "9"],
}


def generated_doc(r):
    def fill(kind, base):
        base = dict(base)
        for _ in range(r.choice([0, 0, 1, 1, 2])):
            k = r.choice(FIELDS[kind])
            if r.random() < 0.2:
                base.pop(k, None)
            else:
                base[k] = r.choice(SNIPPETS)
        return "{" + ", ".join(f"{k}: {v}" for k, v in base.items()) + "}"

    def function(name):
        return fill("function", {"name": name, "transition_to": r.choice(["a", "b", "{field: s, cases: {ok: a, no: b}}", "~"])})

    def node(names):
        base = {"task_messages": "[{role: r, content: c}]"}
        if r.random() < 0.6:
            base["functions"] = "[" + ", ".join(function(n) for n in r.sample(names, r.randrange(1, 3))) + "]"
        if r.random() < 0.4:
            base["pre_actions"] = "[" + fill("action", {"type": r.choice(["tts_say", "function", "end_conversation", "mine"]), **({"handler": "h"} if r.random() < 0.5 else {})}) + "]"
        return fill("node", base)

    top = {"initial_node": "a", "nodes": "{a: " + node(["f", "g", "h"]) + ", b: " + r.choice(["{flow: s, return_to: a}", "{flow: s}", node(["f", "g"])]) + "}"}
    if r.random() < 0.5:
        top["global_functions"] = "[" + function(r.choice(["f", "z"])) + "]"
    if "flow: s" in top["nodes"] or r.random() < 0.1:
        top["flows"] = "{s: {initial_node: a, nodes: {a: " + node(["f", "i"]) + ", b: " + fill("node", {"task_messages": "[]", "functions": "[{name: k, transition_to: return}]"}) + "}}}"
    return fill("top", top)


def docs(r, scale):
    rows = [("yaml", t) for t in HAND_DOCS] + [("json", t) for t in HAND_JSON]
    rows += [("yaml", generated_doc(r)) for _ in range(90 * scale)]
    out = []
    for kind, text in dict.fromkeys(rows):
        load = FlowConfig.from_json if kind == "json" else FlowConfig.from_yaml
        try:
            got = flows.outcome(lambda: load(text))
        except RecursionError:
            got = {"error": "yaml"}
        if kind == "json" and "error" in got and "mapping" not in got["error"]:
            got = {"error": "not valid JSON"}
        # A default of "" is none, for upstream too, and the port has only the one.
        got = json.loads(json.dumps(got).replace(', "default": ""', ""))
        # What the port refuses and upstream does not is in STATUS.md.
        if "nan" in text or ("config" in got and ".inf" in text):
            continue
        if "cyclic" in str(got):
            got = {"error": "yaml"}
        out.append({"kind": kind, "text": text, **got})
    return out


def placeholders(r, scale):
    state = {"a": "A", "b_1": {"c": {"d": "{{ a }}"}, "n": None}, "l": [1, 2.50, "x"], "f": 1e16, "g": 1e-5, "big": 10**30, "neg": -0.0, "e": "", "é": 1, "deep": {"é": 2, "": 3}}
    m = FlowManager(llm=Mock(), context_aggregator=Mock(), worker=Mock())
    m.state.update(state)
    parts = ["{{", "}}", "{", "}", "\\", " ", "a", "b_1", ".", "c", "d", "l", "f", "g", "big", "neg", "e", "é", "deep", "\n", "\u00a0", "\u200b", "\x1f", "{{ a }}", "{{a}}", "{{ b_1.c }}", "{{ b_1.c.d }}", "{{b_1.n}}", "{{ b_1.x }}", "{{ l }}", "{{ l.x }}", "{{ f }}{{ g }}", "{{ big }}{{ neg }}", "{{ e }}", "0"]
    rows = []
    for t in dict.fromkeys("".join(r.choice(parts) for _ in range(r.randrange(1, 9))) for _ in range(80 * scale)):
        node = {"task_messages": [{"role": "developer", "content": t}], "render_placeholders": True}
        try:
            rows.append([t, m._prepare_node("n", node)["task_messages"][0]["content"], None])
        except Exception as e:
            rows.append([t, None, str(e)])
    return {"state": state, "cases": rows}


act, fn, msg = flows_runs.act, flows_runs.fn, flows_runs.msg
# What an action's text and flag may be besides text and a boolean, and nodes that go into each other.
MORE_NODES = {
    "odd": {"task_messages": msg("odd") + [{"role": "user"}, {"role": "user", "content": [{"type": "text", "text": "{{ name }}"}]}], "render_placeholders": True, "role_message": "", "role_messages": msg("legacy"),
            "pre_actions": [act("tts_say", text=0), act("tts_say", text=False), act("tts_say", text="x", append_text_to_context=0), act("tts_say", text="y", append_text_to_context=""), act("tts_say", text="z", append_text_to_context=None), act("tts_say", text="w", append_text_to_context="no")],
            "functions": [fn("to_c"), fn("look"), fn("to_b", metadata={"exit": 1})]},
    "odd_end": {"task_messages": msg("x"), "pre_actions": [act("end_conversation", text=False, append_text_to_context=[]), act("note", "note")]},
    "odd_end2": {"task_messages": msg("x"), "post_actions": [act("end_conversation", text="t", append_text_to_context=[])]},
    "dup": {"task_messages": msg("dup"), "functions": [fn("to_b", metadata={"one": 1}), fn("to_b"), fn("to_c", metadata={}), fn("to_c", metadata={"two": 2})]},
    "defer": {"task_messages": msg("defer"), "respond_immediately": False, "post_actions": [act("tts_say", text="d1"), act("hop", "note_jumps"), act("tts_say", text="never?")], "functions": [fn("to_talk"), fn("jump")]},
    "defer2": {"task_messages": msg("defer2"), "respond_immediately": False, "post_actions": [act("function", "inline_fails"), act("flaky", "note_fails"), act("note", "note")], "functions": [fn("store"), fn("fails"), fn("to_lost")]},
    "miss": {"task_messages": msg("{{ name }} \\{{ x }} {{ order.size.x }}"), "render_placeholders": True},
    "post_miss": {"task_messages": msg("ok"), "render_placeholders": True, "post_actions": [act("tts_say", text="{{ zz }}")]},
    "hops": {"task_messages": msg("hops"), "pre_actions": [act("hops", "hops"), act("tts_say", text="h")]},
    "hops_lost": {"task_messages": msg("hops"), "pre_actions": [act("hops_lost", "hops_lost"), act("tts_say", text="h")]},
    "cross": {"task_messages": msg("{{ inline }}"), "render_placeholders": True, "pre_actions": [act("function", "inline"), act("note", "note"), act("function", "inline_fails"), act("tts_say", text="after")], "post_actions": [act("tts_say", text="p"), act("note", "note_stores")]},
}


class Run(flows_runs.Run):
    """A run in which more than one node may be waiting for its summary."""

    def __init__(self, script):
        self.waits = []
        super().__init__(script)

    def shown(self, f):
        row = super().shown(f)
        # The port's frame has a boolean here.
        return [*row[:2], bool(row[2])] if row[0] == "say" else row

    async def behave(self, name):
        b = await super().behave(name)
        if "then_goto" in b:
            await self.m.set_node_from_config(self.node(b["then_goto"]))
        return b

    async def wait_for(self, coro, timeout):
        late = asyncio.get_running_loop().create_future()
        self.waits.append(late)
        task = asyncio.ensure_future(coro)
        await asyncio.wait([task, late], return_when=asyncio.FIRST_COMPLETED)
        self.waits.remove(late)
        if late.done():
            task.cancel()
            raise TimeoutError
        return task.result()

    async def step(self, s):
        if s[0] == "timeout":
            self.timed_out = Mock()
            for late in self.waits:
                late.set_result(None)
            self.answer = None
        return await super().step(s)


async def conversations(r, scale):
    flows_runs.Run = Run
    flows_runs.NODES.update(MORE_NODES)
    flows_runs.HANDLERS.update({"to_odd": {"result": 0, "next": "odd"}, "to_defer": {"next": "defer"},
                                "hops": {"goto": "talk", "then_goto": "b"}, "hops_lost": {"goto": "lost", "then_goto": "b"}})
    flows_runs.NODES["c"]["functions"] += [fn("to_odd"), fn("to_defer")]
    # As the config of a flow, but with chained subflows, and a transition back into the node it is in.
    runs = [await flows_runs.play({"kind": "nodes", **s}, steps) for s, steps in [
        ({}, [["init", "a"], ["node", "odd"], ["sink"]]),
        ({}, [["init", "odd_end"], ["sink"], ["init", "a"]]),
        ({}, [["init", "odd_end2"], ["sink"]]),
        ({"globals": True}, [["init", "dup"], ["call", "to_b", {}, "c1"], ["settle", "c1"], ["node", "dup"], ["call", "to_c", {}, "c2"], ["settle", "c2"]]),
        ({}, [["init", "defer"], ["bot"], ["bot"], ["sink"], ["sink"], ["bot"], ["sink"]]),
        ({}, [["init", "defer2"], ["bot"], ["sink"], ["bot"]]),
        ({"state": {"name": "N", "order": {"size": "L"}}}, [["init", "miss"], ["init", "b"], ["node", "miss"], ["bot"], ["node", "post_miss"]]),
        ({}, [["init", "hops"], ["sink"], ["sink"], ["bot"]]),
        ({}, [["init", "a"], ["node", "hops_lost"], ["sink"]]),
        ({}, [["init", "fail1"], ["node", "hops"], ["sink"], ["sink"]]),
        # Two that wait go on in the order they began to; and a start that fails late stops the flow it is in.
        ({"strategy": {"prompt": "Q"}}, [["init", "talk"], ["sink"], ["node", "talk"], ["timeout"], ["sink"]]),
        ({"globals": True, "state": {"name": "N", "order": {"size": 1}}}, [["init", "fail1"], ["node", "wait"], ["sink"], ["sink"], ["call", "menu", {}, "c1"], ["settle", "c1"], ["node", "a"]]),
        ({}, [["init", "cross"], ["sink"], ["sink"], ["sink"], ["sink"]]),
    ]]
    for _ in range(25 * scale):
        s = {"kind": "nodes"}
        if r.random() < 0.4:
            s["globals"] = True
        if r.random() < 0.4:
            s["strategy"] = r.choice(["reset", {"prompt": "Q"}])
        if r.random() < 0.5:
            s["state"] = {"name": "Zoë", "order": {"size": [1.50, None]}}
        runs.append(await flows_runs.generate(r, s))
    for _ in range(12 * scale):
        runs.append(await flows_runs.generate(r, {"kind": "flow", "state": {"who": r.choice(["", 0, None, 1e22])}}))
    f = flows_runs
    return {"context": f.CONTEXT, "handlers": f.HANDLERS, "direct": f.DIRECT, "nodes": f.NODES, "globals": f.GLOBALS, "flow": f.FLOW, "flow_tools": f.FLOW_TOOLS, "runs": runs}


if __name__ == "__main__":
    out, scale = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 1
    r = random.Random(int(sys.argv[3]) if len(sys.argv) > 3 else 20)
    data = {"scalars": scalars(r, scale), "docs": docs(r, scale), "placeholders": placeholders(r, scale), "conversations": asyncio.run(conversations(r, scale))}
    pathlib.Path(out).write_text(json.dumps(finite(data), ensure_ascii=False, separators=(",", ":")) + "\n")
