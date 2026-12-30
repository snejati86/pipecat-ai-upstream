#!/usr/bin/env python3
"""Record what upstream's flows do with configs and nodes.

usage: <python with pipecat installed> tools/oracle/flows.py <pipecat checkout> testdata/flows

Writes `configs.json` (what FlowConfig makes of documents: the ones upstream's own tests use, its
example flows, and generated ones), `scalars.json` (how PyYAML reads plain scalars), and
`placeholders.json`. `flows_builds.py` records what `Flow` builds, and `flows_runs.py` running flows.
"""
import copy, json, os, pathlib, random, sys, tempfile

sys.dont_write_bytecode = True

import yaml
from loguru import logger
from pydantic import ValidationError

logger.remove()

from pipecat.flows import FlowConfig, FlowManager


def problems(e):
    """The errors of `e`, without the types Pydantic adds."""
    if isinstance(e, ValidationError):
        return [[".".join(str(x) for x in p["loc"]), p["msg"]] for p in e.errors()]
    return [["", str(e)]]


def outcome(load):
    try:
        return {"config": load().model_dump(mode="json", exclude_defaults=True)}
    except ValidationError as e:
        return {"problems": problems(e)}
    except ValueError as e:
        return {"error": str(e)}
    except yaml.YAMLError:
        return {"error": "yaml"}


def upstream_tests(checkout):
    """Every document upstream's tests load, by running those tests with the loaders watched."""
    import pytest

    seen = []
    from_yaml, from_json, validate = FlowConfig.from_yaml.__func__, FlowConfig.from_json.__func__, FlowConfig.model_validate.__func__
    inside = [False]

    def watch(kind, real):
        def f(cls, text, *args, **kwargs):
            if not inside[0] and not (kwargs or args):
                if kind != "json" and not isinstance(text, str):
                    try:
                        text_ = json.dumps(text)
                        if json.loads(text_) == text:
                            seen.append(("json", text_))
                    except TypeError:
                        pass
                elif isinstance(text, str):
                    seen.append((kind, text))
            was, inside[0] = inside[0], True
            try:
                return real(cls, text, *args, **kwargs)
            finally:
                inside[0] = was

        return classmethod(f)

    FlowConfig.from_yaml = watch("yaml", from_yaml)
    FlowConfig.from_json = watch("json", from_json)
    FlowConfig.model_validate = watch("value", validate)
    code = pytest.main(["-q", "-p", "no:cacheprovider", "-c", os.devnull, "-o", "asyncio_mode=auto", "--import-mode=importlib", "-W", "ignore",
                        f"{checkout}/tests/test_flows_config.py", f"{checkout}/tests/test_flows_flow.py"])
    assert code == 0, code
    FlowConfig.from_yaml = classmethod(from_yaml)
    FlowConfig.from_json = classmethod(from_json)
    FlowConfig.model_validate = classmethod(validate)
    return list(dict.fromkeys(seen))


BASE = {
    "initial_node": "a",
    "nodes": {
        "a": {
            "role_message": "r",
            "task_messages": [{"role": "developer", "content": "hi"}],
            "functions": [
                {"name": "f", "transition_to": {"field": "s", "cases": {"ok": "b", "true": "v"}, "default": "a"}},
                {"name": "g", "transition_only": True, "description": "go", "transition_to": "b", "metadata": {"k": [1, None]}},
            ],
            "pre_actions": [{"type": "tts_say", "text": "x"}, {"type": "function", "handler": "h"}],
        },
        "b": {"task_messages": [], "context_strategy": "reset", "respond_immediately": False, "post_actions": [{"type": "custom", "n": 1}]},
        "v": {"flow": "check", "return_to": "b", "metadata": {"m": 1}},
    },
    "global_functions": [{"name": "help"}],
    "flows": {"check": {"initial_node": "x", "nodes": {"x": {"task_messages": [], "functions": [{"name": "done", "transition_to": "return"}]}}}},
}
JUNK = [None, True, False, 0, 1, 2, 1.0, 1.5, -1, "", "a", "b", "x", "x.y", "return", "true", "TRUE", "off", "append", "function", "tts_say", "end_conversation", "check", "f", "done", "help", [], {}, ["a"], {"a": 1}, {"name": "f"}, [{"name": "z"}], [5]]
KEYS = ["name", "flow", "flows", "handler", "return_to", "transition_only", "transition_to", "description", "metadata", "default", "content", "bogus", "respond_immediately", "context_strategy", "task_messages", "functions", "nodes", "a", "b", "return", "x.y"]


def containers(v):
    if isinstance(v, (dict, list)):
        yield v
        for x in v.values() if isinstance(v, dict) else v:
            yield from containers(x)


def mutated(r):
    v = copy.deepcopy(BASE)
    for _ in range(r.choice([1, 1, 1, 2, 3])):
        c = r.choice(list(containers(v)))
        if isinstance(c, list):
            if c and r.random() < 0.7:
                i = r.randrange(len(c))
                if r.random() < 0.3:
                    del c[i]
                elif r.random() < 0.3:
                    c.append(copy.deepcopy(c[i]))
                else:
                    c[i] = copy.deepcopy(r.choice(JUNK))
            else:
                c.append(copy.deepcopy(r.choice(JUNK)))
            continue
        k = r.choice(list(c)) if c and r.random() < 0.75 else r.choice(KEYS)
        op = r.random()
        if op < 0.25:
            c.pop(k, None)
        elif op < 0.4 and k in c:
            c[r.choice(KEYS)] = c.pop(k)
        else:
            c[k] = copy.deepcopy(r.choice(JUNK))
    return v


YAML_TEXTS = [
    "", "a", "[1]", "initial_node: a\nnodes: {a: {task_messages: []}}\nnodes: {b: {task_messages: []}}\n",
    "initial_node: yes\nnodes: {yes: {task_messages: []}, 1: {task_messages: []}}",
    "initial_node: a\nnodes: {a: {task_messages: [{role: 1, content: 2020-01-02}], metadata: {d: 2020-01-02, 3: x, n: 010, h: 0x1F, f: 1.50, s: 1:30}}}",
    "initial_node: a\nnodes: {a: {task_messages: [], functions: [{name: f, transition_to: {field: s, cases: {yes: a, 1: a, 1.0: a, null: a, 'FALSE': a, 010: a}}}]}}",
    "initial_node: a\nnodes: {a: {task_messages: [], respond_immediately: off, pre_actions: [{type: c, when: 2020-01-02, 5: 1}, {type: c, d: {1: 2, when: 2020-01-02}}]}}",
    "base: &b {task_messages: [], role_message: r}\ninitial_node: a\nnodes: {a: *b}",
    "initial_node: a\nnodes:\n  a: &b\n    task_messages: []\n    role_message: r\n  c:\n    <<: *b\n    role_message: s\n  d:\n    <<: [*b, {respond_immediately: no, role_message: q}]\n",
    "initial_node: a\nnodes:\n  a: *nope\n", "initial_node: a\nnodes: [", "initial_node: a\nnodes: !foo {}\n", "initial_node: a\nnodes: !include n.yaml\n",
    "initial_node: !!str 1\nnodes: {'1': {task_messages: [], role_message: !!str yes}}", "a: 1\n---\nb: 2\n",
    "initial_node: a\nnodes: {a: {task_messages: [], metadata: {? [1] : 2}}}",
    "initial_node: 'a'\nnodes:\n  a:\n    role_message: >\n      one\n      two\n\n      three\n    task_messages:\n      - role: developer\n        content: |\n          x: y\n            z\n",
]


def configs(checkout, out):
    cases = []
    for kind, text in upstream_tests(checkout):
        cases.append((kind, text, None))
    for text in YAML_TEXTS:
        cases.append(("yaml", text, None))
    r = random.Random(7)
    for text in dict.fromkeys(json.dumps(mutated(r)) for _ in range(90)):
        cases.append(("json", text, "generated"))
    rows = []
    for kind, text, generated in cases:
        load = FlowConfig.from_json if kind == "json" else FlowConfig.from_yaml
        got = outcome(lambda: load(text))
        rows.append({"kind": kind, "text": text, **({"valid": True} if generated and "config" in got else got)})

    # Files, with includes.
    sets = []
    for d in sorted(pathlib.Path(checkout, "examples/flows/yaml").iterdir()):
        if (d / "flow.yaml").exists():
            sets.append({p.name: p.read_text() for p in sorted(d.glob("*.yaml"))})
    node = "task_messages:\n  - {role: developer, content: hi}\n"
    sets += [
        {"flow.yaml": "initial_node: a\nnodes: !include sub/nodes.yaml\n", "sub/nodes.yaml": "a: !include a.yaml\nb: !include ../b.yaml\n", "sub/a.yaml": node, "b.yaml": node},
        {"flow.yaml": "initial_node: a\nnodes: !include n.yaml\n", "n.yaml": "a: !include m.yaml\n", "m.yaml": "x: !include n.yaml\n"},
        {"flow.yaml": "initial_node: a\nnodes: !include gone.yaml\n"},
        {"flow.yaml": "initial_node: a\nnodes: !include [x]\n"},
        {"flow.json": "{\"initial_node\": \"a\", \"nodes\": {\"a\": {\"task_messages\": []}}}"},
        {"flow.yml": "initial_node: a\nnodes: {a: !include n.yaml, b: !include n.yaml}\n", "n.yaml": node},
    ]
    for files in sets:
        with tempfile.TemporaryDirectory() as tmp:
            tmp = os.path.realpath(tmp)
            for name, text in files.items():
                p = pathlib.Path(tmp, name)
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text(text)
            first = next(iter(files)) if "flow.yaml" not in files else "flow.yaml"
            try:
                got = outcome(lambda: FlowConfig.from_file(pathlib.Path(tmp, first)))
            except OSError:
                got = {"error": "cannot read"}
            rows.append({"kind": "files", "files": files, "open": first, **got})
    write(out, "configs.json", rows)


def scalars(out):
    texts = ["", "~", "null", "Null", "nULL", "yes", "Yes", "YES", "yEs", "y", "n", "on", "OFF", "True", "tRUE", "0", "-0", "+1", "-12", "1_000", "_1", "1_", "007", "08", "0o7", "010", "0_7",
             "0x1F", "0xfg", "-0x10", "0b101", "0b12", "1:30", "1:60", "-1:30", "1:5:07", "190:20:30", "0:30", "01:30", "1.5", "1.", ".5", "+.5", "-.5", "1.5e3", "1.5e+3", "1.5E-3", "1e3", "1e+3", ".5e+2",
             "1_0.2_5", "1:30.5", "1:30.5e+1", "685_230.15", "190:20:30.15", ".inf", "-.Inf", "+.INF", ".iNf", ".nan", "-.nan", ".NaN", "2020-01-02", "2020-1-2", "2020-01-02 10:11:12", "2020-1-2t1:02:03.4Z",
             "2020-01-02T10:11:12+05:30", "2020-01-02 10:11", "2020-01-02 10:11:12 -5", "2020-01-02 10:11:12 Z", "2020-01-02x", "+", ".", "..", "-a", "1a", "1.2.3", "<", "0.10", "100000000000000000000", "1.0", "-0.0",
             "1.7976931348623157e+308", "0.1", "123456789.125", "12e03", "-1_2.0", "0x", "0b", "0x_1", "1__2", "+0", "00", "0.", "1:2:3.", "5:59:59", "1:05.25"]
    rows = []
    for t in texts:
        for text in ("- " + t,):
            try:
                v = yaml.safe_load(text)
                v = v[0] if isinstance(v, list) else v
            except (yaml.YAMLError, ValueError) as e:
                rows.append([t, "error", ""])
                continue
            rows.append([t, type(v).__name__, str(v) if not isinstance(v, bool) else str(v)])
    write(out, "scalars.json", rows)


def placeholders(out):
    from unittest.mock import Mock

    state = {"name": "Al", "n": 3, "f": 1.5, "b": True, "none": None, "order": {"size": "L", "items": ["a", {"q": "it's"}], "deep": {"x": 1}}, "_u1": "u", "braces": "{{ name }}"}
    m = FlowManager(llm=Mock(), context_aggregator=Mock(), worker=Mock())
    m.state.update(state)
    texts = ["", "plain", "{{ name }}", "{{name}}", "{{\tname\n}}", "a {{ name }} b {{ n }} {{f}} {{b}} {{none}}", "{{ order.size }}", "{{ order.items }}", "{{ order }}", "{{ order.deep.x }}", "{{ order.nope }}",
             "{{ name.x }}", "{{ missing }}", "\\{{ name }}", "\\\\{{ name }}", "\\{{ missing }}", "{{ order. size }}", "{{ 1a }}", "{{ a-b }}", "{{{ name }}}", "{ { name } }", "{{ name }", "{{ _u1 }}", "{{}}", "{{ }}",
             "{{ name | upper }}", "é{{ name }}é", "{{ braces }}", "{{\u00a0name }}", "{{ name }}{{ name }}", "{{ {{ name }} }}", "{{\\{{ name }}", "\\{ {{ name }}", "{{ naïve }}", "{{\x1cname}}", "{{\u2003name\u3000}}"]
    rows = []
    for t in texts:
        node = {"task_messages": [{"role": "developer", "content": t}], "render_placeholders": True}
        try:
            rows.append([t, m._prepare_node("a", node)["task_messages"][0]["content"], None])
        except Exception as e:
            rows.append([t, None, str(e)])
    write(out, "placeholders.json", {"state": state, "cases": rows})


def write(out, name, data):
    pathlib.Path(out, name).write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n")


if __name__ == "__main__":
    checkout, out = sys.argv[1:3]
    configs(checkout, out)
    scalars(out)
    placeholders(out)
