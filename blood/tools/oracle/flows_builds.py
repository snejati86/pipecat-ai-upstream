#!/usr/bin/env python3
"""Record what upstream's `Flow` makes of configs, given handlers that may lack names or have them twice.

usage: <python with pipecat installed> tools/oracle/flows_builds.py testdata/flows

Reads the valid configs in `configs.json`, which `flows.py` writes, and writes `builds.json`.
"""
import json, pathlib, random, sys, types

from loguru import logger

logger.remove()

from pipecat.flows import Flow, FlowConfig, FlowReferenceError


def names_in(config):
    """The tools and the action handlers that a config refers to."""
    tools, actions = [], []
    groups = [config["nodes"], *(f["nodes"] for f in config.get("flows", {}).values())]
    for node in (n for g in groups for n in g.values()):
        tools += [f["name"] for f in node.get("functions", []) if not f.get("transition_only")]
        actions += [a["handler"] for k in ("pre_actions", "post_actions") for a in node.get(k, []) if a.get("handler")]
    tools += [f["name"] for f in config.get("global_functions", []) if not f.get("transition_only")]
    return sorted(set(tools)), sorted(set(actions))


def build(config, spaces):
    """What `Flow` makes of a config, given namespaces described as `[label, tools, actions]`.

    A `~` after a name makes it a second function of that name.
    """
    made = {}

    def tool(name):
        if name not in made:

            async def f(flow_manager):
                return None, None

            f.__doc__ = f"D {name}"
            made[name] = f
        return made[name]

    def action(name):
        if "!" + name not in made:

            async def f(action, flow_manager):
                pass

            f.known_as = name
            made["!" + name] = f
        return made["!" + name]

    handlers = []
    for label, tools, actions in spaces:
        space = {**{t.rstrip("~"): tool(t) for t in tools}, **{a.rstrip("~"): action(a) for a in actions}}
        if label:
            module = types.ModuleType(label)
            module.__dict__.update(space)
            space = module
        handlers.append(space)
    try:
        flow = Flow(FlowConfig.model_validate(config), handlers=handlers)
    except FlowReferenceError as e:
        return {"error": str(e), "problems": [[p.code, p.node, p.function] for p in e.problems]}

    def shown(f):
        return [f.name, f.description, f.metadata]

    def shown_action(a):
        return {k: v.known_as if k == "handler" else v for k, v in a.items()}

    nodes = []
    for name, n in flow._nodes.items():
        n = dict(n)
        if s := n.pop("context_strategy", None):
            n["context_strategy"] = s.strategy.value
        for k in ("pre_actions", "post_actions"):
            if k in n:
                n[k] = [shown_action(a) for a in n[k]]
        if "functions" in n:
            n["functions"] = [shown(f) for f in n["functions"]]
        nodes.append([name, n])
    return {"initial": flow.initial_node["name"], "globals": [shown(f) for f in flow.global_functions], "nodes": nodes}


def main(out):
    rng = random.Random(3)
    rows, seen = [], set()
    documents = json.loads(pathlib.Path(out, "configs.json").read_text())
    for i, d in enumerate(documents):
        config = d.get("config")
        # An error leaves no config, and the examples in several forms are the same config.
        if not isinstance(config, dict) or json.dumps(config) in seen:
            continue
        seen.add(json.dumps(config))
        try:
            FlowConfig.model_validate(config)
        except ValueError:
            # The record leaves out what equals a default, and an empty `task_messages` is only valid when given.
            continue
        tools, actions = names_in(config)
        cases = [[[None, tools, actions]]]
        if tools + actions:
            some = lambda names, p: [n for n in names if rng.random() < p]
            cases.append([[None, some(tools, 0.6), some(actions, 0.6)]])
            cases.append([[None, tools, actions], ["extra", *([n + rng.choice(["", "~"]) for n in some(x, 0.6)] for x in (tools, actions))]])
        for spaces in cases:
            built = build(config, spaces)
            # A node's prompts are the config's own. Their number is enough.
            for _, n in built.get("nodes", []):
                n["task_messages"] = len(n["task_messages"])
            if spaces is not cases[0] and "nodes" in built:
                # The nodes are those of the first case.
                built = {"initial": built["initial"]}
            rows.append({"config": i, "handlers": spaces, **built})
    text = json.dumps(rows, ensure_ascii=False, separators=(",", ":"))
    pathlib.Path(out, "builds.json").write_text(text + "\n")


if __name__ == "__main__":
    main(sys.argv[1])
