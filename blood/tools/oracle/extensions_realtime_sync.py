"""Record what upstream's RealtimeContextSync asks of a scripted provider.

    python -I tools/oracle/extensions_realtime_sync.py testdata/extensions/realtime_sync.json

A scenario has `options`, and steps `[operation, arguments, result]`. Messages are short: `u:hi` is a user message, `a`, `d` and `s`
the other roles, `c:1` the model's call `call_1`, `r:1` its result, `p:1` an async progress message about it. The
scripted provider numbers the items it makes, and makes none for an empty message or an opening system message.
A result tells what the provider was asked, the warnings, the frame's patch, the conversation if it changed, and whether content is unanswered.
The first scenarios are those of upstream's tests; the rest are random.
"""

import asyncio
import json
import random
import re
import sys

from loguru import logger

from pipecat.frames import frames as F
from pipecat.processors.aggregators import async_tool_messages
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.realtime_context_sync import RealtimeContextSync

ROLES = {"u": "user", "a": "assistant", "d": "developer", "s": "system"}
DOWN, UP = FrameDirection.DOWNSTREAM, FrameDirection.UPSTREAM


def message(short):
    kind, text = short.split(":", 1)
    call = f"call_{text}"
    if kind == "c":
        function = {"name": "f", "arguments": "{}"}
        return {"role": "assistant", "tool_calls": [{"id": call, "type": "function", "function": function}]}
    if kind == "r":
        return {"role": "tool", "content": "42", "tool_call_id": call}
    if kind == "p":
        return async_tool_messages.build_intermediate_result_message(call, "halfway")
    return {"role": ROLES[kind], "content": text}


class Driver:
    def __init__(self, options):
        self.options = options
        sync = {k: v for k, v in options.items() if k not in ("deletes", "inserts")}
        if "cannot_add_roles" in sync:
            sync["cannot_add_roles"] = set(sync["cannot_add_roles"])
        self.sync = RealtimeContextSync(service_name="Service#0", **sync)
        self.names = {}
        self.keep = []
        self.context = LLMContext()
        self.count = 0
        self.log = []
        self.warnings = []
        self.frames = []
        on = self.sync.add_event_handler
        on("on_seed_session", self.seed)
        on("on_append_messages", self.append)
        on("on_send_function_call_result", self.result)
        on("on_cancel_function_call", self.cancel)
        on("on_request_response", self.request)
        if options.get("deletes"):
            on("on_delete_provider_item", self.delete)
        if options.get("inserts"):
            on("on_insert_message", self.insert)

    def short(self, m):
        return next(s for s, made in self.names.items() if made == m)

    def make(self, short):
        """The context's own object if it is there, as an app that edits the list it read has it."""
        made = self.names.setdefault(short, message(short))
        for m in (self.sync.current_context.get_messages() if self.sync.current_context else []) + self.context.get_messages():
            if m == made:
                return m
        copy = json.loads(json.dumps(made))
        self.keep.append(copy)
        return copy

    def item(self, m, opening=False):
        """Make an item, and return its id."""
        short = self.short(m)
        kind, text = short.split(":", 1)
        if not text or (opening and kind == "s"):
            return None
        self.count += 1
        name = f"i{self.count}"
        if kind in "crp":
            self.sync.record_function_call_provider_item(name, f"call_{text}")
        else:
            self.sync.record_provider_item(name, m)
        return name

    async def seed(self, sync):
        self.log.append("seed " + " ".join(self.short(m) for m in sync.current_context.get_messages()))

    async def append(self, sync, messages, run_llm):
        self.log.append(f"append {' '.join(self.short(m) for m in messages)} {json.dumps(run_llm)}")
        if sync.conversation_is_set_up:
            for m in messages:
                self.item(m)

    async def result(self, sync, *args):
        self.log.append(f"result {json.dumps(args, ensure_ascii=False)}")

    async def cancel(self, sync, *args):
        self.log.append(f"cancel {json.dumps(args)}")

    async def request(self, sync):
        self.log.append("request")

    async def delete(self, sync, item_id):
        self.log.append(f"delete {item_id}")

    async def insert(self, sync, m, after):
        self.log.append(f"insert {self.short(m)} {after or '-'} {self.item(m) or '-'}")

    def pending(self):
        patches = [f.realtime_patch for f in self.frames if getattr(f, "realtime_patch", None)]
        return [p for p in patches if not self.context.has_applied_realtime_patch(p)]

    def patch(self, frame):
        p = getattr(frame, "realtime_patch", None)
        if p is None:
            return None
        return {
            "removals": [self.short(m) for m in p.removals],
            "insertions": [
                [self.short(g.after) if g.after is not None else None, [self.short(m) for m in g.messages]] for g in p.insertions
            ],
            "appends": [self.short(m) for m in p.appends],
        }

    async def step(self, op, *args):
        sync = self.sync
        frame, direction = None, DOWN
        shown = [op, *args]
        if op == "context":  # The context frame, after the context gained some messages.
            for short in args[1] if len(args) > 1 else []:
                self.context.add_message(self.make(short))
            shown = [op, args[0], [self.short(m) for m in self.context.get_messages()]]
            frame, direction = F.LLMContextFrame(context=self.context), DOWN if args[0] == "down" else UP
        elif op == "attach":
            for short in args[0]:
                self.context.add_message(self.make(short))
            frame = F.LLMContextRealtimeAttachFrame(context=self.context)
        elif op == "set_up":
            for i, m in enumerate(sync.current_context.get_messages()):
                self.item(m, i == 0)
            sync.conversation_set_up()
        elif op == "one_item":
            for m in sync.current_context.get_messages():
                sync.record_provider_item("both", m)
            sync.conversation_set_up()
        elif op == "append":
            frame = F.LLMMessagesAppendFrame(messages=[self.make(s) for s in args[0]], run_llm=args[1])
        elif op == "update":
            frame = F.LLMMessagesUpdateFrame(messages=[self.make(s) for s in args[0]], run_llm=args[1])
        elif op == "keep_last":
            frame = F.LLMMessagesTransformFrame(transform=lambda ms: ms[len(ms) - args[0] :] if args[0] < len(ms) else ms, run_llm=args[1])
        elif op == "again":
            frame = self.frames[args[0]]
        elif op == "apply":
            for patch in self.pending()[:1]:
                self.context.apply_realtime_patch(patch)
        elif op == "speech":
            sync.record_user_speech_provider_item(args[0])
        elif op == "call_item":
            sync.record_function_call_provider_item(args[0], args[1])
        elif op == "written":
            m = self.make(args[0])
            self.context.add_message(m)
            frame, direction = F.LLMContextRealtimeMessageWrittenFrame(message=m, provider_item_ids=args[1]), UP
        elif op == "started":
            sync.response_started()
        elif op == "ended":
            sync.session_ended()
        elif op == "result":
            properties = F.FunctionCallResultProperties(**args[2]) if args[2] is not None else None
            pushed = F.FunctionCallResultFrame("f", "call_1", {}, args[0], run_llm=args[1], properties=properties)
            await sync.handle_pushed_frame(pushed, DOWN)
        elif op == "cancel":
            await sync.handle_pushed_frame(F.FunctionCallCancelFrame("f", "call_1", run_llm=args[0]), DOWN)
        if frame is not None:
            await sync.handle_frame(frame, direction)
            if op in ("append", "update", "keep_last"):
                self.frames.append(frame)
        current = sync.current_context
        result = {
            "log": self.log,
            "warnings": self.warnings,
            "patch": self.patch(frame),
            "now": [self.short(m) for m in current.get_messages()] if current else None,
            "unanswered": sync.has_unanswered_content,
        }
        self.log, self.warnings = [], []
        if frame is not None and not result["patch"]:
            del result["patch"]
        for key in ("log", "warnings", "patch"):
            if not result.get(key):
                result.pop(key, None)
        return [*shown, result]


Q, A = "u:What's the weather?", "a:It's sunny."
BOTH = {"deletes": True, "inserts": True}
SET_UP = [["context", "down", [Q, A]], ["set_up"]]


def edits(options, *steps, first=(Q, A)):
    return [options, [["context", "down", list(first)], ["set_up"], *steps]]


def update(*messages, run_llm=None):
    return ["update", list(messages), run_llm]


SEEN = ["context", "down"]
SCENARIOS = [
    [{}, [["attach", []], ["context", "down"], ["context", "up", ["r:1", "p:2"]], ["context", "up"]]],
    [{}, [["context", "down"], ["append", ["d:The order has shipped."], True], ["context", "down"], ["context", "up"], ["started"], ["context", "up"]]],
    [{}, [["context", "down"], ["result", {"t": "é", "n": [1, 2.5, True, None]}, None, None], ["context", "up"], ["started"], ["result", None, None, None]]],
    [{}, [["context", "down"], ["result", 1, None, {"run_llm": False}], ["result", 1, False, None], ["result", 1, False, {"run_llm": True}], ["result", 1, True, {"is_final": False}]]],
    [{"function_call_results_trigger_response": True}, [["context", "down"], ["result", "x", None, None], ["cancel", True], ["context", "up"]]],
    [{}, [["context", "down"], ["cancel", False], ["context", "up"], ["cancel", True]]],
    [{}, [["append", ["u:hi"], None], update("u:x"), ["keep_last", 1, None], ["apply"], ["context", "down"]]],
    [{}, [["attach", [Q, A]], update(A, "u:Go on."), ["append", ["u:hi"], None], ["context", "down"], ["apply"], ["context", "down"], ["apply"], ["context", "down"]]],
    [{}, [["context", "down", [Q, A]], update(A, "u:x"), ["append", ["u:y"], None], ["again", 0], ["again", 1], ["keep_last", 1, True], ["context", "up"]]],
    [{}, [["context", "down", [Q, A]], update(A, "u:x"), ["written", "u:new", []], ["apply"], ["context", "down"], update("u:z")]],
    [{}, [["context", "down", [Q, A]], ["append", ["u:x"], None], ["apply"], ["written", "a:new", []], ["context", "down"], update("a:new")]],
    [{}, [["context", "down", [Q, A]], ["append", ["u:x"], None], ["context", "down", ["a:gained"]], ["apply"], ["context", "down"]]],
    edits(BOTH, update(A)),
    edits(BOTH, update(Q, "u:A", A)),
    edits(BOTH, update("u:A", Q, A)),
    edits(BOTH, update(Q, "u:A", "u:B", A)),
    edits(BOTH, update(Q, "u:A", A), update(Q, A)),
    edits(BOTH, ["keep_last", 1, None]),
    edits(BOTH, ["ended"], update(Q), ["set_up"], update()),
    edits(BOTH, update(), first=("s:Help.", Q, A)),
    edits(BOTH, update("s:Help.", "u:A"), first=("s:Help.", Q, A)),
    edits(BOTH, update(Q, "a:", "u:A", A), first=(Q, "a:", A)),
    edits(BOTH, update(Q, "u:A", "a:", "u:B", A), first=(Q, "a:", A)),
    edits(BOTH, update("u:A", "u:B", "a:", "u:C", Q, A), first=("a:", Q, A)),
    edits(BOTH, update(Q, "a:", A), ["apply"], update(Q)),
    edits(BOTH, update("s:Be brief.", "u:A"), first=("s:Help.", Q, A)),
    edits({**BOTH, "inserts_after_an_item_only": True}, update("u:A", Q, A), update(Q, "u:A", A, "u:B")),
    edits({**BOTH, "inserts_after_an_item_only": True}, update("u:A")),
    edits(BOTH, [*SEEN, ["u:And?"]], update(Q, "u:A", A), ["apply"], SEEN, update(Q, "u:A", "u:B", A)),
    edits(BOTH, update(Q, "s:Be brief.", A)),
    edits(BOTH, [*SEEN, ["u:And?"]], update(Q), ["apply"], SEEN),
    edits(BOTH, [*SEEN, ["u:And?"]], update(Q, "u:And?", "u:A")),
    [BOTH, [["context", "down", [Q, A]], ["one_item"], update(Q), update()]],
    [BOTH, [["context", "down", [Q, A]], ["one_item"], update(Q, A, "u:A"), update(Q, "u:B", A, "u:A")]],
    [BOTH, [["context", "down", [Q, A]], ["one_item"], update()]],
    edits(BOTH, ["call_item", "x", "call_1"], ["call_item", "y", "call_1"], [*SEEN, ["c:1", "r:1"]], update(Q, A)),
    edits(BOTH, ["call_item", "x", "call_1"], ["call_item", "y", "call_1"], [*SEEN, ["c:1", "r:1"]], update(Q, A, "c:1")),
    edits(BOTH, ["call_item", "x", "call_1"], ["call_item", "y", "call_1"], [*SEEN, ["c:1", "r:1", "p:1"]], update(Q, A, "c:1", "r:1")),
    edits(BOTH, ["call_item", "x", "call_1"], ["call_item", "y", "call_1"], [*SEEN, ["c:1", "r:1"]], update(Q, A, "c:1", "r:1", "u:A")),
    edits(BOTH, update(Q, "c:1", "r:1", A), ["apply"], SEEN, update(Q, A)),
    edits(BOTH, ["call_item", "x", "call_1"], update(Q), update()),
    edits(BOTH, ["written", "u:And", ["x", "y"]], update(Q, A)),
    edits(BOTH, ["written", "u:And", ["x", "y"]], update(Q, A, "u:And", "u:C")),
    edits(BOTH, ["written", "u:And", ["x"]], ["written", "u:then", ["x", "y"]], update(Q, A, "u:And"), update(Q, A)),
    edits(BOTH, ["written", "u:And", ["x"]], ["written", "u:then", ["x", "y"]], SEEN, update(Q, A)),
    edits(BOTH, ["speech", "said"], update("d:Summary.")),
    edits(BOTH, ["speech", "one"], ["speech", "two"], ["keep_last", 0, None]),
    edits(BOTH, ["speech", "said"], update(Q, A), update(Q, A, "d:Note."), update(A, "d:Note.")),
    edits(BOTH, ["speech", "said"], ["keep_last", 1, None]),
    edits(BOTH, ["speech", "said"], update("d:Note."), first=()),
    edits(BOTH, ["speech", "said"], update("d:Summary."), ["apply"], SEEN, ["written", "u:Start over.", ["said"]], update("d:Summary.")),
    edits(BOTH, ["speech", "said"], ["written", "u:And?", ["said"]], update(Q, A)),
    edits({}, update(Q)),
    edits({}, update(Q, A, "u:x", run_llm=True), ["context", "up"]),
    edits({}, update(Q, "u:x", A), ["context", "up"]),
    edits({}, ["keep_last", 1, True], ["context", "up"]),
    edits({"deletes": True}, update(Q, A, "u:x"), update(Q, A), ["apply"], ["apply"], SEEN),
    edits({"deletes": True}, ["append", ["a:"], None], update(Q, A)),
    edits({"deletes": True}, update("s:New.", "u:x")),
    edits({"deletes": True}, update(Q, "u:x", A), update(Q, "u:x", A, "u:y"), update(Q, A)),
    edits({"deletes": True}, update("u:x", Q, A, "u:y")),
    edits({"deletes": True}, update(Q, "a:No, rain.")),
    edits({"deletes": True, "removes_from_end_only": True}, update(Q, "u:And?"), ["speech", "said"], update()),
    edits({"deletes": True, "removes_from_end_only": True}, update(A), update(Q), first=(Q, A, "u:More.")),
    edits({"deletes": True, "removes_from_end_only": True}, update("u:And?"), first=(Q, A, "u:And?")),
    edits({"cannot_add_roles": ["assistant"]}, ["append", ["a:x"], True], ["context", "up"], ["append", ["u:y", "a:z"], None], ["append", ["d:y"], None]),
    edits({"cannot_add_roles": ["user"]}, ["append", ["u:x"], None]),
    edits({"cannot_add_roles": ["assistant"], **BOTH}, update(Q, A, "a:x"), update(Q)),
    [{"cannot_add_roles": ["assistant"]}, [["context", "down", [Q]], ["append", ["a:x"], None], ["set_up"], ["append", ["a:y"], None]]],
]


async def random_scenario(rng):
    options = {k: True for k in ("deletes", "inserts") if rng.random() < 0.75}
    for k in ("removes_from_end_only", "inserts_after_an_item_only", "function_call_results_trigger_response"):
        if rng.random() < 0.2:
            options[k] = True
    if rng.random() < 0.2:
        options["cannot_add_roles"] = ["assistant"]
    driver = Driver(options)
    fresh = 0

    def new():
        nonlocal fresh
        fresh += 1
        if rng.random() < 0.1:
            return f"c:{fresh}"
        return f"{rng.choice('uuaad')}:{'m' + str(fresh)}"

    steps = [await driver.step("context", "down", [new() for _ in range(rng.randrange(4))])]
    if rng.random() < 0.9:
        steps.append(await driver.step("set_up"))
    for _ in range(9):
        now = steps[-1][-1]["now"]
        op = rng.choice(["update"] * 5 + ["append", "apply", "apply", "context", "gain", "speech", "written", "keep_last", "started", "set_up"])
        if op == "update":
            kept = [m for m in now if rng.random() < 0.75]
            for _ in range(rng.choice([0, 0, 1, 1, 2])):
                kept.insert(rng.randrange(len(kept) + 1), new())
            done = await driver.step("update", kept, rng.choice([None, True, False]))
        elif op == "append":
            done = await driver.step("append", [new() for _ in range(rng.randrange(1, 3))], None)
        elif op == "keep_last":
            done = await driver.step("keep_last", rng.randrange(3), None)
        elif op == "speech":
            fresh += 1
            done = await driver.step("speech", f"said{fresh}")
        elif op == "written":
            # A context applies its patches at once. Upstream alone knows of one that did not, as it shares the context.
            while driver.pending():
                steps.append(await driver.step("apply"))
            fresh += 1
            said = [x for s in steps for x in s[1:2] if s[0] == "speech"]
            done = await driver.step("written", f"u:said {fresh}", said[-1:] or [f"heard{fresh}"])
        elif op == "gain":
            done = await driver.step("context", "down", [new()])
        elif op == "context":
            done = await driver.step("context", "up")
        elif op == "set_up" and driver.sync.conversation_is_set_up:
            continue
        else:
            done = await driver.step(op)
        steps.append(done)
    return {"options": options, "steps": steps}


async def main():
    warnings = []
    logger.remove()
    logger.add(lambda m: warnings.append(str(m).rstrip("\n")), level="WARNING", format="{message}")
    out = []

    async def recorded(run):
        result = await run
        out.append(result)

    step = Driver.step

    async def logged_step(self, *args):
        self.warnings = warnings
        warnings.clear()
        result = await step(self, *args)
        if "warnings" in result[-1]:
            # The frame's number is its place among all frames of its class.
            result[-1]["warnings"] = [re.sub(r"Frame#\d+", "Frame", w) for w in result[-1]["warnings"]]
        return result

    Driver.step = logged_step

    async def scripted(options, steps):
        driver = Driver(options)
        return {"options": options, "steps": [await driver.step(*s) for s in steps]}

    for options, steps in SCENARIOS:
        await recorded(scripted(options, steps))
    rng = random.Random(7)
    for _ in range(int(sys.argv[2]) if len(sys.argv) > 2 else 50):
        await recorded(random_scenario(rng))
    for scenario in out:  # The conversation is told when it changed.
        before = None
        for step in scenario["steps"]:
            now = step[-1]["now"]
            if now == before:
                del step[-1]["now"]
            before = now
    with open(sys.argv[1], "w") as f:
        f.write("[\n" + ",\n".join(json.dumps(s, ensure_ascii=False) for s in out) + "\n]\n")


asyncio.run(main())
