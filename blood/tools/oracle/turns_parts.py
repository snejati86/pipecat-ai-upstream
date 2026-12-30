"""Record how the parts of upstream's turns package behave, one file each in testdata/turns/.

Run from blood/: python tools/oracle/turns_parts.py
"""

import asyncio
import json
import random
import sys

from turns_lib import ERRORS, run_virtual, settle

import pipecat.frames.frames as f
from pipecat.processors.frame_processor import FrameDirection
from pipecat.turns import user_mute as um
from pipecat.turns.speculation_gate import SpeculationGate
from pipecat.turns.user_idle_controller import UserIdleController
from pipecat.turns.user_start import WakePhraseUserTurnStartStrategy
from pipecat.turns.user_stop import NormalizedMatch
from pipecat.turns.user_stop.classifier_user_turn_stop_strategy import TURN_COMPLETION_QUESTION
from pipecat.turns.user_stop.llm_turn_completion.llm_extension import LLMTurnCompletionLLMExtension
from pipecat.turns.user_turn_completion import UserTurnCompletionConfig
from pipecat.turns.wait_reassurance.llm_extension import WaitReassuranceLLMExtension
from pipecat.utils.asyncio.task_manager import TaskManager, TaskManagerParams
from pipecat.utils.string import (
    TextPartForConcatenation,
    compile_phrase_pattern,
    concatenate_aggregated_text,
)
from pipecat.utils.text.word_count import count_spoken_words

rng = random.Random(7)
DOWN, UP = FrameDirection.DOWNSTREAM, FrameDirection.UPSTREAM


def write(name, lines):
    with open(f"testdata/turns/{name}", "w") as out:
        out.write("\n".join(lines) + "\n")


PIECES = [
    "hello", "Hey", "Pipecat", "it's", "it’s", "don't", "well-known", " ", "  ", "\u3000", "\u00a0", "\t", ",", ".",
    "!", "—", "…", "、", "。", "你好", "吗", "こんにちは", "カタカナ", "ﾊﾟ", "안녕하세요", "สวัสดี", "Ａｂｃ１", "ﬁne", "Straße",
    "É", "e\u0301", "a\u0323\u0302", "İ", "ß", "Ǆ", "²", "½", "№", "नमस्ते", "مرحبا", "42", "_", "'", "’", "\u200d", "😀", "K",
    "ſ", "\u0345", "𠀀", "㍿", "가", "\u1100\u1161\u11a8",
]


def text_case():
    def text(most):
        return "".join(rng.choice(PIECES) for _ in range(rng.randrange(most)))

    a, phrase = text(7), text(4)
    said = rng.choice([a, a + phrase, phrase + a, a + phrase.upper() + "x", f"{a} {phrase} {a}"])
    b = rng.choice([text(7), a.upper() + ".", a.replace(" ", "\u3000")])
    parts = [(text(4), rng.random() < 0.4) for _ in range(rng.randrange(5))]
    # As the wake phrase strategy does it: without punctuation, and ignoring phrases that are blank then.
    strip = WakePhraseUserTurnStartStrategy._strip_punctuation
    normalized = strip(phrase).strip()
    joined = concatenate_aggregated_text(
        [TextPartForConcatenation(t, includes_inter_part_spaces=s) for t, s in parts]
    )
    return {
        "a": a, "b": b, "words": count_spoken_words(a), "match": NormalizedMatch().matches(a, b),
        "phrase": phrase, "said": said, "found": bool(normalized and compile_phrase_pattern(normalized).search(strip(said))),
        "parts": [t for t, _ in parts], "spaced": [s for _, s in parts], "joined": joined,
    }


def prompts():
    odd = UserTurnCompletionConfig(complete_marker="Y", incomplete_short_marker="$S", incomplete_long_marker="{L}")
    out = {}
    for name, c in (("default", UserTurnCompletionConfig()), ("custom", odd)):
        ext = LLMTurnCompletionLLMExtension(c)
        ext._perception = type("P", (), {"signals": [1]})()
        out[name] = [c.completion_instructions, c.short_prompt, c.long_prompt, ext.system_instruction]
    out["wait"] = WaitReassuranceLLMExtension().system_instruction
    out["question"] = {
        "instructions": TURN_COMPLETION_QUESTION.instructions,
        "options": TURN_COMPLETION_QUESTION.options,
    }
    return out


FRAMES = {
    "LLMText": lambda: f.LLMTextFrame("hi"),
    "ResponseStart": f.LLMFullResponseStartFrame,
    "ResponseEnd": f.LLMFullResponseEndFrame,
    "Cancel": f.UserTurnResponseCancelFrame,
    "Interruption": f.InterruptionFrame,
    "UserStarted": f.UserStartedSpeakingFrame,
    "UserStopped": f.UserStoppedSpeakingFrame,
    "End": f.EndFrame,
    # Uninterruptible.
    "Result": lambda: f.FunctionCallResultFrame("f", "id", {}, {}),
    "BotStarted": f.BotStartedSpeakingFrame,
}


def gate_case():
    gate, names = SpeculationGate(), {}
    steps = []
    weights = [6, 3, 3, 1, 1, 2, 2, 0.2, 2, 1]
    for i in range(rng.randrange(4, 30)):
        if rng.random() < 0.25:
            speculation = rng.random() < 0.8
            gate.begin_speculation(speculation)
            steps.append(f"begin:{int(speculation)}={int(gate.is_speculating)}")
            continue
        op = rng.choices(list(FRAMES), weights)[0]
        direction = UP if rng.random() < 0.08 else DOWN
        frame = FRAMES[op]()
        names[frame.id] = str(i)
        out = ",".join(names[x.id] for x, _ in gate.process(frame, direction))
        steps.append(f"{op}:{'u' if direction == UP else 'd'}={out};{gate.state.value};{int(gate.is_speculating)}")
    return "|".join(steps)


async def mute_case():
    kinds = [um.AlwaysUserMuteStrategy, um.FirstSpeechUserMuteStrategy, um.FunctionCallUserMuteStrategy,
             um.MuteUntilFirstBotCompleteUserMuteStrategy]
    strategies = [k() for k in kinds]
    steps = []
    for _ in range(12):
        op = rng.choice(["bot+", "bot-", "calls:a,b", "calls:c", "result:a", "result:b", "cancel:c", "error", "text"])
        kind, _, arg = op.partition(":")
        frame = {
            "bot+": f.BotStartedSpeakingFrame,
            "bot-": f.BotStoppedSpeakingFrame,
            "calls": lambda: f.FunctionCallsStartedFrame([f.FunctionCallFromLLM("f", x, {}, None) for x in arg.split(",")]),
            "result": lambda: f.FunctionCallResultFrame("f", arg, {}, {}),
            "cancel": lambda: f.FunctionCallCancelFrame("f", arg),
            "error": lambda: f.ErrorFrame("x"),
            "text": lambda: f.TextFrame("x"),
        }[kind]()
        muted = "".join([str(int(await s.process_frame(frame))) for s in strategies])
        steps.append(f"{op}={muted}")
    return "|".join(steps)


def show(frame, direction):
    names = [type(frame).__name__, "u" if direction == UP else "d"]
    for field in ("text", "marker", "kind", "raw", "timeout", "context_frame_id"):
        value = getattr(frame, field, None)
        if value is not None:
            names.append(f"{field}={value}")
    if isinstance(frame, f.LLMMarkerFrame):
        names.append(f"immediate={int(frame.append_to_context_immediately)}")
    if isinstance(frame, f.LLMMessagesAppendFrame):
        names.append(frame.messages[0]["content"])
    return names


async def extension_case(wait):
    """The frames an extension lets through and pushes, for chunks of LLM text and other frames."""
    ext = WaitReassuranceLLMExtension(silent_mark="∅∅") if wait else LLMTurnCompletionLLMExtension()
    got = []

    async def push(_, frame, direction=DOWN):
        got.append(show(frame, direction))

    async def broadcast(_, cls, **kwargs):
        got.append(show(cls(**kwargs), DOWN))
        got.append(show(cls(**kwargs), UP))

    ext.add_event_handler("on_push_frame", push)
    ext.add_event_handler("on_broadcast_frame", broadcast)
    chunks = ["∅", "∅∅", " ", "Still on it.", "∅ no"] if wait else ["●", "◐", "○", " ", "● Hi", "Hello", "● ", "so ◐ x"]
    steps = []
    for i in range(rng.randrange(3, 14)):
        op = rng.choice(["text"] * 6 + ["start", "end", "end", "interrupt", "context", "call", "waiting", "up", "begin"])
        arg = rng.choice(chunks) if op in ("text", "up") else ""
        got.clear()
        if op in ("text", "up"):
            out = await ext.filter_push_frame(f.LLMTextFrame(arg), DOWN if op == "text" or not wait else UP)
        elif op == "start":
            out = await ext.filter_push_frame(f.LLMFullResponseStartFrame(), DOWN)
        elif op == "end":
            out = await ext.filter_push_frame(f.LLMFullResponseEndFrame(), DOWN)
        elif op == "call":
            out = await ext.filter_push_frame(f.FunctionCallsStartedFrame([]), DOWN)
        else:
            out = []
            frame = {
                "interrupt": f.InterruptionFrame,
                "context": lambda: f.LLMContextFrame(None),
                "waiting": lambda: f.UserWaitingFrame(quiet_secs=rng.choice([2.5, 3.5, 12.4])),
                "begin": f.StartFrame,
            }[op]()
            if op == "context":
                frame.id = i + 1
            if op == "waiting":
                arg = str(frame.quiet_secs)
            await ext.process_frame(frame, DOWN)
        steps.append([op, arg, list(got), [show(x, DOWN) for x in out]])
    return json.dumps(steps, ensure_ascii=False)


async def idle_case(loop):
    timeouts = rng.choice([(1.3, 0), (1.3, 2.1), (0, 0.9)])
    on_connect = rng.random() < 0.5
    c = UserIdleController(
        user_idle_timeout=timeouts[0], user_waiting_timeout=timeouts[1], user_idle_on_client_connected=on_connect
    )
    lines = [f"case|{timeouts[0]}|{timeouts[1]}|{int(on_connect)}"]

    def fired(name):
        async def handler(_):
            lines.append(f"<{round(loop.now * 1000)}|{name}|{c.quiet_secs:.3f}")

        return handler

    c.add_event_handler("on_user_turn_idle", fired("idle"))
    c.add_event_handler("on_user_waiting", fired("waiting"))
    manager = TaskManager()
    manager.setup(TaskManagerParams(loop=loop))
    await c.setup(type("S", (), {"task_manager": manager})())
    now = 0
    for residue in rng.sample(range(1, 50), 25):
        now = (now // 50 + rng.choice([1, 2, 5, 20, 35, 60])) * 50 + residue
        await asyncio.sleep(now / 1000 - loop.now)
        op = rng.choice(
            ["bot+", "bot-", "bot-", "bot-", "user+", "user-", "user-", "calls:a,b", "result:a", "result:b", "partial:a",
             "cancel:b", "work+:x", "work-:x", "work-:x", "work+:y", "work-:y", "idle:1.7", "idle:0", "wait:0.8", "wait:0",
             "silent", "connect", "answerless"]
        )
        kind, _, arg = op.partition(":")
        if kind == "answerless":
            await c.wait_for_user()
        else:
            await c.process_frame({
                "bot+": f.BotStartedSpeakingFrame,
                "bot-": f.BotStoppedSpeakingFrame,
                "user+": f.UserStartedSpeakingFrame,
                "user-": f.UserStoppedSpeakingFrame,
                "calls": lambda: f.FunctionCallsStartedFrame([f.FunctionCallFromLLM("f", x, {}, None) for x in arg.split(",")]),
                "result": lambda: f.FunctionCallResultFrame("f", arg, {}, {}),
                "partial": lambda: f.FunctionCallResultFrame(
                    "f", arg, {}, {}, properties=f.FunctionCallResultProperties(is_final=False)
                ),
                "cancel": lambda: f.FunctionCallCancelFrame("f", arg),
                "work+": lambda: f.BackgroundWorkStartedFrame(work_id=arg),
                "work-": lambda: f.BackgroundWorkFinishedFrame(work_id=arg),
                "idle": lambda: f.UserIdleTimeoutUpdateFrame(timeout=float(arg)),
                "wait": lambda: f.UserWaitingTimeoutUpdateFrame(timeout=float(arg)),
                "silent": lambda: f.LLMMarkerResponseFrame(raw="", marker=None, kind="silent", markers=[]),
                "connect": f.ClientConnectedFrame,
            }[kind]())
        await settle()
        lines.append(f">{now}|{op}|{int(c.waiting_for_user)}{int(c.function_calls_in_progress)}|{c.quiet_secs:.3f}")
    await asyncio.sleep(10)
    await c.cleanup()
    return lines


async def every(count, case):
    return [await case() for _ in range(count)]


write("text.jsonl", [json.dumps(text_case(), ensure_ascii=False) for _ in range(600)])
write("prompts.json", [json.dumps(prompts(), ensure_ascii=False)])
write("gate.txt", [gate_case() for _ in range(200)])
write("mute.txt", asyncio.run(every(60, mute_case)))
write("completion_extension.jsonl", asyncio.run(every(200, lambda: extension_case(False))))
write("wait_extension.jsonl", asyncio.run(every(120, lambda: extension_case(True))))
write("idle.txt", [line for _ in range(150) for line in run_virtual(idle_case)])
if ERRORS:
    sys.exit("".join(ERRORS))
