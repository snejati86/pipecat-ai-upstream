#!/usr/bin/env python3
"""Compare pipecat/frames.blood with the live upstream frame classes.

usage: <python with pipecat installed> tools/check_frames.py [pipecat/frames.blood]

This reads the generated Blood back and does not share code with gen_frames.py. It checks, for every
class: the name, every `is_a` answer against `issubclass`, whether an interruption may drop the frame,
the field names, and the default values against those of an upstream instance, so that what
`__post_init__` sets counts. Additions of the port must say so in their doc comment. Exits with 1 on
any difference.
"""
import dataclasses
import enum
import inspect
import re
import sys
import warnings
from pathlib import Path

import pipecat.frames.frames as F
from external_frames import EXTERNAL
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.frameworks.rtvi import frames as rtvi
from pipecat.processors.frameworks.rtvi.models import FlowNodeEnteredMessageData

ADDED = "Not in upstream's class."
ADDED_CLASS = "Not an upstream class."
# Fields kept elsewhere: in `Frame.meta`, or with no value to hold.
ELSEWHERE = {
    "id": "Frame.meta.id", "name": "Frame.name()", "pts": "Frame.meta.pts",
    "broadcast_sibling_id": "Frame.meta", "metadata": "Frame.meta", "transport_source": "Frame.meta",
    "transport_destination": "Frame.meta", "interruptible": "Frame.meta, from interruptible_by_default",
    "num_frames": "computed from the audio", "result_callback": "a callable", "event": "an asyncio.Event",
    "on_context_updated": "a callable", "is_realtime_service": "deprecated",
}
# Fields upstream fills in as it makes the frame. Here the default says that they are not set yet.
SET_LATER = {
    ("PipelineFlushFrame", "flush_id"): "by whoever sends it",
    ("VADUserStartedSpeakingFrame", "timestamp"): "by `Ctx.stamp`, when pushed",
    ("VADUserStoppedSpeakingFrame", "timestamp"): "by `Ctx.stamp`, when pushed",
}
# The same for one class alone.
ELSEWHERE_IN = {("FunctionActionFrame", "function"): "a callable, named by `handler`"}
# Fields of one class that only share a name with those above.
HERE = {("RTVIUIEventFrame", "event")}
MIXINS = [F.AudioRawFrame, F.ImageRawFrame, F.FileRawFrame, F.InputFrame, F.OutputFrame, F.DTMFFrame]


def parse(source):
    """The structs of the file as {name: (doc, {field: (type, default, doc)})}."""
    structs = {}
    pattern = r"((?:///[^\n]*\n)*)(?:@derive\([^)]*\) )?pub struct (\w+) \{(\}|\n.*?\n\})"
    for doc, name, body in re.findall(pattern, source, re.S):
        fields, about = {}, ""
        for line in body.splitlines():
            line = line.strip()
            if line.startswith("///"):
                about += line[3:]
            elif m := re.fullmatch(r"pub (\w+): (.+?) = (.+),", line):
                fields[m[1]] = (m[2], m[3], about)
                about = ""
        structs[name] = (doc, fields)
    return structs


def body_of(source, head):
    start = source.index(head)
    return source[start : source.index("\n}\n", start)]


def frame(tag):
    return "Frame" if tag == "Any" else tag + "Frame"


def names(text):
    return {frame(t) for t in re.findall(r"\.(\w+)", text)}


def sample(field):
    """A value for a required argument."""
    kind = str(field.type)
    if "LLMContext" in kind:
        return LLMContext()
    if "RTVIClientMessageFrame" in kind:
        return rtvi.RTVIClientMessageFrame("", "")
    if "FlowNodeEnteredMessageData" in kind:
        return FlowNodeEnteredMessageData(node="")
    if "bytes" in kind:
        return b""
    if "list" in kind.lower():
        return []
    if "dict" in kind.lower() or "Mapping" in kind:
        return {}
    if field.name == "size":
        return (0, 0)
    if "int" in kind or "float" in kind:
        return 1
    return ""


def make(cls):
    required = {
        f.name: sample(f) for f in dataclasses.fields(cls)
        if f.init and f.default is dataclasses.MISSING and f.default_factory is dataclasses.MISSING
    }
    if issubclass(cls, (F.OutputDTMFFrame, F.OutputDTMFUrgentFrame)):
        required["buttons"] = [F.KeypadEntry.ONE]  # Upstream wants one of its two fields.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        return cls(**required), set(required)


def agrees(theirs, kind, literal):
    """Whether a Blood default stands for the upstream value."""
    if isinstance(theirs, enum.Enum):
        theirs = theirs.value
    if m := re.fullmatch(r"\.Some\((.*)\)", literal):
        return theirs is not None and agrees(theirs, kind, m[1])
    if literal in (".None", ".Null"):
        return theirs is None or (literal == ".Null" and theirs == {})
    if literal == "[]":
        # A list has no missing state here, so upstream's None is the empty list.
        return theirs is None or len(theirs) == 0
    if literal in ("true", "false"):
        return theirs is (literal == "true")
    if literal.startswith('"'):
        return theirs == literal[1:-1].replace('\\"', '"').replace("\\\\", "\\")
    if re.fullmatch(r"-?[\d_]+(\.\d+)?(e-?\d+)?", literal):
        return not isinstance(theirs, bool) and isinstance(theirs, (int, float)) and theirs == float(literal)
    if literal == "LLMContext {}":
        return isinstance(theirs, LLMContext) and not theirs.messages
    if literal.endswith(" {}"):
        return type(theirs).__name__ == literal[:-3]
    return False


def main():
    path = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent.parent / "pipecat/frames.blood"
    source = path.read_text()
    structs = parse(source)
    problems = []
    classes = [
        c for _, c in inspect.getmembers(F, inspect.isclass)
        if c.__module__ == F.__name__ and issubclass(c, F.Frame)
    ] + EXTERNAL
    # A class nobody constructs: one the port has no payload for must have subclasses.
    ours = {n for n, (doc, _) in structs.items() if ADDED_CLASS not in doc}
    added = set(structs) - ours
    upstream = {c.__name__: c for c in classes}
    for name in sorted(ours - set(upstream)):
        problems.append(f"{name}: no such class upstream")
    abstract = {n for n in upstream if n not in ours}
    for name in sorted(abstract):
        if not any(issubclass(c, upstream[name]) and c is not upstream[name] for c in classes):
            problems.append(f"{name}: missing, and it is no base class")

    named = dict(re.findall(r"\.(\w+)\(_\) => \"(\w+)\"", body_of(source, "pub fn FrameKind.class_name(")))
    if set(named.values()) != set(structs):
        problems.append(f"class_name covers {len(named)} of {len(structs)} classes")
    problems += [f"{n}: named {named[t]}" for t, n in ((t, frame(t)) for t in named) if named[t] != n]

    tags = names(body_of(source, "@derive(Copy, Eq, Show, Hash) pub enum FrameClass {").replace("    ", "."))
    known = {**upstream, **{m.__name__: m for m in MIXINS}}
    if tags != set(known) | added:
        problems.append(f"FrameClass differs: {sorted(tags ^ (set(known) | added))}")
    answers = {}
    for tag, inner in re.findall(r"^        \.(\w+) => match c \{\n(.*?)=> true", body_of(source, "pub fn FrameClass.is_a("), re.M | re.S):
        answers[frame(tag)] = names(inner)
    checked = 0
    for base, b in known.items():
        if b is F.Frame:
            continue
        want = {n for n, c in known.items() if issubclass(c, b) and c is not b}
        got = answers.get(base, set()) - added
        checked += len(known)
        if want != got:
            problems.append(f"{base}: is_a differs for {sorted(want ^ got)}")

    kept = names(body_of(source, "pub fn FrameClass.interruptible_by_default(").split("match c {")[1].split("=> false")[0])
    values = 0
    for name in sorted(ours & set(upstream)):
        cls = upstream[name]
        _, fields = structs[name]
        instance, required = make(cls)
        if instance.interruptible is (name in kept):
            problems.append(f"{name}: interruptible is {instance.interruptible} upstream")
        theirs = {f.name for f in dataclasses.fields(cls)} - set(ELSEWHERE)
        theirs -= {f for c, f in ELSEWHERE_IN if c == name}
        theirs |= {f for c, f in HERE if c == name}
        own = {n for n, (_, _, doc) in fields.items() if ADDED not in doc}
        for n in sorted(theirs - own):
            problems.append(f"{name}.{n}: missing")
        for n in sorted(own - theirs):
            problems.append(f"{name}.{n}: not a field upstream")
        for n in sorted(theirs & own - required):
            kind, literal, _ = fields[n]
            values += 1
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", DeprecationWarning)
                value = 0 if (name, n) in SET_LATER else getattr(instance, n)
            if not agrees(value, kind, literal):
                problems.append(f"{name}.{n}: {literal} here, {value!r} upstream")
    for p in problems:
        print(p)
    print(f"{len(ours)} classes, {len(abstract)} bases, {checked} is_a answers, {values} defaults, "
          f"{len(added)} added classes: {len(problems)} differences")
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
