#!/usr/bin/env python3
"""Generate pipecat/frames.blood from the live upstream frame classes.

usage: <python with pipecat installed> tools/gen_frames.py pipecat/frames.blood
"""
import dataclasses, enum, inspect, re, sys
import pipecat.frames.frames as F
from external_frames import EXTERNAL

SKIP_FIELDS = {"id", "name", "pts", "broadcast_sibling_id", "metadata", "transport_source",
               "transport_destination", "interruptible", "num_frames", "result_callback", "event",
               "on_context_updated", "is_realtime_service"}
# Fields whose Python type has no value equivalent in Blood.
OVERRIDE = {
    "context": "LLMContext", "processor": "Option<str>", "service": "Option<str>",
    "exception": "Option<str>", "tracing_context": "Option<str>", "transform": "MessageTransform",
    "size": "ImageSize", "type": "FileSourceType", "tools": "Vec<ToolSchema>",
    "function_calls": "Vec<FunctionCall>", "data": "Vec<MetricsData>", "kind": "Option<str>",
    "messages": "Vec<std.json.Value>", "message": "std.json.Value", "button": "Option<str>",
    "buttons": "Vec<str>", "images": "Vec<ImageData>", "category": "Option<ErrorCategory>",
    "vad_params": "Option<VADParams>", "turn_params": "std.json.Value", "params": "VADParams",
    "speaker": "Option<Speaker>", "perception": "Vec<std.json.Value>", "tool_choice": "std.json.Value",
    "request": "Option<str>", "realtime_patch": "std.json.Value", "settings": "std.json.Value",
    "delta": "std.json.Value", "config": "std.json.Value", "properties": "Option<FunctionCallResultProperties>",
    "expression": "std.json.Value", "speakers": "Vec<str>", "delivery": "Vec<str>",
    "reason": "Option<str>", "language": "Option<str>",
    "user_turn_strategies": "Option<RecommendedTurnStrategies>",
}
# The same for one class alone.
OVERRIDE_IN = {
    ("RTVIClientMessageFrame", "type"): "str", ("RTVIClientMessageFrame", "data"): "std.json.Value",
    ("RTVIServerMessageFrame", "data"): "std.json.Value",
    ("RTVIServerResponseFrame", "client_msg"): "RTVIClientMessageFrame",
    ("RTVIServerResponseFrame", "data"): "std.json.Value",
    ("RTVIFlowNodeEnteredFrame", "data"): "pipecat.rtvi.FlowNodeEntered",
    ("RTVIUIJobGroupFrame", "data"): "Option<pipecat.rtvi.UIJobGroup>",
    ("RTVIConfigureObserverFrame", "function_call_report_level"): "Option<Vec<(str, pipecat.rtvi.ReportLevel)>>",
    ("LLMSearchResponseFrame", "origins"): "Vec<LLMSearchOrigin>",
}
# Python callables, named in a field of EXTRA_FIELDS instead.
SKIP_IN = {("FunctionActionFrame", "function")}
# Not an `asyncio.Event`.
KEEP_IN = {("RTVIUIEventFrame", "event")}
# Fields Blood adds, after upstream's own: (name, type, default, doc).
EXTRA_FIELDS = {
    "StartFrame": [
        ("enable_expressive_conversation", "bool", "false", "Upstream passes this in `FrameProcessorSetup`."),
        ("expression_policy", "Option<ExpressionPolicy>", ".None", "Upstream passes this in `FrameProcessorSetup`."),
    ],
    "LLMSetToolsFrame": [
        ("custom_tools", "Vec<CustomTools>", "[]", "Upstream's `tools` is a `ToolsSchema`, which holds these too."),
    ],
    "RTVISendTextFrame": [
        ("wall_ms", "u64", "0", "When the text came, in Unix milliseconds. Upstream's observer reads a clock."),
    ],
    "FunctionActionFrame": [
        ("handler", "str", '""', "Names the handler to run. Upstream's `function` is the handler itself."),
    ],
    "ErrorFrame": [
        ("permanent", "bool", "false",
         "The processor cannot recover, whatever the category. Ports `push_error(force_treat_as_permanent)`."),
    ],
}
# Frames Blood adds: (name, base class, doc, fields).
EXTRA_FIELDS["FatalErrorFrame"] = EXTRA_FIELDS["ErrorFrame"]
EXTRA_FRAMES = [
    ("DeferredFunctionCallResultFrame", "SystemFrame",
     "The result of a function call whose handler deferred it. Upstream's handler calls `result_callback` instead.",
     [("tool_call_id", "str", '""'), ("result", "std.json.Value", ".Null"),
      ("properties", "Option<FunctionCallResultProperties>", ".None"),
      ("error", "Option<str>", ".None")]),
    ("FunctionCallContextUpdatedFrame", "SystemFrame",
     "The result of a function call is in the context now. Sent upstream by the assistant's aggregator for a result whose properties set `report_context_update`. Upstream calls `on_context_updated` instead.",
     [("function_name", "str", '""'), ("tool_call_id", "str", '""')]),
    ("RTVIBotReadyFrame", "SystemFrame",
     "Asks the RTVI processor to send `bot-ready`. Upstream's app calls `RTVIProcessor.set_bot_ready`. A null `about` describes this library.",
     [("about", "std.json.Value", ".Null")]),
    ("RTVIClientStateFrame", "SystemFrame",
     "Tells the RTVI observer about the client's state and protocol version. Upstream's observer reads both from the processor.",
     [("ready", "bool", "false"), ("major", "i64", "0"), ("minor", "i64", "0"), ("patch", "i64", "0")]),
]
DEFAULTS = {"Option": ".None", "Vec": "[]", "std.json.Value": ".Null", "str": '""', "bool": "false",
            "i64": "0", "u64": "0", "f64": "0.0", "LLMContext": "LLMContext {}",
            "ImageSize": "ImageSize {}", "FileSourceType": ".Bytes", "VADParams": "VADParams {}",
            "MessageTransform": ".Keep", "RTVIClientMessageFrame": "RTVIClientMessageFrame {}",
            "pipecat.rtvi.FlowNodeEntered": "pipecat.rtvi.FlowNodeEntered {}"}
UNSIGNED = {"sample_rate", "num_channels", "audio_in_sample_rate", "audio_out_sample_rate",
            "segment_id", "context_frame_id", "flush_id", "min_messages_to_keep", "target_context_tokens"}

def snake(n):
    return re.sub(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", "_", n).lower()

def btype(cls, f):
    if (cls.__name__, f.name) in OVERRIDE_IN:
        return OVERRIDE_IN[cls.__name__, f.name]
    if f.name in OVERRIDE:
        return OVERRIDE[f.name]
    t = f.type if isinstance(f.type, str) else str(f.type)
    t = t.replace("<class '", "").replace("'>", "").replace("typing.", "")
    opt = "None" in t
    core = t.replace("| None", "").strip()
    if core.startswith("list[str]"): return "Vec<str>"
    if "bytes" in core: r = "Vec<u8>"
    elif core == "str" or core.startswith("TextType") or "TextType" in core: r = "str"
    elif core == "int": r = "u64" if f.name in UNSIGNED else "i64"
    elif core == "float": r = "f64"
    elif core == "bool": r = "bool"
    else: return "std.json.Value"
    return f"Option<{r}>" if opt else r

def lit(v, t):
    if isinstance(v, enum.Enum): v = v.value
    if t.startswith("Option<"):
        return ".None" if v is None else f".Some({lit(v, t[7:-1])})"
    if v is None: return None
    if t == "bool": return "true" if v else "false"
    if t == "str": return '"' + str(v).replace("\\", "\\\\").replace('"', '\\"') + '"'
    if t in ("i64", "u64"): return str(int(v))
    if t == "f64": return repr(float(v))
    return None

def zero(t):
    for k, v in DEFAULTS.items():
        if t == k or t.startswith(k + "<"): return v
    raise KeyError(t)

classes = [c for _, c in inspect.getmembers(F, inspect.isclass)
           if c.__module__ == F.__name__ and issubclass(c, F.Frame)]
classes.sort(key=lambda c: inspect.getsourcelines(c)[1])
classes += EXTERNAL
by_name = {c.__name__: c for c in classes}
ABSTRACT = {"Frame", "SystemFrame", "DataFrame", "ControlFrame", "WorkerFrame", "WorkerSystemFrame",
            "TaskFrame", "TaskSystemFrame", "ServiceSwitcherFrame", "FilterControlFrame", "MixerControlFrame"}
MIXINS = ["AudioRawFrame", "ImageRawFrame", "FileRawFrame", "InputFrame", "OutputFrame", "DTMFFrame"]
concrete = [c for c in classes if c.__name__ not in ABSTRACT]
tags = [c.__name__ for c in classes] + MIXINS

def short(c): return c.__name__[:-5] if c.__name__.endswith("Frame") else c.__name__

out = []
w = out.append
w("// Generated by tools/gen_frames.py from pipecat.frames.frames and tools/external_frames.py. Do not edit.")
w("namespace pipecat\n")
fielded = {}
for c in concrete:
    # Fields of a mixin-only init=False kind (text defaults) are set in __post_init__.
    fs, probe = [], None
    for f in dataclasses.fields(c):
        if (f.name in SKIP_FIELDS or (c.__name__, f.name) in SKIP_IN) and (c.__name__, f.name) not in KEEP_IN: continue
        t = btype(c, f)
        d = None
        if f.default is not dataclasses.MISSING: d = lit(f.default, t)
        elif f.default_factory is not dataclasses.MISSING:
            d = None
        if d is None: d = zero(t)
        if f.name == "includes_inter_frame_spaces":
            d = "true" if issubclass(c, (F.LLMTextFrame, F.LLMThoughtTextFrame)) else "false"
        if f.name == "append_to_context" and not f.init: d = "true"
        fs.append((f.name, t, d))
    extras = EXTRA_FIELDS.get(c.__name__, [])
    fielded[c] = fs
    doc = (inspect.getdoc(c) or "").split("\n")[0]
    w(f"/// {doc}")
    if fs or extras:
        w(f"pub struct {c.__name__} {{")
        for n, t, d in fs: w(f"    pub {n}: {t} = {d},")
        for n, t, d, about in extras: w(f"    /// Not in upstream's class. {about}\n    pub {n}: {t} = {d},")
        w("}\n")
    else:
        w(f"@derive(Copy) pub struct {c.__name__} {{}}\n")
for name, base, about, fields in EXTRA_FRAMES:
    w(f"/// Not an upstream class. {about}")
    w(f"pub struct {name} {{")
    for n, t, d in fields: w(f"    pub {n}: {t} = {d},")
    w("}\n")
added = [name for name, *_ in EXTRA_FRAMES]
w("/// The payload of a frame: one variant for each concrete upstream frame class, then those Blood adds.")
w("pub enum FrameKind {")
for c in concrete: w(f"    {short(c)} {{ v: {c.__name__} }},")
for a in added: w(f"    {a[:-5]} {{ v: {a} }},")
w("}\n")
w("/// Every upstream frame class, abstract bases and mixins included, for `is_a` checks.")
w("@derive(Copy, Eq, Show, Hash) pub enum FrameClass {")
for t in tags + added: w(f"    {t[:-5] if t not in ('Frame',) else 'Any'},")
w("}\n")
w("/// The upstream class name of this payload.")
w("pub fn FrameKind.class_name(k: FrameKind) -> str {\n    match k {")
for c in concrete: w(f'        .{short(c)}(_) => "{c.__name__}",')
for a in added: w(f'        .{a[:-5]}(_) => "{a}",')
w("    }\n}\n")
w("pub fn FrameKind.class_of(k: FrameKind) -> FrameClass {\n    match k {")
for c in concrete: w(f"        .{short(c)}(_) => .{short(c)},")
for a in added: w(f"        .{a[:-5]}(_) => .{a[:-5]},")
w("    }\n}\n")
w("/// Whether upstream's class initially marks this frame as droppable on interruption.")
w("pub fn FrameClass.interruptible_by_default(c: FrameClass) -> bool {\n    match c {")
unint = [c for c in concrete if next(f for f in dataclasses.fields(c) if f.name == "interruptible").default is False]
w("        " + "\n        | ".join("." + short(c) for c in unint) + " => false,\n        _ => true,\n    }\n}\n")
w("/// `isinstance(frame, base)`, following upstream's inheritance.")
w("pub fn FrameClass.is_a(c: FrameClass, base: FrameClass) -> bool {")
w("    if c == base || base == .Any { return true }\n    match base {")
for t in tags:
    if t == "Frame": continue
    b = by_name.get(t) or getattr(F, t)
    subs = [c.__name__ for c in classes if issubclass(c, b) and c is not b]
    subs += [name for name, base, *_ in EXTRA_FRAMES if issubclass(getattr(F, base), b)]
    if subs:
        w(f"        .{t[:-5]} => match c {{\n            " + "\n            | ".join("." + c[:-5] for c in subs)
          + " => true,\n            _ => false,\n        },")
w("        _ => false,\n    }\n}\n")
w("pub fn Frame.is_a(f: Frame, base: FrameClass) -> bool { f.kind.class_of().is_a(base) }\n")
# isinstance-style field access across a class family
def accessor(name, field, base, ret, mut=False):
    cs = [c for c in concrete if issubclass(c, base)]
    w(f"/// `{field}` of any frame that is a `{base.__name__}`.")
    w(f"pub fn Frame.{name}(f: Frame) -> Option<view {ret}> {{\n    match f.kind {{")
    for c in cs: w(f"        .{short(c)}(v) => .Some(v.{field}),")
    w("        _ => .None,\n    }\n}\n")
accessor("text_of", "text", F.TextFrame, "str")
accessor("audio_of", "audio", F.AudioRawFrame, "Vec<u8>")
w("/// `(sample_rate, num_channels)` of any audio frame.")
w("pub fn Frame.audio_format(f: Frame) -> Option<(u64, u64)> {\n    match f.kind {")
for c in concrete:
    if issubclass(c, F.AudioRawFrame): w(f"        .{short(c)}(v) => .Some((v.sample_rate, v.num_channels)),")
w("        _ => .None,\n    }\n}\n")
w("/// One default-constructed frame of every class, in upstream order, then those Blood adds.")
w("pub fn all_default_kinds() -> Vec<FrameKind> {\n    let out: Vec<FrameKind> = []")
for c in concrete: w(f"    out.push(.{short(c)}({c.__name__} {{}}))")
for a in added: w(f"    out.push(.{a[:-5]}({a} {{}}))")
w("    out\n}")
open(sys.argv[1], "w").write("\n".join(out) + "\n")
print(len(concrete), "concrete,", len(tags), "classes", file=sys.stderr)
