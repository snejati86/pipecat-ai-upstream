#!/usr/bin/env python3
"""Record what upstream makes of eval scenario files.

usage: <python with pipecat installed> tools/oracle/evals_scenario.py <pipecat checkout> testdata/evals

Writes `scenarios.json`: every file that upstream's own scenario tests load, some of the scenarios
kept in its checkout, and cases of our own, each with what loading it gave or the error it raised.
A case whose error comes from upstream's reading of simulations is left out: that is not ported here.
"""
import json, os, pathlib, re, shutil, sys, tempfile, textwrap, traceback, unittest, warnings

sys.dont_write_bytecode = True
warnings.showwarning = lambda *a, **k: None

from loguru import logger

logger.remove()

from pipecat.evals import scenario as S
from pipecat.evals.scenario_config import describe_config

checkout, out = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
work = pathlib.Path(tempfile.mkdtemp())
tempfile.tempdir = str(work)
load = S.EvalScenarioFile.load.__func__


def call(c):
    return {"name": c.name, "args": c.args, "signature": c.signature}


def expectation(e):
    d = {k: getattr(e, k) for k in (
        "event", "within_ms", "text_contains", "text_excludes", "eval", "marker", "marker_first", "markers",
        "text_after", "metric", "processor", "check_from", "allow_continue", "absent")}
    # The port keeps a criterion that is no text as its str(), which is what the judge is asked anyway.
    d["eval"] = None if e.eval is None else str(e.eval)
    d["text_matches"] = e.text_matches or []
    d["calls"] = [call(c) for c in e.calls or []]
    d["aggregates"] = e.aggregates
    return d


def turn(t, root):
    rel = lambda p: None if p is None else os.path.relpath(p, root)
    return {
        "user": t.user, "parts": t.parts or [], "audio": rel(t.audio), "dtmf": t.dtmf, "image": rel(t.image),
        "send_after": t.send_after and {"event": t.send_after.event, "delay_ms": t.send_after.delay_ms},
        "expect": [expectation(e) for e in t.expect],
    }


def media(s):
    return {
        "user_audio": s.user_audio, "user_speech": s.user_speech, "bot_audio": s.bot_audio,
        "transcriber": s.transcriber, "judge": s.judge,
        "summary": describe_config(s), "colored": describe_config(s, color=True),
        "client_functions": [[n, f.result, f.delay_ms] for n, f in s.client_functions.items()],
    }


def scenario(s, root):
    if isinstance(s, S.EvalRubric):
        return {"kind": "rubric", "name": s.name, "metrics": [m.name for m in s.metrics]}
    if isinstance(s, S.EvalSimulationScenario):
        return {"kind": "simulation", "name": s.name, "media": media(s)}
    return {
        "kind": "script", "name": s.name, "turns": [turn(t, root) for t in s.turns], "context": s.context or [],
        "media": media(s), "trigger_disconnect": s.trigger_disconnect, "stop_on_failure": s.stop_on_failure,
        "wants_response": s.wants_response(), "report_level": s.required_report_level(),
        "vad": s.needs_vad_events(), "images": s.needs_bot_images(), "markers": s.needs_marker_events(),
    }


def files_of(path, seen, root):
    """The text of a file and of all it includes."""
    path = pathlib.Path(os.path.normpath(path))
    name = os.path.relpath(path, root)
    if name in seen or not path.is_file():
        return
    seen[name] = path.read_text(encoding="utf-8")
    for inner in re.findall(r"!include\s+([^\s,\]}]+)", seen[name]):
        files_of(path.parent / inner.strip("\"'"), seen, root)


def lean(v):
    """Without the fields that hold null or an empty list, which the test leaves out as well."""
    if isinstance(v, dict):
        return {k: lean(x) for k, x in v.items() if x is not None and x != []}
    return [lean(x) for x in v] if isinstance(v, list) else v


cases, known = [], set()


def record(path, root=None):
    path = pathlib.Path(path)
    root = root or path.parent
    files = {}
    files_of(path, files, root)
    case = {"main": os.path.relpath(path, root), "files": files}
    key = json.dumps(sorted(files.values()))
    error = None
    try:
        got = load(S.EvalScenarioFile, path)
        case["name"] = got.name
        case["scenarios"] = [lean(scenario(s, root)) for s in got]
    except Exception as e:
        error = e
        where = [f.filename for f in traceback.extract_tb(e.__traceback__)]
        text = str(e)
        if any(w.endswith("simulation.py") for w in where):
            known.add(key)
        elif not isinstance(e, ValueError):
            print("upstream breaks:", type(e).__name__, text[:90], file=sys.stderr)
            known.add(key)
        else:
            text = re.sub(r"(not valid YAML:).*", r"\1", text.replace(str(path), "@"), flags=re.S)
            # Each engine has its own words for what is wrong with a pattern.
            case["error"] = re.sub(r"(text_matches:' pattern .*': ).* at position \d+$", r"\1", text)
    case["is_scenario"] = S.is_scenario_file(path)
    if key not in known and files:
        known.add(key)
        # Upstream's tests name files at random.
        text = json.dumps(case)
        for i, name in enumerate(files):
            if name.startswith("tmp"):
                text = text.replace(name, f"f{i}.yaml")
        cases.append(json.loads(text))
    if error:
        raise error
    return got


class Recorded(S.EvalScenarioFile):
    pass


S.EvalScenarioFile.load = classmethod(lambda cls, path: record(path))
sys.path.insert(0, str(checkout))
suite = unittest.defaultTestLoader.loadTestsFromName("tests.test_evals_scenario")
result = unittest.TextTestRunner(stream=open(os.devnull, "w")).run(suite)
print("upstream's tests:", result.testsRun, "run,", len(result.failures) + len(result.errors), "failed; cases:", len(cases))


def own(text):
    folder = pathlib.Path(tempfile.mkdtemp())
    (folder / "s.yaml").write_text(textwrap.dedent(text).lstrip("\n"), encoding="utf-8")
    try:
        record(folder / "s.yaml")
    except Exception:
        pass


def expect(fields, extra=""):
    own("name: g\n" + extra + "scenarios:\n  - name: a\n    turns:\n      - user: hi\n        expect:\n          - {" + fields + "}\n")


def one_turn(fields, extra=""):
    own("name: g\n" + extra + "scenarios:\n  - name: a\n    turns:\n      - {" + fields + "}\n")


for f in [
    "event: response", "event: 3", "event: ''", "event: null", "text_contains: x", "event: response, eval: 12", "event: response, eval: [a, 1.50, null, 'q']",
    "event: response, eval: yes", "event: response, eval: ''", "event: response, allow_continue: false", "event: response, eval: x, allow_continue: false",
    "event: response, eval: x, allow_continue: 1", "event: response, absent: 1", "event: response, absent: false, eval: x", "event: response, absent: null",
    "event: response, absent: true, text_contains: a, eval: b, args: 1", "event: function_call, absent: true", "event: function_call, absent: true, name: x",
    "event: response, check_from: turn_start", "event: response, check_from: previous", "event: response, check_from: later", "event: response, check_from: null",
    "event: response, check_from: 010", "event: response, check_from: turn_start, absent: true", "event: function_call", "event: function_call, name: a",
    "event: function_call, name: ''", "event: function_call, args: {}", "event: function_call, args: {n: 1, f: 1.0, s: \"it's\", l: [1, a, null, true], d: {k: v}}",
    "event: function_call, args: [1]", "event: function_call, calls: []", "event: function_call, calls: a", "event: function_call, calls: [a, {name: b, args: {x: 1}}, {}]",
    "event: function_call, calls: [1]", "event: function_call, calls: [{name: a, args: 3}]", "event: function_call_stopped, name: a", "event: function_call_stopped, eval: x",
    "event: function_call, name: a, eval: right", "event: response, name: a, calls: [b]", "event: llm_marker, marker: complete", "event: llm_marker, marker: other",
    "event: llm_marker, marker: 5", "event: llm_marker, marker_first: true, markers: 1, text_after: false", "event: llm_marker, marker_first: 1", "event: llm_marker, markers: true",
    "event: llm_marker, markers: 1.5", "event: llm_marker, text_after: 'yes'", "event: response, marker: complete, markers: 1", "event: metrics, metric: ttfb, processor: LLM",
    "event: metrics, metric: ''", "event: metrics, processor: 3", "event: response, metric: ttfb", "event: response, processor: x", "event: response, text_matches: 'a+'",
    "event: response, text_matches: [a, '(b|c)$']", "event: response, text_matches: 3", "event: response, text_matches: [3]", "event: response, text_matches: '(a'",
    "event: response, text_matches: '[z-a]'", "event: response, text_matches: 'a**'", "event: response, text_matches: '(?P<n>a)(?P<n>b)'", "event: response, text_matches: '*a'",
    "event: response, text_matches: 'a{3,1}'", "event: response, text_matches: '\\\\'", "event: response, text_matches: 'x)'", "event: response, text_excludes: foo, text_contains: bar, within_ms: 250",
    "event: response, eval: 2024-01-02", "event: function_call, name: a, args: {n: [1, 1.50]}", "event: tts_response", "event: llm_response, eval: a", "event: user_transcription, text_contains: a", "event: user_transcription, eval: a, text_contains: b",
    "event: vad_user_started_speaking", "event: image", "event: expression, eval: calm", "event: bot_started_speaking, eval: odd",
]:
    expect(f)
expect("event: tts_response", "judge: {modality: audio, transcription: {service: whisper}}\n")
expect("event: response", "judge: {modality: audio, transcription: {service: whisper, model: tiny}}\n")
expect("event: response", "judge: {modality: audio, transcription: {factory: a.b.c}}\n")
expect("event: response", "judge: {modality: audio, transcription: {}}\n")
expect("event: response", "judge: {modality: audio, transcription: {service: 7}}\n")
for f in [
    "user: a", "user: 3", "user: null", "user: ''", "user: []", "user: [a, b]", "user: ['  a ', {pause_ms: 5}, b]", "user: [{pause_ms: 5}]", "user: [a, {pause_ms: 0}]",
    "user: [a, {pause_ms: -1}]", "user: [a, {pause_ms: 1.5}]", "user: [a, {pause_ms: true}]", "user: [a, {pause_ms: 5, x: 1}]", "user: [a, '  ']", "user: [a, {pause_ms: 60000}, {pause_ms: 1}]", "user: [a, {pause_ms: 9223372036854775807}]", "user: a, send_after: {event: x, delay_ms: 9223372036854775807}",
    "user: {a: 1}", "dtmf: 123", "dtmf: '1#*'", "dtmf: 0123", "dtmf: 0x1F", "dtmf: 1_000", "dtmf: 1.5", "dtmf: ''", "dtmf: 12a", "dtmf: true", "dtmf: -5", "dtmf: [1]", "user: a, dtmf: '1'",
    "expect: null", "expect: {}", "expect: []", "expect: [a]", "send_after: {delay_ms: 5}", "user: a, send_after: {}", "user: a, send_after: null", "user: a, send_after: {delay_ms: 5}",
    "user: a, send_after: {event: x, delay_ms: -1}", "user: a, send_after: {event: 5}", "user: a, send_after: {event: vad_user_stopped_speaking}", "user: a, send_after: {delay_ms: 1.0}",
    "user: a, send_after: {event: null, delay_ms: 0}", "user: a, send_after: {event: x, delay_ms: null}", "dtmf: '1', send_after: {event: response}", "audio: a.wav", "user: a, audio: 3",
    "user: a, audio: a.wav", "dtmf: '1', audio: a.wav", "user: [a, {pause_ms: 5}], audio: a.wav", "image: ../a/./b.png", "image: 3", "image: ''", "user: a, image: null", "",
]:
    one_turn(f)
one_turn("user: a, audio: x/../a.wav", "user: {modality: audio}\n")
one_turn("user: a, image: a.png", "user: {modality: audio}\n")
one_turn("user: [a, {pause_ms: 5}, b], image: a.png", "user: {modality: audio, speech: {service: kokoro, voice: v}}\n")
for block in [
    "user: 3", "user: []", "user: {modality: 3}", "user: {modality: null}", "user: {modality: video}", "user: {modality: audio, speech: 3}", "user: {modality: audio, speech: null}",
    "user: {modality: audio, speech: {}}", "user: {modality: audio, speech: {service: x}}", "user: {modality: audio, speech: {factory: a.b, service: x}}", "user: {speech: {service: x}}",
    "judge: 3", "judge: {}", "judge: {modality: [1]}", "judge: {modality: audio}", "judge: {modality: audio, transcription: null}", "judge: {eval: 3}", "judge: {eval: {}}", "judge: {eval: null}",
    "judge: {eval: {service: ollama}}", "judge: {eval: {service: OpenAI}}", "judge: {eval: {service: openai, model: null}}", "judge: {eval: {model: m, endpoint: e}}", "judge: {eval: {factory: x.y}}",
    "judge: {eval: {service: other}}", "context: 3", "context: [{role: system, content: hé}]", "context: []", "client_functions: 3", "client_functions: {}", "client_functions: {a: 3}",
    "client_functions: {a: {}}", "client_functions: {a: {result: 3}}", "client_functions: {a: {result: x}}", "client_functions: {a: {result: {x: 1.0}, delay_ms: 5}, b: {result: ''}}",
    "client_functions: {a: {result: x, delay_ms: -1}}", "client_functions: {a: {result: x, delay_ms: true}}", "client_functions: {a: {result: x, z: 1, b: 2}}", "client_functions: {3: {result: x}}",
    "client_functions: {'': {result: x}}", "trigger_disconnect: 1", "trigger_disconnect: ''", "stop_on_failure: 0", "stop_on_failure: null", "stop_on_failure: 'no'", "turns: 3",
]:
    own("name: g\n" + block + "\nscenarios:\n  - {name: a, turns: [{user: x, expect: [{event: response}]}]}\n")
for text in [
    "", "3", "[]", "name: 3", "name: a", "name: a\nscenarios: []", "name: a\nscenarios: 3", "name: a\nscenarios: null\nturns: []", "name: a\nturns: [{user: x}]", "name: a\nturns: 3", "name: a\nturns: null",
    "name: a\nscenarios: [3]", "name: a\nscenarios: [{}]", "name: a\nscenarios: [{name: 3}]", "name: a\nscenarios: [{name: b, scenarios: []}]", "name: a\nscenarios: [{name: b}]",
    "name: a\nscenarios: [{name: b, turns: [], persona: x}]", "name: a\nscenarios: [{name: b, turns: []}, {name: b, turns: []}, {name: a, turns: []}, {name: a, turns: []}]",
    "name: a\nturns: [3]\n", "name: a\nturns: [{user: x}, [1]]\n", "a: b: c", "name: 2024-01-02\nturns: []",
    "name: a\ncontext: [{role: system, content: file}]\nstop_on_failure: false\nscenarios: [{name: b, context: null, turns: []}, {name: c, stop_on_failure: true, turns: []}]",
]:
    own(text)

budget = 10_000
for path in sorted(p for p in checkout.glob("evals/**/*.yaml") if "manifest" not in p.name):
    if "scenarios:" not in path.read_text() and "turns:" not in path.read_text():
        continue
    before = len(cases)
    try:
        record(path, path.parent.parent if "!include ../" in path.read_text() else path.parent)
    except Exception as e:
        print(path, e, file=sys.stderr)
    if len(cases) > before:
        size = len(json.dumps(cases[-1]))
        if size > 25_000 or size > budget:
            cases.pop()
        else:
            budget -= size
shutil.rmtree(work)
out.mkdir(parents=True, exist_ok=True)
text = "[\n" + ",\n".join(json.dumps(c, ensure_ascii=False, separators=(",", ":")) for c in cases) + "\n]\n"
(out / "scenarios.json").write_text(text, encoding="utf-8")
print(len(cases), "cases,", len(text), "bytes")
