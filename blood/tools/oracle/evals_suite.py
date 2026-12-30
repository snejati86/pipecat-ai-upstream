"""Record what upstream's eval suite makes of manifests, runs and results, and what its services make of their blocks.

usage: <python with pipecat installed> tools/oracle/evals_suite.py testdata/evals

Writes `suite.json`.
"""

import asyncio
import dataclasses
import json
import os
import sys
import tempfile
import warnings
from pathlib import Path

sys.dont_write_bytecode = True
os.environ.pop("CARTESIA_API_KEY", None)

from loguru import logger  # noqa: E402

logger.remove()

from pipecat.evals import suite as S  # noqa: E402
from pipecat.evals.results import (  # noqa: E402
    EvalAssertionFailure,
    EvalExpectationResult,
    EvalScriptResult,
    EvalScriptTurnResult,
    EvalSimulationMetricScore,
    EvalSimulationResult,
    EvalSimulationTurnVerdict,
)
from pipecat.evals.services import (  # noqa: E402
    llm_service_from_config,
    stt_service_from_config,
    tts_service_from_config,
)
from pipecat.evals.session import EvalSessionParams  # noqa: E402
from pipecat.evals.tts import CachingTTSService, tts_cache_key, tts_sample_rate  # noqa: E402

SCRIPT = "name: {0}\nscenarios:\n  - name: {0}\n    turns: []\n"
SIMULATION = (
    "name: {0}\nsimulator: {{service: ollama}}\nscenarios:\n  - name: {0}\n    persona: A caller.\n"
    "    goal: Get it done.\n    success: it got done\n    runs: {1}\n"
)
FILES = {
    "scenarios/greet.yaml": SCRIPT.format("greet"),
    "scenarios/scripted/greet.yaml": SCRIPT.format("greet"),
    "scenarios/book.yaml": SIMULATION.format("book", 3),
    "scenarios/once.yaml": SIMULATION.format("once", 1),
    "scenarios/old.yaml": "name: old\nturns: []\n",
    "scenarios/broken.yaml": "name: broken\nscenarios: [\n",
    "scenarios/mixed.yaml": (
        "name: mixed\nscenarios:\n  - name: hi\n    turns: []\n  - name: production\n    success: it got done\n"
        "  - name: call\n    persona: p\n    goal: g\n    success: s\n    runs: 2\n"
    ),
    "other/special.yml": SCRIPT.format("special"),
}


def entry(**fields):
    return {"bot": "bot.py", "scenarios": ["greet"], **fields}


MANIFESTS = [
    ("suite: []\n", {}),
    ("", {}),
    (
        "bots_dir: bots\nscenarios_dir: my-scenarios\nconcurrency: 2\nruns_dir: out\nrecord: true\nsuite:\n"
        "  - bot: voice/voice-a.py\n    scenarios: [simple_math, multi_turn]\n"
        "  - bot: vision/vision-b.py\n    runner_body:\n      path: bodies/cat.yaml\n    scenarios: [other/special.yml]\n",
        {},
    ),
    ({"suite": [entry(runner_body={"data": {"model": "m", "question": "hi"}})]}, {}),
    ({"suite": [entry(runner_body="bodies/cat.yaml")]}, {}),
    *(({"suite": [entry(runner_body=bad)]}, {}) for bad in ({"path": "a", "data": {}}, {}, {"file": "a"}, ["a"], {"data": "a"}, 3)),
    ({"suite": [entry(scenarios=["x", "y"], concurrency=2), {"bot": "b.py", "scenarios": ["x"]}, entry(scenarios=["z"])]}, {"concurrency": 8}),
    *(({"suite": [entry(concurrency=bad)]}, {}) for bad in (0, -1, "two", True, 1.5)),
    ({"suite": [entry(scenarios=["greet", "book", "once"])]}, {}),
    ({"suite": [entry(scenarios=["book", "greet"])]}, {"repeat": 2}),
    ({"suite": [entry(scenarios=["book"])]}, {"repeat": 1}),
    ({"repeat": 1, "suite": [entry(scenarios=["book"])]}, {}),
    ({"repeat": 0, "suite": []}, {}),
    ({"suite": [entry(scenarios=["scripted/../greet", "./greet", ])]}, {}),
    ({"suite": [entry(scenarios=["x.y", ".yaml", "a/.yml", "other/special.yml", "/abs/z.yaml", 3])]}, {}),
    ({"suite": [entry(bot="../b/é.py", name="a/b c", scenarios=["ü"])], "bots_dir": "q/x"}, {}),
    ({"suite": [entry(bot="/abs/b.py", runner_body={"path": "/abs/q.yaml"})]}, {}),
    ({"suite": [entry(name="bot.py"), entry()]}, {}),
    ({"suite": [entry(concurrency=None, name=None, runner_body=None)], "cache_dir": None, "python": "", "runs_dir": "", "record": "no"}, {}),
    ({"suite": [entry(scenarios=["book"]), entry(name="z", scenarios=["mixed", "greet"])]}, {"repeat": 3, "concurrency": 1}),
    ({"suite": [entry(scenarios=[])]}, {}),
    ({"suite": [entry(runner_body={"data": {}})]}, {}),
    ({"suite": [entry(scenarios=["scripted/greet", "nope", "broken", "old", "deep/nope"])]}, {}),
    ({"suite": [entry(scenarios=["greet", "mixed", "gone/away.yaml"]), {"bot": "b.py", "name": "groq/llama", "scenarios": ["mixed"]}]}, {}),
    ({"suite": [entry(), entry()]}, {}),
    ({"suite": [entry(), entry(name="again")]}, {}),
    *(({"suite": [entry(name=bad)]}, {}) for bad in ("", "  ", 3, ["a"])),
    ({"suite": [entry()], "spawn": "run {bot}", "python": "py", "base_port": 9000, "cache_dir": "c"}, {}),
    (
        {"suite": [entry()], "spawn": "run {bot}", "python": "py", "base_port": 9000, "cache_dir": "c", "record": True, "runs_dir": "r"},
        {"spawn": "x {bot}", "python": "p2", "base_port": 1, "cache_dir": "d", "record": False, "runs_dir": "/w/q", "bots_dir": "/w/b", "scenarios_dir": "/w/other"},
    ),
]


def run_json(run):
    out = {
        "bot": run.bot, "label": run.label, "scenario": run.scenario, "stem": run.stem, "scenario_path": str(run.scenario_path),
        "bot_path": str(run.bot_path), "body_path": run.runner_body_path and str(run.runner_body_path), "body": run.runner_body,
        "concurrency": run.concurrency, "entry": run.entry, "kind": run.kind, "attempts": run.attempts, "sweep": run.sweep,
        "attempt": run.attempt, "loaded": run.loaded is not None,
        "prefix": S._RunFiles.for_run(run, Path("/logs"), None).prefix,
    }
    return out


def manifests(root):
    for name, text in FILES.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    out = []
    for source, overrides in MANIFESTS:
        text = source if isinstance(source, str) else json.dumps(source)
        (root / "manifest.yaml").write_text(text)
        real = {k: v.replace("/w", str(root), 1) if isinstance(v, str) and v.startswith("/w/") else v for k, v in overrides.items()}
        case = {"manifest": text, "overrides": overrides}
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            try:
                m = S.EvalManifest.load(root / "manifest.yaml", **real)
                case["settings"] = {
                    "spawn": m.spawn, "python": None if m.python == sys.executable else m.python, "concurrency": m.concurrency,
                    "repeat": m.repeat, "base_port": m.base_port, "runs_dir": m.runs_dir and str(m.runs_dir), "record": m.record,
                    "cache_dir": m.cache_dir,
                }
                case["runs"] = [run_json(r) for r in m.runs]
                case["warnings"] = [str(w.message) for w in caught]
            except ValueError as e:
                case["error"] = str(e)
        out.append(json.loads(json.dumps(case).replace(str(root), "/w")))
    return out


def queues():
    """The order runs are handed out in, with one run finishing whenever none can start."""
    out = []
    for slots, entries in [
        (4, [(10, None, 1)]), (4, [(3, 1, 1), (3, None, 1)]), (2, [(1, 1, 3), (1, None, 3)]), (1, [(2, None, 2), (1, None, 2)]),
        (15, [(5, 3, 1), (5, 2, 1), (5, None, 1)]), (3, [(4, 1, 2), (2, 2, 2), (1, None, 1)]),
    ]:
        runs = [
            S.EvalRun(bot="b", scenario=f"s{i}", scenario_path=Path("s"), entry=e, concurrency=cap, attempt=a)
            for e, (n, cap, attempts) in enumerate(entries) for a in range(1, attempts + 1) for i in range(n)
        ]
        q = S._RunQueue(S.EvalSuite._entry_queues(runs))
        order, flying = [], []
        while True:
            run = q._pick() if len(flying) < slots else None
            if run is None:
                if not flying:
                    break
                q._in_flight[flying.pop(0).entry] -= 1
                order.append(-1)
            else:
                order.append(next(i for i, r in enumerate(runs) if r is run))
                flying.append(run)
        out.append({"slots": slots, "runs": [[r.entry, r.concurrency, r.attempt] for r in runs], "order": order})
    return out


def results():
    ok = EvalScriptResult(
        scenario_name="greet", passed=True, failures=[], duration_ms=60, debug_log=["[ --] a"], events_seen=[{"type": "x"}],
        turns=[EvalScriptTurnResult(turn_index=0, status="passed", duration_ms=50, expectations=[
            EvalExpectationResult(0, "llm_marker", True, "\u25d0"), EvalExpectationResult(1, "llm_response", True, "Hi")])],
        bot_metrics=[{"at": 1.2, "data": {"ttfb": [{"processor": "STT#0", "value": 0.31}]}}],
    )
    failure = EvalAssertionFailure(turn_index=0, expectation_index=1, event_name="response", reason="nothing came", kind="timeout")
    bad = EvalScriptResult(
        scenario_name="greet", passed=False, failures=[failure], duration_ms=7, events_seen=[{"type": "x", "text": "\u00e9"}],
        turns=[EvalScriptTurnResult(turn_index=0, status="failed", failures=[failure], duration_ms=5), EvalScriptTurnResult(turn_index=1)],
    )
    skipped = EvalScriptResult(scenario_name="greet", passed=True, skipped="no audio")
    verdict = EvalSimulationTurnVerdict(turn=1, passed=False, verdict="no", confidence=0.9, probabilities={"yes": 0.1, "no": 0.9}, reason="rude")
    good = EvalSimulationResult(
        simulation_name="book", succeeded=True, success="booked", reason="It did.", confidence=1.0, probabilities={"yes": 1.0}, ended_by="end_call",
        messages=[{"role": "user", "content": "Hi"}], conversation=[{"turn": 1}], turns=3, end_call={"reason": "done"}, duration_ms=1234,
        metrics=[EvalSimulationMetricScore(name="polite", criterion="is polite", score=0.5, passed=True, min_score=0.4, verdicts=[verdict]),
                 EvalSimulationMetricScore(name="turns", score=None, passed=True, value=3.0)],
        events_seen=[{"type": "y"}],
    )
    lost = EvalSimulationResult(simulation_name="book", succeeded=False, error="no bot", failure_kind="connect_failed", ended_by="error", events_seen=[{"type": "z"}])
    below = dataclasses.replace(good, metrics=[EvalSimulationMetricScore(name="polite", score=0.1, passed=False, min_score=0.4, failure_kind="metric")])
    out = []
    for result, error in [(ok, None), (bad, None), (skipped, None), (None, "bot not found: /b.py"), (good, None), (lost, None), (below, "late")]:
        simulated = isinstance(result, EvalSimulationResult)
        run = S.EvalRun(bot="voice/x.py", name="own" if simulated else None, scenario="f/greet", scenario_path=Path("g"), result=result, error=error,
                        kind="simulation" if simulated else "script", duration_ms=None if result is None else 99, attempt=2)
        record = (S._simulation_record if simulated else S._scenario_record)(run, {"log": "/l"})
        out.append({"result": result and json.dumps(dataclasses.asdict(result)), "simulated": simulated, "error": error, "record": json.dumps(record)})
    return out


def said(build):
    """What building a service fails with, or nothing. A service that cannot be imported here was still chosen."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        try:
            build()
        except (ValueError, RuntimeError) as e:
            return str(e)
        except Exception:
            pass
    return None


def services():
    voices = [
        {}, {"service": "nope", "voice": "v"}, {"service": "elevenlabs", "voice": "v"}, {"service": "cartesia", "voice": "v"}, {"service": "CARTESIA", "voice": "v", "api_key": "k"},
        {"factory": "nodots"}, {"service": "cartesia", "voice": "v", "api_key": "k", "language": "notalang"}, {"voice": "v"},
        {"service": "cartesia", "voice": "v", "api_key": "k", "language": False}, {"service": "cartesia", "voice": "v", "api_key": "k", "language": "  "},
        {"service": "cartesia", "voice": "v", "api_key": "k", "language": " zh-TW "},
    ]
    llms = [({"service": "nope"}, "judge.eval"), ({"service": "Anthropic"}, "simulator"), ({"factory": "nodots"}, "judge.eval.explainer")]
    out = {
        "voice": [[json.dumps(v), said(lambda: tts_service_from_config(v, use_cache=False))] for v in voices],
        "transcriber": [[json.dumps(v), said(lambda: stt_service_from_config(v))] for v in ({"service": "nope"}, {"service": "deepgram"}, {"factory": "x"})],
        "llm": [[json.dumps(v), where, said(lambda: llm_service_from_config(v, where=where))] for v, where in llms],
    }
    models = []
    os.environ["OPENAI_API_KEY"] = "k"
    for v in (None, {"service": "ollama", "model": "a"}, {"model": "a", "extra": {"x": 1}}, {"extra": {}}, {"endpoint": "http://h/v1"}, {"service": "openai"}, {"service": "openai", "model": "m", "extra": {"seed": 1}}):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            s = llm_service_from_config(v, where="judge.eval")
        models.append([json.dumps(v), type(s).__name__, s._settings.model, json.dumps(s._settings.extra), str(s._client.base_url).rstrip("/")])
    out["models"] = models
    return out


def cache():
    out = []
    for cfg, text in [
        ({"service": "Kokoro", "voice": "af_heart"}, "Hello"), ({"service": "kokoro", "voice": "af_heart", "speed": 1.0}, "hello"),
        ({"service": "kokoro", "voice": "v", "speed": 1.3, "language": "zh", "model": "m"}, "\u4f60\u597d \u00c9"), ({"service": "cartesia", "voice": "v", "language": "", "sample_rate": 24000}, ""),
        ({"factory": "a.b", "voice": 3, "speed": "1.50"}, "x"), ({"service": "ΟΔΟΣ", "voice": None, "model": True}, "ΟΔΟΣ ΣΑΣ Σ İstanbul ẞ"), ({"service": 3, "voice": [1, "a"], "speed": 1e22}, "Ǆ ꭰ"), ({"speed": 1e-7, "voice": 1.0}, "a\nb"), ({"speed": 0}, "Σ."), ({"speed": 100000}, "ΑΣ'ΑΣ"), ({"speed": True}, " x "),
    ]:
        key = tts_cache_key(cfg)
        tts = CachingTTSService.__new__(CachingTTSService)
        tts._cache_key, tts._cache_dir_override = key, "/c"
        out.append([json.dumps(cfg), text, key, CachingTTSService._cache_file(tts, text).name, tts_sample_rate(cfg)])
    return out


def commands():
    out = []
    for spawn in (S.DEFAULT_SPAWN, "uv run '{bot}' --p={port} \"a \\\" b\" c\\ d", "x {{y}} ''", "a 'b", "x \"q\\z\" '\\'", "", "x {nope}", "x \\", "é{python}ü --naïve {bot} 日本 {{x}} {port}", "a # b", "a\x0bb\u00a0c", "'é'\"ü\"\\ñ", "{bot", "a}b", "}}{{", "x\n\ny", "'a\\'", "\"a\\$b\"", "{{bot}}"):
        m = S.EvalManifest(runs=[], spawn=spawn, python="/usr/bin/py thon", concurrency=1, repeat=1, base_port=1, runs_dir=None, record=False, cache_dir=None)
        try:
            argv = S.EvalSuite(m)._spawn_argv(Path("/a b/bot.py"), 7, Path("/body.json"))
        except (ValueError, KeyError) as e:
            argv = f"{type(e).__name__}: {e}"
        out.append([spawn, argv])
    return out


def main():
    with tempfile.TemporaryDirectory() as tmp:
        cases = manifests(Path(tmp).resolve())
    recorded = json.dumps(
        {
            "files": FILES, "manifests": cases, "queues": queues(), "results": results(), "services": services(), "cache": cache(), "commands": commands(),
            "params": json.dumps(EvalSessionParams(record_path="r.wav", function_call_report_level="full").model_dump()),
        },
        ensure_ascii=False, separators=(",", ":"),
    )
    (Path(sys.argv[1]) / "suite.json").write_text(recorded + "\n", encoding="utf-8")


main()
