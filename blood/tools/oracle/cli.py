"""Records upstream's command line for blood/pipecat/cli.

Run in blood/ with a Python that has pipecat-ai[cli]:

    python tools/oracle/cli.py

It writes pipecat/cli/services_generated.blood and testdata/cli/*.jsonl.
"""

import contextlib
import io
import json
import os
import random
import re
import sqlite3
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest import mock

os.environ["COLUMNS"] = "100000"
os.environ["PIPECAT_HUB_CHECK"] = "0"

import typer

from pipecat.cli import hub_status
from pipecat.cli.config_validator import (
    ConfigValidationError,
    config_to_json,
    validate_and_build_config,
)
from pipecat.cli.generators import ProjectGenerator
from pipecat.cli.main import app
from pipecat.cli.prompts import questions
from pipecat.cli.prompts.questions import ProjectConfig
from pipecat.cli.registry.service_metadata import DEFAULT_SYSTEM_INSTRUCTION
from pipecat.cli.registry.service_metadata import ServiceRegistry as R

OUT = Path("testdata/cli")
KINDS = {
    "WebTransport": R.WEBRTC_TRANSPORTS,
    "PhoneTransport": R.TELEPHONY_TRANSPORTS,
    "Stt": R.STT_SERVICES,
    "Llm": R.LLM_SERVICES,
    "Tts": R.TTS_SERVICES,
    "Realtime": R.REALTIME_SERVICES,
    "Video": R.VIDEO_SERVICES,
}
FIELD = {
    "Stt": "stt_service",
    "Llm": "llm_service",
    "Tts": "tts_service",
    "Realtime": "realtime_service",
    "Video": "video_service",
}


def blood_str(s):
    return '"' + s.replace("\\", "\\\\").replace('"', '\\"').replace("$", "$$").replace("\n", "\\n") + '"'


def env_lines(kind, value):
    """What .env.example says about one service or transport."""
    fields = {"transports": [value]} if kind.endswith("Transport") else {FIELD[kind]: value}
    config = ProjectConfig(project_name="x", bot_type="web", **fields)
    with tempfile.TemporaryDirectory() as d:
        ProjectGenerator(config)._generate_env_example(Path(d))
        text = (Path(d) / ".env.example").read_text(encoding="utf-8")
    body = text.split("fill in your API keys\n", 1)[1]
    return re.sub(r"\n{2,}", "\n", body).strip("\n")


def registry():
    out = [
        "/// Upstream's registry of services. Written by tools/oracle/cli.py; do not edit.",
        "namespace pipecat.cli",
        "",
        "const DEFAULT_SYSTEM_INSTRUCTION: str = " + blood_str(DEFAULT_SYSTEM_INSTRUCTION),
        "",
        "fn all_services() -> Vec<Service> {",
        "    [",
    ]
    for kind, services in KINDS.items():
        for s in services:
            env = blood_str(env_lines(kind, s.value))
            out.append(
                f"        Service {{ kind: .{kind}, value: {blood_str(s.value)}, label: {blood_str(s.label)}, env: {env} }},"
            )
    out += ["    ]", "}", ""]
    Path("pipecat/cli/services_generated.blood").write_text("\n".join(out), encoding="utf-8")


def write(name, rows):
    text = "".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n" for r in rows)
    (OUT / f"{name}.jsonl").write_text(text, encoding="utf-8")


def validated(given):
    try:
        return {"config": json.loads(config_to_json(validate_and_build_config(**given)))}
    except ConfigValidationError as e:
        return {"errors": e.errors}


def validation_rows():
    cascade = {
        "name": "bot",
        "bot_type": "web",
        "transport": ["daily"],
        "mode": "cascade",
        "stt": "deepgram_stt",
        "llm": "openai_llm",
        "tts": "cartesia_tts",
    }
    realtime = {"name": "bot", "transport": ["daily"], "mode": "realtime", "realtime": "openai_realtime"}
    cases = [{}, {"mode": "other", "name": ""}, cascade, realtime]
    for change in [
        {"transport": ["daily", "smallwebrtc"]},
        {"transport": ["twilio"]},
        {"bot_type": None, "transport": ["twilio"]},
        {"bot_type": None, "transport": ["daily", "twilio"]},
        {"bot_type": "telephony", "transport": ["twilio", "daily"]},
        {"bot_type": "desk"},
        {"transport": ["pigeon", "daily"]},
        {"transport": ["daily_pstn"]},
        {"bot_type": None, "transport": ["daily_pstn"], "daily_pstn_mode": "dial-in"},
        {"bot_type": None, "transport": ["daily_pstn"], "daily_pstn_mode": "dial-out"},
        {"transport": ["daily_pstn"], "daily_pstn_mode": "sideways"},
        {"transport": ["sip"]},
        {"bot_type": None, "transport": ["sip"], "sip_mode": "dial-in"},
        {"transport": ["sip"], "sip_mode": "dial-out"},
        {"transport": ["sip"], "sip_mode": "x"},
        {"daily_pstn_mode": "dial-in"},
        {"sip_mode": "dial-in"},
        {"bot_type": None, "transport": ["daily_pstn_dialin"], "daily_pstn_mode": "dial-out"},
        {"bot_type": None, "transport": ["sip_dialout"], "sip_mode": "dial-in"},
        {"stt": None, "llm": None, "tts": None},
        {"stt": "ears"},
        {"llm": "brain"},
        {"tts": "mouth"},
        {"realtime": "openai_realtime"},
        {"video": "eyes"},
        {"video": "tavus_video"},
        {"video": "tavus_video", "transport": ["websocket"]},
        {"video_input": True, "video_output": True, "transport": ["twilio"], "bot_type": None},
        {"video_input": True, "transport": ["livekit"]},
        {"client_framework": "react"},
        {"client_framework": "react", "client_server": "vite"},
        {"client_framework": "react", "client_server": "nextjs"},
        {"client_framework": "react", "client_server": "webpack"},
        {"client_framework": "vanilla"},
        {"client_framework": "vanilla", "client_server": "nextjs"},
        {"client_framework": "none"},
        {"client_framework": "none", "client_server": "vite"},
        {"client_framework": "vue"},
        {"client_server": "vite"},
        {"client_framework": "react", "client_server": "vite", "transport": ["twilio"], "bot_type": None},
        {"enable_krisp": True, "deploy_to_cloud": False},
        {"enable_krisp": True, "min_agents": 2},
        {"min_agents": 1, "deploy_to_cloud": False},
        {"min_agents": -1},
        {"min_agents": True},
        {"min_agents": "two"},
        {"min_agents": 1.5},
        {"min_agents": None},
        {"recording": True, "transcription": True, "observability": True, "enable_eval": False},
        {"name": "naïve bot"},
    ]:
        cases.append({**cascade, **change})
    for change in [
        {"realtime": None},
        {"realtime": "crystal_ball"},
        {"stt": "deepgram_stt", "llm": "openai_llm", "tts": "cartesia_tts"},
    ]:
        cases.append({**realtime, **change})
    r = random.Random(7)
    pick = {
        "name": ["bot", None],
        "bot_type": [None, "web", "telephony"],
        "transport": [["daily"], ["websocket"], ["twilio"], ["plivo", "smallwebrtc"], ["sip"], ["daily_pstn"], []],
        "mode": ["cascade", "cascade", "realtime", None],
        "stt": ["groq_stt", None],
        "llm": ["groq_llm", None],
        "tts": ["elevenlabs_tts", None],
        "realtime": ["gemini_live_realtime", None],
        "video": [None, None, None, "simli_video"],
        "client_framework": [None, None, "react", "vanilla", "none"],
        "client_server": [None, "vite"],
        "daily_pstn_mode": [None, "dial-in"],
        "sip_mode": [None, "dial-out"],
        "video_input": [False, True],
        "deploy_to_cloud": [False, True],
        "enable_krisp": [False, True],
        "min_agents": [0, 0, 3],
    }
    for _ in range(60):
        cases.append({k: r.choice(v) for k, v in pick.items()})
    return [{"given": c, **validated(c)} for c in cases]


def ran(args, file=None):
    """The command's exit code and output. A usage error gives Click's words."""
    out, err = io.StringIO(), io.StringIO()
    command = typer.main.get_command(app)
    with tempfile.TemporaryDirectory() as d:
        root = Path(d) / "my-bot"
        root.mkdir()
        if file is not None:
            (root / "c.json").write_text(file, encoding="utf-8")
        old = os.getcwd()
        os.chdir(root)
        try:
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                code = command.main(args, prog_name="pipecat", standalone_mode=False)
            code = code or 0
        except SystemExit as e:
            code = e.code
        except Exception as e:
            if not hasattr(e, "format_message"):
                raise
            code = e.exit_code
            # Blood's version doesn't guess what was meant.
            err.write(re.sub(r" \(Possible options?: .*", "", e.format_message()))
        finally:
            os.chdir(old)
    return {"code": code, "out": out.getvalue(), "err": err.getvalue()}


def command_rows():
    services = "--stt deepgram_stt --llm openai_llm --tts cartesia_tts".split()
    dry = ["init", ".", "-t", "daily", "-m", "cascade", *services, "--dry-run"]
    full = {
        "project_name": "from-file",
        "transports": ["twilio"],
        "mode": "cascade",
        "stt_service": "deepgram_stt",
        "llm_service": "openai_llm",
        "tts_service": "cartesia_tts",
        "recording": True,
        "deploy_to_cloud": False,
        "eval": False,
        "enable_observability": True,
    }
    from_file = ["init", "--config", "c.json", "--dry-run"]
    cases = [
        (["init", "--list-options"], None),
        (["init", "--bogus"], None),
        (dry, None),
        ([*dry, "--name", "x", "-b", "telephony"], None),
        ([*dry, "-b", "telephony", "-t", "twilio"], None),
        (["init", "other", *dry[2:]], None),
        ([*dry, "--recording", "--no-recording", "--no-eval", "--min-agents", "2"], None),
        ([*dry, "--min-agents", "x"], None),
        ([*dry, "--min-agents", "-1"], None),
        ([*dry, "--min-agents=3", "--stt=groq_stt"], None),
        (["init", ".", "-tdaily", "-mcascade", *services, "--dry-run"], None),
        (["init", ".", "-t"], None),
        (["init", ".", "--recording=1"], None),
        (["init", "a", "b"], None),
        (["init", ".", "-xy"], None),
        (["init", ".", "--transpor", "daily"], None),
        (["init", "-t", "daily"], None),
        (["init", "--mode", "cascade", "-t", "daily", "--stt", "ears"], None),
        ([*from_file], json.dumps(full)),
        ([*from_file, "-n", "typed", "-t", "plivo", "--no-recording", "--eval"], json.dumps(full)),
        ([*from_file, "--deploy-to-cloud", "--stt", "groq_stt"], json.dumps(full)),
        ([*from_file], json.dumps({**full, "name": "wins", "transport": ["daily"], "stt": "groq_stt"})),
        ([*from_file], json.dumps({**full, "min_agents": "3", "deploy_to_cloud": True})),
        ([*from_file], json.dumps({**full, "min_agents": 3, "deploy_to_cloud": True})),
        ([*from_file], json.dumps({"mode": "realtime"})),
        ([*from_file], json.dumps({**full, "stt_service": None})),
        ([*from_file, "--", "sub"], json.dumps(full)),
        (["create", "x", "--name", "y"], None),
        (["cloud", "deploy", "--yes"], None),
        (["cloud", "--help"], None),
        (["cloud"], None),
        (["dance"], None),
        (["--bogus"], None),
    ]
    rows = [{"args": a, "file": f, **ran(a, f)} for a, f in cases]
    for r in rows:
        # These tell how to install Python packages. The words are others in Blood.
        if r["args"][0] in ("create", "cloud"):
            r["err"] = None
    return rows


class Answer:
    def __init__(self, value):
        self.value = value

    def ask(self):
        return self.value


def wizard_rows():
    """Every question the wizard asks, with the answers: an index into the choices, or yes or no."""
    r = random.Random(3)
    rows = []
    for i in range(40):
        asked = []

        def select(message, choices, **kwargs):
            at = r.randrange(len(choices))
            asked.append([message, [c.title for c in choices] if len(choices) < 7 else len(choices), at])
            return Answer(choices[at].value)

        def confirm(message, default, **kwargs):
            yes = r.random() < 0.6
            asked.append([message, default, yes])
            return Answer(yes)

        with (
            mock.patch.object(questions.questionary, "select", select),
            mock.patch.object(questions.questionary, "confirm", confirm),
            mock.patch.object(questions, "replace_question_with_answer", lambda q, a: None),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            config = questions.ask_project_questions("demo")
        rows.append({"asked": asked, "config": json.loads(config_to_json(config))})
    return rows


NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


class FixedTime(datetime):
    @classmethod
    def now(cls, tz=None):
        return NOW


def env_rows():
    """The settings in `.env.example` for a bot that takes calls, without their order."""
    r = random.Random(5)
    rows = []
    for _ in range(40):
        transports = [r.choice(["websocket", "twilio", "telnyx", "plivo", "exotel"])]
        if r.random() < 0.7:
            given = {k: r.choice(KINDS[k]).value for k in ("Stt", "Llm", "Tts")}
        else:
            given = {"Realtime": r.choice(KINDS["Realtime"]).value}
        config = ProjectConfig(project_name="x", bot_type="web", transports=transports, **{FIELD[k]: v for k, v in given.items()})
        with tempfile.TemporaryDirectory() as d:
            ProjectGenerator(config)._generate_env_example(Path(d))
            text = (Path(d) / ".env.example").read_text(encoding="utf-8")
        lines = {line for line in text.split("fill in your API keys\n", 1)[1].splitlines() if line}
        rows.append({"transports": transports, "services": [given.get(k) for k in ("Stt", "Llm", "Tts", "Realtime")], "lines": sorted(lines)})
    return rows


def hub_rows():
    def ago(**kw):
        return (NOW - timedelta(**kw)).isoformat()

    fresh = {"last_refresh_at": ago(hours=1)}
    cases = [(None, {}, None), ({}, {}, None), (fresh, {}, None)]
    for at in [
        ago(days=7), ago(days=6, hours=23), ago(days=9, hours=12), ago(days=8, hours=12), ago(days=400),
        ago(days=-0.5), ago(days=-1.5), "2026-11-20T12:00:00", "2026-11-20", "2026-11-20T12:00:00Z", "2026-11-20T12:00:00.123456+02:00",
        "20261120T120000", "2026-11-20 12:00", "yesterday", "", "2026-13-01T00:00:00", "2026-11-20T25:00:00", "2026-W47-5",
    ]:  # fmt: skip
        cases.append(({"last_refresh_at": at}, {}, None))
    for days in ["0", "-1", "100", "0.01", "nan", "inf", "x", " 9 ", ""]:
        cases.append(({"last_refresh_at": ago(days=8)}, {"PIPECAT_HUB_STALE_AFTER_DAYS": days}, None))
    for days in ["0.01", "1"]:
        cases.append(({"last_refresh_at": ago(days=1)}, {"PIPECAT_HUB_STALE_AFTER_DAYS": days}, None))
    for check in ["0", "False", " no ", "off", ""]:
        cases.append(({}, {"PIPECAT_HUB_CHECK": check}, None))
    for indexed, ahead, project in [
        ("1.2.0", None, "1.3.0"), ("1.2.0", "0", "1.3.0"), ("1.2.0", "4", "1.3.0"), ("1.2.0", "4", "1.4.0"), ("1.2.0", "x", "1.3.0"),
        ("1.2.0", None, "1.2.9"), ("1.10.0", None, "1.9.0"), ("0.9.0", "3", "1.0.0"), ("v1.2", None, "1.3.0"), ("1.2.0", None, "next"),
        ("1.2.0", None, "1.3.0.dev4"), ("", None, "1.3.0"),
    ]:  # fmt: skip
        m = {**fresh, "indexed_framework_version": indexed}
        if ahead is not None:
            m["indexed_framework_commits_ahead"] = ahead
        cases.append((m, {}, project))
    rows = []
    for metadata, env, project in cases:
        with (
            mock.patch.dict(os.environ, {"PIPECAT_HUB_CHECK": "1", **env}),
            mock.patch.object(hub_status, "read_hub_metadata", lambda: metadata),
            mock.patch.object(hub_status, "project_pipecat_version", lambda cwd=None: project),
            mock.patch.object(hub_status, "datetime", FixedTime),
        ):
            rows.append({"metadata": metadata, "env": env, "project": project, "warning": hub_status.freshness_warning()})
    return rows


def hub_database():
    """A small index of the hub's."""
    path = OUT / "metadata.db"
    path.unlink(missing_ok=True)
    db = sqlite3.connect(path)
    db.execute("PRAGMA page_size=512")
    db.execute("CREATE TABLE index_metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    rows = [("last_refresh_at", "2026-11-20T12:00:00+00:00"), ("indexed_framework_version", "1.2.0"), ("indexed_framework_commits_ahead", "4")]
    db.executemany("INSERT INTO index_metadata VALUES (?, ?)", rows)
    db.commit()
    db.close()


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    registry()
    write("validate", validation_rows())
    write("commands", command_rows())
    write("wizard", wizard_rows())
    write("env", env_rows())
    write("hub", hub_rows())
    hub_database()
