"""More inputs for the recorder in `cli.py`: odd ones, and random ones from a fixed seed.

Run in blood/ with a Python that has pipecat-ai[cli]:

    python tools/oracle/cli_checks.py testdata/cli [how many times as many]

Writes `validate-checks.jsonl`, `commands-checks.jsonl` and `hub-checks.jsonl`, which
`pipecat/cli/oracle_tests.blood` replays with the others.
"""

import _pydatetime
import datetime
import json
import os
import random
import sys
from datetime import timedelta
from pathlib import Path
from unittest import mock

import cli as base
from pipecat.cli import hub_status

MANY = int(sys.argv[2]) if len(sys.argv) > 2 else 1
R = random.Random(20270116)
SERVICES = {k: [s.value for s in v] for k, v in base.KINDS.items()}
WORDS = [
    "init", ".", "x", "é", "-é", "-té", "-xé", "--é", "-", "--", "-t", "-tdaily", "-t=daily", "-t=", "--transport=", "--transport", "twilio", "daily", "-m", "-mcascade", "--mode=realtime", "--mode", "-n", "-nm", "-n=x", "--name", "--name=", "-b", "-bweb", "--bot-type=telephony",
    "--stt", "deepgram_stt", "--llm=openai_llm", "--tts=cartesia_tts", "--realtime", "gemini_live_realtime", "--recording", "--no-recording", "--no-recording=1", "--recording=", "--eval", "--no-eval", "--no-stt", "--no-", "--min-agents", "--min-agents=1_0", "--min-agents=+2", "--min-agents= 3", "--min-agents=٣", "--min-agents=2.0",
    "--min-agents=", "2", "--deploy-to-cloud", "--no-deploy-to-cloud", "--enable-krisp", "--overwrite-guide", "--no-overwrite-guide", "--bogus", "--bogus=1", "-x", "-xt", "---", "--=", "-=", "--rec", "--video-input", "--video=tavus_video", "--client-framework=react", "--client-server", "vite", "--list-options", "-dé",
]  # fmt: skip
PLAN = ["init", ".", "-t", "daily", "-m", "cascade", "--stt=deepgram_stt", "--llm=openai_llm", "--tts=cartesia_tts", "--dry-run"]


def typed(plan):
    """The plan with values of the types that `ProjectConfig` declares: upstream repeats what a file has instead of them."""
    for k in ("video_service", "client_framework", "client_server"):
        plan[k] = str(plan[k]) if plan[k] else None
    for k in ("recording", "transcription", "video_input", "video_output", "deploy_to_cloud", "enable_krisp", "enable_observability", "enable_eval"):
        plan[k] = bool(plan[k])
    plan["project_name"] = str(plan["project_name"])
    return plan


def command_rows():
    rows = []
    full = {"transport": ["daily"], "mode": "cascade", "stt": "deepgram_stt", "llm": "openai_llm", "tts": "cartesia_tts"}
    cases = [([*PLAN, *R.choices(WORDS, k=R.randint(1, 4))], None) for _ in range(120 * MANY // 8)]
    cases += [(["init", *R.choices(WORDS, k=R.randint(1, 5)), "--dry-run"], None) for _ in range(40 * MANY // 8)]
    cases += [(a, None) for a in (["é"], ["-é"], ["--é=1"], ["-vé"], ["-vx=1"], ["--version=1"], ["-"], ["--help=1"], ["dance", "--x"])]
    odd = [None, "", 0, 1, True, False, [], "x", 2, -1, 1e3, 2.5, 10**30, ["a"], {}]
    keys = ["name", "project_name", "bot_type", "mode", "stt", "stt_service", "video", "video_service", "client_framework", "client_server", "recording", "eval", "enable_eval", "observability", "enable_observability", "min_agents", "deploy_to_cloud", "daily_pstn_mode", "sip_mode", "video_output"]  # fmt: skip
    for _ in range(80 * MANY // 8):
        given = {**full, **{R.choice(keys): R.choice(odd) for _ in range(R.randint(1, 3))}}
        cases.append((["init", "-c", "c.json", "--dry-run", *R.choice([[], [], ["-n", "typed"], ["--no-recording"], ["--min-agents", "1"]])], json.dumps(given)))
    for args, file in cases:
        try:
            row = {"args": args, "file": file, **base.ran(args, file)}
        except Exception as e:  # upstream's program ends with a traceback
            print("skipped", args, file, repr(e)[:100], file=sys.stderr)
            continue
        if file and row["code"] == 0:
            row["out"] = json.dumps(typed(json.loads(row["out"])), indent=2) + "\n"
        # The help, the questions and the files that a run without a plan makes are others in Blood.
        if row["code"] in (1, 2) or args[-1] == "--dry-run" or file:
            rows.append(row)
    return rows


def validation_rows():
    pick = {
        "name": ["bot", "bot", "", None, "é $x \"q\""],
        "bot_type": [None, None, "web", "telephony", "WEB"],
        "mode": ["cascade", "cascade", "realtime", "realtime", None, "x"],
        "realtime": [None, None, *SERVICES["Realtime"], "x"],
        "video": [None, None, None, *SERVICES["Video"], "x"],
        "client_framework": [None, None, None, "react", "vanilla", "none", "x"],
        "client_server": [None, None, "vite", "nextjs", "x"],
        "daily_pstn_mode": [None, "dial-in", "dial-out", "x"],
        "sip_mode": [None, "dial-in", "dial-out", "x"],
        "min_agents": [0, 0, 0, 1, -1, False, 1.0],
        **{k: [False, False, True] for k in ("recording", "transcription", "video_input", "video_output", "enable_krisp", "observability")},
        **{k: [False, True, True] for k in ("deploy_to_cloud", "enable_eval")},
        **{k.lower(): [None, SERVICES[k][0], *SERVICES[k][:3], "x"] for k in ("Stt", "Llm", "Tts")},
    }
    ways = [*SERVICES["WebTransport"], *SERVICES["PhoneTransport"], "daily_pstn", "sip", "daily_pstn_x", "sipx", ""]
    cases = [{**{k: R.choice(v) for k, v in pick.items()}, "transport": R.choices(ways, k=R.randint(0, 3))} for _ in range(60 * MANY // 8)]
    # Mostly right ones, of which something comes.
    for _ in range(40 * MANY // 8):
        given = {"name": "bot", "transport": R.choices([*SERVICES["WebTransport"], *SERVICES["PhoneTransport"]], k=R.randint(1, 3))}
        given.update({"mode": "realtime", "realtime": R.choice(SERVICES["Realtime"])} if R.random() < 0.4 else {"mode": "cascade", **{k.lower(): R.choice(SERVICES[k]) for k in ("Stt", "Llm", "Tts")}})
        given.update({k: R.choice(pick[k]) for k in ("recording", "observability", "deploy_to_cloud", "enable_eval")})
        cases.append(given)
    return [{"given": c, **base.validated(c)} for c in cases]


def sane(stamp):
    """Whether Python's two parsers of times agree: the one in C takes some that make no sense."""

    def read(kind):
        try:
            return kind.fromisoformat(stamp).isoformat()
        except (ValueError, AssertionError):
            return None

    return read(datetime.datetime) == read(_pydatetime.datetime)


def hub_rows():
    def ago(**kw):
        return (base.NOW - timedelta(**kw)).isoformat()

    stamps = [
        "2026-11-20T", "2026-11-20é12:00", "2026-11-20T12", "2026-11-20T1230", "2026-11-20T12:3", "2026-11-20T12:30:", "2026-11-20T12:30:15.", "2026-11-20T12:30:15,5", "2026-11-20T12:30:15.1234567", "2026-11-20T12:30:15.1x", "2026-11-20T12:30+0200", "2026-11-20T12:30+02", "2026-11-20T12:30-02:30:15",
        "2026-11-20T12:30+24:00", "2026-11-20T12:30Zx", "2026-11-20T12:30z", "2026-11-20T24:00", "2026-11-20T24:00:01", "2026-1120", "202611-20", "2026-11", "20261120", "2026W475", "2026W47", "2026-W47", "2026-W53-1", "2020-W53-7", "2026-W00-1", "2026-W47-8", "2026-W475", "0000-01-01", "9999-12-31T23:59:59", "0001-01-01",
        "2026-02-29", "2026-11-31", " 2026-11-20", "2026-11-20 ", "+026-11-20", "2026-11-20T12:30:15+02:00:00.5", "2026-11-20T-1:00", "٢026-11-20", "2026-11-20TT12:00", "2026-11-20T12:30+", "2026-11-20-12:00", "2026-11-20T12:00-", "2026", "é", "2026-11-20T12:60", "2026-11-20T1230:15", "2026-11-20T12:3015", "20261120T12:30:15",
    ]  # fmt: skip
    cases = [({"last_refresh_at": s}, {}, None) for s in stamps]
    alphabet = ["2026", "-", "11", "20", "T", ":", "12", "30", ".", ",", "5", "Z", "+", "W47", " ", "é", "02", "0"]
    for _ in range(40 * MANY // 8):
        cases.append(({"last_refresh_at": "2026-11-20" + "".join(R.choices(alphabet, k=R.randint(0, 9)))}, {}, None))
    for _ in range(40 * MANY // 8):
        cases.append(({"last_refresh_at": "".join(R.choices(alphabet, k=R.randint(3, 9)))}, {}, None))
    for days in ["1e0", "+9", "9.", ".5", "0x9", "1_0", "-inf", "NaN", "Infinity", "\t8\n", "1e400", "8,", "infinity", "٨", "-0"]:
        cases.append(({"last_refresh_at": ago(days=8)}, {"PIPECAT_HUB_STALE_AFTER_DAYS": days}, None))
    for check in ["NO", "\tfalse\n", "00", "No.", "FALSE"]:
        cases.append(({}, {"PIPECAT_HUB_CHECK": check}, None))
    versions = ["1.2.0", "1.3", "1", "1.", ".1", "1.x", " 2.0.0 ", "01.02", "1.2dev", "1..2", "0.0", "99999999999999999999.1", "1.99999999999999999999", "-1.2", "é1.2", "1.2é", ""]
    for _ in range(60 * MANY // 8):
        cases.append(({"last_refresh_at": ago(hours=1), "indexed_framework_version": R.choice(versions), "indexed_framework_commits_ahead": R.choice(["0", "1", "-1", " 2 ", "1_0", "", "99999999999999999999999", "x"])}, {}, R.choice(versions)))  # fmt: skip
    rows = []
    for metadata, env, project in cases:
        if not sane(metadata.get("last_refresh_at", "")):
            continue
        with (
            mock.patch.dict(os.environ, {"PIPECAT_HUB_CHECK": "1", **env}),
            mock.patch.object(hub_status, "read_hub_metadata", lambda: metadata),
            mock.patch.object(hub_status, "project_pipecat_version", lambda cwd=None: project),
            mock.patch.object(hub_status, "datetime", base.FixedTime),
        ):
            rows.append({"metadata": metadata, "env": env, "project": project, "warning": hub_status.freshness_warning()})
    return rows


if __name__ == "__main__":
    base.OUT = Path(sys.argv[1])
    base.write("validate-checks", validation_rows())
    base.write("commands-checks", command_rows())
    base.write("hub-checks", hub_rows())
