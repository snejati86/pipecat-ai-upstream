#!/usr/bin/env python3
"""Run command lines and requests through upstream's development runner, and record what it does with them.

usage: <python with pipecat[runner], httpx and livekit-api> tools/oracle/runner.py testdata/runner

Run it in the `blood` folder. Writes `settings.jsonl` (a command line and an environment, and what became of them),
`routes.jsonl` (a runner, a few requests and the answers) and `values.jsonl` (single functions). Nothing goes out of this
machine: a server in this program answers for Daily. `pipecat/runner/oracle_tests.blood` replays all of them.
"""
import argparse, asyncio, base64, contextlib, http.server, io, json, os, pathlib, re, sys, tempfile, threading, time, types, uuid
from unittest.mock import AsyncMock, MagicMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient
from loguru import logger
from pydantic import BaseModel

logger.remove()

from pipecat.runner import daily, livekit, moq, run, sip

OUT = pathlib.Path(sys.argv[1])
NOW = 1_800_000_000
SEVENS = uuid.UUID(bytes=b"\x07" * 16, version=4)
GROUPS = tuple(run.TRANSPORT_ROUTE_DEPENDENCIES)


def dumps(x):
    return json.dumps(x, separators=(",", ":"), ensure_ascii=False)


# --- a stand-in for Daily ---------------------------------------------------------------------------------------------


class Daily(http.server.BaseHTTPRequestHandler):
    seen, fail = [], None

    def answer(self):
        body = self.rfile.read(int(self.headers.get("content-length") or 0))
        body = json.loads(body) if body else None
        path = self.path.removeprefix("/v1")
        Daily.seen.append([self.command, path, self.headers.get("authorization"), body])
        status, reply = 200, {}
        if Daily.fail and path.startswith(Daily.fail):
            status, reply = 400, {"error": "no luck"}
        elif path == "/rooms":
            reply = {"id": "r1", "name": body["name"], "api_created": True, "privacy": "public", "url": "https://acme.daily.co/room1", "created_at": "2026-01-01T00:00:00Z", "config": body["properties"]}
        elif path == "/meeting-tokens":
            reply = {"token": "tok1"}
        elif path == "/sip-clients":
            reply = {"username": body["username"], "domain": "acme.sip.daily.co", "sip_uri": f"sip:{body['username']}@acme.sip.daily.co", "password": "pw1", "expires_at": "2026-01-01T00:00:00Z"}
        data = json.dumps(reply).encode()
        self.send_response(status)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = do_DELETE = answer

    def log_message(self, *a):
        pass


DAILY = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Daily)
threading.Thread(target=DAILY.serve_forever, daemon=True).start()
DAILY_URL = f"http://127.0.0.1:{DAILY.server_port}/v1"


# --- the runner -------------------------------------------------------------------------------------------------------


class Log:
    """In place of loguru's logger: keeps warnings and errors."""

    def __init__(self):
        self.lines = []

    def __getattr__(self, name):
        def note(message="", *a, **k):
            if name in ("warning", "error", "exception"):
                self.lines.append(["warning" if name == "warning" else "error", str(message)])

        return note


def webrtc_modules():
    """Something to import, because the route for downloads is only there with WebRTC's."""
    connection = types.ModuleType("pipecat.transports.smallwebrtc.connection")
    connection.SmallWebRTCConnection = MagicMock()
    connection.IceServer = MagicMock()
    handler = types.ModuleType("pipecat.transports.smallwebrtc.request_handler")
    for name in ("IceCandidate", "SmallWebRTCPatchRequest", "SmallWebRTCRequest"):
        setattr(handler, name, type(name, (BaseModel,), {}))
    handler.SmallWebRTCRequestHandler = lambda *a, **k: types.SimpleNamespace(close=AsyncMock())
    return {connection.__name__: connection, handler.__name__: handler}


@contextlib.contextmanager
def runner(argv, env, brought, bot=None, calls=None):
    """`main()` up to the server, and what it did."""
    log, out, err = Log(), io.StringIO(), io.StringIO()
    module = types.ModuleType("bot")
    module.bot = bot or AsyncMock()
    got = types.SimpleNamespace(log=log, out=out, err=err, args=None, how=None, code=None)

    def direct(how):
        async def keep(*a, **k):
            got.how = how
            got.args = a[0] if a else got.args

        return keep

    configure = run._configure_server_app

    def server(args):
        got.args, got.how = args, "server"
        configure(args)

    validate = run._validate_moq_args

    def validated(args):
        got.args = args
        return validate(args)

    clean = {k: v for k, v in os.environ.items() if not k.startswith(("DAILY_", "LIVEKIT_", "PIPECAT_", "SIP_", "AMAZON_"))}
    with contextlib.ExitStack() as s:
        s.enter_context(patch.dict(os.environ, {**clean, "DAILY_API_URL": DAILY_URL, **env}, clear=True))
        s.enter_context(patch.dict(run.TRANSPORT_ROUTE_DEPENDENCIES, {g: () if g in brought or g in ("telephony", "websocket") else ("no_such_module",) for g in GROUPS}))
        s.enter_context(patch.dict(sys.modules, {"__main__": module, **webrtc_modules()}))
        for name, value in [("app", FastAPI()), ("RUNNER_FILE_STORAGE", None), ("RUNNER_DOWNLOADS_FOLDER", None), ("RUNNER_HOST", "localhost"), ("RUNNER_PORT", 7860), ("_WS_AUTH_SECRET", b"s3cret"),
                            ("_run_daily_direct", direct("daily")), ("_run_sip", direct("sip")), ("_run_vonage", direct("vonage")), ("_configure_server_app", server), ("_validate_moq_args", validated)]:
            s.enter_context(patch.object(run, name, value))
        for m in (run, moq, sip, daily, livekit):
            if hasattr(m, "logger"):
                s.enter_context(patch.object(m, "logger", log))
        s.enter_context(patch.object(run.uvicorn, "run"))
        s.enter_context(patch.object(uuid, "uuid4", lambda: SEVENS))
        s.enter_context(patch.object(run.secrets, "token_hex", lambda n=32: "07" * n))
        s.enter_context(patch.object(time, "time", lambda: float(NOW)))
        s.enter_context(patch.object(sys, "argv", ["bot", *argv]))
        s.enter_context(patch.object(sys, "stdout", out))
        s.enter_context(patch.object(sys, "stderr", err))
        try:
            run.main()
        except SystemExit as e:
            got.code = e.code
        got.app = run.app
        yield got


# --- settings ---------------------------------------------------------------------------------------------------------

KEPT = ["host", "port", "transport", "proxy", "direct", "downloads_folder", "uploads_folder", "uploads_folder_max_files", "runner_body", "verbose", "dialin", "esp32", "whatsapp",
        "ws_auth", "ice_servers", "allowed_origins", "moq_serve", "moq_host", "moq_port", "moq_path", "moq_bind", "moq_namespace", "moq_bot_id", "moq_client_id", "moq_tls_cert", "moq_tls_key", "moq_tls_insecure"]

ICE = '{"urls": "turn:t.example:3478", "username": "u", "credential": "p"}'
SETTINGS = [
    [], ["--host", "0.0.0.0", "--port", "80"], ["--port=0080"], ["--port", "x"], ["--port", "1_000"], ["--port"], ["--po", "81"], ["--p", "81"], ["-t", "daily"], ["-tdaily"], ["-t=daily"], ["--transport=sip"], ["-t", "nope"], ["-t"],
    ["-t", "eval"], ["-t", "eval", "-d"], ["-d"], ["-d", "-t", "sip"], ["-d", "-t", "twilio"], ["-dt", "sip"], ["-dv"], ["-vvv", "-v"], ["-vx"], ["-xh.example"], ["-x", "https://a.example/"], ["-x", "http://a.example//"], ["-x", "a.example"], ["-x", ""],
    ["-f", "a"], ["--folder", "a", "-f", "b"], ["-f", "b", "--folder", "a"], ["-u", "up"], ["--uploads-folder-max-files", "3"], ["--uploads", "x"], ["--uploads-folder", "x"], ["--runner-body", "b.yaml"],
    ["--dialin"], ["--no-dialin"], ["--no-dialin", "--dialin"], ["--dialin=1"], ["--no-d"], ["--esp32"], ["--esp32", "--host", "10.0.0.1"], ["--esp32=1"], ["--whatsapp"], ["--ws-auth", "token"], ["--ws-auth", "maybe"], ["--ws-auth"],
    ["--ice-servers"], ["--ice-servers", "stun:a.example"], ["--ice-servers", "stun:a.example", " ", ICE, "-v"], ["--ice-servers", "{bad"], ["--ice-servers", '{"username": "u"}'], ["--ice-servers", '{"urls": "a", "zz": 1, "yy": 2}'],
    ["--ice-servers", '{"urls": "a", "username": null}'], ["--ice-servers", '{"urls": []}'], ["--ice-servers", '{"urls": ["a", "b"]}'],
    ["--allowed-origins"], ["--allowed-origins", "https://a.example", "https://b.example"], ["extra"], ["--nope"], ["--nope", "extra", "-q"], ["extra", "--port", "1", "more"], ["--", "-v"], ["-v", "--"], ["-5"], ["-.5"], ["-x", "-5"], ["-x", "-v"], ["-x", "--"],
    ["--host", "a b"], ["--host", "--x y"], ["--moq"], ["--moq-s"], ["--moq-tls-i"],
    ["--moq-serve"], ["--moq-serve", "--moq-connect", "https://r.example/a"], ["--moq-connect", "https://r.example/a"], ["--moq-connect", "https://r.example"], ["--moq-connect", "http://R.example:81/x/y"], ["--moq-connect", "moq://r.example/a"],
    ["--moq-connect", "moq://r.example:4/a"], ["--moq-connect", "r.example/a"], ["--moq-connect", ""], ["--moq-connect", "https://[::1]:5/a"], ["--moq-connect", "https://u:p@r.example/a?q=1#f"],
    ["--moq-connect", "https://r.example/a", "--moq-tls-generate", "h"], ["--moq-connect", "https://r.example/a", "--moq-tls-key", "k"], ["--moq-connect", "https://r.example/a", "--moq-tls-key", "k", "--moq-tls-cert", "c"], ["--moq-connect", "https://r.example/a", "--moq-namespace", "n", "--moq-tls-insecure", "--moq-bind", "1.2.3.4:0"],
    ["--moq-bind", "[::]:99"], ["--moq-bind", "0.0.0.0:99"], ["--moq-bind", "nothing"], ["--moq-bind", "a:b"], ["--moq-bind", "a:70000"], ["--moq-bind", ":5"], ["--moq-tls-cert", "c"], ["--moq-tls-key", "k"], ["--moq-tls-cert", "c", "--moq-tls-key", "k"], ["--moq-tls-cert", "c", "--moq-tls-key", "k", "--moq-tls-generate", "h"],
    ["--moq-tls-generate", "dev.example"], ["--moq-tls-insecure"], ["--moq-namespace", "room", "--moq-bot-id", "b", "--moq-client-id", "c"], ["-t", "vonage"],
]
SETTINGS = [(a, {}) for a in SETTINGS] + [
    ([], {"PIPECAT_UPLOADS_FOLDER": "up"}), (["-u", "mine"], {"PIPECAT_UPLOADS_FOLDER": "up"}), ([], {"PIPECAT_WEBSOCKET_AUTH": "token"}), ([], {"PIPECAT_WEBSOCKET_AUTH": "none"}),
    ([], {"PIPECAT_ALLOWED_ORIGINS": " https://a.example , ,b"}), (["--allowed-origins"], {"PIPECAT_ALLOWED_ORIGINS": "a"}), (["--allowed-origins", "x"], {"PIPECAT_ALLOWED_ORIGINS": "a"}),
    ([], {"PIPECAT_ICE_SERVERS": "stun:a , turn:b,"}), ([], {"PIPECAT_ICE_SERVERS": f"[{ICE}, \"stun:c\", \" \"]"}), ([], {"PIPECAT_ICE_SERVERS": ICE}), ([], {"PIPECAT_ICE_SERVERS": "[1]"}), ([], {"PIPECAT_ICE_SERVERS": "[{\"urls\": 0}]"}),
    ([], {"PIPECAT_ICE_SERVERS": "  "}), (["--ice-servers"], {"PIPECAT_ICE_SERVERS": "stun:a"}),
]


def settings():
    for argv, env in SETTINGS:
        with runner(argv, env, GROUPS) as r:
            row = {"argv": argv, "env": env}
            if r.code == 0:
                row["help"] = True
            elif r.code is not None:
                row["usage"] = r.err.getvalue().strip("\n").split("\n")[-1]
            elif r.how is None:
                *warnings, (level, text) = r.log.lines
                row.update(warnings=[t for _, t in warnings], error=text)
            else:
                a = vars(r.args) if r.args else {}
                row.update(warnings=[t for l, t in r.log.lines if l == "warning"], how=r.how, set={k: a[k] for k in KEPT})
            yield row


# --- routes -----------------------------------------------------------------------------------------------------------

BOUNDARY = "xxBOUNDARYxx"


def form(*parts):
    out = b""
    for head, data in parts:
        out += f"--{BOUNDARY}\r\n{head}\r\n\r\n".encode() + data + b"\r\n"
    return (out + f"--{BOUNDARY}--\r\n".encode()).decode()


FORM = {"content-type": f"multipart/form-data; boundary={BOUNDARY}"}
FILE = form(('Content-Disposition: form-data; name="file"; filename="a.png"\r\nContent-Type: image/png', b"PNG"))
DIAL = {"From": "+15550001", "To": "+15550002", "callId": "c1", "callDomain": "d1"}
TRUNK = {"event": "sip_trunk.incoming", "sip_client": {"username": "u", "password": "p", "domain": "d.example", "transport": "udp"}, "call": {"sipCallIdHeader": "call-1", "From": "+1", "To": "sip:x"}, "domain": "acme"}
KEY = {"DAILY_API_KEY": "key"}
LK = {"LIVEKIT_URL": "wss://lk.example", "LIVEKIT_API_KEY": "lk", "LIVEKIT_API_SECRET": "a-secret-of-thirty-two-bytes-or-so"}
SIPENV = {"SIP_USER": "u", "SIP_DOMAIN": "d.example", "SIP_PASS": "p"}


def get(path, **headers):
    return ["GET", path, {k.replace("_", "-"): v for k, v in headers.items()}, None]


def post(path, body=None, **headers):
    return ["POST", path, {k.replace("_", "-"): v for k, v in headers.items()}, body if isinstance(body, str) or body is None else dumps(body)]


ALL = list(GROUPS)
ROUTES = [
    ([], {}, ["telephony", "websocket"], [get("/status"), get("/"), post("/"), get("/nope"), ["DELETE", "/status", {}, None], ["GET", "/start", {}, None], post("/start"), post("/start", {"transport": "nope"}), post("/start", {"transport": "vonage"}),
        post("/start", {"transport": "daily"}), post("/start", {"transport": "websocket"}), post("/start", {"transport": "websocket", "enableDefaultIceServers": True}), post("/start", {"transport": "twilio"}), post("/start", {"transport": "amazon_connect"}), post("/start", "{bad"),
        post("/start", {"transport": 5}), post("/start", {"createDailyRoom": True}), post("/files"), ["POST", "/files", FORM, FILE], ["POST", "/sessions/x/files", FORM, FILE], get("/sessions/x/y")]),
    (["--host", "10.0.0.1", "--port", "81", "--ws-auth", "token"], {}, ALL, [post("/start", {"transport": "websocket"}), post("/start", {"transport": "telnyx"})]),
    (["-t", "twilio", "-x", "bot.example"], {}, ALL, [get("/status"), post("/"), post("/start"), post("/start", {"transport": "websocket"}), get("/")]),
    (["-t", "telnyx", "-x", "https://bot.example/"], {}, ALL, [post("/")]),
    (["-t", "plivo", "-x", "bot.example"], {}, ALL, [post("/")]),
    (["-t", "exotel", "-x", "bot.example"], {}, ALL, [post("/")]),
    (["-t", "amazon_connect", "-x", "bot.example"], {}, ALL, [post("/start"), post("/start", {"transport": "exotel"})]),
    (["-t", "websocket"], {}, ALL, [post("/start"), get("/status")]),
    (["-t", "daily"], {}, ["websocket"], [get("/status"), post("/start"), get("/daily")]),
    # Daily
    ([], KEY, ALL, [post("/start", {"transport": "daily"}), post("/start", {"transport": "daily", "body": {"a": [1, None]}}), post("/start", {"createDailyRoom": True, "body": {"x": 1}}), get("/daily"),
        post("/start", {"createDailyRoom": True, "dailyRoomProperties": {"start_video_off": True, "max_participants": 3, "geo": "eu"}}), post("/start", {"createDailyRoom": True, "dailyRoomProperties": {"exp": 5, "eject_at_room_exp": False, "unknown": [1]}}),
        post("/start", {"createDailyRoom": True, "dailyRoomProperties": {"sip": {"display_name": "me"}}}), post("/start", {"createDailyRoom": True, "dailyMeetingTokenProperties": {"user_name": "U", "is_owner": False, "exp": 7}}),
        post("/daily-dialin-webhook", DIAL), post("/daily-dialin-webhook", {**DIAL, "sipHeaders": {"X-A": "b"}, "From": "anonymous"}), post("/daily-dialin-webhook", {"test": True}), post("/daily-dialin-webhook", {"Test": 0, "From": 1}), post("/daily-dialin-webhook", "x"), post("/daily-dialin-webhook", {"From": "a"}), get("/daily-dialin-webhook")]),
    (["-t", "daily", "--no-dialin"], {**KEY, "DAILY_ROOM_URL": "https://acme.daily.co/mine"}, ALL, [post("/start"), post("/start", {"transport": "daily", "dailyMeetingTokenProperties": {"enable_recording": "cloud"}}), post("/daily-dialin-webhook", DIAL), get("/daily")]),
    ([], {"FAIL": "/rooms", **KEY}, ALL, [post("/daily-dialin-webhook", DIAL), post("/start", {"createDailyRoom": True})]),
    ([], {}, ALL, [post("/start", {"createDailyRoom": True}), post("/daily-dialin-webhook", DIAL), post("/start", {"transport": "sip"}), post("/start", {"transport": "livekit"})]),
    # LiveKit
    ([], LK, ALL, [post("/start", {"transport": "livekit", "body": {"b": 1}})]),
    (["-t", "livekit"], {**LK, "LIVEKIT_ROOM_NAME": "mine"}, ALL, [post("/start"), get("/status")]),
    # SIP
    ([], KEY, ALL, [post("/start", {"transport": "sip", "body": {"a": 1}}), post("/daily-sip-trunk-webhook", TRUNK), post("/daily-sip-trunk-webhook", {"event": "sip_trunk.test"}), post("/daily-sip-trunk-webhook", "[]"), post("/daily-sip-trunk-webhook", "x"),
        post("/daily-sip-trunk-webhook", {**TRUNK, "sip_client": {"username": "u"}}), post("/daily-sip-trunk-webhook", {**TRUNK, "call": {"sipCallIdHeader": ""}}), post("/daily-sip-trunk-webhook", {**TRUNK, "sip_client": {**TRUNK["sip_client"], "transport": ""}}),
        post("/start", {"transport": "sip", "body": {"sip_client": {"username": "x", "domain": "y"}}})]),
    (["-t", "sip"], SIPENV, ALL, [post("/start"), post("/start", {"body": 3})]),
    ([], {**SIPENV, "SIP_PORT": "x"}, ALL, [post("/start", {"transport": "sip"}), post("/daily-sip-trunk-webhook", TRUNK)]),
    ([], {**KEY, "SIP_MEDIA_ENCRYPTION": "zrtp"}, ALL, [post("/start", {"transport": "sip"})]),
    ([], {"FAIL": "/sip-clients", **KEY}, ALL, [post("/start", {"transport": "sip"})]),
    # Files
    (["-f", "testdata/runner/files"], {}, ALL, [get("/files/hello.txt"), get("/files/sub/page.html"), get("/files/none"), get("/files/%2e%2e/settings.jsonl"), get("/files/..%2fsettings.jsonl"), get("/files//etc/passwd"), get("/files/a%20%C3%A9.bin"), get("/files/sub/../hello.txt"), post("/files/hello.txt")]),
    ([], {}, ALL, [get("/files/hello.txt")]),
    (["-u", "UPLOADS"], {}, ALL, [["POST", "/files", FORM, FILE], ["POST", "/sessions/x/files", FORM, FILE], post("/start", {"transport": "websocket"}), post("/files", "x", content_type="text/plain"),
        ["POST", "/files", FORM, form(('Content-Disposition: form-data; name="file"; filename="../../etc/x.TXT"', b"x"))], ["POST", "/files", FORM, form(('Content-Disposition: form-data; name="file"; filename="noext"\r\nContent-Type: weird/type', b"x"))],
        ["POST", "/files", FORM, form(('Content-Disposition: form-data; name="file"; filename="noext"', b"x"))]]),
    # Origins
    ([], {}, ALL, [get("/status", origin="https://a.example"), ["OPTIONS", "/start", {"origin": "https://a.example", "access-control-request-method": "POST", "access-control-request-headers": "X-Mine, content-type"}, None], ["OPTIONS", "/start", {}, None], get("/nope", origin="https://a.example"), get("/status", origin="https://a.example", cookie="a=b")]),
    (["--allowed-origins", "https://a.example"], {}, ALL, [get("/status", origin="https://a.example"), get("/status", origin="https://b.example"), ["OPTIONS", "/start", {"origin": "https://a.example", "access-control-request-method": "POST"}, None],
        ["OPTIONS", "/start", {"origin": "https://b.example", "access-control-request-method": "POST"}, None], ["OPTIONS", "/start", {"origin": "https://a.example", "access-control-request-method": "BREW", "access-control-request-headers": "X-A"}, None]]),
    # MoQ
    (["-t", "moq"], {}, ALL, [post("/start"), post("/start", {"namespace": "mine", "body": {"a": 1}})]),
    (["--moq-connect", "https://r.example/a"], {}, ALL, [post("/start", {"transport": "moq"}), get("/status")]),
    (["--moq-connect", "https://r.example/a", "--moq-namespace", "n", "--moq-tls-cert", "testdata/live/server.pem"], {}, ALL, [post("/start", {"transport": "moq"})]),
]
HEADERS = ["content-type", "location", "allow", "vary", "content-disposition", "access-control-allow-origin", "access-control-allow-credentials", "access-control-allow-methods", "access-control-allow-headers", "access-control-max-age"]


def session_of(a):
    kind = type(a).__name__.removesuffix("RunnerArguments").lower()
    out = {"kind": kind, "id": a.session_id, "body": a.body}
    for k in {"daily": ["room_url", "token"], "livekit": ["url", "room_name", "token"], "sip": ["user", "domain", "password", "transport", "extra_params", "reg_interval"], "moq": ["namespace"]}.get(kind, []):
        out[k] = getattr(a, k)
    return out


def plain_jwts(text):
    """Each JWT as its claims, counted from the time it is valid."""

    def claims(m):
        c = json.loads(base64.urlsafe_b64decode(m.group(1) + "=="))
        c["exp"] -= c["nbf"]
        c["nbf"] = 0
        return "jwt " + " ".join(f"{k}={json.dumps(c[k], sort_keys=True)}".replace('"', "'") for k in sorted(c))

    return re.sub(r"eyJ[\w-]+\.(eyJ[\w-]+)\.[\w-]+", claims, text)


def routes():
    for argv, env, brought, requests in ROUTES:
        with tempfile.TemporaryDirectory() as uploads:
            real = [uploads if a == "UPLOADS" else a for a in argv]
            Daily.fail = env.get("FAIL")
            sessions = []

            async def bot(args):
                sessions.append(session_of(args))
                if ready := getattr(args, "ready_event", None):
                    ready.set()

            with runner(real, {k: v for k, v in env.items() if k != "FAIL"}, brought, bot) as r:
                assert r.how == "server", (argv, r.err.getvalue(), r.log.lines)
                r.log.lines.clear()
                answers = []
                client = TestClient(r.app, raise_server_exceptions=False, follow_redirects=False, base_url="http://bot.example")
                with client:
                    for method, path, headers, body in requests:
                        r.log.lines.clear()
                        Daily.seen.clear()
                        sessions.clear()
                        a = client.request(method, path, headers=headers, content=body)
                        time.sleep(0.05)
                        text = a.text
                        if path.endswith("files") and a.status_code == 200:
                            v = json.loads(text)
                            v["source"]["url"] = "URL"
                            text = dumps(v)
                        answers.append({"status": a.status_code, "headers": {h: a.headers[h] for h in HEADERS if h in a.headers}, "body": text, "sessions": sessions[:], "daily": Daily.seen[:], "log": [list(l) for l in r.log.lines]})
                yield {"argv": argv, "env": env, "brought": brought, "requests": requests, "answers": answers}


# --- single functions -------------------------------------------------------------------------------------------------


def attempt(f, *a):
    try:
        v = f(*a)
        return {"is": [list(x) if isinstance(x, tuple) else x for x in v] if isinstance(v, tuple) else v}
    except ValueError as e:
        return {"fails": str(e)}


def values():
    for spec in ["", " ", "off", "OFF", " Off ", "20-100", "fixed:20-100", "adaptive:20-100", "ADAPTIVE: 20 - 100 ", "fixed:", "fixed", "adaptive", "20", "0-10", "10-5", "5-5", "-5-10", "a-b", "x:1-2", "fixed:1-2-3", "fixed:1:2", "1.5-3", "+1-2", "1-2ms"]:
        yield {"what": "jitter", "given": spec, **attempt(sip.parse_jitter_buffer, spec)}
    for env in [{}, {"SIP_STUN_SERVER": "off"}, {"SIP_STUN_SERVER": " NONE "}, {"SIP_STUN_SERVER": ""}, {"SIP_STUN_SERVER": "s.example:1"}, {"SIP_STUN_SERVER": "stuns:s"}, {"SIP_EXTRA_PARAMS": " a=b , ,c=d"}, {"SIP_EXTRA_PARAMS": ""}, {"SIP_EXTRA_PARAMS": " , "}, {"SIP_AUDIO_CODECS": "pcmu, ,opus "}, {"SIP_AUTH_USER": "x"},
                {"SIP_REG_INTERVAL": "10", "SIP_RTP_TIMEOUT": "0"}, {"SIP_REG_INTERVAL": "x"}, {"SIP_RTP_TIMEOUT": ""}, {"SIP_PORT": "5070"}, {"SIP_PORT": ""}, {"SIP_PORT": "p"}, {"SIP_INSTANCE_ID": "i"}, {"SIP_NATIVE_LOG_LEVEL": "debug"}, {"SIP_TRACE": "Yes"}, {"SIP_TRACE": "on"}, {"SIP_NET_INTERFACE": "eth0"},
                {"SIP_JITTER_BUFFER": "fixed:20-60"}, {"SIP_JITTER_BUFFER": "bad"}, {"SIP_MEDIA_ENCRYPTION": "SRTP"}, {"SIP_MEDIA_ENCRYPTION": "none"}, {"SIP_MEDIA_ENCRYPTION": "x"}, {"SIP_EXTRA_CONFIG": "a b; ;c"}]:
        with patch.dict(os.environ, env), patch.object(sip, "logger", Log()):
            def settled():
                a = sip.sip_runner_arguments(sip.SIPClientConfig(user="u", password="p", domain="d", transport="tls"))
                return {"audio_codecs": list(a.audio_codecs or []), "auth_user": a.auth_user, "extra_params": list(a.extra_params or []), "reg_interval": a.reg_interval, "rtp_timeout": a.rtp_timeout, "instance_id": a.instance_id, "native_log_level": a.native_log_level, "sip_trace": a.sip_trace,
                        "net_interface": a.net_interface, "sip_port": a.sip_port, "jitter": [a.jitter_buffer_mode, list(a.jitter_buffer_ms) if a.jitter_buffer_ms else None], "encryption": str(getattr(a.media_encryption, "value", a.media_encryption)), "extra_config": list(a.extra_config or [])}
            yield {"what": "sip", "given": env, **attempt(settled)}
    for host, lan in [("localhost", "10.0.0.9"), ("127.0.0.1", None), ("127.1.2.3", None), ("::1", None), ("0.0.0.0", "10.0.0.9"), ("0.0.0.0", None), ("::", "10.0.0.9"), ("10.0.0.1", None), ("fe80::1", None), ("0.0.0.0", "127.0.0.1"), ("bot.example", None)]:
        sock = MagicMock()
        sock.return_value.__enter__.return_value.getsockname.return_value = (lan, 1)
        if lan is None:
            sock.side_effect = OSError
        with patch.object(run.socket, "socket", sock):
            yield {"what": "mobile", "given": [host, lan], "is": run._mobile_link(argparse.Namespace(host=host, port=7860, transport=None))}
    import yaml

    for text in ["", "a: 1", "{\"a\": [1, null, true], \"b\": {\"c\": 1.5}}", "- a\n- 2\n- ~\n", "3", "hello", "image: /tmp/x.png\nnested:\n  list: [1, two, \"3\"]\n  x: no\n  y1: yes\n", "a: |\n  x\n  y\nb: >\n  p\n  q\n", "a: 0x10\nb: 1e3\nc: 1_000\nd: .5\ne: +3\nf: 010\n", "a: 'it''s'\nb: \"\\u00e9\\n\"\n", "a: &x {k: 1}\nb: *x\n", "a: 1 # c\n# d\nb: 'x # y'\n",
                 "a: true\nb: True\nc: 'true'\nd: null\ne:\n", "sip_client:\n  username: u\n  password: \"007\"\n  domain: d.example\n"]:
        yield {"what": "yaml", "given": text, "is": yaml.safe_load(text)}
    B = f"multipart/form-data; boundary={BOUNDARY}"
    CD = "Content-Disposition: form-data; "
    whole = form((CD + 'name="other"', b"zz"), (CD + 'name="file"; filename="a b.txt"\r\nContent-Type: text/plain; charset=utf-8', b"line1\r\n--xx\r\nline2\r\n"), (CD + 'name="last"', b"q"))
    for kind, body in [(B, whole), (f'multipart/form-data; boundary="{BOUNDARY}"', whole), (f"Multipart/Form-Data; charset=utf-8; Boundary={BOUNDARY}", whole), (B, "preamble\r\n" + whole), (B, whole + "epilogue"), (B, whole.removesuffix("--\r\n")), (B, whole.replace("\r\n", "\n")),
                       ("multipart/form-data", whole), ("multipart/form-data; boundary=no", whole), ("application/x-www-form-urlencoded", "file=abc"), (B, ""), (B, form((CD + 'name="file"; filename=""', b""))), (B, form((CD + 'name="file"; filename="x\\"y.png"', b"1"))), (B, form(("content-disposition: form-data; filename=u.bin; name=file\r\nX-Other: 1", b""))),
                       (B, form((CD + 'name="file"; filename="caf\u00e9.png"'.encode().decode("latin-1"), b"1"))), (B, form((CD + 'name="file"; filename="1"', b"a"), (CD + 'name="file"; filename="2"', b"b"))), (B, form((CD + "name=\"file\"; filename*=utf-8''na%20me.txt", b"a"))), (B, form(("X: 1", b"a"))), (B, form((CD + 'name="FILE"; filename="1"', b"a")))]:
        yield {"what": "form", "given": [kind, body], "is": asyncio.run(uploaded(kind, body))}
    lan = MagicMock()
    lan.return_value.__enter__.return_value.getsockname.return_value = ("10.0.0.9", 1)
    host = ["--host", "10.0.0.1"]
    for argv in [[], host, ["-t", "daily"], ["-t", "daily", *host], ["-t", "daily", "--no-dialin"], ["-t", "webrtc"], ["-t", "livekit"], ["-t", "websocket"], ["-t", "websocket", *host, "--ws-auth", "token"], ["-t", "twilio"], ["-t", "telnyx", "-x", "p.example"], ["-t", "plivo", "-x", "p.example", "--allowed-origins", "a", "b"],
                 ["-t", "amazon_connect"], ["-t", "exotel", "--ws-auth", "token"], ["-t", "moq"], ["-t", "moq", "--moq-connect", "https://r.example/a"], ["-t", "moq", "--moq-connect", "https://r.example/a", "--moq-namespace", "n"], ["-t", "sip"], ["-t", "vonage"], ["-d"], ["-d", "-t", "sip"], ["--ws-auth", "token", "--allowed-origins", "a"], ["--host", "0.0.0.0"]]:
        with patch.object(run.socket, "socket", lan), runner(argv, {}, [g for g in GROUPS if g != "livekit"]) as r:
            yield {"what": "startup", "given": argv, "is": r.out.getvalue().split("\n")}
    for i, text in enumerate(DOTENV):
        import dotenv

        with patch.dict(os.environ, {"HOME_X": "env", "EMPTY_X": ""}, clear=True):
            yield {"what": "dotenv", "given": text, "is": [[k, v] for k, v in dotenv.dotenv_values(stream=io.StringIO(text), interpolate=True).items() if v is not None]}


async def uploaded(kind, body):
    """The field `file`, as Starlette reads it."""
    from starlette.requests import Request

    async def receive():
        return {"type": "http.request", "body": body.encode("utf-8"), "more_body": False}

    try:
        got = (await Request({"type": "http", "method": "POST", "headers": [(b"content-type", kind.encode())]}, receive).form()).get("file")
        return None if got is None or isinstance(got, str) else [got.filename, got.content_type, (await got.read()).decode()]
    except Exception:
        return None


DOTENV = [
    "A=1\nB = two words \nexport C=3\n#D=4\n\n E=5 # note\nF=a#b\n", "A='x # y'\nB=\"x # y\" # note\nC=\"a\\nb\\\"c\"\nD='a\\nb\\'c'\n", "A=\nB\nC=''\n", "A=1\nB=${A}2\nC=$A\nD='${A}'\nE=\"${A}x\"\nF=${NONE:-d}${HOME_X}\nG=${EMPTY_X:-e}\n",
    "A=\"multi\nline\"\nB=2\n", "A=1\nA=2\nB=${A}\n", "bad line here\nA=1\n", "A=\"unclosed\nB=2\n", "A=1\r\nB=2\r\n", "A.B=1\nA-B=2\n'q'=3\n", "A=\\n\nB=a\\\\b\nC=\"\\u0041\\t|\"\n", "A=a=b=c\n=x\nC=1", "A='a'b\nC=1\n", "A=caf\u00e9 \u2603\n", "A=${B}\nB=1\n", "A=\"$\"\nB=${\nC=${}\n", "  export   A  =  1  \n", "A=\t1\t\n", "A=1 #x\nB=1#x\nC= #x\n", "\ufeffA=1\n",
]


if __name__ == "__main__":
    for name, rows in [("settings", settings()), ("routes", routes()), ("values", values())]:
        text = "".join(plain_jwts(dumps(r)) + "\n" for r in rows).replace(DAILY_URL, "https://daily.example/v1")
        (OUT / f"{name}.jsonl").write_text(text)
        print(name, text.count("\n"), len(text))
