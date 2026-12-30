#!/usr/bin/env python3
"""More inputs for the recorder in `runner.py`: odd ones, and random ones from a fixed seed.

usage: <python with pipecat[runner], httpx and livekit-api> tools/oracle/runner_checks.py testdata/runner [how many times as many]

Run it in the `blood` folder. Writes `settings-checks.jsonl`, `routes-checks.jsonl` and `values-checks.jsonl`, which
`pipecat/runner/oracle_tests.blood` replays with the others.
"""
import io, json, mimetypes, os, random, sys
from unittest.mock import patch

import runner as base

MANY = int(sys.argv[2]) if len(sys.argv) > 2 else 1
R = random.Random(20270115)


def some(items, low, high):
    return [R.choice(items) for _ in range(R.randint(low, high))]


# --- command lines ----------------------------------------------------------------------------------------------------

WORDS = ["--host", "--host=h", "--port", "--port=5", "--por", "--po=7", "-t", "--transport", "-ttwilio", "-t=sip", "daily", "sip", "twilio", "80", "-1", "-1.5", "-.5", "-1.", "-1_0", "-0x1", "1_0", "+7", " 9", "-", "--", "---", "-x", "-xa", "-x=", "-dv", "-vd", "-vvd", "-dx", "-dxq", "-dq", "-dv=1", "-dx=5", "-d-x", "-dh", "-hv=1", "-dv=", "-vq=1", "-dt=sip", "-vtsip", "-vu", "-d", "-v", "-vv", "-v=1",
         "--verbose", "--verb", "--verbose=2", "--dialin", "--no-dialin", "--no-dial", "--no-dialin=1", "--no-", "--no", "--n", "--d", "--di", "--dir", "--do", "-f", "--folder", "--fo", "-u", "", "a b", "-a b", "--a b", "--host b", "--ice-servers", "--ice=stun:a", "--ice-servers=", "stun:a", '{"urls":"x"}', "--allowed-origins", "--allowed=https://a", "https://b",
         "--ws-auth", "--ws-auth=token", "--ws-auth=x", "token", "none", "--moq-tls", "--moq-tls-g", "--moq-b", "--moq-bo", "--moq-bi=[::]:1", "é", "-é", "--é", "-dé", "--é=1", "--=1", "-=1", "--esp", "--help=1", "--uploads", "--uploads-folder-", "--runner=x"]
URLS = ["https://r.example:0443/a", "https://r.example:+443/a", "https://r.example:4_4/a", "https://r.example:/a", "https://r.example: 5/a", "https://r.example:0/a", "https://r.example:70000/a", "https://r.example:-1/a", "https://r.example:x/a", "HTTPS://R.EXAMPLE/A", "https://r.example/a;b/c;d", "https://r.example/a;b?c", "https:/r.example/a", "https:r.example",
        "//r.example/a", "//r.example:5/a", "://r.example", "https://", "https:///a", "https://@r.example/", "https://a@b@r.example:7/", "https://a:b", "https://[::1]/a", "https://[::1", "https://::1]/a", "https://[::1]x/a", "https://[fe80::1%25eth0]:5/a", "https://u:p@[::1]:6/", "https://r.example?q", "https://r.example#f", "https://r.example/a%20b", " https://r.example/a ",
        "https://r.ex\tample/a", "1https://r.example/a", "h-t+t.p://r.example:9", "https://caf\u00e9.example/x", "https://r.example/caf\u00e9", "https://r.example\\x/a", "https://r.example/a b", "http://r.example", "wss://r.example", "https://r.example:80:90/a", "moq:", ":", "/", "https://r.example/;x", "https://r.example;x", "https://CAF\u00c9.example/", "https://[]/a", "https://[1.2.3.4]/a", "https://[v1.a]/a"]
BINDS = ["", ":", "::", "a:", "a: 5", "a:+5", "a:-5", "a:1_0", "a:99999999999", "\u00e9:7", "[::]", "a:5:6", "a:\u0665"]
ICE = ["", "[]", "[ ]", "[[]]", "[null]", "{}", "[{}]", "[{\"urls\": \"\"}]", "[{\"urls\": 0}]", "[{\"urls\": 1.5}]", "[{\"urls\": true, \"username\": false}]", "[{\"urls\": \"a\", \"x\\u00e9'\\\"\": [1.0, null, true, {\"k\": \"v\"}]}]", "[\"{\\\"urls\\\": \\\"in\\\"}\"]", "[\"[1]\"]", "{\"urls\": \"a\", \"urls\": \"b\"}", "[1e400]", "[-0.0, 1]", "[1E3]", "\u00a0stun:a\u2003,\u3000", "a,{\"urls\": 1}",
       "[\"a\"", "{\"urls\": \"caf\u00e9 \\ud83d\\ude00\"}", "[{\"urls\": {\"a\": 1}}]", "[\"\\n x\"]", "[12345678901234567890123]"]


def lines():
    # Two mistakes in a dictionary's order, a "\\u00e9" that an ASCII terminal shows and such are no matter here.
    for _ in range(150 * MANY // 8):
        yield some(WORDS, 1, 5), {}
    for u in URLS:
        yield ["--moq-connect", u], {}
    for b in BINDS:
        yield ["--moq-bind", b], {}
    for i in ICE:
        yield ["--ice-servers", i], {}
        yield [], {"PIPECAT_ICE_SERVERS": i}
    yield from [
        (["--port", "-0"], {}), (["--port", "\u0665"], {}), (["--uploads-folder-max-files", "0"], {}), (["-u", ""], {"PIPECAT_UPLOADS_FOLDER": "up"}), ([], {"PIPECAT_UPLOADS_FOLDER": ""}), ([], {"PIPECAT_WEBSOCKET_AUTH": ""}),
        (["-x", "https://"], {}), (["-x", "HTTP://a/"], {}), (["-x", "http://http://a"], {}), (["-x", "a/b//"], {}), (["-x", "wss://a"], {}), (["-x", "/"], {}), (["--allowed-origins="], {}), (["--allowed-origins=a", "b"], {}), ([], {"PIPECAT_ALLOWED_ORIGINS": "\u00a0a\u00a0,\tb"}),
    ]


# --- requests ---------------------------------------------------------------------------------------------------------

get, post, FORM, form, FILE, KEY, ALL, DIAL, TRUNK, SIPENV, LK = (getattr(base, n) for n in "get post FORM form FILE KEY ALL DIAL TRUNK SIPENV LK".split())
O = "https://a.example"


def option(path, origin=O, method="POST", **more):
    return ["OPTIONS", path, {"origin": origin, "access-control-request-method": method, **{k.replace("_", "-"): v for k, v in more.items()}}, None]


NAMES = ["a.tar.gz", "a.gz", "a.JPG", "a.Jpg", "a.", ".png", "a.webp", "a.m4a", "a.wav", "a.mp4", "a.csv", "a.md", "a.ts", "a.js", "a.py", "a.yaml", "a.docx", "a.unknown", "x/y.pdf", "x\\y.pdf", "..", ".", "/", "a/", "a b.json", "a.tgz", "a.svg", "a.svgz", "a.ico", "a.mid", "a.xul", "a.7z", "a.ogg", "a.opus", "a.flac", "a.aac", "a.heic", "a.PDF", "a.txt.bz2",
         "a.xlsx", "a.odt", "a.log", "a.toml", "a.rs", "a.sql", "a.zip", "a.html", "a.xml", "a.Z", "data:text/x,b.png", "http://h/a.png?x=1", "a.png?x=1", "a.png#f"]
ROUTES = [
    ([], {}, ALL, [["HEAD", "/status", {}, None], ["OPTIONS", "/status", {}, None], get("/status/"), post("/start/", {"transport": "websocket"}), get("/status?x=1"), get("//status"), get("/STATUS"), ["PUT", "/files", FORM, FILE], get("/files"), post("/files/", "x"), get("/daily/"),
        post("/start", "null"), post("/start", "3"), post("/start", "\"x\""), post("/start", "[]"), post("/start", {"transport": ""}), post("/start", {"transport": False}), post("/start", {"transport": 1.0}), post("/start", {"transport": "Daily"}),
        post("/start", {"transport": "caf\u00e9 \U0001f600 '\""}), post("/start", "{\"transport\": \"daily\", \"transport\": \"websocket\"}"), post("/start", "\ufeff{\"transport\": \"websocket\"}"),
        post("/start", "{\"transport\": \"websocket\", \"a\": \"\\ud800\"}"), post("/start", {"createDailyRoom": "yes", "transport": "websocket"}), post("/start", {"createDailyRoom": 0, "transport": "websocket"})]),
    (["-t", "websocket"], {}, ALL, [post("/start", x) for x in ["", "{}", "{\"body\": {},}", "{} x", "{\"a\": \"\t\"}", "[1", "{\"body\": 01}", "{\"body\": 1.}", "{'body': 1}"]]),
    ([], KEY, ALL, [post("/start", {"createDailyRoom": "x", "body": None}), post("/start", {"createDailyRoom": 1, "body": [1.0, 1e30, "\u00e9"]}), post("/start", {"createDailyRoom": True, "dailyRoomProperties": {}, "dailyMeetingTokenProperties": {}}),
        post("/start", {"createDailyRoom": True, "dailyRoomProperties": [1]}), post("/start", {"createDailyRoom": True, "dailyRoomProperties": "x"}), post("/start", {"createDailyRoom": True, "dailyRoomProperties": {"exp": None}}), post("/start", {"createDailyRoom": True, "dailyRoomProperties": {"exp": 5, "start_video_off": "yes", "max_participants": "7", "enable_chat": 1, "nested": {"a": None}, "none": None}}),
        post("/start", {"createDailyRoom": True, "dailyRoomProperties": {"exp": 5, "sip": {"display_name": "me", "num_endpoints": 2, "video": True, "codecs": {"audio": ["OPUS"]}, "provider": "daily"}, "enable_dialout": True}}),
        post("/start", {"createDailyRoom": True, "dailyRoomProperties": {"exp": 5, "recordings_bucket": {"bucket_name": "b", "bucket_region": "r", "assume_role_arn": "a"}, "enable_recording": "raw-tracks"}}), post("/start", {"createDailyRoom": True, "dailyMeetingTokenProperties": {"nbf": 1, "permissions": {"canSend": ["audio"]}, "eject_after_elapsed": 3, "start_audio_off": True}}),
        post("/daily-dialin-webhook", {**DIAL, "From": None}), post("/daily-dialin-webhook", {**DIAL, "To": None, "sipHeaders": {}}), post("/daily-dialin-webhook", "{}"), post("/daily-dialin-webhook", {**DIAL, "test": 0}), post("/daily-dialin-webhook", {"test": "x"}), post("/daily-dialin-webhook", "")]),
    ([], {**KEY, "DAILY_ROOM_URL": "https://acme.daily.co/mine?x=1"}, ALL, [post("/daily-dialin-webhook", DIAL), post("/start", {"transport": "daily", "dailyRoomProperties": {"exp": 5, "sip": {"display_name": "me"}}}), post("/start", {"transport": "daily", "dailyRoomProperties": {"exp": 5, "geo": "x"}})]),
    ([], {"FAIL": "/meeting-tokens", **KEY}, ALL, [post("/daily-dialin-webhook", DIAL), get("/daily")]),
    ([], {**SIPENV, "SIP_TRANSPORT": "tcp", "SIP_EXTRA_PARAMS": "a=b"}, ALL, [post("/start", {"transport": "sip", "body": {"sip_client": {"username": "x", "domain": "y", "sip_uri": "sip:z", "password": None}}}), post("/start", {"transport": "sip", "body": {"sip_client": {"username": "x"}}}), post("/start", {"transport": "sip", "body": {"sip_client": "x"}}), post("/start", {"transport": "sip", "body": None}),
        post("/daily-sip-trunk-webhook", {**TRUNK, "sip_client": []}), post("/daily-sip-trunk-webhook", {**TRUNK, "call": "x"}), post("/daily-sip-trunk-webhook", "null"), post("/daily-sip-trunk-webhook", {"event": "x"})]),
    ([], {**SIPENV, "SIP_PORT": "x"}, ALL, [post("/start", {"transport": "sip"})]),
    ([], {**LK, "LIVEKIT_API_SECRET": ""}, ALL, [post("/start", {"transport": "livekit"})]),
    (["-f", "testdata/runner/files", "-u", "UPLOADS"], {**LK, **KEY}, ALL, [get("/files/hello.txt/"), get("/files/hello.txt/x"), get("/files/%ff"), get("/files/hello.txt?x"), ["HEAD", "/files/hello.txt", {}, None], get("/files/a b.csv"), get("/files/data.bin"), get("/files/archive.tar.gz"),
        post("/start", {"transport": "livekit"}), post("/start", {"transport": "daily"}), post("/start", {"transport": "twilio"}), post("/start", {"transport": "moq"}), post("/start", {"transport": "sip"})]),
    (["-f", ""], {}, ALL, [get("/files/package.blood")]),
    (["-u", "UPLOADS", "--uploads-folder-max-files", "0"], {}, ALL, [["POST", "/files", FORM, FILE]]),
    (["-u", "UPLOADS"], {}, ALL, [["POST", "/files", FORM, form((f'Content-Disposition: form-data; name="file"; filename="{n}"', b"x"))] for n in NAMES]),
    ([], {}, ALL, [option("/nope"), option("/start", method="post"), option("/start", method=""), option("/start", method="QUERY"), option("/start", access_control_request_private_network="true"), option("/start", access_control_request_headers=""), option("/start", origin=""), option("/start", origin="null"), get("/status", origin=""), get("/status", origin="null"), post("/start", {"createDailyRoom": True}, origin=O),
        post("/daily-dialin-webhook", DIAL, origin=O), ["PATCH", "/start", {"origin": O}, None]]),
    (["--allowed-origins", O], {}, ALL, [get("/status", origin="HTTPS://A.EXAMPLE"), option("/start", origin="https://A.example"), get("/status", origin=O + "/"), option("/start", origin="https://b.example", method="BREW", access_control_request_private_network="true"), get("/status")]),
    (["--allowed-origins", "*"], {}, ALL, [get("/status", origin=O), option("/start"), get("/status")]),
    (["-t", "twilio", "-x", "bot.example/a&b"], {}, ALL, [post("/"), post("/", "CallSid=x", content_type="application/x-www-form-urlencoded"), ["HEAD", "/", {}, None], ["PUT", "/", {}, None], get("/status")]),
    (["-t", "moq", "--moq-connect", "https://r.example/a?b"], {}, ALL, [post("/start", {"namespace": ""}), post("/start", {"namespace": "a/b"})]),
]


# --- single functions -------------------------------------------------------------------------------------------------

ENV = ["A", "B", "=", "=", "=", " ", "\t", "'", '"', "\\", "\\n", "\\'", '\\"', "#", " #", "\n", "\n", "\r\n", "\r", "${A}", "${B:-d}", "${HOME_X}", "${A:x}", "${NO:-}", "${", "}", "$A", "export ", "export\t", "exportA", "x", "1", "\u00e9", ".", "-", "\\\\", "\\t", "\u00a0", "\x0b"]
ENVS = ["A=#b\n", "A= #b\n", "A=${B:c}\nB=2\n", "export\tA=1\n", "export A\nB=1\n", "A\t=1\n", "A=1\rB=2\r", "A=\u00a01\u00a0\n", "'A B'=1\n", "'A=1\n", "'A'x=1\n", "A='1' #x\n", "A='1'#x\n", "A=\"1\"\tx\nB=2\n", "A='1\n2' x\nB=3\n", "A=${A}\n", "A=1\nB=${A:-x${A}}\n", "A=\"\\x41\\101\\N\"\n", "A=\"\\\nb\"\n", "A='\\n\\\\'\n", "\n\n #c\nA=1", "A==\n", "A = = \n", "\"A\"=1\n", "A=\"${B:-x}\"\n"]
JITTER = ["fixed: 1-2", " fixed :1-2", "fixed:1 -2", "1-2-", "-1-2", "1--2", "off ", "off:1-2", ":", ":1-2", "00-1", "01-02", "ADAPTIVE:1-1", "\u00e9", "1-\u00e9"]
BODIES = [("Content-Disposition: form-data; name=\"file\"; filename=\"a;b.png\"", b"1"), ("Content-Disposition:form-data;name=file;filename=x", b""), ("Content-Disposition: form-data; name=\"file\"", b"text"), ("CONTENT-DISPOSITION: FORM-DATA; NAME=\"file\"; FILENAME=\"A\"", b"1"), ("Content-Type: a/b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"C:\\\\x\\\\y.png\"", b"--xx\r\n--"),
          ("Content-Disposition: form-data; name=\"file\"; filename=\"a%22b.png\"", b"\r\n"), ("Content-Disposition: attachment; name=\"file\"; filename=\"a\"", b"1"), ("Content-Disposition: form-data; name=\"file\"; filename=\"C:\\dir\\y.png\"", b"1"), ("Content-Disposition: form-data; filename=\"x; name=other\"; name=\"file\"", b"1"), ("Content-Disposition: form-data; name=\"file\"; filename = \"sp\"", b"1")]


FIELD_VALUES = [None, True, 0, 2, 1.0, 5.5, 1e300, -1e300, 9.3e18, 1e18, 10**30, "", " ", "x", "true", "T", "OFF", " true", "1", "2", "5.0", "5.", ".5", " 7 ", "1_0", "1e3", "0x1", "+3", "-3", "\u0663", "cloud", "Cloud", [], ["cloud"], {}, {"a": 1},
                {"bucket_name": "b", "bucket_region": "r", "assume_role_arn": "a"}, {"bucket_name": "b", "bucket_region": "r", "assume_role_arn": "a", "allow_api_access": 1, "more": 2}, {"bucket_name": "b"}, {"endpoint": "sip:x"}, {"endpoint": 5},
                {"display_name": "d", "video": "yes", "num_endpoints": "2.0", "codecs": {"audio": ["OPUS"]}}, {"num_endpoints": 1e300}, {"sip_mode": None}, {"codecs": {"audio": "x"}}, {"codecs": {"audio": [1]}}, {"codecs": {"zz": ["a"]}}, {"provider": "daily", "zz": 1}]


def daily_properties():
    """What `/start` can say of a room and of a token, field by field and several at a time."""
    from pydantic import ValidationError

    from pipecat.transports.daily.utils import DailyMeetingTokenProperties, DailyRoomProperties

    for what, model in [("room", DailyRoomProperties), ("token", DailyMeetingTokenProperties)]:
        # One field of each type, or all when there are to be many.
        types = {str(f.annotation): n for n, f in model.model_fields.items()}
        names = [*(model.model_fields if MANY > 1 else types.values() if what == "room" else ["exp", "is_owner"]), "unknown"]
        cases = [{n: v} for n in names for v in FIELD_VALUES] + [{R.choice(names): R.choice(FIELD_VALUES) for _ in range(R.randint(2, 5))} for _ in range(30 * MANY // 8)]
        for given in cases:
            try:
                done = {"is": model(**given).model_dump(exclude_none=True)}
            except ValidationError:
                done = {"is": "refused"}
            yield {"what": what, "given": given, **done}


def values():
    import asyncio, dotenv

    for spec in JITTER:
        yield {"what": "jitter", "given": spec, **base.attempt(base.sip.parse_jitter_buffer, spec)}
    for text in ENVS + ["".join(some(ENV, 1, 14)) for _ in range(200 * MANY // 8)]:
        with patch.dict(os.environ, {"HOME_X": "env", "EMPTY_X": ""}, clear=True):
            got = dotenv.dotenv_values(stream=io.StringIO(text), interpolate=True)
        yield {"what": "dotenv", "given": text, "is": [[k, v] for k, v in got.items() if v is not None]}
    yield from daily_properties()
    kind = f"multipart/form-data; boundary={base.BOUNDARY}"
    for b in BODIES:
        yield {"what": "form", "given": [kind, form(b)], "is": asyncio.run(base.uploaded(kind, form(b)))}


def beyond(usual, row, key):
    """The row without what is as usual, which the test fills in: this keeps the files small."""
    if isinstance(row.get(key), dict):
        row[key] = {k: v for k, v in row[key].items() if k not in usual or json.dumps(v) != json.dumps(usual[k])}
    return row


def brief_settings():
    base.SETTINGS = [([], {})]
    (usual,) = [r["set"] for r in base.settings()]
    base.SETTINGS = list(lines())
    for row in base.settings():
        yield beyond(usual, row, "set")


def brief_values():
    from pipecat.transports.daily.utils import DailyRoomProperties

    usual = DailyRoomProperties().model_dump(exclude_none=True)
    for row in values():
        yield beyond(usual, row, "is") if row["what"] == "room" else row


def quietly(main):
    """What Python's URL parser refuses ends upstream's program; here it is an error like the others."""

    def run():
        try:
            main()
        except ValueError as e:
            base.run.logger.error(str(e))

    return run


if __name__ == "__main__":
    base.run.main = quietly(base.run.main)
    mimetypes.knownfiles = []
    mimetypes.init()
    base.ROUTES = ROUTES
    for name, rows in [("settings", brief_settings()), ("routes", base.routes()), ("values", brief_values())]:
        text = "".join(base.plain_jwts(base.dumps(r)) + "\n" for r in rows).replace(base.DAILY_URL, "https://daily.example/v1")
        (base.OUT / f"{name}-checks.jsonl").write_text(text)
        print(name, text.count("\n"), len(text))
