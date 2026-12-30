#!/usr/bin/env python3
"""Record the requests upstream's avatar, Daily, LiveKit and WhatsApp code makes, as they arrive at a server.

usage: PYTHONPATH=<upstream checkout>/src:<site with daily-python, livekit, livekit-api, simli-ai, aiortc> \
    <upstream python> tools/oracle/avatars.py requests|tokens|simli|webhooks|readings > testdata/avatars/<mode>.json

`requests` maps a name to the [method, path, headers, body] that a server on this machine receives. The names are
those of the cases in pipecat/avatars/requests_tests.blood, which builds the same ones. No provider is contacted.
"""
import asyncio, datetime, io, json, random, sys, time

NOW = 1_700_000_000.0
HEADERS = ("authorization", "x-api-key", "x-simli-api-key", "accept", "content-type")


def freeze():
    time.time = lambda: NOW


def silence():
    from loguru import logger

    logger.remove()


class Server:
    """Answers every request with the next scripted reply, or an empty object, and keeps what came."""

    def __init__(self):
        self.log, self.replies = [], []

    async def start(self):
        self.server = await asyncio.start_server(self.serve, "127.0.0.1", 0)
        self.url = f"http://127.0.0.1:{self.server.sockets[0].getsockname()[1]}"

    async def serve(self, reader, writer):
        try:
            while line := await reader.readline():
                method, path, _ = line.decode().split(" ", 2)
                headers = {}
                while (line := (await reader.readline()).decode().rstrip("\r\n")):
                    name, _, value = line.partition(":")
                    headers[name.lower()] = value.strip()
                if "content-length" in headers:
                    body = await reader.readexactly(int(headers["content-length"]))
                elif headers.get("transfer-encoding") == "chunked":
                    body = b""
                    while size := int(await reader.readline(), 16):
                        body += await reader.readexactly(size)
                        await reader.readline()
                    await reader.readline()
                else:
                    body = b""
                self.log.append([method, path, {h: headers[h] for h in HEADERS if h in headers}, body.decode("utf-8")])
                reply = json.dumps(self.replies.pop(0) if self.replies else {}).encode()
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n" % len(reply) + reply)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()


ROOM = {"id": "1", "name": "r", "api_created": True, "privacy": "public", "url": "https://x.daily.co/r", "created_at": "c", "config": {}}
SIP = {"username": "u", "domain": "d", "sip_uri": "sip:u@d"}


async def requests():
    import aiohttp

    from pipecat.services.heygen import api_interactive_avatar as interactive
    from pipecat.services.heygen import api_liveavatar as live
    from pipecat.transports.daily import utils as daily
    from pipecat.transports.lemonslice.api import LemonSliceApi
    from pipecat.transports.tavus.transport import TavusApi
    from pipecat.transports.whatsapp.api import WhatsAppApi

    server = Server()
    await server.start()
    interactive.HeyGenApi.BASE_URL = live.LiveAvatarApi.BASE_URL = TavusApi.BASE_URL = server.url
    WhatsAppApi.BASE_URL = server.url + "/"
    out = {}

    async def case(name, call, *replies):
        server.log.clear()
        server.replies = list(replies)
        try:
            await call
        except Exception as e:
            if not server.log:
                raise
            print(f"{name}: {type(e).__name__}: {e}", file=sys.stderr)
        out[name] = json.loads(json.dumps(server.log).replace(server.url, "BASE"))

    async with aiohttp.ClientSession() as session:
        rest = daily.DailyRESTHelper(daily_api_key="key", daily_api_url=server.url, aiohttp_session=session)
        P, T, TP = daily.DailyRoomProperties, daily.DailyMeetingTokenParams, daily.DailyMeetingTokenProperties
        await case("room_default", rest.create_room(daily.DailyRoomParams()), ROOM)
        bucket = dict(bucket_name="b", bucket_region="eu", assume_role_arn="arn:x")
        await case("room_full", rest.create_room(daily.DailyRoomParams(name="é/1", privacy="private", properties=P(
            exp=NOW + 0.5, enable_chat=True, eject_at_room_exp=True, enable_dialout=False, enable_recording="cloud",
            enable_transcription_storage=True, geo="us-west-2", max_participants=3, recordings_bucket=daily.RecordingsBucketConfig(**bucket),
            transcription_bucket=daily.TranscriptionBucketConfig(allow_api_access=True, **bucket), start_video_off=True,
            sip=daily.DailyRoomSipParams(display_name="+1", video=True, num_endpoints=2, codecs={"audio": ["OPUS"]}, provider="daily"),
            custom="x"))), ROOM)
        await case("room_found", rest.get_room_from_url("https://x.daily.co/a%20room?t=1"), ROOM)
        await case("room_deleted", rest.delete_room_by_url("https://x.daily.co/r"), {"deleted": True})
        for name, kw in {
            "token_default": {}, "token_eject": dict(eject_at_token_exp=True), "token_no_eject": dict(eject_at_token_exp=False),
            "token_guest": dict(expiry_time=90.7, owner=False),
            "token_params": dict(params=T(properties=TP(exp=5, is_owner=False, user_name="Zoë", user_id="7", permissions={"canSend": ["audio"]}, enable_recording="local"))),
            "token_params_eject": dict(expiry_time=60, params=T(properties=TP(eject_at_token_exp=True, eject_after_elapsed=9, nbf=3, start_cloud_recording=True))),
        }.items():
            await case(name, rest.get_token("https://x.daily.co/r", **kw), {"token": "t"})
        await case("sip_create", rest.create_sip_client(daily.DailySIPClientParams(username="u")), SIP)
        await case("sip_create_full", rest.create_sip_client(daily.DailySIPClientParams(username="u", password="p w", expires_in_seconds=60)), SIP)
        page = {"sip_clients": [SIP], "total": 1, "limit": 50, "offset": 0}
        await case("sip_list", rest.list_sip_clients(), page)
        await case("sip_list_page", rest.list_sip_clients(limit=5, offset=10), page)
        await case("sip_get", rest.get_sip_client("a b/c"), SIP)
        await case("sip_delete", rest.delete_sip_client("a%2Fb"), {})
        await case("sip_rotate", rest.rotate_sip_client_password("u"), SIP)
        await case("sip_rotate_own", rest.rotate_sip_client_password("u", "new"), SIP)

        heygen = interactive.HeyGenApi("key", session)
        opened = {"data": dict(session_id="s", access_token="a", livekit_agent_token="g", realtime_endpoint="ws://w", url="wss://l")}
        N, V = interactive.NewSessionRequest, interactive.VoiceSettings
        await case("heygen_default", heygen.new_session(N(avatar_id="Shawn_Therapist_public", version="v2")), opened, {})
        await case("heygen_full", heygen.new_session(N(
            quality="high", avatar_id="a", voice=V(voiceId="v", rate=1.0, emotion="friendly"), video_encoding="VP8", knowledge_id="k",
            knowledge_base="Be ü", disable_idle_timeout=True, activity_idle_timeout=30)), opened, {})
        await case("heygen_stop", heygen.close_session("s"))
        await case("heygen_token", heygen.create_token(), {"data": {"token": "t"}})

        liveavatar = live.LiveAvatarApi("key", session)
        token = {"code": 1, "message": "", "data": {"session_id": "s", "session_token": "tok"}}
        started = {"code": 1, "message": "", "data": dict(session_id="s", livekit_url="l", livekit_client_token="c", livekit_agent_token="g", max_session_duration=1, ws_url="w")}
        L = live.LiveAvatarNewSessionRequest
        await case("live_default", liveavatar.new_session(L(avatar_id="1c690fe7-23e0-49f9-bfba-14344450285b")), token, started)
        await case("live_full", liveavatar.new_session(L(
            avatar_id="a", mode="FULL", is_sandbox=None, video_settings=live.VideoSettings(encoding="VP8", quality="very_high"), max_session_duration=60,
            avatar_persona=live.AvatarPersona(voice_id="v"), livekit_config=live.CustomSDKLiveKitConfig(livekit_url="u", livekit_room="r", livekit_client_token="t"))), token, started)
        await case("live_bare", liveavatar.new_session(L(avatar_id="a", video_settings=None)), token, started)
        await case("live_stop", liveavatar.close_session("s"))

        tavus = TavusApi("key", session)
        await case("tavus_create", tavus.create_conversation("r1", "pipecat0"))
        await case("tavus_end", tavus.end_conversation("c1"))
        await case("tavus_persona", tavus.get_persona_name("p1"), {"persona_name": "n"})

        slices = LemonSliceApi("key", session)
        await case("lemon_agent", slices.create_session(agent_id="a", audio_sample_rate=24000, api_url=server.url + "/s"))
        await case("lemon_full", slices.create_session(
            agent_image_url="https://i/x.png", agent_prompt="nod", idle_timeout=5, audio_sample_rate=16000, model="m", daily_room_url="https://d/r",
            daily_token="t", connection_properties={"daily_url": "old", "k": [1]}, extra_properties={"model": "n", "z": None}, api_url=server.url + "/s"))
        from pipecat.transports.lemonslice import api as lemon

        lemon._encode_image = lambda image: b"PNG bytes"
        await case("lemon_image", slices.create_session(agent_image=object(), agent_prompt="ü", api_url=server.url + "/s"))
        await case("lemon_end", slices.end_session("s", server.url + "/control/1"))

        whatsapp = WhatsAppApi("tok", "123", session)
        await case("whatsapp_answer", whatsapp.answer_call_to_whatsapp("c1", "pre_accept", "v=0\r\na=x\r\n", "+15"))
        await case("whatsapp_reject", whatsapp.reject_call_to_whatsapp("c1"))
        await case("whatsapp_terminate", whatsapp.terminate_call_to_whatsapp("c1"))

    from simli import CameraSetting, SimliConfig
    from simli.transports.base_transport import createSessionToken
    from httpx import AsyncClient

    async with AsyncClient() as client:
        config = SimliConfig(faceId="f")
        config.maxIdleTime += 5
        config.maxSessionLength += 5
        await case("simli_default", createSessionToken(client, server.url, "key", config.toRequest()), {"session_token": "t"})
        config = SimliConfig(faceId="ü", maxSessionLength=65, maxIdleTime=15, streaming_width=512, streaming_height=1024, avatar_position_x=0.0,
                             avatar_position_y=0.25, camera=CameraSetting(zoom=1.5, pos_x_off=-0.1), background_id="b", foreground_id="g")
        await case("simli_full", createSessionToken(client, server.url, "key", config.toRequest()), {"session_token": "t"})
    return out


def tokens():
    """LiveKit tokens at a fixed time, with the arguments that make them."""
    from livekit.api import access_token

    class Frozen(datetime.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls.fromtimestamp(NOW, tz)

    class Module:
        datetime, timedelta, timezone = Frozen, datetime.timedelta, datetime.timezone

    access_token.datetime = Module
    from pipecat.runner import livekit

    rng, out = random.Random(1), []
    names = ["room", "Pipecat Agent", "Zoë \"q\"", "a/b\\c", "日本", "\x7f\x01", "😀", "x" * 200]
    for _ in range(40):
        room, who, key = rng.choice(names), rng.choice(names), rng.choice(["APIkey", "k"])
        secret = "".join(rng.choice("abcdefé0123456789") for _ in range(rng.choice([1, 32, 64, 65, 100])))
        session = "".join(rng.choice("0123456789abcdefé") for _ in range(rng.choice([3, 8, 36])))
        out.append({"room": room, "who": who, "key": key, "secret": secret, "session": session,
                    "user": livekit.generate_token(room, who, key, secret), "agent": livekit.generate_token_with_agent(room, who, key, secret),
                    "pair": livekit.generate_session_tokens(room, session, key, secret)})
    return {"now": int(NOW), "cases": out}


def simli():
    """What the package takes a message of the server for, and whether it is a notice."""
    from simli.events import SimliEvent
    from simli.transports.base_transport import SERVER_NOTICE

    rng = random.Random(2)
    messages = [
        "START", "start", "STOP", "ACK", "ACK 1", "SILENT", "SPEAK", "ERROR: no credit", "ERROR", "error:", "RATE limited", "ENDFRAME x", "CLOSING REASON: idle",
        "STOP REASON: x", "pong", "pong 3", "WARNING: slow", "WARNING:", "Invalid camera override received", "Invalid camera override received.",
        "Invalid camera override received\n", "Selected model does not support x", "Invalid background message: y", "Invalid foreground message:",
        "background abc is not one of your uploaded x", "background a b is not one of your uploaded x", "foreground  is not one of your uploaded x",
        "Couldn't load background q", "couldn't load background q", "CLIENT NOT CONNECTED TO LIVEKIT ROOM", "LIVEKIT_URL", "xSDPx y", "VIDEO_METADATA", "Destination: 1",
        '{"sdp": 1}', '{"livekit_url": "u", "livekit_token": "t"}', '{"video_metadata": {}}', '{"destination": 1}', '{"x": 1}', "{broken", "[1]", " {\"sdp\": 2} ",
        "connection_info", "video_meta", "unknown", "  START  ", "START:", "\tstop now",
    ]
    for _ in range(150):
        m = rng.choice(messages)
        i = rng.randrange(len(m) + 1)
        messages.append(rng.choice([m[:i] + rng.choice(" :_\nA{") + m[i:], m[:i] + m[i + 1:], m.swapcase(), m + " tail"]))
    return [[m, SimliEvent(m).name, bool(SERVER_NOTICE.match(m))] for m in messages if m.strip()]


async def webhooks():
    """What the WhatsApp client makes of webhook requests: the calls that arrive, or that it raises."""
    from pipecat.transports.whatsapp.api import WhatsAppWebhookRequest
    from pipecat.transports.whatsapp.client import WhatsAppClient

    client = WhatsAppClient("t", "n", None)
    seen = []

    async def connect(call):
        seen.append(["connect", call.id, call.from_, call.to, call.session.sdp, call.session.sdp_type])

    async def terminate(call):
        seen.append(["terminate", call.id, call.from_, call.to, call.status, call.duration])
        return True

    client._handle_connect_event, client._handle_terminate_event = connect, terminate
    session = {"sdp": "v=0", "sdp_type": "offer"}
    call = {"id": "c", "from": "1", "to": "2", "event": "connect", "timestamp": "9", "direction": "USER_INITIATED", "session": session}
    over = {"id": "c", "from": "1", "to": "2", "event": "terminate", "timestamp": "9", "status": ["COMPLETED"], "start_time": "1", "end_time": "2", "duration": 3}
    value = {"messaging_product": "whatsapp", "metadata": {"display_phone_number": "1", "phone_number_id": "2"}, "contacts": [{"profile": {"name": "n"}, "wa_id": "w"}]}

    def request(*calls, field="calls", **extra):
        return {"object": "whatsapp_business_account", "entry": [{"id": "e", "changes": [{"field": field, "value": {**value, **extra, "calls": list(calls)}}]}]}

    def edited(d, **kw):
        return {k: v for k, v in {**d, **kw}.items() if v != "DROP"}

    inputs = [
        request(call), request(over), request(), request(call, edited(call, id="d")), request(edited(call, event="ringing")),
        request(edited(call, event="ringing"), edited(call, id="d")), request(edited(over, event="x")), request(edited(over, duration=None, status=None)),
        request(edited(over, duration="DROP", start_time="DROP", end_time="DROP")), request(edited(call, session="DROP")), request(edited(call, id="DROP")),
        request(edited(call, id=5)), request(edited(over, status="COMPLETED")), request(edited(over, duration="7")), request(edited(call, extra=1)), {}, {"object": "x"},
        {"object": "x", "entry": []}, {"object": "x", "entry": [{"id": "e", "changes": []}]}, request(over, metadata="DROP"), request(call, contacts=[]),
        request(call, contacts=None), request(call, over), request(over, call), [], "x",
    ]
    out = []
    for i in inputs:
        seen.clear()
        try:
            await client.handle_webhook_request(WhatsAppWebhookRequest.model_validate(i))
            out.append([i, list(seen)])
        except Exception as e:
            out.append([i, "invalid" if type(e).__name__ == "ValidationError" else str(e)])
    sdps = ["", "a", "a\r\nb\r\n", "a=fingerprint:sha-256 X\r\na=fingerprint:sha-384 Y\na=fingerprint:sha-512 Z\r\nm", "a\n\nb", " a=fingerprint:sha-1"]
    return {"requests": out, "sdp": [[s, client._filter_sdp_for_whatsapp(s)] for s in sdps]}


def changed(rng, value, pool):
    """A copy of a JSON value with something in it replaced or left out."""
    value = json.loads(json.dumps(value))
    at, spots = [value], []
    while at:
        v = at.pop()
        for k in (list(v) if isinstance(v, dict) else range(len(v))):
            spots.append((v, k))
            if isinstance(v[k], (dict, list)):
                at.append(v[k])
    v, k = rng.choice(spots)
    if isinstance(v, dict) and rng.random() < 0.25:
        del v[k]
    else:
        v[k] = rng.choice(pool)
    return value


async def sessions(rng, pool):
    """Sessions of both HeyGen APIs, opened with answers of which one is not quite right."""
    from pipecat.services.heygen.api_interactive_avatar import HeyGenApi, NewSessionRequest
    from pipecat.services.heygen.api_liveavatar import LiveAvatarApi, LiveAvatarNewSessionRequest

    class Answers:
        ok, status = True, 200

        def __init__(self, answers):
            self.answers = list(answers)

        def request(self, *args, **kwargs):
            return self

        post = request

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def json(self):
            return self.answers.pop(0)

    interactive = [{"code": 1, "data": {"session_id": "s", "access_token": "a", "livekit_agent_token": "g", "realtime_endpoint": "w", "url": "l"}}, {"code": 1, "data": None}]
    live = [
        {"code": 1000, "message": "m", "data": {"session_id": "s", "session_token": "t"}},
        {"code": 1000, "message": "m", "data": {"session_id": "s", "livekit_url": "l", "livekit_client_token": "c", "livekit_agent_token": "g", "max_session_duration": 9, "ws_url": "w"}},
    ]
    out = []
    for n in range(200):
        answers = changed(rng, live if n % 2 else interactive, pool)
        if len(answers) < 2:
            continue
        api = LiveAvatarApi("k", Answers(answers)) if n % 2 else HeyGenApi("k", Answers(answers))
        try:
            s = await api.new_session(LiveAvatarNewSessionRequest(avatar_id="a") if n % 2 else NewSessionRequest(avatar_id="a"))
            opened = [s.session_id, s.access_token, s.livekit_agent_token, s.livekit_url, s.ws_url]
        except Exception:
            opened = None
        out.append([[bool(n % 2), *answers], opened])
    return out


async def readings():
    """What pydantic makes of answers and webhooks that are not quite right: null for what it refuses."""
    from pydantic import ValidationError

    from pipecat.transports.daily.utils import DailyRoomProperties, DailySIPClientPage
    from pipecat.transports.whatsapp.api import WhatsAppWebhookRequest
    from pipecat.transports.whatsapp.client import WhatsAppClient

    rng = random.Random(3)
    pool = [None, True, False, 0, 1, 2, 5.0, 5.5, -3, "", "x", "7", " 7 ", "7.0", "7.5", "1e3", "+4", "1_000", "yes", "ON", "2", "cloud", [], {}, [1], ["a"], {"a": 1}, {"audio": ["OPUS"]}, {"endpoint": "e"}]
    config = {
        "exp": 1700000000.5, "enable_chat": True, "enable_prejoin_ui": False, "enable_emoji_reactions": False, "eject_at_room_exp": True, "enable_dialout": True,
        "enable_recording": "local", "enable_transcription_storage": False, "geo": "eu", "max_participants": 4, "start_video_off": True, "other": {"a": 1, "b": 2},
        "recordings_bucket": {"bucket_name": "b", "bucket_region": "r", "assume_role_arn": "a", "allow_api_access": True},
        "sip": {"display_name": "d", "video": True, "sip_mode": "dial-in", "num_endpoints": 2, "codecs": {"audio": ["OPUS"], "video": []}, "provider": "daily"},
        "sip_uri": {"endpoint": "e", "x": 1},
    }
    rooms = []
    for _ in range(300):
        names = rng.sample(sorted(config), rng.randint(1, 3))
        c = changed(rng, {n: config[n] for n in names}, pool)
        try:
            room = DailyRoomProperties(**c)
            try:
                endpoint = room.sip_endpoint
            except KeyError:
                endpoint = None
            rooms.append([c, room.model_dump(exclude_none=True), endpoint])
        except ValidationError:
            rooms.append([c, None, None])

    page = {"sip_clients": [{**SIP, "password": "p", "expires_at": "e"}], "total": 1, "limit": 50, "offset": 0}
    pages = []
    for _ in range(80):
        c = changed(rng, page, pool)
        try:
            read = DailySIPClientPage(**c)
            pages.append([c, [[x.username, x.domain, x.sip_uri, x.password, x.expires_at] for x in read.sip_clients] + [read.total, read.limit, read.offset]])
        except ValidationError:
            pages.append([c, None])

    client = WhatsAppClient("t", "n", None)
    seen = []

    async def connect(call):
        seen.extend(["connect", call.id, call.from_, call.to, call.session.sdp, call.session.sdp_type])

    async def terminate(call):
        seen.extend(["terminate", call.id, call.from_, call.to, call.status, call.duration])
        return True

    client._handle_connect_event, client._handle_terminate_event = connect, terminate
    call = {"id": "c", "from": "1", "to": "2", "event": "connect", "timestamp": "9", "direction": None, "session": {"sdp": "v=0", "sdp_type": "offer"}}
    over = {"id": "d", "from": "1", "to": "2", "event": "terminate", "timestamp": "9", "direction": "x", "status": "FAILED", "duration": 3}
    value = {"messaging_product": "whatsapp", "metadata": {"display_phone_number": "1", "phone_number_id": "2"}}
    contacts = [{"profile": {"name": "n"}, "wa_id": "w"}]
    errors = [{"code": 1, "message": "m", "href": "h", "error_data": {}}]
    hooks = []
    for _ in range(240):
        v = {**value, "calls": rng.sample([call, over, {**call, **over}], rng.randint(1, 2))}
        v |= rng.choice([{}, {"contacts": contacts}, {"contacts": contacts}, {"errors": errors}, {"contacts": contacts, "errors": errors}])
        c = {"object": "o", "entry": [{"id": "e", "changes": [{"field": "calls", "value": v}]}]}
        if rng.random() < 0.8:
            c = changed(rng, c, pool)
        seen.clear()
        try:
            await client.handle_webhook_request(WhatsAppWebhookRequest.model_validate(c))
            hooks.append([c, list(seen)])
        except Exception as e:
            hooks.append([c, "invalid" if type(e).__name__ == "ValidationError" else str(e)])
    sdps = ["".join(rng.choice(["a", "b", "\n", "\r", "\r\n", "\x0b", "\x0c", "\x1c", "\x1e", "\x85", "\u2028", "a=fingerprint:sha-256 ", "a=fingerprint:sha-512"]) for _ in range(rng.randint(1, 8))) for _ in range(60)]
    challenges = []
    for text in ["123", " 7 ", "+5", "-5", "1_000", "_1", "1__0", "", "1.0", "x", "007", "9223372036854775807", "- 5", "+-5", "++5", "\n12\t"]:
        try:
            challenges.append([text, await client.handle_verify_webhook_request({"hub.mode": "subscribe", "hub.challenge": text, "hub.verify_token": "t"}, "t")])
        except ValueError as e:
            challenges.append([text, str(e)])
    return {"sessions": await sessions(rng, pool), "rooms": rooms, "pages": pages, "webhooks": hooks, "sdp": [[x, client._filter_sdp_for_whatsapp(x)] for x in sdps], "challenges": challenges}


if __name__ == "__main__":
    silence()
    freeze()
    mode = {"requests": requests, "tokens": tokens, "simli": simli, "webhooks": webhooks, "readings": readings}[sys.argv[1]]
    result = asyncio.run(mode()) if asyncio.iscoroutinefunction(mode) else mode()
    json.dump(result, sys.stdout, ensure_ascii=True, separators=(",", ":"))
    print()
