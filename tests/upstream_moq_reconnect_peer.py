# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause
"""Restart a pinned MoQ relay and check both directions of Pipecat transcript replay."""

import argparse
import asyncio
from datetime import datetime, timedelta, timezone
from importlib.metadata import version
from ipaddress import ip_address
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import moq
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from pipecat.processors.frameworks.rtvi import models as RTVI
from pipecat.transports.moq.transport import DEFAULT_TRANSCRIPT_TRACK, OPUS_SAMPLE_RATE

EPOCH = "user-probe"


def issue_certificate(directory):
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    now = datetime.now(timezone.utc)
    cert = (
        x509.CertificateBuilder().subject_name(name).issuer_name(name)
        .public_key(key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1)).not_valid_after(now + timedelta(days=1))
        .add_extension(x509.SubjectAlternativeName([x509.IPAddress(ip_address("127.0.0.1"))]), False)
        .sign(key, hashes.SHA256())
    )
    cert_file, key_file = Path(directory) / "cert.pem", Path(directory) / "key.pem"
    cert_file.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_file.write_bytes(key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    ))
    return {"tls_cert": [str(cert_file)], "tls_key": [str(key_file)]}


def client_record(seq, kind, message_id, data):
    msg = RTVI.Message(id=message_id, type=kind, data=data).model_dump(exclude_none=True)
    return dict(msg, epoch=EPOCH, seq=seq)


async def exchange(tls, one_shot, silent_relay):
    ready = client_record(0, "client-ready", "ready", RTVI.ClientReadyData(
        version=RTVI.PROTOCOL_VERSION, about=RTVI.AboutClientData(library="reconnect-probe")
    ).model_dump(exclude_none=True))
    first = client_record(1, "client-message", "first", {"t": "count", "d": "first"})
    second = client_record(2, "client-message", "second", {"t": "count", "d": "second"})
    bind = "127.0.0.1:0"
    initial = []
    for attempt in range(2):
        shared = moq.OriginProducer()
        async with moq.Server(bind, publish=shared, subscribe=shared, **tls) as server:
            if attempt == 0:
                bind = server.local_addr
                pin = server.cert_fingerprints()[0]
                print(json.dumps({"url": f"https://{bind}", "pin": pin}), flush=True)
            else:
                assert server.local_addr == bind and server.cert_fingerprints() == [pin]
                if one_shot:
                    # Keep the same endpoint available beyond the first retry interval.
                    try:
                        async with asyncio.timeout(2):
                            await anext(server)
                    except TimeoutError:
                        return
                    raise AssertionError("one-shot client redialed after transport loss")
                if silent_relay:
                    # Both dials reach this relay, but neither sees the requested broadcast.
                    # Consume part of the budget on the first dial and keep the next one up.
                    first_dial = await (await anext(server)).accept()
                    await asyncio.sleep(1.8)
                    first_dial.cancel(503)
                    last_dial = await (await anext(server)).accept()
                    print("silent redial accepted", flush=True)
                    try:
                        await last_dial.closed()
                    except moq.Error:
                        pass  # A transport cancellation also terminates the outstanding dial.
                    return

            broadcast = shared.create_broadcast("pipecat/request")
            log = broadcast.publish_json_stream(DEFAULT_TRANSCRIPT_TRACK, compression=True)
            audio = broadcast.encode_audio(
                "user-audio",
                moq.AudioEncoderInput(format=moq.AudioSampleFormat.S16,
                                      sample_rate=OPUS_SAMPLE_RATE, channels=1),
                moq.AudioEncoderOutput(codec=moq.AudioCodec.opus(), sample_rate=OPUS_SAMPLE_RATE,
                                       channels=None, bitrate=None, frame_duration_us=20_000),
            )
            broadcast.announce()
            session = await (await anext(server)).accept()
            peer = await shared.consume().announced_broadcast("pipecat/response").available()
            reader = await peer.subscribe_json_stream(DEFAULT_TRANSCRIPT_TRACK, compression=True)
            try:
                if attempt == 0:
                    log.append(ready)
                    while not initial or initial[-1].get("type") != "bot-ready":
                        initial.append(await anext(reader))
                    greeting = initial[-1]
                    log.append(first)
                    while initial[-1].get("id") != "first":
                        initial.append(await anext(reader))
                    assert greeting["id"] == "ready" and greeting["data"]["version"] == RTVI.PROTOCOL_VERSION
                    assert initial[-1]["type"] == "server-response" and initial[-1]["data"]["d"] == 1
                    assert all(r["epoch"] == greeting["epoch"] for r in initial)
                    assert [r["seq"] for r in initial] == list(range(len(initial)))
                    # Disappear without sending the Pipecat session-ending record.
                    if silent_relay:
                        print("relay lost", flush=True)
                    session.cancel(503)
                else:
                    for record in initial:
                        assert await anext(reader) == record, "bot transcript was not replayed exactly"
                    log.append(ready)
                    log.append(first)
                    log.append(second)
                    new = await anext(reader)
                    assert (new["id"], new["type"], new["data"]) == (
                        "second", "server-response", {"t": "count", "d": 2}
                    ), new
                    assert (new["seq"], new["epoch"]) == (initial[-1]["seq"] + 1, initial[-1]["epoch"])
                    log.append({"label": "moq-transport", "type": "session-ending",
                                "seq": 3, "epoch": EPOCH})
                    # Keep the endpoint alive until the bot acts on the explicit marker.
                    try:
                        await session.closed()
                    except Exception as exc:
                        if "no error" not in str(exc).lower():
                            raise
            finally:
                reader.cancel()
                audio.finish()
                log.finish()
                broadcast.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--one-shot", action="store_true")
    modes.add_argument("--silent-relay", action="store_true")
    args = parser.parse_args()
    if version("pipecat-ai") != "1.18.0":
        raise RuntimeError("requires pipecat-ai[moq]==1.18.0")
    with TemporaryDirectory() as directory:
        asyncio.run(asyncio.wait_for(exchange(issue_certificate(directory), args.one_shot, args.silent_relay), 30))
