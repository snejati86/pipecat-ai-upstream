# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause

"""Official Pipecat SIP caller for the optional Rust loopback integration test."""

import asyncio
import json
import sys
from importlib.metadata import version

import numpy as np
from pipecat.transports.sip.connection import SIPConnection
from pipecat.transports.sip.media_encryption import SIPMediaEncryption


async def exchange(port: int, tls=False, expect_rejection=False, codec="pcmu", sdes_identity=None, sdes=False):
    if version("pipecat-ai") != "1.18.0":
        raise RuntimeError("This SIP peer requires pipecat-ai==1.18.0")
    if not 1 <= port <= 65535:
        raise ValueError("Expected a local SIP port")

    if codec not in ("pcmu", "pcma"):
        raise ValueError("Expected a G.711 codec")

    sdes = sdes or sdes_identity is not None
    if sdes and not tls:
        raise ValueError("SDES fixture requires TLS")
    connection = SIPConnection(
        user="ref",
        domain="127.0.0.1",
        net_interface="127.0.0.1",
        reg_interval=0,
        audio_codecs=(codec,),
        transport="tls" if tls else "udp",
        media_encryption=SIPMediaEncryption.SRTP if sdes else SIPMediaEncryption.NONE,
        extra_config=(f"sip_certificate {sdes_identity}",) if sdes_identity else (),
    )
    closed = asyncio.Event()
    received_digits = asyncio.Queue()

    @connection.event_handler("dtmf")
    async def on_digit(_connection, digit_event, _session_id):
        received_digits.put_nowait(digit_event.digit)

    @connection.event_handler("call_closed")
    async def call_closed(_connection, _data):
        closed.set()

    sent_samples = 0
    tone_windows = 0
    received = bytearray()
    window_samples = 800  # 100 ms of 8 kHz mono PCM16
    window_bytes = 2 * window_samples
    window = np.hanning(window_samples)
    try:
        await connection.connect()
        uri = f"sip:rust@127.0.0.1:{port}" + (";transport=tls" if tls else "")
        await connection.dial(uri)
        if expect_rejection:
            from baresip import CallFailed, CallTimeout

            try:
                await connection.wait_established(timeout=5)
            except CallTimeout:
                raise
            except CallFailed:
                print(json.dumps({"status": "rejected"}), flush=True)
                return
            raise AssertionError("Untrusted SIP TLS identity unexpectedly accepted")
        await connection.wait_established(timeout=10)

        async with asyncio.timeout(10):
            while tone_windows < 3 or sent_samples < 4000:
                if closed.is_set():
                    raise AssertionError("Call closed before media verification")
                info = connection.audio_info()
                if info and info.rx_ready and info.tx_ready:
                    assert (info.rx_sample_rate, info.tx_sample_rate) == (8000, 8000)
                    assert (info.rx_channels, info.tx_channels) == (1, 1)
                    packet_samples = 8000 * info.tx_ptime_ms // 1000
                    if info.tx_buffered < packet_samples * 4:
                        indices = np.arange(sent_samples, sent_samples + packet_samples)
                        pcm = (12000 * np.sin(2 * np.pi * 440 * indices / 8000)).astype("<i2")
                        sent_samples += connection.write_audio(pcm.tobytes()) // 2

                    received.extend(connection.read_audio(16000))
                    while len(received) >= window_bytes:
                        pcm = np.frombuffer(received[:window_bytes], dtype="<i2")
                        del received[:window_bytes]
                        spectrum = np.abs(np.fft.rfft(pcm * window))
                        peak_hz = np.argmax(spectrum) * 8000 / window_samples
                        if pcm.std() > 500 and abs(peak_hz - 880) <= 10:
                            tone_windows += 1
                await asyncio.sleep(0.01)

        encrypted = connection.media_encrypted
        assert encrypted == sdes
        await connection.send_dtmf("5#")
        async with asyncio.timeout(4):
            reply_digits = "".join([await received_digits.get() for _ in range(2)])
        assert reply_digits == "*9", f"Unexpected RTP keypad reply {reply_digits!r}"
        await connection.hangup()
        await asyncio.wait_for(closed.wait(), timeout=3)
        print(json.dumps({
            "status": "ok",
            "encrypted": encrypted,
            "codec": codec,
            "sent_hz": 440,
            "received_hz": 880,
            "tx_samples": sent_samples,
            "validated_windows": tone_windows,
            "received_digits": reply_digits,
            "closed": True,
        }), flush=True)
    finally:
        await connection.disconnect()


async def transfer(port: int, target: int, attended: bool):
    """Exercise blind and attended transfers as the party asked to dial the new leg."""
    if version("pipecat-ai") != "1.18.0":
        raise RuntimeError("This SIP peer requires pipecat-ai==1.18.0")
    connection = SIPConnection(user="ref", domain="127.0.0.1", net_interface="127.0.0.1",
                               reg_interval=0, audio_codecs=("pcmu",))
    closed = asyncio.Event()

    @connection.event_handler("call_closed")
    async def call_closed(_connection, _data):
        closed.set()

    try:
        async with asyncio.timeout(15):
            await connection.connect()
            await connection.dial(f"sip:rust@127.0.0.1:{port}")
            await connection.wait_established(timeout=5)
            # Pipecat exposes originating REFER. Its underlying Baresip Call
            # supplies the referee application callback and target dialing API.
            call = connection._require_call()
            request_received = asyncio.Event()
            call.on_transfer_request(lambda _request: request_received.set())
            if call.transfer_request is None:
                await request_received.wait()
            user = "caller" if attended else "operator"
            assert call.transfer_request.target == f"sip:{user}@127.0.0.1:{target}"
            assert call.transfer_request.replaces == attended
            if attended:
                assert call.transfer_request.headers.get("Require") == "replaces"
            replacement = await call.accept_transfer()
            await replacement.wait_established(timeout=5)
            await closed.wait()
            await replacement.hangup()
            print("replacement established", flush=True)
    finally:
        await connection.disconnect()


async def accept_outbound():
    """Answer a consultation and confirm in-band dialog control and RTP keypad delivery."""
    import socket

    if version("pipecat-ai") != "1.18.0":
        raise RuntimeError("This SIP peer requires pipecat-ai==1.18.0")
    # SIPConnection accepts explicit nonzero ports. Reserve an ephemeral UDP
    # port, then let the official SIP stack bind it during connect().
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    connection = SIPConnection(
        user="callee", domain="127.0.0.1", net_interface="127.0.0.1",
        sip_port=port, reg_interval=0, transport="udp", audio_codecs=("pcmu",),
    )
    digits = asyncio.Queue()
    closed = asyncio.Event()

    @connection.event_handler("incoming")
    async def on_incoming(conn, _data):
        await conn.answer()

    @connection.event_handler("dtmf")
    async def on_digit(_conn, event, _session_id):
        digits.put_nowait(event.digit)

    @connection.event_handler("call_closed")
    async def on_closed(_conn, _data):
        closed.set()

    try:
        async with asyncio.timeout(20):
            await connection.connect()
            print(f"READY {port}", flush=True)
            assert await digits.get() == "*", "expected the Rust consultation's keypad digit"
            await connection.send_dtmf("5")
            print("SENT", flush=True)
            await closed.wait()
        print("DONE", flush=True)
    finally:
        await connection.disconnect()


if __name__ == "__main__":
    if sys.argv[1:] == ["--callee"]:
        asyncio.run(accept_outbound())
        sys.exit(0)
    if sys.argv[2:3] in (["--transfer"], ["--attended"]):
        asyncio.run(transfer(int(sys.argv[1]), int(sys.argv[3]), sys.argv[2] == "--attended"))
        sys.exit(0)
    asyncio.run(
        exchange(
            int(sys.argv[1]),
            "--tls" in sys.argv,
            "--expect-rejection" in sys.argv,
            next((arg.removeprefix("--codec=") for arg in sys.argv if arg.startswith("--codec=")), "pcmu"),
            next((arg.removeprefix("--sdes-identity=") for arg in sys.argv if arg.startswith("--sdes-identity=")), None),
            "--sdes" in sys.argv,
        )
    )
