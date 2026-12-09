# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause

"""Official Pipecat MoQ user peer for the Rust bot integration test."""

import argparse
import asyncio
import json
from importlib.metadata import version

import moq
import numpy as np
from pipecat.clocks.system_clock import SystemClock
from pipecat.processors.frame_processor import FrameProcessorSetup
from pipecat.processors.frameworks.rtvi import models as RTVI
from pipecat.transports.moq.transport import MOQCallbacks, MOQParams, MOQTransportClient
from pipecat.utils.asyncio.task_manager import TaskManager

RATE = 48_000
WINDOW = RATE // 10
REQUEST_ID = "ready-probe"


class LoopbackServer(MOQTransportClient):
    """Expose the ephemeral listen address alongside the public certificate pin."""

    def _make_transport(self, publish_origin, subscribe_origin):
        self.server = super()._make_transport(publish_origin, subscribe_origin)
        return self.server


async def exchange(url, fingerprint, client_cert, client_key):
    if version("pipecat-ai") != "1.18.0":
        raise RuntimeError("This MoQ peer requires pipecat-ai==1.18.0")
    connected = asyncio.Event()
    send_audio = asyncio.Event()
    bot_ready = asyncio.Event()
    verified = asyncio.get_running_loop().create_future()
    buffered = bytearray()
    window = np.hanning(WINDOW)
    matches = 0

    async def listening():
        print(json.dumps({
            "url": f"https://{peer.server.local_addr}",
            "fingerprint": peer.cert_fingerprints[0],
        }), flush=True)

    async def client_connected():
        connected.set()

    async def noop(*args):
        pass

    def fail(message):
        if not verified.done():
            verified.set_exception(AssertionError(message))

    async def error(message, exc, category, fatal):
        if fatal:
            fail(message)

    async def track_subscribed(track):
        if (track.broadcast_path, track.name) != ("pipecat/response", "bot-audio"):
            fail(f"unexpected bot audio track {track.full_name}")

    async def audio(pcm, sample_rate):
        nonlocal matches
        if sample_rate != RATE:
            fail(f"unexpected decoded sample rate {sample_rate}")
            return
        buffered.extend(pcm)
        while len(buffered) >= WINDOW * 2:
            samples = np.frombuffer(buffered[: WINDOW * 2], dtype="<i2")
            del buffered[: WINDOW * 2]
            spectrum = abs(np.fft.rfft(samples * window))
            peak = np.argmax(spectrum) * RATE / WINDOW
            if samples.std() > 500 and abs(peak - 880) <= 10:
                matches += 1
        if matches >= 3 and bot_ready.is_set() and not verified.done():
            verified.set_result(None)

    async def message(record):
        if record.get("type") == "bot-ready":
            ready = RTVI.BotReady.model_validate(record)
            if ready.id != REQUEST_ID or ready.data.version != RTVI.PROTOCOL_VERSION:
                fail(f"unexpected bot-ready record {record!r}")
                return
            bot_ready.set()
            if matches >= 3 and not verified.done():
                verified.set_result(None)
        elif record.get("type") in ("error", "error-response"):
            fail(f"RTVI error: {record!r}")

    params = MOQParams(
        serve=url is None,
        client_tls_cert=client_cert,
        client_tls_key=client_key,
        client_tls_fingerprints=[fingerprint] if fingerprint else None,
        serve_tls_host="127.0.0.1",
        response_path="pipecat/request",  # The Python peer always plays the user.
        request_path="pipecat/response",
        audio_out_track="user-audio",
        audio_in_enabled=True,
        audio_out_enabled=True,
        audio_in_sample_rate=RATE,
        audio_out_sample_rate=RATE,
        connection_timeout=20,
    )
    callbacks = MOQCallbacks(
        on_connected=listening if url is None else noop,
        on_disconnected=noop,
        on_client_connected=client_connected,
        on_client_disconnected=noop,
        on_track_subscribed=track_subscribed,
        on_error=error,
        on_audio_received=audio,
        on_message_received=message,
    )
    if url is None:
        peer = LoopbackServer(params, "", "127.0.0.1:0", callbacks)
    else:
        peer = MOQTransportClient(params, url, None, callbacks)
    setup = FrameProcessorSetup(clock=SystemClock(), task_manager=TaskManager(), pipeline_worker=None)
    await peer.setup(setup)
    peer.open_audio_track(RATE)
    async def connect():
        if url is None:
            peer.connect()
            send_audio.set()
            return

        # Accept another client first. Keep it subscribed while the expected
        # user joins; closing it must leave the bot and its user connected.
        async with moq.Client(
            url,
            tls_fingerprints=[fingerprint],
            tls_cert=client_cert,
            tls_key=client_key,
            reconnect=False,
            publish=moq.OriginProducer(),
            subscribe=moq.OriginProducer(),
        ) as observer:
            broadcast = await observer.announced_broadcast("pipecat/response")
            catalog = await broadcast.subscribe_catalog()
            try:
                audio = (await anext(catalog)).audio["bot-audio"]
                assert (audio.codec, audio.sample_rate, audio.channel_count) == ("opus", RATE, 1)
                peer.connect()
                await bot_ready.wait()
            finally:
                catalog.cancel()
            observed_session = observer.session
        await observed_session.closed()
        send_audio.set()

    async def publish():
        await connected.wait()
        data = RTVI.ClientReadyData(
            version=RTVI.PROTOCOL_VERSION,
            about=RTVI.AboutClientData(library="pipecat-ai", library_version=version("pipecat-ai")),
        )
        ready = RTVI.Message(type="client-ready", id=REQUEST_ID, data=data.model_dump(exclude_none=True))
        peer.publish_transcript(ready.model_dump(exclude_none=True))
        await send_audio.wait()
        chunk = RATE // 50  # 20 ms of mono PCM16
        offset = 0
        while not verified.done():
            phase = 2 * np.pi * 440 * (np.arange(chunk) + offset) / RATE
            await peer.publish_audio((12_000 * np.sin(phase)).astype("<i2").tobytes())
            offset += chunk
            await asyncio.sleep(chunk / RATE)

    try:
        async with asyncio.timeout(25), asyncio.TaskGroup() as group:
            group.create_task(connect())
            group.create_task(publish())
            await verified
    finally:
        # This sends the official session-ending transcript before closing QUIC.
        await peer.disconnect()
    print(json.dumps({"version": RTVI.PROTOCOL_VERSION, "received_880hz_windows": matches}), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", help="dial the Rust server instead of listening")
    parser.add_argument("--fingerprint", help="the Rust server's SHA-256 TLS fingerprint")
    parser.add_argument("--client-cert", help="PEM client certificate chain")
    parser.add_argument("--client-key", help="PEM client private key")
    args = parser.parse_args()
    if bool(args.client_cert) != bool(args.client_key):
        parser.error("supply both --client-cert and --client-key")
    if bool(args.url) != bool(args.fingerprint):
        parser.error("--url and --fingerprint must be supplied together")
    asyncio.run(exchange(args.url, args.fingerprint, args.client_cert, args.client_key))
