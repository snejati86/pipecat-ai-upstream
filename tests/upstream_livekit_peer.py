# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause
"""Start a local authenticated LiveKit server and verify native bot media and participant routing."""

import argparse
import asyncio
import ctypes
from contextlib import aclosing, asynccontextmanager, suppress
from datetime import timedelta
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import socket
import sys
from tempfile import TemporaryDirectory

import numpy as np
from livekit import api, rtc

BOT = "rust-bot"
USER = "python-user"
OBSERVER = "python-observer"
RATE = 24_000
REQUEST = {"type": "livekit-probe", "nonce": 37}
PRIVATE = {"type": "livekit-private", "sender": USER, "nonce": 37}
BROADCAST = {"type": "livekit-broadcast", "sender": USER, "nonce": 37}


def port(socktype):
    with socket.socket(socket.AF_INET, socktype) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def stop_with_parent():
    # A timed-out Rust test can terminate its Python child before Python's finally runs.
    if sys.platform.startswith("linux"):
        ctypes.CDLL(None).prctl(1, signal.SIGTERM, 0, 0, 0)


@asynccontextmanager
async def local_server():
    executable = os.environ.get("PIPECAT_LIVEKIT_SERVER") or shutil.which("livekit-server")
    if not executable:
        raise RuntimeError("set PIPECAT_LIVEKIT_SERVER or install livekit-server on PATH")
    port_http = port(socket.SOCK_STREAM)
    port_udp = port(socket.SOCK_DGRAM)
    key, secret = "testkey", secrets.token_urlsafe(40)
    room_name = "rust-interoperability-" + secrets.token_hex(6)

    def jwt(identity):
        return (api.AccessToken(key, secret).with_identity(identity)
                .with_ttl(timedelta(minutes=3))
                .with_grants(api.VideoGrants(room_join=True, room=room_name)).to_jwt())

    with TemporaryDirectory() as tmp:
        config = Path(tmp) / "livekit.yaml"
        config.write_text(
            f"port: {port_http}\nbind_addresses: ['127.0.0.1']\n"
            f"rtc:\n  node_ip: 127.0.0.1\n  use_external_ip: false\n"
            f"  enable_loopback_candidate: true\n  tcp_port: 0\n  udp_port: {port_udp}\n"
            "  interfaces:\n    includes: ['lo']\n"
        )
        with (Path(tmp) / "server.log").open("w+") as logs:
            process = await asyncio.create_subprocess_exec(
                executable, "--config", str(config), stdout=logs, stderr=logs,
                env=dict(os.environ, LIVEKIT_KEYS=f"{key}: {secret}"), preexec_fn=stop_with_parent,
            )
            try:
                async with asyncio.timeout(8):
                    while True:
                        if process.returncode is not None:
                            logs.seek(0)
                            raise RuntimeError(logs.read())
                        try:
                            _, writer = await asyncio.open_connection("127.0.0.1", port_http)
                        except OSError:
                            await asyncio.sleep(0.05)
                        else:
                            writer.close()
                            await writer.wait_closed()
                            break
                yield f"ws://127.0.0.1:{port_http}", jwt
            finally:
                if process.returncode is None:
                    process.terminate()
                    try:
                        await asyncio.wait_for(process.wait(), timeout=3)
                    except TimeoutError:
                        process.kill()
                        await process.wait()


class Listener:
    def __init__(self, room, audio=False):
        self.room = room
        self.records = asyncio.Queue()
        self.track = asyncio.get_running_loop().create_future()
        self.leaked_private = False

        @room.on("data_received")
        def packet(data):
            if data.participant is not None and data.participant.identity == BOT:
                value = json.loads(data.data)
                if value == PRIVATE:
                    self.leaked_private = True
                self.records.put_nowait(value)

        @room.on("track_subscribed")
        def subscribed(track, publication, participant):
            if audio and participant.identity == BOT and track.kind == rtc.TrackKind.KIND_AUDIO:
                if not self.track.done():
                    self.track.set_result(track)

    async def wait_for(self, kind):
        while True:
            message = await self.records.get()
            if message.get("type") == kind:
                return message


async def check_media(listener, source):
    async def transmit():
        offset = 0
        while True:
            phase = 2 * np.pi * 440 * (np.arange(480) + offset) / RATE
            pcm = (12_000 * np.sin(phase)).astype("<i2").tobytes()
            await source.capture_frame(rtc.AudioFrame(pcm, RATE, 1, 480))
            offset += 480
            await asyncio.sleep(0.020)

    sender = asyncio.create_task(transmit())
    try:
        remote = await listener.track
        async with aclosing(rtc.AudioStream(remote, sample_rate=RATE, num_channels=1)) as stream:
            buffer = bytearray()
            windows = 0
            async for event in stream:
                assert (event.frame.sample_rate, event.frame.num_channels) == (RATE, 1)
                buffer.extend(event.frame.data.cast("B"))
                while len(buffer) >= 4800:
                    samples = np.frombuffer(buffer[:4800], dtype="<i2")
                    del buffer[:4800]
                    spectrum = abs(np.fft.rfft(samples * np.hanning(2400)))
                    if samples.std() > 500 and abs(10 * np.argmax(spectrum) - 440) <= 10:
                        windows += 1
                if windows >= 3:
                    return windows
            raise AssertionError("bot audio ended before tone verification")
    finally:
        sender.cancel()
        with suppress(asyncio.CancelledError):
            await sender


async def exchange():
    async with local_server() as (url, jwt):
        user, observer = rtc.Room(), rtc.Room()
        listening, watching = Listener(user, audio=True), Listener(observer)
        source = rtc.AudioSource(RATE, 1)
        try:
            await user.connect(url, jwt(USER))
            await observer.connect(url, jwt(OBSERVER), options=rtc.RoomOptions(auto_subscribe=False))
            audio = rtc.LocalAudioTrack.create_audio_track("user-audio", source)
            await user.local_participant.publish_track(
                audio, rtc.TrackPublishOptions(source=rtc.TrackSource.SOURCE_MICROPHONE))
            print(json.dumps({"url": url, "token": jwt(BOT)}), flush=True)
            async with asyncio.timeout(30):
                windows = await check_media(listening, source)
                async def send(record):
                    await user.local_participant.publish_data(
                        json.dumps(record), reliable=True, destination_identities=[BOT])
                await send({"label": "rtvi-ai", "type": "client-ready", "id": "room",
                            "data": {"version": "2.4.0", "about": {"library": "livekit-python"}}})
                ready = await listening.wait_for("bot-ready")
                assert (ready["id"], ready["data"]["version"]) == ("room", "2.4.0")
                capabilities = ready["data"]["capabilities"]
                assert (capabilities["audio_in"], capabilities["audio_out"]) == (True, True), capabilities
                assert (capabilities["video_in"], capabilities["video_out"], capabilities["screen_in"]) == (False, False, False), capabilities
                await send(REQUEST)
                assert await listening.wait_for("livekit-private") == PRIVATE
                assert await listening.wait_for("livekit-broadcast") == BROADCAST
                assert await watching.wait_for("livekit-broadcast") == BROADCAST
                assert not watching.leaked_private, "observer received a directed response"
                await send({"label": "rtvi-ai", "type": "disconnect-bot", "id": "bye"})
                # Keep the local SFU alive until the Rust session actually leaves.
                while BOT in user.remote_participants:
                    await asyncio.sleep(0.02)
                print(json.dumps({"received_440hz_windows": windows, "directed": True, "broadcast": True}), flush=True)
        finally:
            await asyncio.gather(user.disconnect(), observer.disconnect())
            await source.aclose()


async def publisher_tokens():
    async with local_server() as (url, jwt):
        tokens = {identity: jwt(identity) for identity in ("early", "late", "bot")}
        print(json.dumps({"url": url, **tokens}), flush=True)
        await asyncio.to_thread(sys.stdin.buffer.readline)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--publisher-tokens", action="store_true")
    args = parser.parse_args()
    asyncio.run(asyncio.wait_for(publisher_tokens() if args.publisher_tokens else exchange(), 55))
