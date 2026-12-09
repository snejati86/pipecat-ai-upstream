# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause
"""Offer aiortc's default codecs and verify the Rust pipeline's live H.264, Opus and JSON."""

import argparse
import asyncio
import fractions
import json
import sys

import numpy as np
from aiortc import MediaStreamTrack, RTCBundlePolicy, RTCConfiguration, RTCPeerConnection
from aiortc import RTCRtpSender, RTCSessionDescription, VideoStreamTrack
from aiortc.sdp import SessionDescription
from av import AudioFrame, AudioResampler, VideoFrame

WIDTH, HEIGHT = 160, 96
COLORS = np.array([[190, 45, 50], [45, 185, 70], [45, 70, 195], [190, 175, 50]], dtype=np.uint8)


SCREEN_COLORS = np.array([[165, 45, 180], [40, 175, 180], [185, 105, 40], [85, 60, 175]], dtype=np.uint8)


class Camera(VideoStreamTrack):
    def __init__(self, width=WIDTH, height=HEIGHT, colors=COLORS, start=None):
        super().__init__()
        self.phase = 0
        self.frames_sent = 0
        self.width, self.height, self.colors = width, height, colors
        self.start = start

    async def recv(self):
        if self.start is not None:
            await self.start.wait()
        pts, time_base = await self.next_timestamp()
        rgb = np.empty((self.height, self.width, 3), dtype=np.uint8)
        for quadrant in range(4):
            x, y = (quadrant % 2) * (self.width // 2), (quadrant // 2) * (self.height // 2)
            rgb[y:y + self.height // 2, x:x + self.width // 2] = self.colors[(quadrant + self.phase) % 4]
        self.frames_sent += 1
        frame = VideoFrame.from_ndarray(rgb, format="rgb24")
        frame.pts, frame.time_base = pts, time_base
        return frame


class Microphone(MediaStreamTrack):
    kind = "audio"

    def __init__(self):
        super().__init__()
        self.offset = 0

    async def recv(self):
        await asyncio.sleep(0.020)
        indices = self.offset + np.arange(960)
        pcm = (12_000 * np.sin(2 * np.pi * 440 * indices / 48_000)).astype("<i2")
        frame = AudioFrame(format="s16", layout="mono", samples=960)
        frame.planes[0].update(pcm.tobytes())
        frame.pts = self.offset
        frame.sample_rate = 48_000
        frame.time_base = fractions.Fraction(1, 48_000)
        self.offset += 960
        return frame


async def video_echo(track, camera):
    checked = []
    for phase in range(3):
        camera.phase = phase
        expected = COLORS[(np.arange(4) + phase) % 4][:, [2, 0, 1]].astype(int)
        while True:
            frame = await track.recv()
            assert (frame.width, frame.height) == (WIDTH, HEIGHT)
            rgb = frame.to_ndarray(format="rgb24")
            centers = [(WIDTH // 4, HEIGHT // 4), (3 * WIDTH // 4, HEIGHT // 4),
                       (WIDTH // 4, 3 * HEIGHT // 4), (3 * WIDTH // 4, 3 * HEIGHT // 4)]
            actual = np.array([rgb[y, x] for x, y in centers]).astype(int)
            if np.max(abs(actual - expected)) <= 36:
                checked.append(frame.pts)
                break
    assert checked[0] < checked[1] < checked[2], checked


async def audio_echo(track):
    resampler = AudioResampler(format="s16", layout="mono", rate=16_000, frame_size=1600)
    windows = 0
    while windows < 3:
        frame = await track.recv()
        assert frame.sample_rate == 48_000
        for mono in resampler.resample(frame):
            samples = mono.to_ndarray().reshape(-1)
            spectrum = abs(np.fft.rfft(samples * np.hanning(len(samples))))
            if samples.std() > 500 and abs(10 * np.argmax(spectrum) - 440) <= 10:
                windows += 1


def audio_or_video(sdp, kind):
    return next(m for m in SessionDescription.parse(sdp).media if m.kind == kind)


def first_codec(media):
    return next(c for c in media.rtp.codecs if c.payloadType == int(media.fmt[0]))


async def session(with_screen, vp8_screen, image_requests, track_status):
    with_screen = with_screen or image_requests or track_status
    offer_screen = with_screen or vp8_screen
    pc = RTCPeerConnection(RTCConfiguration(iceServers=[], bundlePolicy=RTCBundlePolicy.MAX_BUNDLE))
    camera = Camera()
    mic = pc.addTransceiver(Microphone(), direction="sendrecv")
    video = pc.addTransceiver(camera, direction="sendrecv")
    start_screen = asyncio.Event() if track_status else None
    screen = Camera(128, 80, SCREEN_COLORS, start=start_screen)
    screen_video = pc.addTransceiver(screen, direction="sendrecv") if offer_screen else None
    if vp8_screen:
        screen_video.setCodecPreferences([codec for codec in RTCRtpSender.getCapabilities("video").codecs
                                          if codec.mimeType.lower() == "video/vp8"])
    screen_phases = [asyncio.Event() for _ in range(3)]
    channel = pc.createDataChannel("app")
    ready, echoed = asyncio.Event(), asyncio.Event()
    capture_counts = asyncio.Queue()
    status_checks = asyncio.Queue()

    @channel.on("open")
    def opened():
        channel.send(json.dumps({"label": "rtvi-ai", "type": "client-ready", "id": "camera",
                                 "data": {"version": "2.4.0"}}))

    welcome = {}
    probe = {"type": "camera-probe", "nonce": 37}

    @channel.on("message")
    def message(raw):
        record = json.loads(raw)
        if record.get("type") == "bot-ready":
            welcome.update(record)
            ready.set()
        elif record.get("type") in ("first-captures", "all-captures"):
            capture_counts.put_nowait(record)
        elif "track-status-check" in record:
            status_checks.put_nowait(record["track-status-check"])
        elif record.get("source") == "screenVideo" and record.get("phase") in (0, 1, 2):
            screen_phases[record["phase"]].set()
        elif record == {"received": probe}:
            echoed.set()

    async def verify_screen():
        for phase, ack in enumerate(screen_phases):
            screen.phase = phase
            await ack.wait()

    async def verify_requested_captures():
        await ready.wait()
        channel.send(json.dumps({"type": "begin-captures"}))
        first = await capture_counts.get()
        assert first["type"] == "first-captures" and first["camera"] == 1 and first["screen"] >= 2
        screen.phase = 2
        updated = screen.frames_sent + 8
        while screen.frames_sent < updated:
            await asyncio.sleep(0.01)
        channel.send(json.dumps({"type": "capture-new-screen"}))
        last = await capture_counts.get()
        assert last["type"] == "all-captures" and last["camera"] == 1
        assert first["screen"] < last["screen"] <= 42, (first, last)

    async def verify_track_status():
        from pipecat.transports.smallwebrtc.connection import (
            SCREEN_VIDEO_TRANSCEIVER_INDEX, SIGNALLING_TYPE, TrackStatusMessage,
        )

        def send_status(enabled):
            status = TrackStatusMessage(
                type="trackStatus", receiver_index=SCREEN_VIDEO_TRANSCEIVER_INDEX, enabled=enabled,
            )
            channel.send(json.dumps({"type": SIGNALLING_TYPE, "message": status.model_dump()}))

        await ready.wait()
        request = json.dumps({"ask-for-screen": True})
        channel.send(request)
        assert await status_checks.get() == "pending-screen-request"
        send_status(False)
        assert await status_checks.get() == "camera-still-active"
        channel.send(request)
        assert await status_checks.get() == "disabled-request-failed"
        send_status(True)
        channel.send(request)
        start_screen.set()
        assert await status_checks.get() == "enabled-request-completed"

    async def messages():
        await ready.wait()
        assert welcome["id"] == "camera" and welcome["data"]["version"] == "2.4.0"
        capabilities = welcome["data"]["capabilities"]
        assert all(capabilities[key] is True for key in ("video_in", "video_out", "audio_in", "audio_out"))
        if offer_screen:
            assert capabilities["screen_in"] is with_screen, capabilities
        channel.send(json.dumps(probe))
        await echoed.wait()

    try:
        await pc.setLocalDescription(await pc.createOffer())
        sdp = pc.localDescription.sdp
        offered = [m for m in SessionDescription.parse(sdp).media if m.kind == "video"]
        assert len(offered) == (2 if offer_screen else 1) and all(m.direction == "sendrecv" for m in offered)
        active_count = 2 if with_screen else 1
        assert all({"video/vp8", "video/h264"} <= {c.mimeType.lower() for c in m.rtp.codecs}
                   for m in offered[:active_count])
        if vp8_screen:
            assert {codec.mimeType.lower() for codec in offered[1].rtp.codecs} == {"video/vp8"}
        print(json.dumps({"type": "offer", "sdp": sdp}), flush=True)
        reply = json.loads(await asyncio.to_thread(sys.stdin.readline))
        assert reply["type"] == "answer" and reply["pc_id"]
        received = [m for m in SessionDescription.parse(reply["sdp"]).media if m.kind == "video"]
        assert len(received) == len(offered)
        expected_mids = [video.mid] + ([screen_video.mid] if offer_screen else [])
        assert [m.rtp.muxId for m in received] == expected_mids
        assert received[0].direction == "sendrecv"
        if with_screen:
            assert received[1].direction == "recvonly"
        elif vp8_screen:
            rejected = received[1]
            assert (rejected.port, rejected.direction) == (0, "inactive")
            assert rejected.fmt and set(rejected.fmt) <= set(offered[1].fmt)
            assert all(codec.mimeType.lower() == "video/vp8" for codec in rejected.rtp.codecs)
        for offer_m, answer_m in zip(offered[:active_count], received[:active_count]):
            selected = first_codec(answer_m)
            assert (selected.mimeType.lower(), selected.clockRate) == ("video/h264", 90_000)
            assert 96 <= selected.payloadType <= 127
            assert str(selected.parameters["packetization-mode"]) == "1"
            assert any(c.payloadType == selected.payloadType and c.mimeType.lower() == "video/h264"
                       and str(c.parameters.get("packetization-mode")) == "1" for c in offer_m.rtp.codecs)
        assert first_codec(audio_or_video(reply["sdp"], "audio")).mimeType.lower() == "audio/opus"
        await pc.setRemoteDescription(RTCSessionDescription(sdp=reply["sdp"], type="answer"))
        async with asyncio.timeout(15):
            checks = [video_echo(video.receiver.track, camera), audio_echo(mic.receiver.track), messages()]
            if image_requests:
                checks.append(verify_requested_captures())
            elif track_status:
                checks.append(verify_track_status())
            elif with_screen:
                checks.append(verify_screen())
            await asyncio.gather(*checks)
        print(f"H264 PT {selected.payloadType}: camera, Opus, RTVI and JSON passed (screen={with_screen})",
              file=sys.stderr)
    finally:
        if channel.readyState == "open":
            channel.send(json.dumps({"label": "rtvi-ai", "type": "disconnect-bot", "id": "done"}))
            await asyncio.sleep(0.1)
        await pc.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    screens = parser.add_mutually_exclusive_group()
    screens.add_argument("--screen", action="store_true")
    screens.add_argument("--vp8-screen", action="store_true")
    screens.add_argument("--image-requests", action="store_true")
    screens.add_argument("--track-status", action="store_true")
    args = parser.parse_args()
    asyncio.run(asyncio.wait_for(
        session(args.screen, args.vp8_screen, args.image_requests, args.track_status), 35,
    ))
