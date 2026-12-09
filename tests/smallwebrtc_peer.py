# Copyright (c) 2024-2026, Daily
# SPDX-License-Identifier: BSD-2-Clause
"""Offer an audio track and data channel to the Rust SmallWebRTC integration test."""

import argparse
import asyncio
import fractions
import json
import math
import sys
from array import array
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from aiortc import (
    MediaStreamTrack,
    RTCConfiguration,
    RTCPeerConnection,
    RTCRtpSender,
    RTCSessionDescription,
)
from aiortc.sdp import SessionDescription, candidate_to_sdp
from av import AudioFrame, AudioResampler


class Tone(MediaStreamTrack):
    kind = "audio"

    def __init__(self):
        super().__init__()
        self.pts = 0
        self.frequency = 440

    async def recv(self):
        await asyncio.sleep(0.020)
        rate = 48_000
        frame = AudioFrame(format="s16", layout="mono", samples=rate // 50)
        pcm = array("h", (
            round(12_000 * math.sin(math.tau * self.frequency * i / rate))
            for i in range(self.pts, self.pts + frame.samples)
        ))
        frame.planes[0].update(pcm.tobytes())
        frame.sample_rate = rate
        frame.pts = self.pts
        frame.time_base = fractions.Fraction(1, rate)
        self.pts += frame.samples
        return frame


def http_json(method, url, data):
    request = Request(
        url, data=json.dumps(data).encode(), method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urlopen(request, timeout=8) as response:
            return json.load(response)
    except HTTPError as err:
        err.add_note(err.read().decode(errors="replace"))
        raise


async def negotiate(offer, candidates, url, pc_id=None, restart=False):
    request = {"type": "offer", "sdp": str(offer)}
    if url is None:
        print(json.dumps(request), flush=True)
        answer = json.loads(await asyncio.to_thread(sys.stdin.readline))
        print(json.dumps({"pc_id": answer["pc_id"], "candidates": candidates}), flush=True)
        return answer

    request["requestData"] = {"caller": "aiortc"}
    if pc_id is not None:
        request["pc_id"] = pc_id
        request["restart_pc"] = restart
    answer = await asyncio.to_thread(http_json, "POST", url, request)
    if pc_id is None:
        try:
            await asyncio.to_thread(http_json, "POST", url, request)
        except HTTPError as err:
            assert err.code == 503
        else:
            raise AssertionError("the router accepted a second offer at capacity")
    patch = {"pc_id": answer["pc_id"], "candidates": candidates}
    result = await asyncio.to_thread(http_json, "PATCH", url, patch)
    assert result == {"status": "success"}
    return answer


async def verify_echo(track, codec_rate, frequency):
    # Convert aiortc's decoded stereo Opus or mono PCMU to 100 ms mono windows.
    rate = 16_000
    size = rate // 10
    resampler = AudioResampler(format="s16", layout="mono", rate=rate, frame_size=size)
    cosine = [math.cos(math.tau * frequency * i / rate) for i in range(size)]
    sine = [math.sin(math.tau * frequency * i / rate) for i in range(size)]
    matches = 0
    async with asyncio.timeout(6):
        while matches < 3:
            frame = await track.recv()
            assert frame.sample_rate == codec_rate, (frame.sample_rate, codec_rate)
            for mono in resampler.resample(frame):
                assert mono.samples == size
                samples = array("h", bytes(mono.planes[0])[:size * 2])
                energy = sum(sample * sample for sample in samples)
                real = sum(a * b for a, b in zip(samples, cosine))
                imaginary = sum(a * b for a, b in zip(samples, sine))
                tone_energy = 2 * (real * real + imaginary * imaginary) / size
                if energy > 500**2 * size and tone_energy > 0.65 * energy:
                    matches += 1


class Peer:
    def __init__(self, pcmu_only, typed_rtvi):
        self.pcmu_only = pcmu_only
        self.typed_rtvi = typed_rtvi
        self.tone = Tone()
        self.pc = RTCPeerConnection(RTCConfiguration(iceServers=[]))
        self.transceiver = self.pc.addTransceiver(self.tone, direction="sendrecv")
        if pcmu_only:
            codecs = RTCRtpSender.getCapabilities("audio").codecs
            pcmu = next(c for c in codecs if c.mimeType.lower() == "audio/pcmu")
            self.transceiver.setCodecPreferences([pcmu])
        self.channel = self.pc.createDataChannel("app")
        self.ready = asyncio.get_running_loop().create_future()
        self.messages = asyncio.Queue()

        @self.channel.on("open")
        def opened():
            self.channel.send("ping")
            self.channel.send(json.dumps({
                "label": "rtvi-ai", "type": "client-ready", "id": "ready",
                "data": {"version": "2.4.0"},
            }))

        @self.channel.on("message")
        def received(message):
            value = json.loads(message)
            if value.get("type") == "bot-ready" and not self.ready.done():
                self.ready.set_result(value)
            elif "received" in value:
                self.messages.put_nowait(value)

    async def offer(self, url, pc_id=None, restart=False):
        pc = self.pc
        await pc.setLocalDescription(await pc.createOffer())
        offer = SessionDescription.parse(pc.localDescription.sdp)
        candidates = []
        for index, media in enumerate(offer.media):
            for candidate in media.ice_candidates:
                candidates.append({
                    "candidate": "candidate:" + candidate_to_sdp(candidate),
                    "sdp_mid": media.rtp.muxId,
                    "sdp_mline_index": index,
                })
            media.ice_candidates.clear()
            media.ice_candidates_complete = False
        reply = await negotiate(offer, candidates, url, pc_id, restart)
        assert reply["type"] == "answer" and reply["pc_id"]
        audio = next(m for m in SessionDescription.parse(reply["sdp"]).media if m.kind == "audio")
        preferred = next(c for c in audio.rtp.codecs if c.payloadType == int(audio.fmt[0]))
        expected = ("audio/pcmu", 8000) if self.pcmu_only else ("audio/opus", 48_000)
        assert (preferred.mimeType.lower(), preferred.clockRate) == expected, preferred
        if self.pcmu_only:
            assert audio.fmt == [0], audio.fmt
        else:
            assert preferred.channels == 2
        await pc.setRemoteDescription(
            RTCSessionDescription(sdp=reply["sdp"], type="answer")
        )
        self.codec_rate = preferred.clockRate
        return reply["pc_id"]

    async def exercise(self, phase, frequency):
        welcome = await asyncio.wait_for(self.ready, 8)
        assert welcome["id"] == "ready" and welcome["data"]["version"] == "2.4.0"
        request = {"type": "hello", "phase": phase, "value": 42}
        self.channel.send(json.dumps(request))
        assert await asyncio.wait_for(self.messages.get(), 8) == {"received": request}
        ui = {"label": "rtvi-ai", "type": "ui-event", "id": f"ui-{phase}",
              "data": {"event": "click", "payload": {"phase": phase}}}
        self.channel.send(json.dumps(ui))
        expected = {"id": ui["id"], **ui["data"]} if self.typed_rtvi else ui
        assert await asyncio.wait_for(self.messages.get(), 8) == {"received": expected}
        self.tone.frequency = frequency
        await verify_echo(self.transceiver.receiver.track, self.codec_rate, frequency)

    async def disconnect(self):
        if self.channel.readyState == "open":
            self.channel.send(json.dumps({
                "label": "rtvi-ai", "type": "disconnect-bot", "id": "bye",
            }))
            await asyncio.sleep(0.1)
        await self.pc.close()


async def session(url, pcmu_only, renegotiate, typed_rtvi):
    peer = Peer(pcmu_only, typed_rtvi)
    replacement = None
    try:
        original = await peer.offer(url)
        await peer.exercise("initial", 440)
        if not renegotiate:
            if url:
                print(original, flush=True)
            return

        # A rejected update must leave the original transport available for a valid reoffer.
        lines = peer.pc.localDescription.sdp.splitlines()
        assert any(line.startswith("a=ice-ufrag:") for line in lines)
        incomplete = "\r\n".join(line for line in lines if not line.startswith("a=ice-ufrag:")) + "\r\n"
        invalid = {"type": "offer", "sdp": incomplete, "pc_id": original, "restart_pc": False}
        try:
            await asyncio.to_thread(http_json, "POST", url, invalid)
        except HTTPError as err:
            assert err.code == 400
        else:
            raise AssertionError("server accepted a reoffer without ICE credentials")
        same = await peer.offer(url, pc_id=original)
        assert same == original
        await peer.exercise("reoffer", 550)
        # The replacement uses a different RTP codec and clock than the original peer.
        replacement = Peer(not pcmu_only, typed_rtvi)
        new = await replacement.offer(url, pc_id=same, restart=True)
        assert new != original
        await peer.pc.close()
        await replacement.exercise("restart", 660)
        try:
            await asyncio.to_thread(http_json, "PATCH", url, {"pc_id": original, "candidates": []})
        except HTTPError as err:
            assert err.code == 404
        else:
            raise AssertionError("retired peer ID accepted an ICE candidate patch")
        print(json.dumps({"initial": original, "reoffer": same, "restart": new}), flush=True)
    finally:
        if replacement is not None:
            await replacement.disconnect()
            await peer.pc.close()
        else:
            await peer.disconnect()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("url", nargs="?")
    parser.add_argument("--pcmu-only", action="store_true")
    parser.add_argument("--renegotiate", action="store_true")
    parser.add_argument("--typed-rtvi", action="store_true")
    args = parser.parse_args()
    if args.renegotiate and not args.url:
        parser.error("--renegotiate requires an HTTP endpoint")
    asyncio.run(asyncio.wait_for(session(args.url, args.pcmu_only, args.renegotiate, args.typed_rtvi), 40))
