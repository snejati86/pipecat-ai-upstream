# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause

"""Observe the Hang epoch marker and decoded Opus following a native pipeline interruption."""

import argparse
import asyncio
from contextlib import AsyncExitStack
from importlib.metadata import version

import moq
import numpy as np
from pipecat.clocks.system_clock import SystemClock
from pipecat.processors.frame_processor import FrameProcessorSetup
from pipecat.processors.frameworks.rtvi import models as RTVI
from pipecat.transports.moq.transport import MOQCallbacks, MOQParams, MOQTransportClient
from pipecat.utils.asyncio.task_manager import TaskManager

RATE = 48_000
TRACK = "bot-audio"


async def hang_objects(track):
    async for group in track:
        async with group:
            async for frame in group:
                # Hang legacy objects start with the presentation time as a QUIC
                # varint. An empty *media payload* still has this timestamp header.
                data = frame.payload
                assert data, "missing Hang header"
                size = 1 << (data[0] >> 6)
                assert len(data) >= size, "truncated Hang timestamp"
                stamp = int.from_bytes(data[:size], "big") & ((1 << (8 * size - 2)) - 1)
                yield group.sequence, stamp, data[size:]


def command(peer, name):
    message = RTVI.Message(id=name, type="client-message", data={"t": name})
    peer.publish_transcript(message.model_dump(exclude_none=True))


def has_tone(samples):
    values = samples.astype(float)
    phase = np.arange(len(values)) * (2 * np.pi * 880 / RATE)
    power = np.mean(values ** 2)
    tone_power = 2 * abs(np.mean(values * np.exp(1j * phase))) ** 2
    return power > 300 ** 2 and tone_power > power * 0.55


async def observe_cut(peer, remote, mode):
    async with AsyncExitStack() as stack:
        catalog = await stack.enter_async_context(await remote.subscribe_catalog())
        audio = (await anext(catalog)).audio[TRACK]
        assert (audio.codec, audio.sample_rate, audio.channel_count) == ("opus", RATE, 1)
        raw = await stack.enter_async_context(await remote.subscribe_track(
            TRACK, moq.Subscription(max_age_us=3_000_000)
        ))
        decoded = await stack.enter_async_context(await remote.decode_audio(
            TRACK, audio, moq.AudioDecoderOutput(
                format=moq.AudioSampleFormat.S16, sample_rate=RATE,
                channels=1, max_age_us=3_000_000,
            ),
        ))
        objects = hang_objects(raw)
        stack.push_async_callback(objects.aclose)
        command(peer, mode)
        last_media_group, _, payload = await anext(objects)
        assert payload, "expected speech before interruption"
        # Native output is still pacing the rest of this same frame, so the
        # cut is queued before the final packet's playback deadline.
        command(peer, "cut")
        while True:
            marker_group, _, payload = await anext(objects)
            if not payload:
                break
            last_media_group = marker_group
        assert marker_group > last_media_group, "marker shared a group with preceding audio"
        group, carrier_stamp, carrier = await anext(objects)
        assert group == marker_group + 1 and carrier, "expected a dedicated marker and an Opus carrier"
        heard_tone = False
        async for frame in decoded:
            samples = np.frombuffer(frame.data, dtype="<i2")
            if frame.timestamp_us == carrier_stamp:
                assert len(samples) > 0 and np.max(np.abs(samples.astype(float))) < 100, (
                    "the first packet after the epoch marker was not silence", frame.timestamp_us,
                )
                # A decoder drops Opus pre-skip from the carrier, then stamps
                # later PCM earlier by that many samples to keep it contiguous.
                trim_us = (RATE // 50 - len(samples)) * 1_000_000 // RATE
                break
            heard_tone |= has_tone(samples)
        else:
            raise AssertionError("audio closed before cut silence decoded")
        assert heard_tone, "pre-interruption audio did not contain the native 880 Hz tone"

        if mode == "protected":
            # No new speech was requested. This packet can only be a replay
            # of the protected portion that was still scheduled at the cut.
            window = RATE // 200  # 5 ms, with adjacent windows overlapping by 50%.
            pcm = np.empty(0, dtype="<i2")
            async with asyncio.timeout(3):
                for _ in range(3):
                    _, replay_stamp, replay = await anext(objects)
                    assert replay and replay_stamp > carrier_stamp
                    frame = await anext(decoded)
                    assert frame.timestamp_us == replay_stamp - trim_us, (
                        "decoded PCM does not match the wire replay", frame.timestamp_us, replay_stamp, trim_us,
                    )
                    pcm = np.concatenate((pcm, np.frombuffer(frame.data, dtype="<i2")))
                    if any(has_tone(pcm[i:i + window]) for i in range(0, len(pcm) - window + 1, window // 2)):
                        break
                else:
                    raise AssertionError("protected remainder contained no 880 Hz tone")

        else:
            # The sender has no more application audio to write.
            try:
                extra = await asyncio.wait_for(anext(objects), timeout=0.2)
            except TimeoutError:
                pass
            else:
                raise AssertionError(f"interruptible audio replayed after its carrier: {extra[:2]}")


async def run(url, pin, mode):
    assert version("pipecat-ai") == "1.18.0"
    broadcast = asyncio.get_running_loop().create_future()
    failed = asyncio.get_running_loop().create_future()

    async def noop(*args):
        pass

    class CutPeer(MOQTransportClient):
        async def _forward_peer_audio(self, remote):
            # Observe the broadcast selected by the official discovery path.
            if not broadcast.done():
                broadcast.set_result(remote)

    async def on_error(message, exc, category, fatal):
        if fatal and not failed.done():
            failed.set_exception(RuntimeError(message))

    params = MOQParams(
        client_tls_fingerprints=[pin],
        response_path="pipecat/request", request_path="pipecat/response",
        audio_out_track="user-audio", audio_in_enabled=False, audio_out_enabled=True,
        audio_out_sample_rate=RATE, connection_timeout=15,
    )
    callbacks = MOQCallbacks(
        on_connected=noop, on_disconnected=noop, on_client_connected=noop,
        on_client_disconnected=noop, on_track_subscribed=noop, on_error=on_error,
        on_audio_received=noop, on_message_received=noop,
    )
    peer = CutPeer(params, url, None, callbacks)
    await peer.setup(FrameProcessorSetup(clock=SystemClock(), task_manager=TaskManager(), pipeline_worker=None))
    peer.open_audio_track(RATE)
    peer.connect()

    async def observe():
        await observe_cut(peer, await broadcast, mode)

    probe = asyncio.create_task(observe())
    try:
        async with asyncio.timeout(18):
            done, _ = await asyncio.wait((probe, failed), return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
    finally:
        probe.cancel()
        failed.cancel()
        await asyncio.gather(probe, failed, return_exceptions=True)
        # The official peer notifies the Rust pipeline via session-ending.
        await peer.disconnect()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("url")
    parser.add_argument("pin")
    parser.add_argument("mode", choices=("regular", "protected"))
    args = parser.parse_args()
    asyncio.run(run(args.url, args.pin, args.mode))
