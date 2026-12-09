# Copyright (c) 2026, Daily
# SPDX-License-Identifier: BSD-2-Clause

"""Interrupt a long native PCM frame while Hang is still sending its Opus packets."""

import argparse
import asyncio
from contextlib import AsyncExitStack
from importlib.metadata import version

import moq
import numpy as np
from pipecat.clocks.system_clock import SystemClock
from pipecat.processors.frame_processor import FrameProcessorSetup
from pipecat.transports.moq.transport import MOQCallbacks, MOQParams, MOQTransportClient
from pipecat.utils.asyncio.task_manager import TaskManager

from upstream_moq_cut_peer import RATE, TRACK, command, hang_objects


def tone(samples):
    values = samples.astype(float)
    power = np.mean(values ** 2)
    if len(values) < RATE // 100 or power < 300 ** 2:
        return None
    angles = 2j * np.pi * np.arange(len(values)) / RATE
    for frequency in (440, 1320, 880):
        if 2 * abs(np.mean(values * np.exp(angles * frequency))) ** 2 > 0.55 * power:
            return frequency
    return None


async def observe(peer, remote, mode):
    async with AsyncExitStack() as stack:
        catalog = await stack.enter_async_context(await remote.subscribe_catalog())
        audio = (await anext(catalog)).audio[TRACK]
        assert (audio.codec, audio.sample_rate, audio.channel_count) == ("opus", RATE, 1)
        raw = await stack.enter_async_context(await remote.subscribe_track(
            TRACK, moq.Subscription(max_age_us=5_000_000)
        ))
        decoded = await stack.enter_async_context(await remote.decode_audio(
            TRACK, audio, moq.AudioDecoderOutput(
                format=moq.AudioSampleFormat.S16, sample_rate=RATE, channels=1, max_age_us=5_000_000,
            ),
        ))
        objects = hang_objects(raw)
        stack.push_async_callback(objects.aclose)
        command(peer, mode)

        packets = 0
        last_group = None
        async for group, _, payload in objects:
            if not payload:
                break
            last_group = group
            packets += 1
            if packets == 3:
                command(peer, "cut")
            assert packets < 45, f"{packets}/100 foreground packets arrived before the cut"
        else:
            raise AssertionError("audio closed before the cut marker")
        assert packets >= 3 and group > last_group
        carrier_group, carrier_pts, carrier = await anext(objects)
        assert carrier_group == group + 1 and carrier, "missing post-marker Opus carrier"

        # Raw and decoded subscriptions use the same Hang PTS. Correlate the
        # silent carrier to the raw marker before measuring foreground or fresh PCM.
        prefix = 0
        async for frame in decoded:
            samples = np.frombuffer(frame.data, dtype="<i2")
            if frame.timestamp_us == carrier_pts:
                assert samples.size and np.max(np.abs(samples.astype(float))) < 100, (
                    "non-silent carrier", carrier_pts
                )
                break
            if tone(samples) == 440:
                prefix += len(samples)
        else:
            raise AssertionError(f"missing decoded carrier at {carrier_pts}")
        assert prefix >= RATE // 100, "missing genuine 440 Hz foreground before the marker"

        totals = {440: 0, 1320: 0, 880: 0}
        async for frame in decoded:
            samples = np.frombuffer(frame.data, dtype="<i2")
            frequency = tone(samples)
            if frequency is None:
                continue
            if frequency == 440:
                assert not totals[1320] and not totals[880], "foreground prefix arrived out of order"
            elif frequency == 1320:
                assert mode == "protected", "ordinary foreground's stale ending survived the cut"
                assert not totals[880], "protected ending arrived after the fresh audio"
            totals[frequency] += len(samples)
            if totals[880] >= 18 * RATE // 50:
                break
        else:
            raise AssertionError("new 880 Hz speech did not complete")

        if mode == "regular":
            # A small fraction of a packet may bleed across analysis windows.
            assert totals[440] <= RATE // 50 and totals[1320] == 0, totals
        else:
            # Every packet counted before the marker accounts for at most 20 ms
            # of the nominal 1.5 s prefix. Allow for the codec's transition windows.
            expected_prefix = 3 * RATE // 2 - packets * RATE // 50
            assert totals[440] >= expected_prefix - RATE // 8, (packets, totals)
            assert totals[1320] >= 2 * RATE // 5, (packets, totals)
        print(f"{mode}: marker after {packets}/100 packets, decoded samples {totals}", flush=True)


async def run(url, pin, mode):
    assert version("pipecat-ai") == "1.18.0"
    loop = asyncio.get_running_loop()
    remote = loop.create_future()

    class Peer(MOQTransportClient):
        async def _forward_peer_audio(self, remote_broadcast):
            if not remote.done():
                remote.set_result(remote_broadcast)

    async def noop(*_):
        pass

    async def on_error(message, exc, category, fatal):
        if fatal and not remote.done():
            remote.set_exception(RuntimeError(message))

    config = MOQParams(
        client_tls_fingerprints=[pin], response_path="pipecat/request", request_path="pipecat/response",
        audio_out_track="user-audio", audio_in_enabled=False, audio_out_enabled=True,
        audio_out_sample_rate=RATE, connection_timeout=15,
    )
    peer = Peer(config, url, None, MOQCallbacks(
        on_connected=noop, on_disconnected=noop, on_client_connected=noop,
        on_client_disconnected=noop, on_track_subscribed=noop, on_error=on_error,
        on_audio_received=noop, on_message_received=noop,
    ))
    await peer.setup(FrameProcessorSetup(clock=SystemClock(), task_manager=TaskManager(), pipeline_worker=None))
    peer.open_audio_track(RATE)
    peer.connect()
    try:
        async with asyncio.timeout(18):
            await observe(peer, await remote, mode)
    finally:
        await peer.disconnect()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("url")
    parser.add_argument("pin")
    parser.add_argument("mode", choices=("regular", "protected"))
    args = parser.parse_args()
    asyncio.run(run(args.url, args.pin, args.mode))
