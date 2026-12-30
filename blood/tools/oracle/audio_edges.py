"""Record upstream's results for the edge and randomized cases in pipecat/audio/edge_tests.blood.

Run with a Python that has upstream Pipecat and soundfile installed, from any directory:

    python tools/oracle/audio_edges.py
"""

import asyncio
import io
import math
import struct
import tempfile
from pathlib import Path
from unittest.mock import patch

import numpy as np
import soundfile as sf
from audio import OUT, Lcg, ScriptedVad, digest, noise, text

from pipecat.audio import utils
from pipecat.audio.dtmf.types import KeypadEntry
from pipecat.audio.dtmf.utils import load_dtmf_audio
from pipecat.audio.mixers.soundfile_mixer import SoundfileMixer
from pipecat.audio.resamplers.sinc_resampler import SincAudioResampler
from pipecat.audio.resamplers.sinc_stream_resampler import SincStreamAudioResampler
from pipecat.audio.speech_segment_buffer import SpeechSegmentBuffer
from pipecat.audio.turn.smart_turn import http_smart_turn
from pipecat.audio.turn.smart_turn.base_smart_turn import BaseSmartTurn, SmartTurnParams
from pipecat.audio.turn.smart_turn.http_smart_turn import HttpSmartTurnAnalyzer
from pipecat.audio.vad.vad_analyzer import VADAnalyzer, VADParams, VADState
from pipecat.audio.vad.vad_controller import VADController
from pipecat.audio.volume import AudioVolumeTracker
from pipecat.frames.frames import (
    InputAudioRawFrame,
    MixerEnableFrame,
    MixerUpdateSettingsFrame,
    VADParamsUpdateFrame,
)
from pipecat.processors.frame_processor import FrameProcessorSetup
from pipecat.utils.asyncio.task_manager import TaskManager


def loudness():
    """Rate, length and amplitude of two joined stretches, and the volume or `error`."""
    g = Lcg(31)
    lines = []
    # Rates outside 16..2822400 raise too, but some corrupt the heap of the `loudness` package.
    rates = [100, 1000, 7350, 11025, 11999, 12000, 32000, 88200, 96000, 2822400]
    for rate in rates:
        for case in range(4 if rate < 200000 else 1):
            need = -(-rate * 4 // 10)
            n = [need, need + g.next(rate + 1), need, max(need, 1) - 1][case]
            m = [0, g.next(rate + 1), rate // 10, 0][case]
            loud, quiet = 1 + g.next(32767), 1 + g.next(300)
            audio = noise(rate + case, n, loud) + noise(rate + case + 1, m, quiet)
            try:
                volume = repr(float(utils.calculate_audio_volume(audio, rate)))
            except ValueError:
                volume = "error"
            lines.append(f"{rate} {case} {n} {loud} {m} {quiet} {volume}")
    text("edge_loudness.txt", lines)


def tracker():
    g = Lcg(32)
    lines = []
    t = AudioVolumeTracker()
    rate = 8000
    for i in range(300):
        if g.next(40) == 0:
            rate = [8000, 11025, 16000, 24000][g.next(4)]
        n, amp = g.next(1200), g.next(20000)
        t.update(noise(i, n, amp), rate)
        lines.append(f"{rate} {n} {amp} {float(t.volume)!r}")
    text("edge_tracker.txt", lines)


def onsets():
    g = Lcg(33)
    lines = []
    for i in range(200):
        rate = [100, 8000, 11025, 16000, 24000, 44100][g.next(6)]
        channels = 1 + g.next(3)
        frame, hop = [1, 5, 10, 12.5, 25][g.next(5)], [0.5, 1, 2.5, 7][g.next(4)]
        threshold, voiced = [-60, -40, -30, -20][g.next(4)], [1, 10, 30, 50][g.next(4)]
        audio = b""
        for _ in range(g.next(5)):
            n, amp = g.next(2500), [5, 60, 400, 3000, 20000][g.next(5)]
            audio += noise(g.next(1000), n, amp)
        audio += bytes(g.next(2))
        at = utils.detect_speech_onset(
            audio,
            rate,
            channels,
            frame_ms=frame,
            hop_ms=hop,
            threshold_db=threshold,
            min_voiced_ms=voiced,
        )
        lines.append(str(at))
    text("edge_onsets.txt", lines)


def pcm_utils():
    g = Lcg(34)
    lines = []
    for i in range(60):
        a, b = noise(i, g.next(200), 32767), noise(i + 500, g.next(200), 32767)
        channels = 1 + g.next(8)
        factor = [0, -1, -0.73, 1e-3, 0.1, 1 / 3, 1, 1e9, 12.34][g.next(9)]
        out = utils.mix_audio(a, b) + utils.scale_audio(a, factor)
        out += utils.interleave_stereo_audio(a, b) + utils.mix_channels(a, channels)
        out += utils.repeat_channels(b, channels) + utils.pcm_to_wav(a, 8000 + i, channels)
        lines.append(digest(out))
    text("edge_pcm.txt", lines)


async def resampling():
    """Pairs of rates, a stream cut at random with flushes and resets, then a clip."""
    g = Lcg(35)
    out, lines = b"", []
    pairs = [(8000, 48000), (48000, 8000), (22050, 16000), (44100, 48000), (11025, 8000)]
    pairs += [(16000, 22050), (32000, 24000), (16000, 8000), (3, 2), (1, 7), (48000, 11025)]
    for a, b in pairs:
        s = SincStreamAudioResampler()
        sizes = []
        for i in range(24):
            kind = g.next(10)
            if kind == 0:
                got = await s.flush()
            elif kind == 1:
                await s.reset()
                got = b""
            else:
                got = await s.resample(noise(a + i, g.next(90), 32767), a, b)
            sizes.append(str(len(got)))
            out += got
        clip = await SincAudioResampler().resample(noise(b, g.next(400), 32767), a, b)
        out += clip
        lines.append(f"{a} {b} {len(clip)} " + " ".join(sizes))
    (OUT / "edge_resample.pcm").write_bytes(out)
    for a, b in [(0, 8000), (8000, 0), (48000, 47999), (1, 48000), (48000, 1), (36696, 1)]:
        try:
            await SincAudioResampler().resample(bytes(2), a, b)
            raise AssertionError("expected a refusal")
        except ValueError:
            pass
    await SincAudioResampler().resample(bytes(2), 36695, 1)
    text("edge_resample.txt", lines)


async def dtmf():
    """The whole tone of two keys at 8 kHz, and of others at the rates telephony and TTS use."""
    out = b""
    for key, rate in (("7", 8000), ("#", 8000), ("*", 24000), ("0", 48000), ("3", 44100)):
        out += (await load_dtmf_audio(KeypadEntry(key), sample_rate=rate))[: rate * 6 // 10 + 200]
    (OUT / "edge_dtmf.pcm").write_bytes(out)


def wav(tag=1, channels=1, rate=16000, bits=16, size=None, align=None, extra=b"", before=b""):
    """A WAV file of 12 data bytes with the given header fields; mirrored in the Blood test."""
    data = bytes(range(1, 13))
    align = channels * bits // 8 if align is None else align
    fmt = struct.pack("<HHIIHH", tag, channels, rate, 0, align, bits) + extra
    body = b"WAVE" + before + b"fmt " + struct.pack("<I", len(fmt)) + fmt
    body += b"data" + struct.pack("<I", len(data) if size is None else size) + data
    return b"RIFF" + struct.pack("<I", len(body)) + body


def wav_files():
    guid = struct.pack("<HHIH", 22, 16, 4, 1) + bytes.fromhex("000000001000800000aa00389b71")
    cases = {
        "plain": wav(),
        "odd chunk": wav(before=b"LIST\3\0\0\0abc\0"),
        "endless": wav(size=0xFFFFFFFF),
        "empty": wav(size=0),
        "extensible": wav(tag=0xFFFE, extra=guid),
        "cb size": wav(extra=b"\0\0"),
        "stereo": wav(channels=2, size=11),
        "align 0": wav(align=0),
        "align 4": wav(align=4),
        "24 align 0": wav(bits=24, align=0),
        "stereo align 2": wav(channels=2, align=2),
        "no channels": wav(channels=0),
        "no rate": wav(rate=0),
    }
    lines = []
    for name, data in cases.items():
        try:
            audio, rate = sf.read(io.BytesIO(data), dtype="int16")
            shape = 1 if audio.ndim == 1 else audio.shape[1]
            lines.append(f"{name}: {rate} {shape} {audio.tobytes().hex()}")
        except sf.LibsndfileError:
            lines.append(f"{name}: error")
    text("edge_wav.txt", lines)


async def mixing():
    g = Lcg(36)
    out = b""
    with tempfile.TemporaryDirectory() as tmp:
        for name, seed, n, channels in (("a", 1, 900, 1), ("b", 2, 1100, 2)):
            data = utils.pcm_to_wav(noise(seed, n, 32767), 16000, channels)
            (Path(tmp) / name).write_bytes(data)
        m = SoundfileMixer(
            sound_files={k: str(Path(tmp) / k) for k in "ab"}, default_sound="b", volume=0.7
        )
        await m.start(16000)
        for i in range(200):
            kind = g.next(12)
            settings = {
                0: {"sound": ["a", "b", "c"][g.next(3)]},
                1: {"volume": [0, 1, 0.25, "0.5", 3][g.next(5)]},
                2: {"loop": [True, False, 1, 0, None][g.next(5)]},
                3: {"loop": True, "sound": "a"},
                4: {"other": 1},
            }.get(kind)
            if settings:
                await m.process_frame(MixerUpdateSettingsFrame(settings=settings))
            if kind == 5:
                await m.process_frame(MixerEnableFrame(enable=g.next(3) != 0))
            out += await m.mix(noise(i, g.next(400), 32767))
    text("edge_mixer.txt", [digest(out)])


async def vad():
    """The state after each chunk, over odd-sized chunks and changes of rate and parameters."""
    lines = []
    for case in range(6):
        g = Lcg(40 + case)
        a: VADAnalyzer = ScriptedVad(sample_rate=[None, 0, 8000][case % 3])
        a.set_sample_rate(16000)
        states = ""
        loud = False
        for i in range(300):
            if g.next(50) == 0:
                a.set_params(
                    VADParams(
                        confidence=[0.05, 0.7, 0.9, 0.95][g.next(4)],
                        start_secs=g.next(8) / 20,
                        stop_secs=g.next(12) / 20,
                        min_volume=[0.0, 0.6, 0.9][g.next(3)],
                    )
                )
            if g.next(90) == 0:
                a.set_sample_rate([8000, 16000][g.next(2)])
            if g.next(25) == 0:
                loud = not loud
            chunk = noise(i, g.next(900), 15000 if loud else 80) + bytes(g.next(2))
            states += str((await a.analyze_audio(chunk)).value)
        lines.append(f"{states} {a._prev_volume!r}")
        await a.cleanup()
    text("edge_vad.txt", lines)


class VirtualLoop(asyncio.SelectorEventLoop):
    """An event loop whose clock jumps to the next timer instead of waiting."""

    now = 0.0

    def __init__(self):
        super().__init__()
        select = self._selector.select

        def jump(timeout=None):
            if timeout:
                self.now += timeout
            return select(0)

        self._selector.select = jump

    def time(self):
        return self.now


class TracedVad(ScriptedVad):
    """Returns the states it is given."""

    answer = VADState.QUIET

    async def analyze_audio(self, buffer):
        return self.answer


async def controller():
    """Events and their times for one random session, with stalls in the audio."""
    loop = asyncio.get_running_loop()
    g = Lcg(50)
    lines = []
    manager = TaskManager()
    with patch("pipecat.audio.vad.vad_controller.time") as clock:
        clock.monotonic = loop.time
        # Unix time is far from zero, so the first speech activity is always due.
        clock.time = lambda: 1e6 + loop.time()
        c = VADController(TracedVad())

        def record(event):
            async def handler(_controller, *args, **kwargs):
                lines.append(f"{event} {round(loop.time() * 1e6)}")

            return handler

        for event, short in (
            ("on_speech_started", "started"),
            ("on_speech_stopped", "stopped"),
            ("on_speech_activity", "activity"),
            ("on_broadcast_frame", "params"),
        ):
            c.add_event_handler(event, record(short))
        await c.setup(
            FrameProcessorSetup(
                clock=None,
                task_manager=manager,
                pipeline_worker=None,
                observer=None,
                audio_in_sample_rate=16000,
                audio_out_sample_rate=24000,
            )
        )
        await c.start()
        for i in range(500):
            gap = 1137 * (1 + g.next(50)) if g.next(20) else 1137 * (600 + g.next(2000))
            # Aim at the exact microsecond, so that errors do not add up.
            target = round(loop.time() * 1e6) + gap
            await asyncio.sleep(target / 1e6 - loop.time())
            if g.next(6) == 0:
                c._vad_analyzer.answer = VADState(1 + g.next(4))
            if g.next(60) == 0:
                await c.process_frame(VADParamsUpdateFrame(params=VADParams()))
            await c.process_frame(InputAudioRawFrame(audio=b"", sample_rate=16000, num_channels=1))
        await c.stop()
        await asyncio.sleep(5)
        await c.cleanup()
    text("edge_controller.txt", lines)


class CountingTurn(BaseSmartTurn):
    asked = b""

    def _predict_endpoint(self, audio_array):
        self.asked = (audio_array * 32768).astype(np.int16).tobytes()
        return {"prediction": 0, "probability": 0.5}


async def turns():
    """Random sessions, some analyzing before speech, before a rate is set, or with no limit."""
    lines = []
    for case in range(8):
        g = Lcg(60 + case)
        t = CountingTurn(
            sample_rate=[None, 0, 8000][case % 3],
            params=SmartTurnParams(
                stop_secs=[0.3, 0.4, 3][g.next(3)],
                pre_speech_ms=[0, 90, 500][g.next(3)],
                max_duration_secs=[0, 0.25, 1, 8][case % 4],
            ),
        )
        clock = 1000.0
        speech = False
        trace = ""
        with patch(
            "pipecat.audio.turn.smart_turn.base_smart_turn.time.monotonic", lambda: clock
        ):
            for i in range(250):
                if i == 4:
                    t.set_sample_rate(16000)
                clock += (1137 * (10 + g.next(20))) / 1e6
                if i > 4 and g.next(15) == 0:
                    speech = not speech
                state = t.append_audio(noise(i, g.next(500), 3000), speech)
                trace += str(state.value)
                if g.next(30) == 0:
                    t.update_vad_start_secs(g.next(10) / 20)
                if g.next(60) == 0:
                    t.clear()
                if i == 2 or g.next(20) == 0:
                    t.asked = b""
                    await t.analyze_end_of_turn()
                    trace += f"[{digest(t.asked)[:8]}]"
        lines.append(trace)
        await t.cleanup()
    text("edge_turns.txt", lines)


async def service():
    """What HttpSmartTurnAnalyzer makes of an answer, or of none within `stop_secs`.

    As shipped it looks for an event loop on the model's thread, finds none, and calls every turn
    incomplete without sending a request. Give it the loop, to record what it means to do.
    """
    import aiohttp
    from aiohttp import web

    good = '{"prediction": 1, "probability": 0.9}'
    cases = [(200, good), (201, good), (400, good), (500, good), (503, good), (200, "oops")]
    cases += [
        (200, '{"prediction": true, "probability": 1}'),
        (200, '{"prediction": 1.0, "probability": 0.25}'),
        (200, '{"prediction": "1", "probability": 0.9}'),
        (200, '{"prediction": 2, "probability": 0.9}'),
        (200, '{"prediction": 0, "probability": 0.2}'),
        (0, ""),
    ]

    async def answer(request):
        status, body = cases[int(request.query["case"])]
        await request.read()
        if not status:
            await asyncio.sleep(1)
        return web.Response(status=status or 200, text=body, content_type="application/json")

    app = web.Application()
    app.router.add_post("/", answer)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", 0).start()
    port = runner.addresses[0][1]
    loop = asyncio.get_running_loop()
    lines = []
    async with aiohttp.ClientSession() as session:
        for index, (status, body) in enumerate(cases):
            a = HttpSmartTurnAnalyzer(
                url=f"http://127.0.0.1:{port}/?case={index}",
                aiohttp_session=session,
                params=SmartTurnParams(stop_secs=0.3),
            )
            a.set_sample_rate(16000)
            a.append_audio(bytes(640), True)
            with patch.object(http_smart_turn, "asyncio", wraps=asyncio) as patched:
                patched.get_running_loop = lambda: loop
                state, metrics = await a.analyze_end_of_turn()
            assert metrics
            lines.append(f"{status} {state.value} {metrics.probability} {body}")
            await a.cleanup()
    await runner.cleanup()
    text("edge_service.txt", lines)


def segments():
    g = Lcg(70)
    out, lines = b"", []
    for case in range(20):
        limit = [None, 0, 0.01, 0.5][g.next(4)]
        b = SpeechSegmentBuffer(pre_speech_secs=[0, 0.033, 1][g.next(3)], max_secs=limit)
        for i in range(60):
            if g.next(20) == 0 or i == 3:
                b.set_sample_rate([8000, 11025][g.next(2)])
            b.append(noise(i, g.next(300), 9000) + bytes(g.next(2)))
            if g.next(8) == 0:
                b.start()
            if g.next(12) == 0:
                segment = b.stop()
                lines.append(f"{len(segment)}")
                out += segment
    text("edge_segments.txt", [" ".join(lines), digest(out)])


async def main():
    loudness()
    tracker()
    onsets()
    pcm_utils()
    await resampling()
    await dtmf()
    wav_files()
    await mixing()
    await vad()
    await turns()
    await service()
    segments()


if __name__ == "__main__":
    asyncio.run(main())
    loop = VirtualLoop()
    loop.run_until_complete(controller())
    loop.close()
