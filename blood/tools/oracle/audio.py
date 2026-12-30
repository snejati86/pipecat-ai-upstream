"""Record what upstream's audio code returns, as expected values for pipecat/audio/*_tests.blood.

Run with a Python that has upstream Pipecat and soundfile installed, from any directory:

    python tools/oracle/audio.py

Inputs come from `noise`, which pipecat/audio/testing.blood generates identically.
"""

import asyncio
import hashlib
import io
import wave
from pathlib import Path
from unittest.mock import patch

import numpy as np
import soundfile as sf

from pipecat.audio import utils
from pipecat.audio.dtmf.types import KeypadEntry
from pipecat.audio.dtmf.utils import load_dtmf_audio
from pipecat.audio.mixers.soundfile_mixer import SoundfileMixer
from pipecat.audio.resamplers.sinc_resampler import SincAudioResampler
from pipecat.audio.resamplers.sinc_stream_resampler import SincStreamAudioResampler
from pipecat.audio.turn.base_turn_analyzer import EndOfTurnState
from pipecat.audio.turn.smart_turn.base_smart_turn import BaseSmartTurn, SmartTurnParams
from pipecat.audio.vad.vad_analyzer import VADAnalyzer, VADParams
from pipecat.frames.frames import MixerUpdateSettingsFrame

OUT = Path(__file__).resolve().parents[2] / "testdata" / "audio"


class Lcg:
    """The generator the Blood tests use."""

    def __init__(self, seed: int):
        self.s = seed

    def next(self, n: int) -> int:
        self.s = (self.s * 1103515245 + 12345) & 0x7FFFFFFF
        return (self.s >> 8) % n


def noise(seed: int, n: int, amp: int) -> bytes:
    g = Lcg(seed)
    return np.array([g.next(2 * amp + 1) - amp for _ in range(n)], dtype=np.int16).tobytes()


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def text(name: str, lines: list[str]):
    (OUT / name).write_text("\n".join(lines) + "\n")


async def resampling():
    pairs = [(24000, 8000), (24000, 16000), (48000, 16000), (44100, 16000), (8000, 16000)]
    pairs += [(16000, 24000), (16000, 44100)]
    for a, b in pairs:
        audio = noise(a + b, 1500, 20000)
        clip = await SincAudioResampler().resample(audio, a, b)
        (OUT / f"clip_{a}_{b}.pcm").write_bytes(clip)
        s = SincStreamAudioResampler()
        out = await s.resample(audio[:700], a, b) + await s.resample(audio[700:], a, b)
        (OUT / f"stream_{a}_{b}.pcm").write_bytes(out + await s.flush())


def loudness():
    lines = []
    for rate in (7999, 8000, 16000, 16001, 22050, 24000, 44100, 48000):
        for tenths, amp in ((4, 9000), (13, 9000), (4, 60), (13, 60), (4, 3)):
            n = -(-rate * tenths // 10)
            volume = utils.calculate_audio_volume(noise(rate + tenths, n, amp), rate)
            lines.append(f"{rate} {tenths} {n} {amp} {volume!r}")
    # Loud, then quiet: the relative gate drops the quiet part.
    audio = noise(5, 16000, 3000) + noise(6, 16000, 100)
    lines.append(f"0 0 0 0 {utils.calculate_audio_volume(audio, 16000)!r}")
    text("volume.txt", lines)


def pcm_utils():
    a, b = noise(1, 1000, 32767), noise(2, 777, 32767)
    onset = noise(3, 1600, 60) + noise(4, 3200, 6000)
    blip = noise(3, 800, 60) + noise(4, 160, 6000) + noise(5, 4000, 60)
    lines = [
        "mix " + digest(utils.mix_audio(a, b)),
        "scale " + digest(utils.scale_audio(a, 0.37)),
        "gain " + digest(utils.scale_audio(a, 1.9)),
        "stereo " + digest(utils.interleave_stereo_audio(a, b)),
        "mono2 " + digest(utils.mix_channels(a, 2)),
        "mono3 " + digest(utils.mix_channels(a + b"\x01", 3)),
        "repeat " + digest(utils.repeat_channels(b, 3)),
        "wav " + digest(utils.pcm_to_wav(a, 24000, 2)),
        f"onset {utils.detect_speech_onset(onset, 16000)}",
        f"onset_stereo {utils.detect_speech_onset(onset, 16000, 2)}",
        f"onset_blip {utils.detect_speech_onset(blip, 16000)}",
        f"onset_start {utils.detect_speech_onset(noise(4, 3200, 6000), 24000)}",
        f"onset_long {utils.detect_speech_onset(onset, 16000, min_voiced_ms=150)}",
        f"onset_gate {utils.detect_speech_onset(onset, 22050, threshold_db=-60.0)}",
    ]
    text("utils.txt", lines)


async def dtmf():
    keys = "1234567890#*"
    tones = b""
    for key in keys:
        audio = await load_dtmf_audio(KeypadEntry(key))
        assert len(audio) == 8000 and not any(audio[4800:])
        tones += audio[:1200]
    (OUT / "dtmf_8000.pcm").write_bytes(tones)
    (OUT / "dtmf_5_16000.pcm").write_bytes(
        await load_dtmf_audio(KeypadEntry("5"), sample_rate=16000)
    )


def wav_files():
    samples = np.array([0, 0.5, -0.5, 0.99999, -1, 3e-3, -3e-3, 1e-4, 0.25, -0.125])
    for subtype in ("PCM_U8", "PCM_16", "PCM_24", "PCM_32", "ULAW", "ALAW"):
        path = OUT / f"{subtype.lower()}.wav"
        sf.write(path, samples, 8000, subtype=subtype)
        path.with_suffix(".pcm").write_bytes(sf.read(path, dtype="int16")[0].tobytes())
    path = OUT / "float.wav"
    values = np.array([[0.4, 1.5], [2.5, -1.5], [40000, -3.7], [-50000, 300.2]])
    sf.write(path, values, 16000, subtype="FLOAT")
    path.with_suffix(".pcm").write_bytes(sf.read(path, dtype="int16")[0].tobytes())


async def mixing(tmp: Path):
    for name, seed, n in (("a", 11, 1000), ("b", 12, 700)):
        with wave.open(str(tmp / f"{name}.wav"), "wb") as f:
            f.setnchannels(1)
            f.setsampwidth(2)
            f.setframerate(16000)
            f.writeframes(noise(seed, n, 32767))
    m = SoundfileMixer(sound_files={k: str(tmp / f"{k}.wav") for k in "ab"}, default_sound="a")
    await m.start(16000)
    out = b""
    for i in range(12):
        if i == 5:
            await m.process_frame(MixerUpdateSettingsFrame(settings={"sound": "b", "volume": 0.9}))
        if i == 9:
            await m.process_frame(MixerUpdateSettingsFrame(settings={"loop": False}))
        out += await m.mix(noise(100 + i, 320, 32767))
    text("mixer.txt", [digest(out)])


class ScriptedVad(VADAnalyzer):
    """Confidence that depends only on the window's first sample, so both sides can compute it."""

    def num_frames_required(self) -> int:
        return 512 if self.sample_rate == 16000 else 256

    def voice_confidence(self, buffer: bytes) -> float:
        first = abs(int(np.frombuffer(buffer[:2], dtype=np.int16)[0]))
        return 0.9 if first > 200 and first % 8 != 0 else 0.1


async def vad():
    lines = []
    cases = [
        (16000, VADParams()),
        (8000, VADParams()),
        (16000, VADParams(start_secs=0.05, stop_secs=0.4, min_volume=0.0)),
        (16000, VADParams(start_secs=0.0, stop_secs=0.0, min_volume=0.75)),
    ]
    for index, (rate, params) in enumerate(cases):
        a = ScriptedVad(params=params)
        a.set_sample_rate(rate)
        g = Lcg(1000 + index)
        states = ""
        for i in range(400):
            loud = (i // 60) % 2 == 1
            n = 100 + g.next(700)
            chunk = noise(5000 + i, n, 12000 if loud else 100)
            states += str((await a.analyze_audio(chunk)).value)
        lines.append(f"{states} {a._prev_volume!r}")
        await a.cleanup()
    text("vad.txt", lines)


class RecordingTurn(BaseSmartTurn):
    segment = np.zeros(0, dtype=np.float32)
    answer = 0

    def _predict_endpoint(self, audio_array):
        self.segment = audio_array
        return {"prediction": self.answer, "probability": 0.5}


async def turns():
    lines = []
    t = RecordingTurn(params=SmartTurnParams(stop_secs=0.5, pre_speech_ms=110, max_duration_secs=1))
    t.set_sample_rate(16000)
    t.update_vad_start_secs(0.2)
    g = Lcg(77)
    clock = 1000.0
    with patch("pipecat.audio.turn.smart_turn.base_smart_turn.time.monotonic", lambda: clock):
        for i in range(600):
            clock += 0.02
            speech = (i // 45) % 3 == 1 and g.next(10) != 0
            state = t.append_audio(noise(9000 + i, 320, 3000), speech)
            line = f"{int(speech)} {state.value} {int(t.speech_triggered)}"
            if i % 25 == 24:
                t.answer = int(i % 200 == 199)
                state, metrics = await t.analyze_end_of_turn()
                pcm = (t.segment * 32768).astype(np.int16).tobytes()
                line += f" {state.value} {len(t.segment)} {digest(pcm)}"
            lines.append(line)
    assert any(line.split()[1] == str(EndOfTurnState.COMPLETE.value) for line in lines)
    text("turns.txt", lines)
    await t.cleanup()

    buffer = io.BytesIO()
    np.save(buffer, np.frombuffer(noise(8, 1234, 32767), dtype=np.int16).astype(np.float32) / 32768)
    text("npy.txt", [digest(buffer.getvalue())])


async def main():
    import tempfile

    OUT.mkdir(parents=True, exist_ok=True)
    await resampling()
    loudness()
    pcm_utils()
    await dtmf()
    wav_files()
    with tempfile.TemporaryDirectory() as tmp:
        await mixing(Path(tmp))
    await vad()
    await turns()


if __name__ == "__main__":
    asyncio.run(main())
