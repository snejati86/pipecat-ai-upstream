# Audio port status

Ports `pipecat/audio/` and `processors/audio/vad_processor.py`. Expected values in `testdata/audio/` come from
`tools/oracle/audio.py` and `tools/oracle/audio_edges.py`, which run upstream on the same inputs.

| Upstream | Here |
|---|---|
| `audio/g711.py` | `g711.blood` |
| `audio/utils.py` | `pcm.blood`, `loudness.blood`, `wav.blood` |
| `audio/volume.py` | `loudness.blood` |
| `resamplers/sinc_*` | `resampler.blood`: sample for sample the `generic` kernel of `pipecat-resampler` 0.4.0. The SIMD kernels upstream picks on most CPUs differ by one unit in about 1 sample in 2000 |
| `dtmf/` | `dtmf.blood`: generated tones, within 2 units of the bundled files (3 when resampled) |
| `mixers/`, `filters/base_audio_filter.py` | `mixer.blood` |
| `speech_segment_buffer.py` | `speech_segment.blood` |
| `vad/vad_analyzer.py` | `vad.blood` |
| `vad/vad_controller.py`, `processors/audio/vad_processor.py` | `vad_controller.blood` |
| `turn/base_turn_analyzer.py`, `smart_turn/base_smart_turn.py`, `smart_turn/http_smart_turn.py` | `turn.blood` |
| `FrameSerializer`'s resamplers | `wire_audio.blood`: `WireAudio`, for serializers |

This is the only copy of G.711, resampling and WAV code; other areas call it.

## Not ported

| Upstream | Reason |
|---|---|
| `vad/silero.py` | Runs an ONNX model; there is no ONNX runtime for Blood. Implement `VoiceConfidence` to add one |
| `vad/krisp_viva_vad.py`, `turn/krisp_viva_turn.py`, `filters/krisp_viva_*.py`, `krisp_instance.py` | Proprietary Krisp SDK |
| `vad/aic_quail_vad.py`, `filters/aic_filter.py` | Proprietary ai-coustics SDK |
| `filters/rnnoise_filter.py`, `filters/koala_filter.py` | Native RNNoise and Koala libraries |
| `smart_turn/local_smart_turn_v2.py`, `local_smart_turn_v3.py`, `local_coreml_smart_turn.py`, `_whisper_features.py` | Need PyTorch, ONNX or Core ML; the features only feed those models |
| `resamplers/soxr_*`, `resampy_resampler.py` | Deprecated upstream, and wrap native or Python libraries; use the sinc resamplers |
| `clear_after_secs` on the stream resampler | Deprecated upstream; call `reset` or `flush` |
| `utils.ulaw_to_pcm` and its three siblings that also resample | Deprecated upstream; use the G.711 functions, then a resampler |
| `processors/audio/audio_buffer_processor.py`, `audio/recording/` | In `pipecat.processors`, built on this area |
| `create_file_resampler`, `create_stream_resampler` | Call `SincAudioResampler.new()` or `SincStreamAudioResampler.new()` |
| `cleanup` on analyzers, and their thread executors | Models run inline, so there is nothing to release |
| `VADController`'s `on_push_frame` | Nothing upstream raises it but callers of `push_frame`, which can push through their own `Ctx` |

## Differences

- Audio that a change of rate would stretch 64 times or more, to over a million samples, is refused.
- `EnergyConfidence` is new. It detects sound above the noise floor, not speech, so it is no substitute for
  Silero in noisy rooms.
- `SoundfileMixer` reads WAV only; `soundfile` also reads FLAC, Ogg and MP3. When one chunk is longer than the
  whole sound, upstream raises; here the remainder goes unmixed. What upstream logs is in `problems`.
- `read_wav` reads the sample sizes listed in its documentation; libsndfile also takes odd ones such as 12 bits.
- With no sample rate set, a silent chunk adds nothing to the smart turn's silence; upstream divides by zero.
- Trailing odd bytes are dropped by the PCM utilities, where numpy raises. The G.711 encoders and the
  resamplers fail, as upstream does. `is_silence` of empty audio is true, where upstream raises.
- `speech_activity_period` is measured on the monotonic clock, not wall time.
- `HttpSmartTurnAnalyzer` is split into `smart_turn_request` and `smart_turn_response`. The processor that owns
  the turn analyzer sends the request unless the segment is empty, uses `smart_turn_failure` when there is no
  answer within `stop_secs`, and calls `SmartTurn.finish_analysis`. As shipped, upstream's class never sends its
  request: it asks for the running event loop on a worker thread, which has none, and calls every turn incomplete.
  This port follows what the class does once it is given the loop. Answers are not checked for a JSON content type,
  and one that lacks a field counts as incomplete, where upstream raises.
- With a synchronous model, `e2e_processing_time_ms` is 0: processors cannot read a clock while they run.
