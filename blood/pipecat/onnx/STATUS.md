# Status: onnx

Runs the two voice models that upstream bundles, in Blood alone.

| Upstream | Here |
|---|---|
| `onnxruntime`, as far as the two models need it | `proto.blood` reads the file, `model.blood` prepares and runs it, `operators.blood` and `tensor.blood` have the operators, `kernels.blood` the inner loops |
| `audio/vad/silero.py` | `silero.blood`: `SileroConfidence`, for a `pipecat.audio.VADAnalyzer` |
| `audio/turn/smart_turn/local_smart_turn_v3.py` | `smart_turn.blood`: `SmartTurnV3.load(path)?.analyzer(sample_rate, params)` is a `TurnAnalyzer` |
| `audio/turn/smart_turn/_whisper_features.py` | `whisper_features.blood` |

    let silero = pipecat.onnx.SileroConfidence.load("silero_vad.onnx")?
    let detector = pipecat.audio.VADAnalyzer.new(silero.clone(), .None, pipecat.VADParams {})

Models are files, read when the program starts. Silero (MIT) is in `testdata/onnx`. Smart Turn has 8.7 MB and is not here: it is
`src/pipecat/audio/turn/smart_turn/data/smart-turn-v3.2-cpu.onnx` of upstream. A model is checked once; clone it for each call.
A clone copies the weights, 2 MB for Silero and 9 MB for Smart Turn, since Blood's `Shared` has to be released by hand and so
cannot live inside a processor.

## How close it is

`tools/oracle/onnx_models.py` compares with ONNX Runtime 1.32 with all its optimisations, as upstream runs it. The audio is from
upstream's tree: `continuous_speech_16k.wav`, `capital_question.wav`, `two_speakers.wav` and `speech-16k.wav`, and hold
music for Silero. Upstream says that the first is synthesised, and not where the others come from. No noisy call is among them.

- **Silero**: the confidence of 5957 windows at each rate is within 4e-6 of upstream's. In streams of noise, music and
  speech, the states are the same after every 20 ms, and the model is reset after the same windows.
- **Whisper features**: within 1e-5.
- **Smart Turn, each operator with ONNX Runtime's inputs**: of the 78 quantised values inside, 74 to 76 are the same in every
  number, and the others differ in at most 6 of 960,000 numbers by one step.
- **Smart Turn whole**: the first layers are the same too, but one step anywhere grows on the way through the network. The
  probabilities:

  | Audio | Here | Upstream | ONNX Runtime without optimisation |
  |---|---|---|---|
  | `continuous_speech_16k.wav` | 0.984 | 0.982 | 0.982 |
  | `two_speakers.wav` | 0.926 | 0.923 | 0.928 |
  | `speech-16k.wav` | 0.982 | 0.982 | 0.980 |
  | `capital_question.wav` | 0.510 | 0.568 | 0.758 |

  The last shows that near the threshold of 0.5 the model itself is that sensitive: ONNX Runtime with other options is further
  from upstream than this is. A turn there can be judged differently.

The tests in Blood have the recorded values: Silero whole and inside, streams, features, 89 small models that cover each
operator, with parts of Smart Turn's own weights, and the turn analyzer with a small model in the place of Smart Turn. The script
above does the full comparison: `python tools/oracle/onnx_models.py compare BINARY file.wav`, with the program `bots.models.main`.

## How fast it is

Release builds, on one core of a Xeon at 2.1 GHz. Other jobs wanted the four cores five times over, so the clock shows more than on a
quiet machine, and processor time is the better number.

| | Here | ONNX Runtime, one thread |
|---|---|---|
| Silero, a window of 32 ms | 0.1 ms in the middle. The longest were 4 to 28 ms, when other jobs had the core | 0.2 to 0.4 ms with upstream's wrapper, in the quietest run |
| Loading Silero | 10 to 50 ms | |
| Smart Turn, a turn | 140 ms of processor time; by the clock 126 ms at best, 160 to 440 ms in the middle | 53 ms of processor time |
| Loading Smart Turn | 50 to 190 ms | |

**Silero is fit for live use. Smart Turn is so with care.** It runs once for each pause of a caller, and always takes the time
of 8 seconds of audio. That is a noticeable but usual delay before an answer. But it runs inside the processor, so nothing else on
that thread goes on meanwhile: a bot that has many calls on one thread will stutter in all of them. Upstream uses a thread
for it. Give such bots a thread per few calls, or `pipecat.audio.smart_turn_request` and a service.

Most of the time, 90 to 100 ms, is in the products of matrices of bytes: 3.6 billion multiplications, at about 40 billion a second. That
is near what AVX2 can do; ONNX Runtime uses instructions that Blood's default target does not have. With `BLOOD_CPU=native` the
whole took a quarter less here. Several threads were not tried.

## Not ported

| Upstream | Reason |
|---|---|
| Other operators, types and shapes than the two models use | Refused with `OnnxError` when a model is loaded, or when it runs if it depends on the inputs. That is so for whole-number arithmetic, `MatMul` that repeats one side, and weights that are not constants |
| `PIPECAT_SMART_TURN_LOG_DATA`, which keeps the audio of each turn as files | A turn analyzer has no access to files. The program can write what `SmartTurn.segment` returns |
| `cpu_count` of `LocalSmartTurnAnalyzerV3` | One thread |
| Batches in `SileroOnnxModel` | The analyzer never has more than one |
| `local_smart_turn_v2.py`, `local_coreml_smart_turn.py` | Need PyTorch and Core ML |

## Differences

- A wrong sample rate makes upstream's `set_sample_rate` raise. Here every window then scores 0, and `problem` says why. The same
  goes for a model that fails in a run, which upstream logs.
- If a turn cannot be judged, it counts as not done, and `SmartTurnV3.problem` says why. Upstream raises.
- `VoiceConfidence` got the method `after_window`, with an empty default, because Silero's resets depend on the analyzer's state.
