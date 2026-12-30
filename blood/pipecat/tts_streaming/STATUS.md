# Status of `pipecat.tts_streaming`

Ported as dialects of `pipecat.tts`: `services/deepgram/tts.py`, `services/deepgram/flux/tts_base.py` and `flux/tts.py`,
`services/rime/tts.py` and `tts_v1.py`, `services/inworld/tts.py`, `services/sarvam/tts.py`, `services/gradium/tts/`,
`services/smallest/tts.py`, `services/soniox/tts.py`, `services/elevenlabs/dialogue/tts.py`, `services/assemblyai/tts.py`,
and the expression adapters of Inworld, Soniox and Gradium.

| Service | WebSocket | HTTP |
| --- | --- | --- |
| AssemblyAI | `assemblyai_tts(AssemblyAIOptions)` | |
| Deepgram | `deepgram_tts(DeepgramOptions)` | `deepgram_http_tts(DeepgramHttpOptions)` |
| Deepgram Flux | `deepgram_flux_tts(DeepgramFluxOptions)` | `deepgram_flux_http_tts(DeepgramFluxHttpOptions)` |
| ElevenLabs Text to Dialogue | `elevenlabs_dialogue_tts(ElevenLabsDialogueOptions)` | |
| Gradium | `gradium_tts(GradiumOptions)`, `gradium_multi_speaker_tts(GradiumOptions, names)` | |
| Inworld | `inworld_tts(InworldOptions)` | `inworld_http_tts(InworldHttpOptions)` |
| Rime | `rime_tts(RimeOptions)`, `rime_non_json_tts(RimeNonJsonOptions)`, `rime_v1_tts(RimeV1Options)` | `rime_http_tts(RimeHttpOptions)` |
| Sarvam | `sarvam_tts(SarvamOptions)` | `sarvam_http_tts(SarvamHttpOptions)` |
| Smallest | `smallest_tts(SmallestOptions)` | |
| Soniox | `soniox_tts(SonioxOptions)` | |

All take `TtsOptions` next. Settings are a JSON object with upstream's names. Where upstream's constructor can raise
(Gradium, Sarvam, Rime v1), the function returns a `Result` with the same words.

Rime v1 speaks both of its protocols, and `RimeV1Options.protocol` chooses. The messages are in `rime_v1_wire.blood`.

## Tests

- `tools/oracle/tts_streaming.py` runs upstream's services against scripted servers and records every address, header,
  message, request and frame. `oracle_tests.blood` plays the same steps and compares all of it. For Rime v1 it needs the
  package `rime-api`, in the directory that `RIME_API` names. The recordings use Rime v1's JSON protocol.
- `rime_tests.blood` compares the binary protocol with messages written by `rime-api`, and plays a turn on it.
- `behaviour_tests.blood` has refused options, the adapters by themselves, keepalives, the wait AssemblyAI asks for, its flush
  numbers at the ends of their range, and Gradium's markup beside letters of more than one byte.
- `hostile_tests.blood` sends every service random messages, frames, settings and drops, and checks that the pipeline ends.

The scenarios cover the cases of upstream's own tests for these services, apart from those of the parts below.

## Not ported

| Part | Reason |
| --- | --- |
| Event handlers (`on_connected`, `on_disconnected` and the like) | The kernel has no event handlers. |
| Logging: warnings about settings, voices and sample rates, and Gradium's messages of the server's log | The core does no I/O. `log_level` is still sent, and `log` messages are ignored. |
| Tracing | There is no tracing here yet. |
| Instructions that teach the LLM a service's markup or its speakers | They belong to the LLM side. |
| Deepgram on SageMaker (`sagemaker/tts.py`, `flux/sagemaker/tts.py`) | It is another transport, not in this area. |
| Deprecated API (`InputParams`, constructor arguments that became settings) | Upstream is removing it. |
| A send that stalls (Inworld's test `a_stalled_send_fails_its_turn`) | A processor hands messages to its driver, which does not report how long a send takes. |

## Differences

- Deepgram's and Rime's goodbye on a connection that is already gone fails upstream, which reports "no close frame received
  or sent" on top of the loss. So do Rime's non-JSON service, Sarvam's flush, and any text or flush sent once the service
  has given up its connection. Here the loss is reported once. The recordings leave the second error out.
- Once a connection failed three times at once, the last socket is closed. Upstream keeps the dead one, and may still try
  to send on it. A change of Rime's settings after that connects with the next text here, not at once.
- A change of settings that waits behind paused speech when an interruption reconnects may connect once more upstream, or
  once more here.
- An error of Sarvam's or Inworld's about a response that is not JSON always gives the first place of Python's message.
- When all of one HTTP response arrives at once with the next text waiting, upstream's playback may end the measurement
  of the next request with the audio of this one. Here each request is measured by its own audio.
- After an interruption, Deepgram Flux corrects the assistant's message to what was heard. Upstream pushes a function in
  `LLMMessagesTransform`. The kernel has a closed set of them, so the frame's metadata says it (`assistant_heard`), and
  the aggregators apply it.
- `RimeTTSService`'s methods `PRONOUNCE` and `INLINE_SPEED` change the service. Here `rime_pronounce` and
  `rime_inline_speed` are used in the function `RimeOptions.markup`. It is applied to each text as it is sent, so sentences
  are found and words are tracked in the text without the markup.
- Rime v1's subprotocol is only checked if the driver gives the headers of the answer. The words of its error for a server
  that is not ready in time are not Python's.
- AssemblyAI's wait before a new connection is 30 seconds at most (`WsLinkOptions.max_retry_after`). Upstream waits as long
  as the server says.
- When two connections to AssemblyAI fail in a row while text waits, the same errors may come in another order. Upstream's
  order depends on how its tasks are scheduled, so no recording has this case.
- Languages given as strings are always mapped to the provider's codes, as in all of `pipecat.tts`.
- Gradium with all voices taken away by an update reports "voices must name at least one voice". Upstream reports
  Python's error about unpacking.
- The differences of `pipecat.tts` apply here too.
