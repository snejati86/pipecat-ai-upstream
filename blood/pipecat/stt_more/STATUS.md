# Status of `pipecat.stt_more`

More speech-to-text providers, on the services of `pipecat.stt`. Each function takes the provider's
options, and gives an `SttStream` (one connection) or a `SegmentedStt` (one request per utterance).

| Upstream | Here |
| --- | --- |
| `GradiumSTTService` | `gradium_stt` |
| `SmallestSTTService` | `smallest_stt` |
| `XAISTTService` | `xai_stt` |
| `TogetherSTTService` | `together_stt` |
| `OpenAIRealtimeSTTService` | `openai_realtime_stt` |
| `MetaSTTService` | `meta_stt` |
| `PlivoSTTService`, `PlivoHttpSTTService` | `plivo_stt`, `plivo_http_stt` |
| `InworldSTTService` | `inworld_stt` |
| `ZoomAISTTService` | `zoom_ai_stt` |
| `FalSTTService` | `fal_stt` |
| `MistralSTTService` | `mistral_stt` |
| `SarvamSTTService`, `SarvamRealtimeSTTService`, `SarvamHttpSTTService` | `sarvam_stt`, `sarvam_realtime_stt`, `sarvam_http_stt` |

OpenAI's segmented service and Groq are in `pipecat.stt`, as is Deepgram Flux.

`tools/oracle/stt_more.py` runs upstream's services in a real pipeline against local servers, and records what they
send and push, step by step, in `testdata/stt_more`. `oracle_tests.blood` plays the same steps here. The steps are in
`stt_more_cases.py`, and in `stt_more_checks.py` for odd values, outages and changes at the wrong moment. Metrics are
off in the recordings; `behaviour_tests.blood` checks the ones for requests.

## Not ported

| Part | Reason |
| --- | --- |
| Local Whisper and MLX Whisper, Moonshine | They run a model in the process, through libraries that have no equivalent here. |
| `FunASRSTTService` | The same: it runs a local model. |
| NVIDIA (Riva) | Its services speak gRPC, or the SageMaker stream. `IoCommand` has neither. |
| Rime | Its speech-to-text is gRPC only. |
| SageMaker transports | They need the AWS bidirectional HTTP/2 stream. |
| Deprecated API (`InputParams`, `params=`, Gradium's `json_config`, `update_options`) | Upstream is removing it. |
| `SarvamRealtimeSTTService.update_config` | Send an `STTUpdateSettingsFrame`, which does the same. |
| Codecs other than `audio/wav` for `SarvamSTTService` | Sarvam's SDK rejects every other value as well. |
| Logging, event handlers, tracing | As in `pipecat.stt`. |

## Differences

- Upstream calls whether the user's turn interrupts the bot `should_interrupt`. Here it is `enable_interruptions`, as
  in the turn strategies.
- Members of a settings' `extra` are given beside the other settings.
- A refused handshake is reported without the body of the response, which `IoEvent.WsRefused` does not have.
  Plivo, Zoom and Sarvam say there why they refuse.
- Where upstream uses a provider's SDK (Mistral, Sarvam, Fal), the messages, forms and queries are the SDK's, but the
  headers by which it describes itself, its language and the platform are left out. So is the
  Python version in Pipecat's own `User-Agent` for Sarvam.
- Sarvam's HTTP errors do not list the response's headers. Its SDK waits for `Retry-After` or its backoff between
  attempts, and so does this package, but a date in `Retry-After` and `X-RateLimit-Reset` are ignored.
- Mistral opens a connection when there is audio to send and none is open, however often that failed. Upstream tries
  for every piece of audio. Here attempts that fail are spaced out by `WsLink`'s backoff, up to ten seconds, and audio
  in between is dropped.
- A request that fails without a response (a refused or dropped connection) is reported in the I/O driver's words, not
  the HTTP client's.
- Zoom's stand-in for silence in the middle of a turn is at most ten minutes long, whatever `silence_duration_ms` is.
- A value of the wrong type from a server, such as a null transcript, is ignored or reported in other words than a
  Python exception's. Where the exception would make upstream reconnect, the connection stays.
