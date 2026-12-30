# Status of `pipecat.stt`

Ported: `services/stt_service.py`, the client side of `services/websocket_service.py`,
`utils/network.py`, `services/deepgram/stt.py`, `services/deepgram/flux/`, `services/whisper/base_stt.py`,
`services/whisper/utils.py`, `services/openai/stt.py` (the segmented service) and `services/groq/stt.py`.

A streaming provider implements `SttDialect` and runs in `SttStream`. A provider with one request per
utterance implements `SegmentDialect` and runs in `SegmentedStt`. Both share `SttCore`. `WsLink` has no
speech in it, so other WebSocket services can use it.

A refused WebSocket handshake reaches the service as `IoEvent.HttpHead` with the status and headers,
then `IoEvent.Failed`. Without the `HttpHead`, a refusal looks like a lost network: rejected
credentials are retried until the attempts run out, and `Retry-After` is not seen.

## Not ported

| Part | Reason |
| --- | --- |
| The STT usage metrics frame | `MetricsValue` has no kind for it. `SttCore` counts it in `usage_reported` and `usage_reports`. |
| `user_turn_strategies` in `STTMetadataFrame` | The frame has no such field, so Flux cannot recommend its turn strategies. |
| Close and send timeouts | They belong to the driver that owns the socket. |
| Connecting during setup | The kernel has no setup phase, so services connect on `StartFrame`. |
| Event handlers (`on_connected` and the like) | The kernel has no event handlers. |
| Tracing | There is no tracing here yet. |
| Logging, with its warnings about unknown keys and codes | The core does no I/O. |
| `OpenAIRealtimeSTTService` | It is another protocol, for a later provider wave. |
| SageMaker transports | They need the AWS bidirectional HTTP/2 stream, which `IoCommand` does not have. |
| Other providers | A later wave. |
| Deprecated API (`LiveOptions`, `InputParams`, `set_model`, `send_with_retry`) | Upstream is removing it. |

## Differences

- `openai_probability` reads the objects OpenAI sends. Upstream's version adds them up as numbers, and so raises.
- A declared setting given in `extra` always replaces the setting. In upstream `model` and `language`
  do not: Deepgram gets them a second time, next to the setting's own value.
- A message with a value of the wrong type (`null` for a language, a list for the message) is ignored
  or reported in other words, where Python raises an `AttributeError` or the like and reports that.
- Speaker labels are compared as text, so `1` and `1.0` in one response are two speakers.
- `format_speaker` leaves an unknown field or a format spec as written, where `str.format` raises.
- Audio may change its sample rate mid-stream, where upstream's resampler raises.
- A segmented Deepgram request that fails after the response began is sent again. Upstream reports it.
- The Flux watchdog waits at least 0.1 seconds, and a keepalive check comes at least 1 ms after the
  last, whatever the options. Upstream gets the same from its polling loops.
- A `VADUserStoppedSpeakingFrame` with a timestamp of 0 counts as made when it arrives, because the
  kernel does not stamp these frames as upstream does.
- An OpenAI timeout is 600 seconds in all. The SDK's shorter limit on connecting is the driver's.
- A dropped connection and one that never opened look the same in `IoEvent.Failed`, so Deepgram's
  pre-recorded API is tried a second time for both. Upstream does that only for a drop.
- `Retry-After-Ms` and `Retry-After` are read as plain numbers. A date is ignored, where OpenAI's
  SDK waits until it.

## To merge

`audio.blood` has private copies of the resampler, the WAV writer and the segment buffer, because the
audio area was not in this branch. Use `pipecat.audio` once it is.
