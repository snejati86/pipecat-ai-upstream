# Status of `pipecat.stt`

Ported: `services/stt_service.py`, the client side of `services/websocket_service.py`,
`utils/network.py`, `services/deepgram/stt.py`, `services/deepgram/flux/`, `services/whisper/base_stt.py`,
`services/whisper/utils.py`, `services/openai/stt.py` (the segmented service) and `services/groq/stt.py`.

A streaming provider implements `SttDialect` and runs in `SttStream`. A provider with one request per
utterance implements `SegmentDialect` and runs in `SegmentedStt`. Both share `SttCore`. `WsLink` has no
speech in it, so other WebSocket services can use it.

Services connect in `setup` and hold `StartFrame` until the connection is open or has failed, as upstream's do. Without
a `Pipeline.setup` they connect on `StartFrame`. A refused handshake is `IoEvent.WsRefused`, whose status and
`Retry-After` decide whether to try again. The live driver applies the close and send timeouts.

A dialect can do more than connect and listen: make a request before connecting (`prepare`, `prepared`), wait for the server
to finish when closing (`on_closing`, `SttSession.finish_closing`), see I/O events, frames and settings first (`on_io`,
`on_frame`, `revise`), take the audio that comes without a connection (`keeps_audio`), and give up a connection from any
hook (`SttSession.drop_connection`). `hooks_tests.blood` shows each. `pipecat.stt_streaming` has the providers that use them.

`OpenAIRealtimeSTTService` and other providers are in `pipecat.stt_more`. For them a dialect may ask the server for a
session before the connection counts (`greets`, `greeting`), connect only when there is audio (`on_demand`), wait for the
server's last words at the end (`on_stop`), refuse settings (`check_settings`) and split long segments (`longest`).
`greeting_tests.blood` shows each. A new connection's number comes with `new_connection`.

## Not ported

| Part | Reason |
| --- | --- |
| Event handlers (`on_connected` and the like) | The kernel has no event handlers. |
| Tracing | In `pipecat.tracing`, which observes this service from outside. |
| Logging, with its warnings about unknown keys and codes | The core does no I/O. |
| SageMaker transports | They need the AWS bidirectional HTTP/2 stream, which `IoCommand` does not have. |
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
- The Flux watchdog waits at least 0.1 seconds, and a keepalive check comes at least 1 ms after the
  last, whatever the options. Upstream gets the same from its polling loops.
- An OpenAI timeout is 600 seconds in all. The SDK's shorter limit on connecting is the driver's.
- `Retry-After-Ms` and `Retry-After` are read as plain numbers. A date is ignored, where OpenAI's
  SDK waits until it.
