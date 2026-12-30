# Status: azure

Ported from upstream's `services/azure`: `common.py`, `tts.py`, `stt.py`, `image.py`, `voice_live/{llm,events}.py`, and
`adapters/llm/services/azure_voice_live_adapter.py`. `services/azure/realtime`
is `pipecat.openai_realtime.AzureRealtime`, and `llm.py` is in `pipecat.llm_providers`.

## Using it

- `azure_tts(AzureTtsOptions, tts)` is `AzureTTSService`, and `azure_http_tts` is `AzureHttpTTSService`.
- `azure_stt(AzureSttOptions, stt)` is `AzureSTTService`.
- `pipecat.extensions.ImageGenService` around `AzureImages` is `AzureImageGenServiceREST`.
- `AzureVoiceLiveLLMService.new(handler, VoiceLiveOptions { endpoint, auth, settings })` is the service of that name.
  `VoiceLiveSession` writes the `session_properties` of its settings. `take_warnings` has upstream's log warnings, and
  `take_events` its event handlers. After calling a method, run `Pipeline.advance(0)`.
- `azure_language`, `construct_ssml`, `escape_ssml` and `azure_hd_adapter` (expression tags) are usable alone.

## The Speech protocol

Upstream reaches the speech services through Microsoft's closed Speech SDK. The service here speaks the SDK's WebSocket
protocol itself. What it sends and how it takes answers come from two sources: Microsoft's open JavaScript SDK
(`microsoft-cognitiveservices-speech-sdk` 1.53, `common.speech/`), and the Python SDK 1.53.2 that upstream uses, recorded
against a server of our own by `tools/oracle/azure_wire.py`. `azure_http_tts` uses the REST interface Microsoft documents
(<https://learn.microsoft.com/azure/ai-services/speech-service/rest-text-to-speech>).

**Nothing here has been run against Azure**: there were no credentials.

## How it is checked

- `tools/oracle/azure_tts.py`: upstream's TTS services with a stub for the SDK's synthesizer. SSML, languages, output
  formats, HD markers and every frame (`testdata/azure/tts.json`, `tts_tables.json`). Takes some minutes.
- `tools/oracle/azure_wire.py`: upstream's STT and TTS services with the real SDK and a local server. Messages and frames
  (`wire.json`). Takes about two minutes. It needs `azure-cognitiveservices-speech` 1.53.2. What a misbehaving service can
  send is in it: failures in every status, lost connections, answers without a place, out of order or beyond all bounds, and
  bodies that are no JSON.
- `tools/oracle/azure_image.py`: requests, waits and frames (`image.json`).
- `tools/oracle/azure_voice_live.py`: upstream's service against a fake server on a virtual clock. Every message and frame
  of the scenarios of upstream's `test_azure_voice_live_*.py`, others, and random conversations, and what the session's
  models make of JSON (`voice_live.json`), and which events the models refuse, for one of each kind with every value in it
  changed. Given a number and a seed, the script prints more random conversations. With seeds 9001 and 9002, 998 of 1000
  agree in every step when contexts tell of their edits, and 993 when they do not. In the others the context was edited or
  written to between two copies of it; `openai_realtime/STATUS.md` says why those differ.

## Different by design

Speech:

- The HTTP TTS service sends REST requests, where the SDK uses its WebSocket for this too. Azure's REST answer in a raw
  format is only samples, so the 44 bytes upstream cuts off as a WAV header are not cut.
- A connection's refusals and losses are reported in the SDK's words as far as they were recorded.
- The SDK's telemetry messages are not sent.
- Interrupting a text that may not be interrupted lets it go on. Upstream stops the SDK and then waits for the text for ever.
- Audio that Azure never answers is kept for another connection for 60 seconds, then dropped. The SDK's own limit is not
  documented.
- A settings change starts a new recognition. Results of the old one that are still on their way are lost, as in upstream.
- An unknown `profanity` makes the service unusable with an error. Upstream raises. An unknown `post_processing_option`
  counts as `PostRefinement`.

Images:

- The answer that says how the operation goes is read as JSON whatever its content type. `aiohttp` insists on JSON's.
- An operation that failed goes on being asked about until the attempts are used up, as upstream does.

Voice Live:

- The token provider is `set_token`. Upstream calls it for each connection.
- The error that a partial function result was dropped goes upstream after the result's own frame, not before.
- Malformed events are ignored with a warning, as upstream does, but in other words. Numbers in strings, which pydantic
  takes, count as malformed. Audio that is not base64 is ignored; in upstream it ends the task that receives.
- Values the API's models would refuse, such as an unknown turn detection, are not refused when settings are JSON. The
  typed `VoiceLiveSession` leaves no room for the structural ones.
- Errors of invalid JSON arguments do not have Python's wording. Edits of the context: see `openai_realtime/STATUS.md`.
- `reset_conversation` starts from the last context a frame brought. After `EndFrame` or `CancelFrame` it does nothing;
  upstream connects once more, and nothing closes that connection.
- Audio that names no item is played, but not truncated when interrupted. In upstream the truncation raises, and the
  `InterruptionFrame` is lost.

## Not ported

- Deprecated constructor arguments, `InputParams` and the module aliases: settings only.
- Tracing decorators, and debug logging.
- `ResponseProperties` and `response.audio.done`: upstream defines them and does nothing with them.
