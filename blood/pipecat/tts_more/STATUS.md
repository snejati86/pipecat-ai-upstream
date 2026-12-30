# Status of `pipecat.tts_more`

More text-to-speech providers, as dialects of `pipecat.tts`. Each function takes the provider's options, then `TtsOptions`,
and for a WebSocket the link's options. `settings` is a JSON object with the names of upstream's `Settings`; the comment at
the top of each file lists them.

| Upstream | Here |
| --- | --- |
| `FishAudioTTSService` | `fish_tts` |
| `MiniMaxHttpTTSService` | `minimax_tts` |
| `NeuphonicTTSService`, `NeuphonicHttpTTSService` | `neuphonic_tts`, `neuphonic_http_tts` |
| `AsyncAITTSService`, `AsyncAIHttpTTSService` | `asyncai_tts`, `asyncai_http_tts` |
| `ResembleAITTSService` | `resembleai_tts` |
| `SpeechifyHttpTTSService` | `speechify_tts` |
| `CambTTSService` | `camb_tts` |
| `XAITTSService`, `XAIHttpTTSService` | `xai_tts`, `xai_http_tts` |
| `TogetherTTSService` | `together_tts` |
| `MistralTTSService` | `mistral_tts` |
| `GroqTTSService` | `groq_tts` |
| `PlivoTTSService`, `PlivoHttpTTSService` | `plivo_tts`, `plivo_http_tts` |
| `BlandTTSService`, `BlandHttpTTSService` | `bland_tts`, `bland_http_tts` |
| `ZoomAIHttpTTSService` | `zoom_ai_tts` |
| `NvidiaSageMakerHTTPTTSService` | `nvidia_sagemaker_http_tts` |
| `PiperHttpTTSService` | `piper_tts` |
| `XTTSService` | `xtts_tts` |
| `GoogleHttpTTSService` | `google_http_tts` |
| `GeminiTTSService` with `use_genai` | `gemini_tts` |

Each provider's `X_language` maps a language to its code. `fish_adapter`, `minimax_adapter`, `camb_adapter`,
`mistral_adapter` and `gemini_adapter` write expression tags. `plivo_pronunciation` is for `pipecat.tts.pronunciations`.
`signed_post` signs a request to AWS (signature version 4).
`pack` and `unpack` are MessagePack, for JSON values and what Fish sends.

`plivo_tts` and `bland_tts` speak each piece of text as it comes, as upstream does. An application that gives its own
`TtsOptions` starts from `token_tts_options()` to keep that. Bland's link needs `bland_link_options()`.

`tools/oracle/tts_more.py` runs upstream's services with scripted sockets, HTTP sessions and SDK transports, and records
what they send and push, step by step, in `testdata/tts_more`. `oracle_tests.blood` plays the same steps here.
`table_tests.blood` has every language, adapter, MessagePack value and cut of a long text. `unit_tests.blood` has what
upstream's own tests check beyond that, and what the scripted transports cannot show, such as time that runs out.
`verify.json` holds hostile answers, nested settings and requests that end badly. No real provider was asked.

## Not ported

| Part | Reason |
| --- | --- |
| `NvidiaTTSService` | It speaks gRPC (Riva) only. `IoCommand` has no HTTP/2 streams or trailers. |
| `NvidiaSageMakerTTSService` | It needs the AWS bidirectional HTTP/2 stream. |
| `GoogleTTSService`, and `GeminiTTSService` without `use_genai` | Their streaming synthesis is gRPC only. Voice cloning and several speakers are only there. |
| `GoogleSTTService` | Its streaming recognition is gRPC only. Gemini's speech-to-text is `pipecat.gemini_live`. |
| `KokoroTTSService`, `PocketTTSService`, `PiperTTSService` | They run a model in the process, through libraries that have no equivalent here. |
| AWS credentials from a profile, the environment or the instance | `nvidia_sagemaker_http_tts` takes a key. |
| Google service account credentials | `google_http_tts` takes an access token, which the application renews, as `pipecat.google` does. |
| Raising for a missing key or voice when a service is made (Bland, XTTS) | A constructor here cannot fail. The provider's refusal, or the first text, reports it. |
| Event handlers, tracing, logging, with its warnings about settings, languages, models and plain HTTP | As in `pipecat.tts`. |
| Deprecated API (`InputParams`, `params=`, constructor arguments that became settings) | Upstream is removing it. |

## Differences

- Google over HTTP is asked with REST, where upstream's client uses gRPC. The recording is the JSON of upstream's request.
- An XTTS request that fails raises out of upstream's service, which loses the frame it was at, such as the end of the
  response. Here the error is reported in the same words, and nothing is lost.
- Errors of a refused request leave out what only the response's headers say: Camb's list them all, and Mistral's name a
  content type other than JSON.
- A refusal from SageMaker is named by the response's body, or by its status. Upstream prefers the name in a header.
- Groq's audio may be a WAV file of any PCM or float format. Upstream passes on samples that are not 16 bits as they are.
- Bland's WebSocket closes right after `close` is sent. Upstream waits up to 5 seconds for `done`. A session that Bland
  does not accept in time is reported in words of the port's, where Python's timeout has none.
- Fields that are null or of the wrong type count as absent, as in `pipecat.tts`. So do an Async AI message without a
  `context_id`, for which upstream opens a context without a name that holds up all playback until it times out, and
  Plivo's audio for a context whose name is not UTF-8.
- The words after the prefix are the port's when a response cannot be read: a Mistral event its SDK refuses, a MiniMax
  event that is not UTF-8, a Google response that is not JSON, and a file from Groq that is no WAV.
- When Resemble AI refuses the key on an open connection, upstream opens a new one twice, and the first is left unused.
  The port opens one.
- XTTS studio speakers that cannot be fetched or read are reported as an error. Upstream only logs it.
- `nvidia_sagemaker_http_tts` without a key reports no usage for the text it could not ask for. Upstream does.
- Redirects are not followed. The SDKs of Camb and Mistral do.
- Gemini's requests go out with `alt=sse` and no SDK versions in their headers.
