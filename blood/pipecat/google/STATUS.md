# Status: google

Ported from upstream: `services/google/llm.py`, `utils.py`, `frames.py`, `image.py`, `interactions/llm.py`, the Vertex AI
variants of both services, `adapters/llm/services/gemini_adapter.py` and `gemini_interactions_adapter.py`, and the REST
requests, SSE parsing, retries, error texts and continuation of the google-genai SDK that upstream relies on.

`tools/oracle/google.py` points upstream at a local server and records in `testdata/google` the requests, step scripts, generated
scripts, images and model rules. `oracle_tests.blood` replays them and compares every frame, request and usability flag, step by step.

## Using it

- `LLMService.new(GeminiDialect.new(client), handler, google_settings(GEMINI_DEFAULT_MODEL), options)` is `GoogleLLMService`.
  `InteractionsDialect` instead of `GeminiDialect` is `GoogleInteractionsLLMService`.
- `GoogleClient.with_key(key)` reaches the Gemini API. `GoogleClient.for_vertex(VertexTarget { project, access_token })` reaches
  Vertex AI, where `VERTEX_DEFAULT_MODEL` is the default model.
- A Vertex AI access token lasts an hour. The application gets one, for example with `gcloud auth print-access-token` or from the
  metadata server, and renews it in `service.dialect.client.vertex`; the next request uses it.
- `GoogleImageGenService.new(name, client, settings)` makes images of `Text` frames.
- Settings include `thinking`, `safety_settings` and `use_provider_thinking_default` under upstream's names, in the JSON that an
  `LLMUpdateSettings` frame carries. `tools` and `tool_config` are fields of the dialect, as is `files`, where the application
  stores files behind URLs that Google does not fetch itself.
- A search response goes downstream as an `OutputTransportMessage` with the `bot-llm-search-response` message that upstream's
  `GoogleRTVIObserver` sends to clients. `LLMSearchResponse.from_message` reads it back.

## Different by design

- The kernel has no `LLMSearchResponseFrame`, hence the transport message above. Missing scores are an empty list, not null.
- Generated and decoded images are always RGB. Upstream labels the bytes of a transparent or grey picture in a response "RGB"
  without converting them.
- A function call without an id gets one derived from the frame and the call instead of a UUID.
- Retries wait the full backoff, without the SDK's random part.
- The Interactions client does not repeat a request whose connection was lost before the response began. Upstream repeats it when the
  connection was refused, but not when it broke; the transport reports both the same way.
- Errors of the transport, damaged data URLs, call arguments that are not JSON and bytes that are not UTF-8 are reported in other words.
- The image service closes its request on an interruption.

## Not ported

| Upstream | Reason |
|---|---|
| Service-account keys, application default credentials and token renewal for Vertex AI | The packages offer no RS256 signing, so the application supplies the access token |
| Removing a rejected attachment from the shared context | A context travels by value. The error's category (`Application`) tells the owner to do it, as in `pipecat.llm` |
| Following a `CONTINUATION` in `run_inference` | It takes a second request, and `inference_request` and `inference_text` are the halves of one |
| Log lines: finish reasons, ignored thinking budgets and settings, models without a thinking default | Nothing here logs. `adapt_schema` returns its notes |
| `http_options` other than the host and headers; `negative_prompt` of images | The first has no use here, and Gemini models take no negative prompt |
| Custom clients, deprecated constructor parameters and flags, tracing | |
| The other services in `services/google`: Live, STT, TTS, RTVI observer as a class | Not in this area |
