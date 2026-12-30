# Status: google

Ported from upstream: `services/google/llm.py`, `utils.py`, `frames.py`, `image.py`, `interactions/llm.py`, the Vertex AI
variants of both services, `adapters/llm/services/gemini_adapter.py` and `gemini_interactions_adapter.py`, and the REST
requests, SSE parsing, retries, error texts and continuation of the google-genai SDK that upstream relies on.

`tools/oracle/google.py` points upstream at a local server and records in `testdata/google` the requests, step scripts, generated
scripts, images and model rules. `oracle_tests.blood` replays them and compares every frame, request and usability flag, step by step.
`tools/oracle/google_verify.py` adds odd settings, tools, schemas, events and interruptions, which `verify_tests.blood` replays. The
first line of a recording holds the values that occur more than once. Run both recorders with `python -I`.

## Using it

- `LLMService.new(GeminiDialect.new(client), handler, google_settings(GEMINI_DEFAULT_MODEL), options)` is `GoogleLLMService`.
  `InteractionsDialect` instead of `GeminiDialect` is `GoogleInteractionsLLMService`.
- `GoogleClient.with_key(key)` reaches the Gemini API. `GoogleClient.for_vertex(VertexTarget { project, access_token })` reaches
  Vertex AI, where `VERTEX_DEFAULT_MODEL` is the default model.
- A Vertex AI access token lasts an hour. The application gets one, for example with `gcloud auth print-access-token` or from the
  metadata server, and renews it in `service.dialect.client.vertex`; the next request uses it.
- `GoogleImageGenService.new(name, client, settings)` makes images of `Text` frames and of the other frames that upstream derives from `TextFrame`.
- `extra` settings take the SDK's names in snake or camel case. A name the SDK does not know, or that only the other API has, fails
  the request before it is sent. A function's schema may hold only what the SDK's `Schema` has: not `$ref`, `const` or `oneOf`.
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
- Errors of the transport, damaged data URLs, call arguments that are not JSON, bytes that are not UTF-8, pictures that cannot be read
  and what pydantic finds wrong with a request or a response are reported in other words.
- An error inside a Gemini stream that has no numeric code is reported as the SDK words an unknown one. Upstream reports the Python
  `TypeError` that its SDK runs into.
- The image service closes its request on an interruption. A prompt in a system frame waits for the one before it, where upstream
  makes both at once, and an interruption drops it.
- MIME types of URLs come from a fixed table: Python's own, with the media types of a usual `/etc/mime.types`. Upstream depends on
  the machine's.
- JSON nested deeper than 128 levels counts as not JSON.

## Not ported

| Upstream | Reason |
|---|---|
| Service-account keys, application default credentials and token renewal for Vertex AI | The packages offer no RS256 signing, so the application supplies the access token |
| Removing a rejected attachment from the shared context | A context travels by value. The error's category (`Application`) tells the owner to do it, as in `pipecat.llm` |
| Following a `CONTINUATION` in `run_inference` | It takes a second request, and `inference_request` and `inference_text` are the halves of one |
| Value types of `extra` settings, and response fields that nothing here reads | Only names and structure are checked. The API refuses wrong values itself |
| `$defs` and null variants of `response_schema`, times in `time_range_filter` | The SDK inlines and rewrites these for Python types. `response_json_schema` takes any schema, and times go out as given |
| `automatic_continuation: false` | Accepted without effect: responses are always continued |
| PNG files that lack their last bytes | The decoder of the packages refuses them, where Pillow reads what is there |
| Log lines: finish reasons, ignored thinking budgets and settings, models without a thinking default | Nothing here logs. `adapt_schema` returns its notes |
| `http_options` other than the host and headers; `negative_prompt` of images | The first has no use here, and Gemini models take no negative prompt |
| Custom clients, deprecated constructor parameters and flags, tracing | |
| The other services in `services/google`: Live, STT, TTS, RTVI observer as a class | Not in this area |
