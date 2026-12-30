# Status of `pipecat.gemini_live`

Ported: `services/google/gemini_live/{llm,stt,file_api}.py`, `services/google/gemini_live/vertex/llm.py`,
`adapters/llm/services/gemini_live_adapter.py`, what these use of `gemini_adapter.py`, and
`services/realtime_context_sync.py` for a provider that can only add to its conversation's end.

- `GeminiLive.new(endpoint, handler, settings, options)` is the speech-to-speech service. `Endpoint.vertex` makes it the
  Vertex AI one, with that model as the default and that dialect's limits. `handler` runs the functions, as for
  `pipecat.llm.LLMService`.
- `GeminiStt.new(endpoint, name, options, settings)` is the speech-to-text service.
- `FileApi` makes the requests of the File API and reads the answers. The application performs them.
- `GeminiLiveAdapter` and `wire.blood` are the JSON, without any state of a session.

`tools/oracle/gemini_live.py` runs upstream with the google-genai SDK (3.7.0) against a local WebSocket server and records
all that goes in and out into `testdata/gemini_live/`. The tests replay it: setups, conversations, random conversations,
speech to text, contexts, tables and file requests. `gemini_live_verify.py` adds speculative turns and the like, and given a
number it writes that many random conversations to replay from elsewhere, as they would take too much room here.

## Not ported

| Part | Reason |
| --- | --- |
| `LLMSearchResponseFrame` | The kernel has no such frame. `take_search_responses` gives the same data. Upstream's frame waits with a speculative reply, and goes when that is withdrawn. Here the data is there at once. |
| Loading Google credentials for Vertex AI | The core does no I/O. The caller gives a token, and later ones with `set_token`. |
| Event handlers (`on_connected`, `on_disconnected`, `on_connection_error` of the speech-to-text service) | The kernel has no event handlers. |
| Tracing (`traced_gemini_live`, `traced_stt`) | There is no tracing here yet. |
| Deprecated arguments (`model`, `voice_id`, `params`, `InputParams`) | Upstream is removing them. |
| Warnings about the installed SDK's version | There is no SDK. |
| Warnings that belong to upstream's base classes: a service that emits no turn frames, a call of a function that was not advertised, a call that timed out | `pipecat.llm` has none of them. The error frames are the same. |
| Functions that register themselves from their schema's handler | A `ToolSchema` holds no code. Use `register_function`. |

## Differences

- **The context is a value.** Upstream's service and aggregators share one `LLMContext`. Here the service keeps the last
  context it got, adds the turns that `LLMContextUserTurnFrame` and `LLMContextAssistantTurnFrame` report, and applies the
  edits that the aggregators have yet to make. Upstream asks the context which edits it has. Here an edit counts as made
  once a new context has every message it added, as often as expected, and lacks what it removed. Of several edits, the
  latest that looks made settles those before it. An edit that changes nothing visible may be taken for made early, which
  changes nothing, unless it takes back part of an earlier one. Then the rest of the earlier one is missing from the copy until
  the next context comes. What aggregators add without a turn frame, such as function calls and images, is missing from the copy until
  the next context comes, so a session that has to be told its history anew before that will not hear of it.
- Edits travel in the frame's `realtime_patch` as JSON, which `patch_from_json` reads back for an aggregator.
- After the service has given up on connecting, upstream reports `Send error: ..` when something is sent. `WsSendText` has
  no failure event, so here such input is dropped. The recorded case for it is compared without that one error.
- A session that fails to open before the pipeline starts counts as one failure of three, for the speech-to-text service
  too. There upstream lets the exception end the pipeline's setup.
- The SDK checks tool schemas and raises an "Initialization error" for keywords it does not know, such as `oneOf` or `$ref`.
  Here they go to the API, which decides.
- The SDK raises on server JSON with values of the wrong type. Here such a value counts as missing. JSON that does not
  parse, or that has no part the API defines, ends the connection as upstream's does.
- The `x-goog-api-client` header names only Pipecat.
- A base URL with `http` connects without TLS, where the SDK always uses it.
- Any known language code in the settings becomes the API's, such as `es-ES` for `es`. Upstream leaves a plain string alone and
  converts only its `Language` values, which JSON cannot tell apart.
- `user_audio_preroll_secs` of zero keeps nothing. In upstream it keeps everything, by way of `buffer[-0:]`.
- An image that cannot be encoded is reported and the frame goes on. Upstream drops the frame.
- Calls the API gives no ID get `call_N`, where upstream makes a UUID.
- A context that cannot be converted gives an error frame. Upstream only logs it, as an exception in an event handler.
- MIME types come from Python's own table. Upstream also reads the host's `/etc/mime.types`, so that with such a
  file a link to a `.webp` image works there. Here it is an error like any unknown type, unless sent as a `data:` URL.
- A context with an empty list of tools counts as one without. Upstream reconnects for it once when it is the first context.
- When a changed setting makes the speech-to-text service reconnect and that fails, it retries as for any lost connection and
  keeps the user's audio. Upstream reports "reconnect failed" and stays without a session.
- A `responseTokenCount` from Vertex AI is counted, though that API says `candidatesTokenCount`. The SDK ignores it there.
- The File API's key is escaped in every URL. Upstream escapes it for a listing alone.
