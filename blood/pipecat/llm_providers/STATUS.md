# Status: llm_providers

Ported from upstream: the OpenAI-compatible services in `services/{azure,baseten,cerebras,crusoe,deepgram,deepseek,
fireworks,groq,inception,mistral,modal,nebius,novita,nvidia,ollama,openrouter,perplexity,qwen,sambanova,sarvam,smallest,
together,xai}/llm.py` with their adapters, `services/openai/responses/llm.py` (HTTP and WebSocket),
`PerplexityAgentHttpLLMService`, and `adapters/services/open_ai_responses_adapter.py`.

`tools/oracle/llm_providers.py` and `tools/oracle/llm_responses.py` record upstream's behaviour in
`testdata/llm_providers`: the requests its clients were about to send, and step scripts of streams, connections and
messages. The tests replay them and compare every request, frame, message and usability flag. No provider was called:
requests are checked against upstream's, not against the live APIs. `llm_responses.py <dir> <seed> <count>` records
random WebSocket scripts to `<dir>`, in the same form; those are not kept here. `llm_providers_verify.py` records more cases,
most of them generated: a seed and a count after the directory make others. Hundreds of each kind were compared that way,
and a few are kept.

## Using it

- `chat_service(.Groq, ProviderOptions { api_key }, settings, handler, service_options)` is a `pipecat.llm.LLMService`.
  `connect` gives only its dialect and settings. `CHAT_PROVIDERS` lists the providers.
- `responses_service` is OpenAI's Responses API over a WebSocket, `responses_http_service` the same over HTTP, and
  `perplexity_agent_service` Perplexity's Agent API. The first is a `ResponsesService`, whose `inner` is the `LLMService`.
- `run_inference` is `inference_request` and `inference_text` for all of them. As upstream, it always goes over HTTP.
- A setting of a provider's own, such as Sarvam's `wiki_grounding`, goes by its name in the settings map.

## Different by design

- Nothing reads the environment. The application passes keys; `modal_api_key` combines Modal's as upstream does.
- Modal and Sarvam route by a random id that upstream makes up. Here the application passes `ProviderOptions.session_id`,
  for which `session_id()` makes one. Without it the header is left out.
- Azure's `token_provider` is a callable. Here `entra_token` is the token itself, so a service lasts as long as the token.
- Settings are one map, so a provider's setting and an extra field of the same name are the same thing. Upstream lets both
  be given, and for Sarvam's `reasoning_effort` treats them differently.
- The Responses adapter passes a file's `http(s)` URL on, as upstream does with a public one. Upstream looks the host up to
  tell; here the application does, with `pending_files` and `FileCache.set_reachability`. Content it has put in the cache for
  an address that is not public goes inline.
- A WebSocket message that is not a JSON object ends the response as upstream, but is reported in different words. Fields of
  the wrong type count as missing, in every provider's events. Upstream passes some on as they are, and ends the response
  with a Python exception for others.
- The counts of xAI's usage stop at the largest `u64` when added.
- Errors that quote a Python exception have the words of the driver instead, where the driver gives any.

## Not ported

| Upstream | Reason |
|---|---|
| Warnings and log lines, such as for a model that takes no `reasoning`, a default effort in use, or why a response was empty | The areas do not log. The error frames are the same |
| `on_completion_timeout` and `on_connection_error` | The error frames carry the same facts |
| Deprecated constructor arguments and class aliases | |
| Citations of Perplexity's Sonar | Upstream does not read them either |
| Encrypted reasoning elided in the service's own log of a context | There is no such log. `ResponsesAdapter.messages_for_logging` elides it |
