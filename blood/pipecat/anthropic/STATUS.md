# Status: anthropic

Ported from upstream: `services/anthropic/llm.py`, `adapters/services/anthropic_adapter.py`, and the parts of Anthropic's
Python SDK (1.17.0) they rely on: which arguments become body, header or query, its reading of server-sent events, error
texts, and retries.

`tools/oracle/anthropic_llm.py` records upstream's behaviour in `testdata/anthropic`: model ids, 225 requests (100 of
generated contexts), logged contexts, and 123 step scripts (45 generated). `oracle_tests.blood` replays them and compares
every request, frame, usability flag and warning, step by step. Contents of the function call frames after
`FunctionCallsStartedFrame`, and the seconds in metrics, are not compared; the latter have tests of their own.

## Using it

- `LLMService.new(AnthropicDialect { api_key }, handler, anthropic_settings(model), options)` is the processor.
- `inference_request` and `inference_text` are the two halves of `run_inference`; `stop_warning(body)` says whether the
  answer was cut short. Summaries need nothing more.
- Tools that Anthropic runs, such as web search, are sent as the extra setting `tools`, as upstream. Their calls and results
  pass without frames; the text that follows comes out as usual.
- `AnthropicAdapter` converts a context by itself. Its `base.files` holds files Anthropic cannot fetch.

## Same as upstream, and worth knowing

- Of several `tool_use` blocks in one response only the last is run, though tool use can come in parallel.
- `betas` among the extra settings has no effect on streamed responses, only on `inference_request`.
- The context's `tool_choice` and custom tools are ignored. `tool_choice` works as an extra setting.
- An interrupted response reports an estimate of its output tokens.
- A read timeout while a response streams ends it without an error frame.

## Different by design

- Settings are one flat name-to-JSON map (see `pipecat/llm/STATUS.md`); upstream's `extra` sits beside the known names.
- Upstream logs early stops. Here they collect in `AnthropicDialect.warnings`; a summary's early stop is not noted.
- JSON that does not parse, a file nobody fetched, and content that is neither text nor a list are reported in different
  words.
- `thinking` is sent as it is given. Upstream drops fields other than `type`, `budget_tokens` and `display`, unless it comes
  through `extra`, which here is the same place.
- `model` and `max_tokens` in upstream's `extra` change the request alone. Here they are the settings of that name, so the
  model also decides about prefill and thinking, and the `max_tokens` of an inference wins.
- A streamed part, or a block of a whole response, of a kind the SDK does not know and without `text` is passed over.
  Upstream takes it for text that is missing: it pushes a text frame without text and then fails, or finds no answer.
- A successful answer to a summary request that is not JSON counts as empty; upstream reports what Python trips over.
- Error texts are not searched for credentials. Upstream's `ErrorFrame` replaces them with `[REDACTED]`, for every service;
  that belongs into the kernel's `push_error`.
- Retries wait the full backoff, without the SDK's random shortening.
- The SDK also refuses, for some old models, whole responses longer than a limit of the model's own. Here only its general
  limit of ten minutes applies; Anthropic answers the others with an error.
- A null `max_tokens` is left for Anthropic to reject in an inference too. Upstream fails on it with a Python type error.
- `timeout` among the extra settings only lifts that limit; it does not change the timeouts.

## Not ported

| Upstream | Reason |
|---|---|
| Downloading `file_url` attachments and checking hosts | Needs I/O while building a request; `pipecat.context.pending_files` lists what to fetch |
| Removing a rejected attachment from the shared context | A context travels by value. The error's category (`Application`) tells the owner to do it |
| A client passed in by the application (Bedrock, Vertex) | They sign requests and name models differently, so each is a dialect of its own; `base_url` and `default_headers` serve proxies |
| Credentials from the environment or profile files | The key is a field; reading the environment is the application's |
| Log lines about thinking defaults and models upstream does not list; the deprecation warning for system messages in a context | Blood processors do not log |
| `InputParams` and other deprecated constructor parameters, tracing | |
