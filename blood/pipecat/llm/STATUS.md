# Status: llm

Ported from upstream: `services/ai_service.py` and `services/settings.py` (the LLM parts), `services/llm_service.py`,
`services/async_tool_llm_extension.py`, `services/openai/base_llm.py` and `llm.py`, `turns/speculation_gate.py`,
`utils/async_tool_cancellation.py`, `utils/text/speakers.py` (the instruction), and the retry, timeout and SSE
behaviour of the OpenAI Python SDK that upstream relies on.

`tools/oracle/llm.py` records upstream's behaviour in `testdata/llm`: request bodies, step scripts, and generated
scripts. `oracle_tests.blood` replays them and compares every frame, request and usability flag, step by step.

## Using it

- `LLMService.new(dialect, handler, settings, options)` is the processor. `OpenAIDialect` is a config struct for any
  Chat Completions provider; another wire format implements `Dialect`. `NoTools` is the handler for a service without functions.
- Functions run in a `ToolHandler`. A call that returns `.Pending` is finished with `LLMService.resolve_call` or
  `fail_call` followed by `Pipeline.advance(0)`, or with a `FunctionCallResult` frame carrying its id. The frame is an ordinary
  one, so it waits while a response streams; the method does not.
- `inference_request` and `inference_text` are the two halves of upstream's `run_inference`.

## Different by design

- Settings are one name-to-JSON map, the shape an `LLMUpdateSettings` frame carries. An absent name is `NOT_GIVEN`,
  and unknown names, upstream's `extra`, sit beside the known ones. `apply_update` returns names without old values.
- Retries wait the full backoff; the SDK shortens each by a random 0 to 25%, which would make a pipeline unrepeatable.
- A `Retry-After` header holding an HTTP date gets the usual backoff.
- The SDK's 5 second connect timeout is the driver's to apply. The 600 second read timeout is applied here.
- After `[DONE]` the response is left to run dry, and later events are ignored.
- An update addressed to another service is forwarded once. Upstream pushes it twice.
- The `transcript` of audio output becomes text. Upstream means to do this, but the installed SDK's object has no `get`,
  so it raises instead.
- A failed call's `error` is the handler's message; upstream puts the exception's class name in front.
- Group ids are derived from the service's name and a frame id instead of a UUID.
- An event that is not JSON is reported in different words.
- Tools' handlers get the context the model saw last. Upstream keeps the context of each call's own response, which differs
  only for calls still queued in a sequential service when another response arrives.

## Not ported

| Upstream | Reason |
|---|---|
| Time to first answer token | The kernel's `MetricsValue` has no variant for it; replays leave it out of the comparison |
| `BaseLLMExtension` in general, turn completion, expressive conversation | Separate features built on the service; the async tool extension is built in |
| Handlers carried by `FunctionSchema` and direct functions, with their automatic registration, tool cleanup and `@tool_options` | The kernel's `ToolSchema` has no handler, and Blood cannot inspect a function |
| Custom provider tools in a context | The kernel's `LLMContext` has no place for them; `extra` settings can add request fields |
| Downloading `file_url` attachments and checking hosts | Needs I/O while building a request; the context area lists what to fetch. An image URL passes through, and data URLs work |
| Removing a rejected attachment from the shared context | A context travels by value. The error's category (`Application`) tells the owner to do it |
| Event handlers such as `on_function_calls_started` and `on_completion_timeout` | The frames and errors carry the same facts |
| `WebsocketLLMService` | For providers over WebSockets, none of which is in this area |
| Subclasses for individual compatible providers | `OpenAIDialect` has the switches they set |
| Deprecated constructor parameters and flags, log lines, tracing | |
