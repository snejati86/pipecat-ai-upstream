# Status: llm

Ported from upstream: `services/ai_service.py` and `services/settings.py` (the LLM parts), `services/llm_service.py`,
`services/async_tool_llm_extension.py`, `services/openai/base_llm.py` and `llm.py`, `turns/speculation_gate.py`,
`utils/async_tool_cancellation.py`, `utils/text/speakers.py` (the instruction), and the retry, timeout and SSE
behaviour of the OpenAI Python SDK that upstream relies on.

`tools/oracle/llm.py` records upstream's behaviour in `testdata/llm`: request bodies, step scripts, and generated
scripts. `tools/oracle/llm_edges.py` does the same for hostile streams, odd headers, damaged contexts, and pipelines in
which contexts queue, requests fail and frames are uninterruptible. `oracle_tests.blood` replays them and compares every frame, request and usability flag, step by step.

## Using it

- `LLMService.new(dialect, handler, settings, options)` is the processor. `OpenAIDialect` is a config struct for any
  Chat Completions provider; another wire format implements `Dialect`. `NoTools` is the handler for a service without functions.
- Functions run in a `ToolHandler`. A call that returns `.Pending` is finished with `LLMService.resolve_call` or
  `fail_call` followed by `Pipeline.advance(0)`, or with a `DeferredFunctionCallResult` frame carrying its id: a system
  frame, so it does not wait while a response streams. An id the service does not know passes on.
- A handler that wants to push frames gives them in `ToolHandler.take_frames`, with their directions.
- A dialect whose service differs from OpenAI's in error texts, retry limits or the order of reports says so in
  `Dialect.policy`, and may override `error_prefix`, `error_message`, `final_usage` and `settings_frame`.
  `pipecat.anthropic` does all of it.
- A dialect outside this namespace builds on `SseParser.new()`, and a service that is no `LLMService` on `Output.new`,
  `Calls.new` and `SpeculationGate.new`.
- A provider with its own stream format, retries or time limits overrides `Dialect`'s `policy`, `read`, `read_end` and
  `end_stream`; `StreamEnd.Continue` sends another request within the same response. `pipecat.google` is the example.
  `start_exchange` makes a single request with the same retries.
- The providers compatible with OpenAI, and OpenAI's Responses API, are in `pipecat.llm_providers`. `Dialect` has defaulted
  methods for what they need: `end_response`, `keeps_call`, `check_settings`, `conversion_message`, and `send` with `abandon`
  for a request that does not go over HTTP.
- `inference_request` and `inference_text` are the two halves of upstream's `run_inference`. `Inference` carries the
  request between them, with its retries and timeouts, for a processor other than the service.

## Different by design

- Settings are one name-to-JSON map, the shape an `LLMUpdateSettings` frame carries. An absent name is `NOT_GIVEN`,
  and unknown names, upstream's `extra`, sit beside the known ones. `apply_update` returns names without old values.
- Retries wait the full backoff; the SDK shortens each by a random 0 to 25%, which would make a pipeline unrepeatable.
- A `Retry-After` date is read in the standard form (`Fri, 31 Dec 1999 23:59:59 GMT`); other forms get the usual backoff.
- The SDK's 5 second connect timeout is the driver's to apply. The 600 second read timeout is applied here.
- After `[DONE]` the response is left to run dry, and later events are ignored.
- An update addressed to another service is forwarded once. Upstream pushes it twice.
- The `transcript` of audio output becomes text. Upstream means to do this, but the installed SDK's object has no `get`,
  so it raises instead. As in upstream's code, it does not end the time to the first answer token.
- A failed call's `error` is the handler's message; upstream puts the exception's class name in front.
- Group ids are derived from the service's name and a frame id instead of a UUID.
- An event that is not JSON, not an object or not UTF-8 ends the response as upstream, but is reported in different words.
- Usage without its three counts is left out. Upstream ends the response with an error.
- `NaN` and `Infinity` in a call's arguments are not JSON here, so the call is dropped. Python accepts them.
- `timeout` among the extra settings is taken for the SDK's argument and not sent, but has no effect.
- Calls start as soon as their response ends, before anything queued behind it is handled. Upstream runs them in tasks, so the
  event loop decides the order, and with it whether a speculation queued behind the response holds their frames.
- When one response cancels the same call twice, the results come in the order of the requests. Upstream's order varies.
- In a summary's transcript, message content that is an object is written as JSON, not as Python prints it.
- Tools' handlers get the context the model saw last. Upstream keeps the context of each call's own response, which differs
  only for calls still queued in a sequential service when another response arrives.

## Not ported

| Upstream | Reason |
|---|---|
| Expressive conversation | A separate feature. `BaseLLMExtension` and turn completion are in `pipecat.extensions`, on the hooks in `hosting.blood`; the async tool extension is built in |
| Handlers carried by `FunctionSchema` and direct functions, with their automatic registration, tool cleanup and `@tool_options` | The kernel's `ToolSchema` has no handler, and Blood cannot inspect a function |
| Downloading `file_url` attachments and checking hosts | Needs I/O while building a request; the context area lists what to fetch. An image URL passes through, and data URLs work |
| Removing a rejected attachment from the shared context | A context travels by value. The error's category (`Application`) tells the owner to do it |
| Event handlers such as `on_function_calls_started` and `on_completion_timeout` | The frames and errors carry the same facts |
| `WebsocketLLMService` | `pipecat.llm_providers.ResponsesService` is the one that is ported, over `Dialect.send` and `pipecat.stt.WsLink` |
| Deprecated constructor parameters and flags, log lines, tracing | |
