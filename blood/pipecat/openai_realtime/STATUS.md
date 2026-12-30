# Status: openai_realtime

Ported from upstream: `services/openai/realtime/{llm,events}.py`, `services/openai/live/{llm,events}.py`,
`services/azure/realtime/llm.py`, `adapters/services/open_ai_realtime_adapter.py`, `open_ai_live_adapter.py`, and
`services/realtime_context_sync.py`.

## Using it

- `RealtimeLLMService.new(dialect, handler, settings, options)` is the processor. `OpenAIRealtime` and `AzureRealtime`
  are dialects. `SessionProperties` writes the `session_properties` of the settings.
- `LiveLLMService.new(api_key, handler, settings, options)` is the Live API. With `.Client` delegation, carry out what
  `take_backend_requests` returns and tell of it with `report_backend`.
- Both warn and tell through `take_warnings` and `take_events`. After calling a method, run `Pipeline.advance(0)`.

A provider that speaks OpenAI's protocol implements `RealtimeDialect`: only `label` and `endpoint` have no default.
Session properties, sample rates, event names, error levels, what an interruption sends, and what the conversation can
be made to do (`SyncOptions`) are its methods. One with a protocol of its own builds on `RealtimeBase` (functions,
metrics, settings, connection, holding frames while connecting), as `LiveLLMService` does, and on `ContextSync` with a
`SyncTarget`. `pipecat/llm/embed.blood` is what this needs of `pipecat.llm`.

## How it is checked

`tools/oracle/openai_realtime.py`, `openai_live.py` and `realtime_context_sync.py` run upstream against a fake server
on a virtual clock, and record every message and frame of written and random conversations in `testdata/openai_realtime`.
The tests replay them step by step. Given a number of cases and a seed, the scripts print more. What was found with
those: 697 of 700 realtime conversations, 796 of 800 live ones and over 98% of 1500 for the sync alone agree in every
step. The rest is under "Different by design".

## Different by design

- **Edits and copies of the context.** Upstream shares one context object. Here frames carry copies, so the sync must
  know which edits a copy has applied. Aggregators can say so: the ids of the `realtime_patch`es they applied, as the
  list `applied_realtime_patches` in the metadata of context, attach and message-written frames. Without it the sync
  takes the number that explains the copy best, which can be wrong when an edit and something else came between two
  copies. The next copy puts it right.
- A patch finds messages by value. If a call's result changes a message that an edit removes or adds after, before the
  context applies the edit, that part of the edit is lost. One recorded case, 11/34 of `sync.json`, shows it.
- `reset_conversation` starts from the last context a frame brought.
- `LLMUpdateSettings` for another service passes on once. Upstream sends it on twice.
- A server event that is not JSON is ignored with a warning. In upstream it ends the task that receives.
- The Live service does not wait for `session.closed` when the connection is already gone. Upstream waits ten seconds.
- A backend's refusal of a request arrives after the call, as an event, so provider events that waited for the backend
  to attach come first. Calls that time out at the same moment are cancelled in the order they were made.
- Azure's token provider is `AzureRealtime.set_token`. Upstream calls it for each connection.
- Errors of invalid JSON arguments do not have Python's wording.
- Upstream's typed events are not here: the services read the fields they use.

## Not ported

- `OpenAIRealtimeTTSService` of `services/openai/tts.py`, another service on the same protocol, and its test.
- Tracing decorators, and the usage the Live API counts in seconds, which upstream only logs.
- Handlers within a context's tools: functions are registered with the service.
- `pipecat.extensions` has a port of `realtime_context_sync.py` too. One of the two should go.
