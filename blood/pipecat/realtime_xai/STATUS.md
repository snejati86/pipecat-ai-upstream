# Status: realtime_xai

Ported from upstream: `services/xai/realtime/{llm,events}.py`, `services/inworld/realtime/{llm,events}.py`, and
`adapters/services/grok_realtime_adapter.py` and `inworld_realtime_adapter.py`.

## Using it

- `VoiceLLMService.new(dialect, handler, settings, options)` is the processor. `GrokRealtime.new(api_key)` and
  `InworldRealtime.new(api_key)` are dialects. Upstream's `llm_model`, `voice`, `tts_model`, `stt_model` and `auth_type`
  are fields of the latter.
- `settings` are JSON: `model`, `system_instruction`, `temperature` and `session_properties`, which `GrokSession` and
  `InworldSession` write with `to_json()`.
- `register_function`, `register_catch_all`, `resolve_call`, `with_tools`, `set_audio_input_paused`, `send_client_event`,
  `delete_conversation_item`, `reset_conversation`, and for Grok `force_message`. After calling one, run
  `Pipeline.advance(0)`.
- `take_warnings` has what upstream logs. `take_events`, with `VoiceOptions.record_events`, has the calls of its event
  handlers.

The two protocols are close to each other and further from OpenAI's, so they have a service of their own on
`pipecat.openai_realtime.RealtimeBase`, `RealtimeAdapter` and `pipecat.context.RealtimeContextSync`. `VoiceRules` and the
methods of `VoiceDialect` hold what sets them apart. `Shape` describes messages as data: which events are well-formed
(`check_event`), and what session properties written by hand mean (`Shape.read`).

## How it is checked

`tools/oracle/realtime_xai.py` runs upstream against a fake server on a virtual clock, and records every message, frame
and event handler call of written and random conversations in `testdata/realtime_xai`. The tests replay them step by
step. Given a number of cases and a seed, the script prints more: of 1300 others, 1298 agree in every step when contexts
tell of their edits, as the ones of `pipecat.aggregators` do. The other two, and 4 more of the 1300 when contexts do not
tell, differ in where an edit and a call come that the context has not shown yet, which is what
`pipecat/openai_realtime/STATUS.md` says about copies of the context. Verdicts on events agree for 3802 whole and spoiled
ones, and session properties for 5918.

An independent review compared 3600 conversations of another generator, with more settings updates, odd items and usage, lost
connections and other rates, when contexts tell of their edits. 13 differ: 5 by the same limit, 4 in Grok audio without a
format and 2 in the order of an error, both described below, and 2 where two running calls had the same id. Numbers in
strings with `_` in them, and those past 64 bits, are not read as numbers.

## Different by design

- What `pipecat/openai_realtime/STATUS.md` says about edits and copies of the context, `reset_conversation` and errors of
  invalid JSON arguments holds here too.
- Grok audio of a session whose output has no format, after settings that name one without the other, is taken to be at
  24 kHz, which is xAI's default. In upstream the task that receives ends.
- When a connection is lost while a function call's frames go out, the error about sending comes after both copies of
  the frame. In upstream it comes between them.
- Audio that is not base64 is ignored with a warning. In upstream it ends the task that receives, too.
- Session properties that upstream's models would refuse are reported in `take_warnings`, and what does not fit goes out
  as it is, for the provider to refuse.
- A tool in a provider's format that has no `type` goes out as it is. Upstream takes any such object for a web search.
- `force_message`, `delete_conversation_item` and `send_client_event` go out when timers next run.
- An event of the provider's whose item has no id gets one of ours, as in upstream, but it is not in what
  `take_events` returns as the item.
- When Grok's event about a call has an empty name, the name of the call's item is used. Upstream looks for a function
  without a name.

## Not ported

- `session_properties` as a constructor argument, which upstream has deprecated.
- `llm_with_backend_role_objection` and `accepts_intermediate_function_call_results`: nothing here asks for them yet.
  Inworld drops intermediate results as upstream does, with a warning.
- Tracing decorators.
- Handlers within a context's tools: functions are registered with the service.
