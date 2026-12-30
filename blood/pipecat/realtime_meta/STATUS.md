# Status: realtime_meta

Ported from upstream: `services/meta/realtime/{llm,events}.py` with `adapters/services/meta_realtime_adapter.py`,
`services/zoom_ai/realtime/{llm,events}.py`, `services/rime/realtime/*`, and what the last one uses of Rime's published
SDK (`rimelabs_sdk/realtime` and `_pcm.py`): the protocol, the session, its requests and its limits.

## Using it

- `MetaRealtimeLLMService.new(api_key, handler, settings, MetaOptions { .. })` is Muse Realtime Voice. With delegation,
  carry out what `take_backend_requests` returns and tell of it with `report_backend`.
- `ZoomAIRealtimeLLMService.new(ZoomRealtime.new(api_key), handler, settings, RealtimeOptions { .. })` is Zoom's Voice
  Agent, a dialect of `pipecat.openai_realtime` in a service that also reconnects.
- `RimeRealtimeLLMService.new(api_key, handler, settings, RimeOptions { .. })` is Prism. One instance is one
  conversation: it does not reconnect, as upstream's doesn't.

Settings are JSON, with the names of upstream's settings classes. Functions are registered with `register_function`,
and what one that answers later has to say goes to `resolve_call`. The services warn and tell through `take_warnings`
and `take_events`. After calling a method, run `Pipeline.advance(0)`.

Meta's and Rime's protocols are their own, so these services stand on `RealtimeBase` and
`pipecat.context.RealtimeContextSync`, as `LiveLLMService` does.

## How it is checked

`tools/oracle/{meta,zoom,rime}_realtime.py` run upstream against a fake server on a virtual clock, and record every
message and frame of written and random conversations in `testdata/realtime_meta`. The tests replay them step by step.
Given a number of cases and a seed, the scripts print more, which `META_CASES`, `ZOOM_CASES` and `RIME_CASES` bring to
the tests, at least once: `rime_realtime.py N SEED values` prints values, which `RIME_VALUES` brings. The Rime script
needs `RIME_SDK`, the directory of Rime's SDK. A replay stops at the first step that differs, so what comes after it in
such a conversation is not compared. With the code as it is:

- Meta: 998 of 1000 conversations agree in every step (seed 11). In one, a timer and audio fall on the same instant and
  come in the other order. In the other, the application's backend refuses work in the moment a lost session ends:
  upstream still reports that, here nothing does. Before that 4000 odd events and contexts were read alike.
- Zoom: 991 of 1000 agree (seed 11). In all nine a message was put into the context without a frame before the service
  reconnected, which a copy of the context can't show.
- Rime: 980 of 1000 agree (seed 2). In 13, the results of cancelled calls and the message that stops a reply go out in
  the other order; in two, a result and a request for a reply; in three, a request for a reply falls on the instant of
  the shutdown deadline. The last two are `EndFrame` after an error, below. 8000 spoiled events are read or refused
  alike, and so are the 14 cases of what is kept at most (`rime_realtime.py limits`).

Later runs with spoiled events in the conversations (odd types, huge and negative numbers, broken JSON; 2200 of Meta,
1500 of Zoom, 1500 of Rime) and about 1450 written ones on audio, usage, close codes, long text and the end of the
pipeline in every state found no differences but those below and in `openai_realtime/STATUS.md`, and no message that
stops a service.

## Different by design

What `openai_realtime/STATUS.md` says of copies of the context holds here too. Besides:

- Zoom: upstream's receiving task dies of a failed assertion when a reply is due and there was no context. Here the
  service goes on. The recorded random conversations end before that.
- Meta and Zoom: when the rate of the user's audio changes, resampling starts over. Upstream's resampler raises.
- Meta and Zoom: `NaN` and `Infinity` are not JSON here, so an event with one is ignored. Of a key that is there twice
  in a function's arguments both stay, where Python keeps the last. A negative count of tokens reads as none.
- Meta: a setting of a wrong type (`voice: 5`) is sent as it is. Upstream reports its model's validation error.
- Meta: with `timeout_secs` below the five seconds that work waits for the backend to attach, work that times out has
  failed once and for all. Upstream goes on waiting, takes no event meanwhile, and then says a second time that it failed.
- Zoom: a user's audio frame that ends within a sample loses the odd byte when it is resampled. Upstream reports an
  error and drops the frame.
- Rime, after an error that ends the conversation: `EndFrame` passes at once. Upstream waits for replies that can't
  end any more, up to five seconds, and also still connects if the first context comes only then. It may also still
  send the request for a reply that waited, and measure a time to the first byte at the next interruption.
- Rime: `CancelFrame` passes at once. Upstream first waits for the answer to a request on its way, up to `request_s`.
- Rime: a failed transcription is reported as `code: message`. Upstream shows the `repr` of the SDK's object.
- Rime: tools that a settings update brings stay with the service, for frames carry copies of the context. A context
  brings its tools only if they changed since the context before it. Upstream writes them into the shared context.
- Rime: a whole number may be written `2.0`, and an event with `NaN` is refused with the words for invalid JSON.
- Rime: settings that are not valid fail in `new` or when the conversation opens, as upstream, with `RimeError` or an
  error frame. Upstream raises `ValueError` and the SDK's errors.

## Not ported

- Of Rime's SDK, what the service does not use: reviews of what Prism is about to say, typed input, reading the
  history, clearing audio, its own conversation loop, and its check for more than 128 requests at once, which the
  service's own limits come before. So is the limit of 1 MiB for a message, which is up to the transport.
- A Rime client of the application's own.
- `register_direct_function`, and handlers within a context's tools. Functions are registered with the service.
- Meta's `llm_with_backend_role_objection`: `pipecat.llm_workers.LLMWithBackend` does not ask a service whether it objects.
- Tracing decorators.
