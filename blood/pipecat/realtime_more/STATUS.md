# Status: realtime_more

Ported from upstream: `services/ultravox/llm.py`, `services/soniox/omnio/*`, `services/nvidia/omni/llm.py` with
`adapters/services/nvidia_omni_adapter.py`, and `services/openclaw/{client,gateway,frames}.py`.

## Using it

- Ultravox and Omnio are speech-to-speech processors (`ultravox.blood`, `omnio.blood`) on `pipecat.openai_realtime.RealtimeBase`.
- `NvidiaOmniLLMService.new(options, settings, handler, service_options)` hears the user in place of an STT service, or is
  a text LLM with `audio_input: false`. Register functions with its `llm`. `start_multimodal_inference` is
  `run_multimodal_inference`: hand it the events of its operation.
- `OpenClawClient` speaks the Gateway's protocol. `OpenClawGatewayService` is the processor: `send`, `steer`, `abort`,
  and `take_output` for what runs say.
- After calling a method of a service in a pipeline, run `Pipeline.advance(0)`. All of them warn through `take_warnings`.

## How it is checked

`tools/oracle/realtime_more_{ultravox,omnio,nvidia,openclaw}.py` run upstream against fake servers on a virtual clock and
record each message and frame in `testdata/realtime_more`. The tests replay them step by step. Given a number of cases
and a seed, the scripts print random ones. Those run with seeds other than the recorded one, comparing every step:

| Service | Random cases | Differ |
| --- | --- | --- |
| Ultravox | 600 | 0 |
| Omnio | 600 | 2: the 100 ms tick on which a playback position falls, and the order of calls that time out together |
| NVIDIA Omni | 1200 | 0 |
| OpenClaw | 600 | 0, but see its restriction below |

The scripts replace the text of errors about bad JSON, and OpenClaw's empty timeout message, by the port's before comparing.
OpenClaw's compares the frames down and up each in order, not between the two.

A second check ran other random cases, not kept here, that mix ends, cancels, lost connections, refused requests, tool calls
and odd values in at any point: Ultravox 1200, Omnio 1300, NVIDIA Omni 2500 and OpenClaw 1600. What still differs in them is
listed below, or is a tie that upstream settles by the order of its tasks.

## Different by design

Contexts are values here, and upstream shares one object by reference. So:

- NVIDIA Omni answers against the last context a frame brought, plus the replies it made since. Upstream's next turn reads the
  shared context as it starts, so whether it finds the reply just before it depends on how fast the aggregator is. The port
  always includes it, and the recordings have the aggregator write at once. It is also included in full when only a part
  was spoken, until a context says otherwise.
- NVIDIA Omni: a spoken turn sees function calls in progress only once a context frame holds them. A message with a file
  that was refused is known by value, and left out of all later contexts.
- Omnio finds messages added to the context by value and position, not identity.

OpenClaw:

- `send`, `steer` and `abort` are calls, not frames, so they overtake frames that wait for a run to start. The random cases
  give no command while frames wait, as those would differ.
- What a run says is taken with `take_output`, as the kernel has no frames for it.
- A run asked for while reconnecting waits for the connection. A timeout says "timed out", where upstream's text is empty.
- `Cancel` does not wait for the abort's answer, and aborts without an answer at the `End` or `Cancel` are not reported after it.
- There is no limit on the size of a message (upstream: 25 MiB), as `WsConnect` has none.

Others:

- NVIDIA Omni: on an interruption, the response's end and metrics come before the cancellations of function calls. A
  completion timeout is told by its error only, not by an event.
- NVIDIA Omni: an interruption while the `End` waits comes before the `End`. Upstream's order depends on how many turns waited.
- NVIDIA Omni and Omnio: function results that come after a `Cancel` go nowhere, as the kernel stops the processor.
- Omnio: a second `interaction_ready` restarts the playback clock. Upstream then runs two of them side by side. An output index
  beyond 64 bits is taken for none, and a sample rate that isn't positive is ignored.
- Omnio's event, state and playback frames are methods of the service instead, and the `External` turn strategies it
  recommends cannot say that they do not wait for a transcript.
- Ultravox notices a lost connection at its next send. A change of the sample rate within a stream restarts resampling,
  where upstream drops the audio with an error.
- Errors about invalid JSON do not have Python's wording.

## Not ported

- `llm_with_backend_role_objection` of Omnio and Ultravox: the objection to the role of a backend LLM.
- Registering functions given as Python callables: functions are registered with the service.
- Fetching media that a context names by an http(s) URL. The application puts it in the context as data first.
- Transcript parsing in subclasses of the NVIDIA service: a wrapper calls `report_transcript` instead.
