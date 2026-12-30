# observers

Ports `observers/`, `metrics/`, `processors/metrics/frame_processor_metrics.py`, `audio.utils.detect_speech_onset`,
and the span semantics of `utils/tracing/turn_trace_observer.py` and `tracing_context.py`.

`tools/oracle/observers.py` and `observers_edges.py` record upstream's reports to `testdata/observers/`;
`oracle_tests.blood` replays them.
`tools/gen_frame_fields.py` writes `frame_fields.blood` and must be run again when `frames.blood` changes.

To attach one to a `pipecat.flow_control.PipelineWorker`, wrap it with `pipecat.flow_control.watch(observer)`. Several go in
`pipecat.flow_control.both(..)`.

## Not ported

| Upstream | Reason |
| --- | --- |
| `observers/aic_tyto_observer.py` | Runs a proprietary model from `aic_sdk`. |
| `processors/metrics/sentry.py` | In `pipecat.tracing`. |
| `utils/tracing/setup.py`, `service_attributes.py`, `service_decorators.py` | In `pipecat.tracing`. Its `TracingObserver` holds the `TurnTraceObserver` for the parent spans. |
| Joining an existing OpenTelemetry context as the conversation's parent | There is no ambient context. Each conversation starts its own trace. |
| Startup `warmup` report and its deprecated events | Deprecated upstream; the kernel has no warming phase. |
| `max_frames` of `TurnTrackingObserver` and `UserBotLatencyObserver` | Deprecated upstream and unused. |
| `SmartTurnMetricsData` | Deprecated alias of `TurnMetricsData`. |

## Different by design

- Processors are matched by name (`ProcessorMatch`), where upstream uses `isinstance`: events carry only names.
- `ErrorObserver` infers that a processor is unusable from `Frame.leaves_unusable`: a permanent category or flag. The
  driver reports other changes with `set_usable`.
  As upstream, that is the processor that pushed the error, which need not be the one the error names.
- The exception type is the text before the first `:` of `ErrorFrame.exception`.
- `DebugLogObserver` prints frame names as `Class#id`, and leaves out `result_callback` and `event`,
  which kernel frames do not have.
- `DebugLogObserver` prints the messages of an `LLMContext` and the name of a message transform; upstream prints object
  addresses. It prints `exception` with its type, upstream only the message.
- Fields that upstream types as an enum print as its members (`<Language.EN: 'en'>`), as services set them, even if the string
  is not a member. `text_type` prints as a member only when it is a built-in type.
- Log lines escape control, format, separator and private-use characters as Python does, but not code points that have no
  character assigned.
- `FirstPush` keeps one bit for each frame id seen for as long as the observer lives; upstream forgets frames once they are freed.
- Turn timeouts have no timer. They take effect at the first event past the deadline, or on `tick`,
  which a `PipelineWorker` calls after each step.
