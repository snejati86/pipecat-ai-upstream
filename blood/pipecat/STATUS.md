# Status: the kernel

`frames`, `types`, `processor`, `io`, `stage` and `pipeline` stand in for `frames/frames.py`, `metrics/metrics.py`,
`clocks/`, `pipeline/base_pipeline.py`, `pipeline/pipeline.py` and `processors/frame_processor.py`. Each other folder has
a `STATUS.md` of its own. `kernel_oracle_tests.blood` replays queues and bursts that `tools/oracle/kernel.py` recorded.

`adapters_tests.blood` sends random contexts through 15 LLM adapters and compares with what upstream's made of them
(`tools/oracle/adapters.py testdata/adapters/contexts.json 1 24`; seeds 7 and 8 with 400 contexts each agree too).

## Different by design

- A pipeline has no tasks. Its driver steps it, gives it the time and carries out its I/O, so a processor never waits:
  it starts a command, or sets a deadline, and is called again. `Ctx.hold_frames` keeps later frames back until then.
- A processor reaches the others through frames alone. It holds no link to the next one, the worker or its resources.
- Handlers before and after a frame is processed or pushed are an observer's `on_event`.
- `can_generate_metrics` is not asked: `WorkerConfig.metrics_processors` names the processors that report metrics.

## Not ported

| Upstream (`processors/frame_processor.py`) | Reason |
|---|---|
| `pause_processing_all_frames_until`, with its limit of 5 seconds | `hold_frames` has no limit; a processor sets a deadline of its own |
| `pause_processing_system_frames`, `resume_processing_system_frames` | `parallel_pipeline.py` alone uses them, and `pipecat.flow_control` does it with a queue there |
| `has_queued_frame` | A processor can't look into its queue. `AssistantNode` and the backend worker see for themselves what waits for them |
| `is_usable`, `set_usable`, `on_usable_changed` | `Frame.leaves_unusable` says it of an error, and `ServiceSwitcher` keeps count |
| `enable_direct_mode` | Every processor has queues, which take no time |
| A frame's `callback` | Frames are values |
| Reading an exception for the category of its error | There are no exceptions to read: `push_error` is told the category |
| Setup that fails or takes too long | `setup` returns at once, and what it starts reports by an `ErrorFrame` |
