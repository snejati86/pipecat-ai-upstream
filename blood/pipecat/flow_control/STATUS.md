# flow_control: status

Ports `parallel_pipeline.py`, `sync_parallel_pipeline.py`, `service_switcher.py`,
`service_switcher_request_tracker.py`, `llm_switcher.py`, the frame handling of `worker.py`, `worker_observer.py`
and `observers/base_observer.py`.

`tools/oracle/flow_control.py` runs random scenarios through upstream in virtual time, and
`flow_control_more.py` a second set: compounds inside others, a longer branch first, frames pushed outside
processing, fatal errors, short flushes, blocked starts, frames queued before the run. `scenario_tests.blood` replays them and compares what comes out of either end, and when. What upstream leaves to
its event loop is not compared: the order between the two ends at one instant, and what else gets anywhere at the
instant the worker finishes. The recorded scenarios avoid other ties. Over larger random sets a few still differ
(2 of 9600 in the last run): a flush and the frame that ends the pipeline race around it within one instant.

## Different here

- **Branches and services are a tree of types**: `fork(branch(a), fork(branch(b), branch(c)))`, for any number of them.
- **Services are found by name**, so names in one switcher must differ. Upstream compares object identity.
- **Usability travels on the error.** Upstream keeps `is_usable` on the processor. Here `Frame.leaves_unusable`
  says so: a permanent category, or the `permanent` flag that `Ctx.push_permanent_error` sets. A switcher keeps
  its services' usability; `set_service_usable` brings one back, instead of the service doing so itself.
- **An ordinary `PipelineFlushFrame` follows a request that failed**, recognised by id, where
  upstream sends its private `SyncFrame`. `SyncParallel` marks the end of a round the same way. An observer or a
  recorder inside a branch sees the class name `PipelineFlushFrame`.
- **`SyncParallel` never lets a sentinel out.** Upstream's `SyncFrame` escapes when a branch keeps an interruption
  from the processors behind it and an `EndFrame` follows. The frames around it come out as upstream's do.
- **Frame ids already pushed are kept in a ring of 65536** (`seen_limit`). Upstream forgets an id when its frame is
  garbage collected.
- **Initial empty metrics** name `WorkerConfig.metrics_processors`: a stage can't list which processors make metrics.
- **Events are returned** by `take_events`, in order, where upstream calls handlers in tasks of their own. So a
  handler can't still be running when the next idle timeout comes (`skip_if_running`).
- **`flush` returns an id at once**; `Flushed` or `FlushGaveUp` follows. Ids count up per worker, so a flush is
  known by its origin and id.
- **`Observer.take_frames`** has no upstream counterpart: an observer that upstream lets push through a processor, as
  the RTVI one does, hands its frames to the worker, which puts them in at the pipeline's beginning after each step.
- **Observers** hear of the worker's own ends, the processors and the compound stages. Upstream also reports the
  source and sink of each inner `Pipeline`, which don't exist here. `Slot` adds and removes one while running.

## Not ported

| Upstream | Reason |
|---|---|
| `setup_timeout_secs`, `on_setup_timeout`, setup failures and failover from them, observer setup and cleanup, `PIPECAT_SETUP_FILES` | `Processor.setup` starts work and returns at once, so it cannot time out or fail; an error it causes comes as an `ErrorFrame`. `Processor.draining` is the cleanup phase |
| `register_function`, `register_direct_function` and tool handlers of `LLMSwitcher`, `run_inference` | Handlers are callbacks; the function calling area decides how tools run. Each LLM can be reached through `services()` |
| RTVI, turn tracking and tracing observers added by default | They belong to other areas; pass them with `both(..)` |
| Worker bus: bridging, activation, children, `BusFlushProgressMessage` itself, UI messages, `llm_with_backend/` | In `pipecat.llm_workers`. `FlushProgress`, `flush_progressed`, `flush_settled`, `track_flush_probe`, `ask_stage` and `CancelRunner` are the ends it connects |
| Job RPC (`job_context.py`, `job_decorator.py`), `runner.py` | In `pipecat.workers` |
| `capabilities.py` | In `pipecat.rtvi`, as `BotCapabilities`. The application gives them; upstream's worker reads them off its transports |
| `app_resources` | An object of the application's for any processor to reach. A processor here is given what it needs |
| Deprecated arguments and aliases (`PipelineTask`, positional flush timeout) | Nothing to be compatible with. The deprecated `EndTaskFrame` family is handled |
| `PipelineWorker.end()`, which flushes before it queues an `EndFrame` for its children too | In `pipecat.llm_workers`; `flush`, then `stop_when_done`, does it for one worker |
| Per-service `on_usable_changed` and `on_error` handlers | Handlers are callbacks. The error frame says the same to an observer or the worker |
| Observers failing with an exception | Observers can't raise |
