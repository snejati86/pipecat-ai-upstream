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
- **Usability travels on the error.** Upstream keeps `is_usable` on the processor. Here a permanent category, or
  `processor_unusable` in the frame's metadata (`push_permanent_error`, `mark_unusable`), says so. A switcher keeps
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
- **Observers** hear of the worker's own ends, the processors and the compound stages. Upstream also reports the
  source and sink of each inner `Pipeline`, which don't exist here. `Slot` adds and removes one while running.

## Not ported

| Upstream | Reason |
|---|---|
| Setup and cleanup phases: `setup_timeout_secs`, `on_setup_timeout`, setup failures and failover from them, observer setup and cleanup, `PIPECAT_SETUP_FILES` | Processors are values and have no setup or cleanup |
| `register_function`, `register_direct_function` and tool handlers of `LLMSwitcher`, `run_inference` | Handlers are callbacks; the function calling area decides how tools run. Each LLM can be reached through `services()` |
| RTVI, turn tracking and tracing observers added by default | They belong to other areas; pass them with `both(..)` |
| Worker bus: bridging, activation, children, `BusFlushProgressMessage` itself, UI messages | The bus is another area. `FlushProgress`, `flush_progressed`, `track_flush_probe` and `CancelRunner` are the ends it connects |
| Job RPC (`job_context.py`, `job_decorator.py`), `runner.py`, `llm_with_backend/` | Other areas |
| `capabilities.py`, `app_resources` | They describe Python processors to other Python code; nothing here reads them |
| Deprecated arguments and aliases (`PipelineTask`, positional flush timeout) | Nothing to be compatible with. The deprecated `EndTaskFrame` family is handled |
| `PipelineParams.enable_expressive_conversation`, `expression_policy` | `StartFrame` here has no such fields |
| `PipelineWorker.end()`, which flushes before it queues an `EndFrame` for its children too | Belongs to the worker bus; `flush`, then `stop_when_done`, does it for one worker |
| Per-service `on_usable_changed` and `on_error` handlers | Handlers are callbacks. The error frame says the same to an observer or the worker |
| Observers failing with an exception | Observers can't raise |
