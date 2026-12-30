# llm_workers: status

Ports `workers/llm/`, `workers/ui/`, `workers/base_ui_worker.py`, `workers/proxy/websocket/`,
`pipeline/llm_with_backend/`, and what `pipeline/worker.py` adds to `BaseWorker`: the worker bus, `end`,
`activate_worker`, bridged pipelines and the bridge between an RTVI client and the bus.

## How it fits together

- `Session` runs workers of different types on one `WorkerRunner`: each is a `Member`, and `team(a, b)` joins them. It
  holds the clock, gives out the workers' I/O with `take_io` and takes the results with `deliver`.
- `PipelineHost` is a worker with a pipeline: stages, an observer and a `WorkerApp`, the behaviour that upstream puts
  into a subclass. A behaviour asks things of its pipeline through the `Desk` it is given.
- `llm_context_worker`, `backend_worker` and `ui_worker` build upstream's ready-made workers. A UI worker's behaviour
  is a `UIWorkerApp`, which is given the `Screen` too. `BaseUIWorker` wraps any `JobHandler`.
- `LLMWithBackend` is a stage; give its worker a `BackendLink` with the same `BackendConnector`.
- `WebSocketProxyClient` and `WebSocketProxyServer` are workers too.

## How it is checked

- Tests ported from `test_llm_worker.py`, `test_backend_llm_worker.py`, `test_llm_with_backend.py`,
  `test_pipeline_worker_ui_bridge.py`, `test_ui_worker.py`, `test_ui_tools.py`, `test_ui_commands.py`,
  `test_ui_job_lifecycle.py` and `test_websocket_proxy.py`. They run whole sessions with a real LLM service, whose
  HTTP answers the tests write. `bridged_tests.blood` joins pipelines over the bus.
- `testdata/llm_workers/oracle.json`, recorded from upstream by `tools/oracle/llm_workers.py`, replayed by
  `oracle_tests.blood`: every prompt, how text is split at the mark, delegation requests from random conversations, what
  the classifier sees, tool call and output messages, and 60 random screens rendered and searched.
- No provider and no real WebSocket has been used. The proxies are tested against their I/O commands, and joined to each
  other in one test.
- `testdata/llm_workers/sessions.json`, recorded by `tools/oracle/llm_workers_sessions.py`, replayed by
  `sessions_tests.blood`: 120 random sessions of a `BackendLLMWorker` with an attached frontend. After each step the test
  compares what the frontend heard, what the model was asked and whether work is left. No other worker's sessions are
  replayed; `LLMWithBackend` is covered by the ported tests only.
- `testdata/llm_workers/hostile.json`, recorded by `tools/oracle/llm_workers_hostile.py`, replayed by
  `hostile_tests.blood`: the `screen` job, cancel events, updates and call phases with values of the wrong type,
  odd conversations and odd line ends.

## Different here

- **Tools carry an explicit schema** (`tool(schema, ..)`). Upstream reads it from a method's signature and docstring.
  They all run through `WorkerApp.on_tool`, `@job` methods through `on_job`, `@ui_event` methods through
  `UIWorkerApp.on_ui_event`, so two handlers of one name can't be declared.
- **Questions about the screen have an id**, and `on_answer` gets the answer. Upstream awaits it.
- **`UIWorkerApp.render_ui_state` is called for each snapshot**, not each inference. Call `Screen.refresh` when what it
  adds changes in between.
- **`ui_worker` needs a classifier.** Upstream asks the worker's own LLM if none is given. For that, pass a
  `pipecat.classifiers.LLMBackend` around a second service with the same settings.
- **A delegation strategy** of the application's own is `BackendRequestStrategy.compose`, a function, not a subclass. It
  can hold no state.
- **`LLMWithBackend` has no frames of its own.** Upstream passes news of the race for a turn in private frames; here the
  stage carries it between its parts.
- **A worker is told that its flush came through another pipeline** by a `FlushSettled` message, which stays in the
  process. Upstream sets an event the frame carries, which doesn't cross a network either: there a flush through a
  remote pipeline ends by giving up.
- **The client proxy holds messages that come while it connects.** Upstream's worker reads none meanwhile. Activated
  again, it closes the connection it had; upstream leaves it open. It reports any close as `Disconnected`, upstream a
  clean one only once the next message can't be sent. The proxies' events are taken with `take_events`.
- **`forward_messages` of the proxies are class names**, so a base class doesn't stand for the classes below it.
- **The server proxy doesn't accept connections.** It is given the number by which the program that did calls one.
- **A context frame holds the conversation as it was when it was sent.** Upstream passes the context itself, so a run
  that had to wait for the model also sees messages that came meanwhile. Here those get a run of their own, which can
  mean one inference more.
- **Parallel calls start together.** Upstream starts them one after another, so the frontend hears the phases of
  different calls interleaved in another order. The order for each call is the same.
- **A run after an interruption is counted right.** Upstream's worker also counts the end frame that its services push
  for an interrupted response, and can report `idle` while the next run is still going.
- **Predictive delegation knows a raced message by its place and content**, upstream by identity. After a context is
  reset, the same message in the same place isn't raced again.
- **A worker of a `Session` can't build child workers**: `JobHandler.make_worker` isn't asked. Add children to the
  staff; `WorkerCore.add_workers` then adopts them by name.
- Job groups are cancelled and answered at one instant, so a requester can't be cancelled halfway through sending one
  out (upstream `TestJobGroupCancelledWhileDispatching`).

## Not ported

| Upstream | Reason |
|---|---|
| `user_params` of `LLMContextWorker` and `BackendLLMWorker` | Their user aggregator follows turns that something else decides, `BackendLLMWorker`'s default. For a worker that hears the user, give a `PipelineHost` an aggregator pair of your own |
| Realtime (speech to speech) frontends of `LLMWithBackend`, and `llm_with_backend_role_objection` | `LLMWithBackend` hosts an `LLMService`; the `live` services are processors of another kind. `BackendConnector.new` words its instruction for either, as upstream. Only realtime services object to a role |
| Extensions of the application's own on a `UIWorker`'s or `BackendLLMWorker`'s LLM | These workers host a plain `LLMService`. The parts of `UIStateLLMExtension` and of the backend's pairing extension are in the workers themselves |
| Deprecated arguments and names: `messages` and `result_callback` of `end` and `activate_worker`, `@tool(timeout=..)`, `ui_job_group` and `UIJobGroupContext`, `*Task` aliases | Nothing to be compatible with. Upstream's deprecated `BaseUIWorker` and `ReplyToolMixin` are ported |
| `app_resources` | An object of the application's for any processor to reach. A processor here is given what it needs |
| Custom serializers for the proxies | `pipecat.workers.serialize_message` knows a closed set of types |
