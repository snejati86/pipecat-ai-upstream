# Workers and bus

Ports `bus/`, `registry/`, `pipeline/job_context.py`, `pipeline/job_decorator.py`, `pipeline/worker_ready_decorator.py`,
`workers/base_worker.py` and `workers/runner.py`.

## How it is checked

- `testdata/workers/scenarios.json`: 47 scenarios played by upstream (`tools/oracle/workers_scenarios.py`) and replayed
  by `scenario_tests.blood`.
- `testdata/workers/wire.jsonl`: 717 messages written by upstream's `JSONMessageSerializer`
  (`tools/oracle/workers_wire.py`), read and written back byte for byte by `serializer_tests.blood`.
- `RedisLink` was run by hand against a local redis-server, two runners' buses with 201 messages. No automatic test does
  this, since it needs a server.
- `codec_generated.blood` comes from `tools/gen_bus_codec.py`.

## Not ported

- **A live Postgres connection.** `PgmqBus` gives out SQL and takes results; the application runs it. The `pg` package
  needs TLS and four capability grants that the rest of the framework does not. The SQL has been tested only against an
  in-memory stand-in, never against a real PGMQ.
- **TLS and reconnection for Redis.** `RedisLink` is plain TCP. For `rediss://`, carry the bytes of `RedisBus` over
  another connection. When the connection drops, `pump` fails and the application connects again.
- **`register_adapter` and custom serializers.** `serialize_message` and `deserialize_message` know a closed set of types.
- **Typed job payloads** (pydantic models and dataclasses). Payloads are `std.json.Value`.
- **Signal handling, garbage collection, setup files, dangling-task warnings** of `WorkerRunner`. They belong to the
  Python process.
- **Deprecated arguments and aliases.**
- **`PipelineWorker` with its `stop_when_done`, and `workers/llm`, `workers/ui`, `workers/proxy`.** They are not part of
  this area. `BusBridge`, `BusEdge` and `bridged_frame` are the parts such a worker needs of the bus.

## Lost on the wire

- `ToolsSchema.custom_tools`, and the metrics Blood's `MetricsValue` has no variant for (TTFA, TTFAT, STT usage, turn
  metrics) or no field for (audio tokens). They are dropped when read.
- Python objects in frames (`processor`, `service`, `exception`, `tracing_context`, `request`, `transform`), as upstream.
- Tagged objects inside free-form values (settings, `config`, `expression`, `realtime_patch`, `turn_params`) stay as the
  JSON upstream wrote.

## Differences

- `request_job` and `request_job_group` return an id at once, and outcomes arrive as `WorkerEvent`s or through
  `next_job_event`, since nothing here can await.
- A handler starts as soon as its request is delivered. Upstream starts it on the next turn of the event loop, so there a
  second request with the same id, already queued, replaces the first before its handler has run. Upstream starts the
  later handler twice; here each request gets its own.
- `BusBridge` holds messages until the owner takes them with `take_messages`, and lets in received frames on the next
  `Pipeline.advance`. A processor has no way to reach the bus itself.
- Two timers due at the same instant fire in a fixed order. Upstream's order depends on the event loop.

Kept although surprising: `end()` sends the end message and then at once a cancel, which overtakes it; and a job group
cancelled without a reason finishes without an error.
