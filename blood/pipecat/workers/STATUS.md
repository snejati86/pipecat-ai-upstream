# Workers and bus

Ports `bus/`, `registry/`, `pipeline/job_context.py`, `pipeline/job_decorator.py`, `pipeline/worker_ready_decorator.py`,
`workers/base_worker.py` and `workers/runner.py`.

## How it is checked

- `testdata/workers/scenarios.json`: 59 scenarios played by upstream (`tools/oracle/workers_scenarios.py`) and replayed
  by `scenario_tests.blood`.
- `testdata/workers/fuzz.json`: 242 random scenarios played by upstream (`tools/oracle/workers_fuzz.py 1 250`; upstream
  itself fails in the other 8 seeds). `scenario_tests.blood` replays them. Of 2931 such scenarios (`1 3000`) 11 differ,
  all in what happens at one instant; see "Differences".
- `testdata/workers/wire_fuzz.jsonl`: 400 messages with random payloads and 38 odd or broken ones, with what upstream
  writes after reading them (`tools/oracle/workers_wire_fuzz.py`).
- `testdata/workers/wire.jsonl`: 717 messages written by upstream's `JSONMessageSerializer`
  (`tools/oracle/workers_wire.py`), read and written back byte for byte by `serializer_tests.blood`.
- `RedisLink` was run by hand against a local redis-server, two runners' buses with 201 messages. The automatic test has a
  stand-in on a local port instead.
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

`PipelineWorker` on the bus, `workers/llm`, `workers/ui` and `workers/proxy` are in `pipecat.llm_workers`. For such
workers `JobHandler` has `starts_itself`, `on_run`, `on_shutdown`, `overhear` and `on_job_group_cancelled`, and
`WorkerRunner.lend_core` gives out a worker's core for a while.

## Lost on the wire

- Python objects in frames (`processor`, `service`, `exception`, `tracing_context`, `request`, `transform`), as upstream.
- Tagged objects inside free-form values (settings, `config`, `expression`, `realtime_patch`, `turn_params`) stay as the
  JSON upstream wrote.

- Payloads keep the text the sender wrote: numbers are not rewritten (`1E5` stays, upstream writes `100000.0`), and of a
  key that is there twice both stay, where upstream keeps the last.
- A message with `NaN` or `Infinity`, which upstream writes although they are not JSON, or nested more than about 120
  levels deep is refused. Half a surrogate pair becomes U+FFFD.
- A field that is missing although upstream gives it no default is `None` there, and empty here (`""`, `0`). A response
  without a status is dropped.

## Differences

- `FlushSettled` is a message upstream doesn't have. It never leaves the process, and stands for the event that a flush
  probe carries.
- `request_job` and `request_job_group` return an id at once, and outcomes arrive as `WorkerEvent`s or through
  `next_job_event`, since nothing here can await.
- A second job request with the id of one still active gets a task of its own. A cancel stops the later one, as upstream.
- After `PgmqBus.stop`, a queue whose creation was still running is dropped once its result arrives. Upstream's `stop`
  cannot come in between.
- `BusBridge` holds messages until the owner takes them with `take_messages`, and lets in received frames on the next
  `Pipeline.advance`. A processor has no way to reach the bus itself.
- Two timers due at the same instant fire in a fixed order. Upstream's order depends on the event loop.
- The same holds when several workers stop at one instant: the order of their `cancelled` responses can differ, and
  whether a job that stops anyway still hears of its cancel.
- After an error `close_job_group` fails. What had been answered by then is in `job_responses`.

Kept although surprising: `end()` sends the end message and then at once a cancel, which overtakes it; and a job group
cancelled without a reason finishes without an error.
