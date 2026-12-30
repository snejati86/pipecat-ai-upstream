# Status: tracing

Ported from upstream `7d96b51`: `utils/tracing/{service_attributes,service_decorators,setup}.py`,
`processors/metrics/sentry.py`, `audio/recording/s3.py` with what it uses of `services/aws/utils.py`, `utils/env.py`,
`utils/log_config.py`, and the file list of `utils/startup.py`. `tracing_context.py` and `turn_trace_observer.py` are in
`pipecat.observers`, and `transcriptions/language.py` is in `pipecat.stt`.

| File | Holds |
| --- | --- |
| `observer.blood` | `TracingObserver`, `TracedService`: the conversation, its turns, and the spans of the services |
| `spans.blood`, `realtime.blood` | When the `stt`, `tts`, `llm`, `llm_response` and `llm_tool_call` spans begin and end |
| `attributes.blood` | Their attributes, with upstream's names |
| `otlp.blood` | `encode_spans`, `export_request`, and `TraceExporter`, a processor that sends batches |
| `sentry.blood` | `SentryObserver`: timings as transactions |
| `s3.blood` | `S3RecordingStorage`, a backend for `pipecat.processors.QueuedStorage` |
| `env.blood` | `env_truthy`, `llm_context_log_mode`, `llm_log_line`, `setup_file_paths` |

## Using it

- Name each service to `TracingObserver.new(clock, seed, services)`, by the name it has in the pipeline. Give an
  `LLMService` a name in its options, such as `OpenAILLMService`: the provider's name is made from it.
- Start the pipeline with `enable_metrics` and `enable_usage_metrics`. Without them there is no `metrics.ttfb` and no
  token usage. Upstream's decorators read the usage whether it is reported or not.
- Put a `TraceExporter` anywhere in the pipeline and give it `take_spans()` after each step. When the pipeline is done,
  call `finish`, export the rest and call `shutdown`; `await_shutdown` keeps the pipeline draining until then.
  `a worker's spans reach the collector` in `tracing_tests.blood` shows it whole.
- A program that sends HTTP requests itself needs only `export_request`.

## Different by design

- **An observer in place of decorators.** Upstream wraps methods of the services. Here the same is told from the frames a
  service handles and pushes. Times are those of the frames:
  - A `tts` span ends when the `TTSStoppedFrame` is pushed, not when it is queued. It starts with the context's first frame, or
    as much earlier as the measured TTFB says.
  - The text of a `tts` span is that of the `AggregatedTextFrame`s, before filters and transforms.
  - An interruption ends the spans of all interruptible contexts. Upstream leaves those not yet playing to a later clean-up.
  - Only errors of the service itself fail its span, not those that pass on their way up nor those of the application's
    functions.
  - An `llm` span that failed has the error of the `ErrorFrame`, and an `exception` event without a stack trace.
  - `llm_setup` has no length. It is made when the `StartFrame` leaves the service.
- Metrics are matched by the processor's name. Upstream's STT and TTS decorators take any that the service pushes on, so
  another service's may get into their spans.
- A repeated VAD stop without a start between restarts the wait for a transcript. Upstream loses track of the first wait's
  timer, which then ends the wait early.
- The model is that of the settings, or `TracedService.model` for one that only the provider knows.
- `OtlpOptions` has no compression and no client certificates.
- Sizes in `OTEL_BSP_*` that upstream refuses to start with become the default, or the queue's size for a batch. An
  exporter given none takes 1.
- `telemetry.sdk.language` is `blood`, and a service without a name is `unknown_service:blood`.
- The time a batch waits runs from the first span in the queue. Upstream looks at the queue at fixed intervals.
- An answer that breaks off after a head with a 2xx or 3xx status counts as success, as the collector has the spans.
- Whether an S3 answer is whole XML is told from its first and last tags. The SDK parses it.
- S3 requests that fail in passing are tried again at once, three times in all. The SDK waits between them.
- An S3 recording given up as the pipeline ends asks for its parts to be removed, but the pipeline does not wait for the
  answer. The bucket's lifecycle rule for incomplete uploads takes care of what is left.
- `{start_time}` and `{recording_id}` in a key are replaced, without the rest of Python's `format`.
- `s3.blood` signs its requests itself, with unsigned payloads as the SDK does here. `pipecat.aws`, written at the same
  time, has a general signature; one of the two should go.

## Not ported

| Upstream | Reason |
| --- | --- |
| The console exporter of `setup_tracing`, and exporters given by the application | `take_spans` gives the records to print or send |
| OTLP over gRPC or as protobuf | `IoCommand` has no gRPC. Collectors take JSON over HTTP |
| Joining the context of an existing trace, and spans other libraries make | There is no ambient context |
| Sending transactions to Sentry | The SDK does it upstream: envelopes, sampling and its own context. `take_transactions` gives the records |
| Importing `PIPECAT_SETUP_FILES` and running the hooks in them | Blood cannot load code at run time. `setup_file_paths` lists them |
| `processors/frameworks/langchain.py`, `strands_agents.py` | They run a LangChain runnable or a Strands agent, which are Python objects. An agent behind HTTP is a `pipecat.llm.Dialect` |
| AWS credentials from instance roles, profiles and credential files | `AwsCredentials.resolve` takes them from the caller or the environment |
| Asking an S3 bucket for its region (`HeadBucket`) when a redirect names none | S3 names it in the answer. Such a redirect fails the recording |
| `utils/models.py`, `utils/types.py`, `utils/frame_queue.py`, `utils/yaml.py`, `utils/image.py`, `utils/file_storage.py` | The first shares local models, which need a runtime Blood lacks. `Option` is the second and the queues of `Node` the third. The rest are in `pipecat.flows`, `pipecat.context` and `pipecat.extensions` |

## Checked against upstream

`tools/oracle/tracing.py` runs upstream's base services with their real decorators in virtual time, with the
OpenTelemetry SDK, and records in `testdata/tracing/` the frames they push and the spans that come of them: 60 cases of
speech to text, 25 of language models, 20 of text to speech and 75 of realtime. `oracle_tests.blood` replays them and compares
names, parents, times, errors and every attribute. While porting, 1,550 more cases with other seeds agreed. The
recording also holds `llm_setup` spans, upstream's encoding of spans, header and environment values, and the requests that
the AWS SDK signs for eight kinds of bucket and endpoint.

`tools/oracle/tracing_exporter.py` records what the AWS SDK makes of 69 calls with odd answers (retries, failures with
status 200, buckets in other regions, error texts), and how the OTLP exporter and SDK read header, timeout and resource
variables and `Retry-After`. `exporter_oracle_tests.blood` replays them. A second check with 1,200 span cases of new seeds
agreed too.

No collector, bucket or Sentry project was contacted. The exporter and the storage are tested against scripted answers.
`tools/coverage.py` writes `COVERAGE.md`.
