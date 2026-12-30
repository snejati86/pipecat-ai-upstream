# rtvi: status

Ports `processors/frameworks/rtvi/` (`models.py`, `frames.py`, `observer.py`, `processor.py`), protocol 2.5.0, with the
branches for 1.x and older 2.x clients; `services/google/rtvi.py`; `BotCapabilities` of `pipeline/capabilities.py`; and
the UI messages `PipelineWorker` passes between its client and the bus.

    let stages = pipecat.chain(pipecat.Node.new(RTVIProcessor.new(RtviConfig {})), ..)
    let w = PipelineWorker.new(move stages, RTVIObserver.new(RtviObserverParams {}), WorkerConfig {})

`tools/oracle/rtvi.py` runs client sessions and sequences of pushes through upstream, and `oracle_tests.blood` compares
every frame, event and message with it, as JSON text with keys in order. It covers each client message of the protocol
documents 2.3.0 to 2.5.0 with fields missing and unknown, base64 of every shape, numbers and booleans in every spelling
pydantic takes, and random sessions. `tools/oracle/rtvi_edges.py` builds every field of every message from random
parts, and orders pushes as no pipeline should; runs up to 100 times the recorded size agree. The larger runs of the
first script differ only in counts out of range, below. `tools/oracle/rtvi_worker.py` runs whole sessions through
upstream's own `PipelineWorker`, and `worker_tests.blood` replays them, settling after each step. Audio levels are
compared to 1e-12.

## Different here

- **RTVI frames travel in an `InputTransportMessageFrame`** whose metadata names them, as the kernel's `FrameKind` is a
  closed set without them. `RtviFrame.frame` and `rtvi_frame` convert. They are system frames, as upstream's are, except
  `LLMSearchResponseFrame`, which upstream has as a data frame: it can overtake the text it belongs to.
- **The observer keeps its messages** for its driver to put in at the beginning of the pipeline: `PipelineWorker` does,
  through `Observer.take_frames`, and `pump` does it for a bare `Pipeline`. Upstream's pushes from the processor at once.
- **The observer learns the client's version from a frame**, `RtviFrame.ClientState`, that the processor sends the short
  way out. Upstream's reads it from the processor.
- **The sender of a transport message** is in its metadata under `PARTICIPANT_ID`. Upstream's transports subclass the frame.
- **Content that interrupts the bot waits** until the interruption has gone before it: text for a flush of the
  pipeline, as upstream, and files for the processor's own queue. The kernel drops frames pushed right behind an
  interruption, which upstream's queues keep. Later messages wait too, in order.
- **Frames queued at once are gone through one by one**, where upstream's tasks interleave. Of a `send-text` with
  something right behind it, the text and its answer come out here before the next message's `bot-ready`,
  `server-response` or `bot-interrupted`, an interruption or a disconnect; upstream often sends those first, and its
  interruption can drop an `LLMConfigureOutputFrame` still queued. Seen by queuing steps of `rtvi_worker.py` together;
  no test compares this order. The recording also leaves out `PipelineFlushFrame`, which upstream's app sees at another point.
- **A flush gives up after `flush_timeout_secs`**, 5 by default, whatever goes on. Upstream's waits on while frames
  still reach the end. A probe counts as back when it comes down past the processor.
- **`RtviConfig.capabilities` says what the transport does**; upstream's worker derives it from its transports' params.
  `metrics` follows the `StartFrame`.
- **Handlers are events** of `take_events`. With `auto_bot_ready` off, call `set_bot_ready` or push `RtviFrame.BotReady`.
- **Transforms are plain functions with a name**, and always get the segment's progress. Upstream's older form, with
  text and type only, is not accepted.
- **`system_log` sends a log line** when `system_logs_enabled`. Upstream adds a sink to its logger.
- **Counts out of range**: audio with a negative `sampleRate` or `numChannels`, or one past 64 bits, gets an
  `error-response`, and an image with such a width or height gets 0. Upstream passes them on.
- **Audio too short to measure**, such as a `sampleRate` of 0, has a level of 0. Upstream's observer raises.
- **A version number past 64 bits** is cut to 64, and one in digits outside ASCII is not read.
- **Integers like `0-1` in a string**, which pydantic takes for -1, are refused.
- **Reports of invalid messages** show code points Unicode may yet assign as they are, where Python escapes them.
- **Client JSON is what `std.json` reads**: an element of a snapshot can be about 60 deep, and half a surrogate pair
  becomes U+FFFD, which upstream refuses.
- **A `delivery` of no items** is left out, as upstream leaves out one that is missing: the kernel's frames don't tell
  them apart. Nothing upstream sends an empty one.
- **`RTVIProcessor.take_events` has to be called now and then**: what the client's UI sent waits there, snapshots too.
- **The output transport is known by name**: `RtviObserverParams.output_transport`, by default any name with
  `OutputTransport` in it. Upstream asks for the class.

## Not ported

| Upstream | Reason |
|---|---|
| `spec/`, its generator and release scripts | They describe the Python models. The documents themselves are run through the recording |
| `handle_function_call`, `llm-function-call`, `skip_aggregator_types`, `aggregation_type`, `transport=` | Deprecated, with nothing to be compatible with. Deprecated messages that clients still use are sent |
| `bot-tts-audio` (`BotTTSAudioMessage`) | Nothing upstream sends it |
| `RTVIObserver.cleanup`, and logging the client's `about` | There is no sink to remove and no logger |
| The worker adding its RTVI processor and observer itself, and wiring the bus | A pipeline's stages are its type, so the app names them. `ui_event_for_bus` and `frame_from_bus` are the two ends |
