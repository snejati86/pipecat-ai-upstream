# pipecat.processors

Ports upstream's small processors, compared with upstream by `tools/oracle/processors.py` and, for
timers, storage failures and odd text, `tools/oracle/processors_timed.py`.

## Ported

| Upstream | Here |
| --- | --- |
| `filters/frame_filter`, `function_filter`, `identity_filter`, `null_filter`, `wake_notifier_filter` | `filters.blood`, `predicate.blood` |
| `filters/wake_check_filter` | `wake_check.blood` |
| `aggregators/dtmf_aggregator` | `dtmf.blood` |
| `aggregators/gated`, `gated_llm_context` | `gated.blood` |
| `aggregators/llm_text_processor` | `llm_text.blood`, `languages.blood` |
| `aggregators/sentence` | `sentence.blood` |
| `producer_processor`, `consumer_processor` | `producer_consumer.blood` |
| `idle_frame_processor` | `idle.blood` |
| `logger`, and the `__str__` of every frame | `logger.blood` |
| `text_transformer` | `text_transformer.blood` |
| `async_generator` | `payloads.blood` |
| `audio/audio_buffer_processor`, and the queue of `audio/recording/base_recording_storage` | `audio_buffer.blood`, `recording_storage.blood` |

## Different by design

- Callables are traits: `FramePredicate`, `FrameTransform`, `TextFunction`, `TextTransform`, `IdleCallback`,
  `LogSink`, `PayloadSerializer`, `SentenceEnd`, `AudioBufferHandler`.
- Processors that share an `asyncio.Queue` or a notifier upstream (producer and consumer, wake notifier
  and gated context) are joined with `linked(stage, exchange)`, which moves items between them.
- `AsyncGeneratorProcessor.next_payload()` returns `.Waiting` where upstream's generator would wait.
- `AudioBufferProcessor` counts turns itself, by the rules of `TurnTrackingObserver`, because the kernel has
  no way for a processor to hear an observer. It does so whenever `enable_turn_audio` is set, so upstream's
  warning about missing turn tracking has no counterpart.

## To connect with other areas

These traits are shaped like the types other areas own. Each needs a short `impl` that forwards:

- `TextAggregator`, for the text area's aggregators. `LLMTextProcessor` has no default aggregator; upstream
  uses `SimpleTextAggregator`.
- `SentenceEnd`, for the text area's sentence matching. `PunctuationEnd` lacks the
  language rules upstream gets from `sentencex`. A Latin mark ends a sentence only as the last thing in the
  text, or before a blank line, so "Hello. How" is held until the next mark where upstream finds "Hello.".
- `RecordingResampler`, for the audio area's streaming resampler. `SameRate` refuses to change the rate.
- `PayloadSerializer`, for the serializers area.

## Not ported

- `audio/vad_processor.py`: belongs to the audio area.
- `audio/recording/s3_recording_storage.py`: a provider integration. `StorageBackend` is where it fits.
- A mute filter, a vision aggregator and a user idle processor: this version of upstream has none among its
  processors. User idle is part of `turns`.
- The log lines of these processors, apart from `FrameLogger`: there is no logger to write to.
- The output transport case of `test_llm_text_processor` and the parallel pipeline case of
  `test_producer_consumer`: they test parts of other areas.

## Known gaps

- After `CancelFrame` the kernel gives a processor no more I/O events or timers, so a recording that needs
  the network is not finished when a pipeline is cancelled. Upstream waits up to 60 seconds for it.
- A `ConsumerProcessor` pushes what it receives at once. Upstream puts it in the consumer's own queue, where it
  waits while the consumer is paused, and an interruption can drop it.
- `describe` writes the numbers in a transport message as the JSON has them (`1e16`), not as Python does
  (`1e+16`), and leaves unprintable characters past Latin-1 unescaped.
- `Uppercase` and `Lowercase` map one letter to one letter: `ß` stays, and a final `Σ` becomes `σ`.
- Wake phrases use the language's Unicode tables, which are newer than those of Python 3.12, so letters added
  since Unicode 15 count as letters here.
