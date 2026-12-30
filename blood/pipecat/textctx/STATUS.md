# textctx

Ports `utils/context/` except `llm_context_summarization.py`, with the parts of `utils/text/alnum_utils.py`,
`utils/text/markup_utils.py`, `utils/text/simple_text_aggregator.py` and `utils/string.py` it is built on.

## Differences from upstream

- **Sentence boundaries are passed in.** `AggregatedFrameSequencer.new` takes a `SentenceMatcher` holding upstream's
  `match_endofsentence`. That function needs the `sentencex` language rules, which are outside this area. It is
  only called when streaming.
- **`llm_markup` is a function, not a regular expression.** `LlmMarkup.expression()` implements the only pattern
  upstream sets, `EXPRESSION_TAG_PATTERN`.
- **Queues are polled.** `AudioContextManager.next_for_playback` and `poll` return at once where upstream awaits;
  `poll` reports a deadline and `TimedOut` instead of raising `TimeoutError`.
- **Appending to or ending an unknown audio context** returns false instead of raising `KeyError`, and polling one
  reports `Ended`. Upstream also keeps the split sample of audio sent to an unknown context, and puts it before the
  audio of a context created later under that id; the port drops it.
- **`next_for_playback` returns a `Playback`** instead of an `AudioContextFrame`, a frame or `None`.
- **A word time before zero** gives a PTS of 0, since frames hold an unsigned PTS. One past `i64.MAX` nanoseconds is
  held there, where upstream's integers go on; for an infinite or NaN time upstream raises, and the port gives the
  first or last PTS, or the baseline.
- **`word_time_end` and the `WordTime` tuples** have no port: `WordTimestamp.end` is an `Option`.
- **`TextSegmentMap.last_overflow`** is `last_overflow_len`, a length counted from the end of the word.
- **Nothing is logged.** The classes are pure; upstream logs dropped and force-completed text.
- **`SimpleTextAggregator` is not public here.** Only its sentence lookahead is ported, for streamed tokens.

## Checks

`tools/oracle/textctx_traces.py` runs upstream's own unit tests, captures every text and call they make, adds random
scenarios, and records upstream's answers after each call. `replay_tests.blood` replays them all. Raise `--fuzz` and
change `--seed` for a longer run.

`tools/oracle/textctx_hostile.py` does the same for scenarios built from single characters (half-open tags, NULs,
combining marks) and calls in random order, and also for the timestamp tracker and the audio context manager.
`--count` and `--seed` make a longer run. For streaming it swaps the sentence matcher for a simple rule on both sides.
