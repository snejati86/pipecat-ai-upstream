# Status: aggregators

Ported from upstream `7d96b51`: `processors/aggregators/llm_response_universal.py` and `llm_response.py`.
Expression tags and readings of the user's speech are the work of `pipecat.expressive`.

| Upstream | Here |
| --- | --- |
| `LLMContextAggregatorPair` | `LLMContextAggregatorPair`, `Pair` (`pair.blood`) |
| `LLMUserAggregator` | `LLMUserAggregator` (`user.blood`) |
| `LLMAssistantAggregator` | `LLMAssistantAggregator`, `AssistantNode` (`assistant.blood`) |
| what both halves share: the context, user text waiting to be written | `Conversation` (`conversation.blood`) |
| params, messages, events, `LLMServiceKind` | `types.blood` |
| `LLMFullResponseAggregator` | `full_response.blood` |

## Using it

```
let pair = LLMContextAggregatorPair.new(context, user_params, assistant_params, PairOptions {}, vad, make_analyzer, classifier)?
pair.user.record_events = true
let pipeline = pipecat.Pipeline.new(pair.around(llm_tts_and_output))
```

- `vad` is a `VadSource`: a detector to run always (`Given`), one that runs only while the turn strategies need VAD
  (`Default`, upstream's Silero default), or `None`.
- `make_analyzer` makes the turn analyzer of the default stop strategy, upstream's smart-turn model.
- `classifier` answers a `ClassifierStop`; `pipecat.turns.NoTurnClassifier {}` if there is none.
- Read or edit the context between steps with `pipeline.stage.context()` and
  `pipeline.stage.user.inner.conversation.context`.
- Events come from `take_user_events` and `take_assistant_events`, once `record_events` is set.
- Where the user half is inside another stage, as between the ends of a `WebsocketTransport`, use
  `assistant.behind(before, swap)`: a `Span` (`span.blood`) in which `swap` finds the user half. It passes the same recorded
  conversations as a `Pair`.

## How the halves share a context

Upstream's halves hold one `LLMContext` object, and each reaches into the other. Here a `Conversation` holds all they
share. It lives in the user half, and `Pair`, a stage around everything between the halves, swaps it into the assistant
half for each of that half's calls. Nothing is shared by reference, and either half always sees the other's writes.

- A context frame carries a copy of the context, taken when it is pushed. Upstream's carries the object, so a frame
  that waits there shows edits made since.
- When the assistant half writes the user's message (a service that hears the user itself), it notes that in the
  `Conversation`, and the user half reports it right after that call. The user half's frames go out before the
  assistant half's of the same call.
- `Pair` steps its near end first, unlike `Chain`, so that a burst of results or edits is waiting at the assistant half
  when the first is handled, and one LLM run answers all of them, as upstream. `AssistantNode` counts what waits. It takes a burst in only when the stages before it
  are done, so that an interruption in the burst spares the words that came with it, as upstream.
- A half on its own has its own `Conversation`: `Node.new(LLMUserAggregator.new(..))`, `AssistantNode.new(..)`.

## Different by design

- Events are values to take, not callbacks. Instead of
  `FunctionCallResultProperties.on_context_updated`, `report_context_update` has a `FunctionCallContextUpdatedFrame` sent
  upstream, and every result is a `FunctionResultRecorded` event. Log warnings are `Warning`. One can't change a turn from a handler while it runs.
- A summary by a dedicated LLM is asked for with `SummaryRequested`. Send its `LLMContextSummaryResultFrame` into the
  pipeline.
- Turn strategies are cloned where upstream shares the objects given to it. When a service's strategies join the
  caller's in the middle of a turn, the running ones' state carries over, so this can't be seen in a session.
- Transforms are `MessageTransform` values, which can't fail, so upstream's handling of one that raises has no port.
- `Null` function arguments are recorded as `{}`, as an empty dict is.
- An interruption drops what a half has taken in and spares what is still arriving, as upstream: `AssistantNode` and
  `Pair` keep arriving frames out of the node's queue. Words that come in one burst with the start of speech are thus
  kept. A user half alone in a plain `Node`, and any other processor, follows the kernel, which drops them.
- When a burst mixes system frames and others, a half can push the same frames as upstream in another order within that
  instant. In 1,176 random conversations, most with such bursts, 15 differed, all in this way only.
- The error for an image in a mode that can't be encoded has other words than Pillow's.
- Upstream's `push_aggregation`, `reset`, `aggregation_string` and the context's setters are not public: edit
  `conversation.context`, or send frames.

## Not ported

- Deprecated parameters: `filter_incomplete_user_turns` and `user_turn_completion_config` (use
  `UserTurnStrategies.filter_incomplete`), `enable_context_summarization` and `context_summarization_config` (use the
  `auto_` ones).
- Loading the Silero and smart-turn models by default. They are in `pipecat.onnx`; give a detector and an analyzer.
- `tests/test_realtime_appended_messages.py` and the rest of `LLMContextRealtimePatch`'s producers: they belong to
  the realtime LLM services. The assistant half applies the patch an edit carries (`RealtimePatch.to_json`),
  and context frames tell a service that keeps the conversation itself which patches were applied (`PatchLog.metadata`).
- `tests/test_user_turn_*.py` test the turns area and are ported there.

## Tests

- `testdata/aggregators/traces.txt`: random conversations through a pair in 15 configurations, every pushed frame,
  event and the final context (`tools/oracle/aggregators.py`). 30 are kept. More than 4,000 others, with other seeds,
  were compared with whole contexts while porting, and the last 900 of them had no difference. To run more, raise the
  number of cases; to see contexts instead of their checksums, set `FULL` for the script and in `oracle_tests.blood`.
- `wide.txt`: the same with audio, vision, extending strategies, wake phrases, odd texts and settings from either end
  (`aggregators_wide.py`). 13 are kept.
- `scenarios.txt`: the conversations of upstream's `test_context_aggregators_universal.py` and
  `test_empty_user_turn.py`, and some of bursts, pauses and vision that those leave out, with full traces
  (`aggregators_scenarios.py`).
- `expression.txt`: tags and perception (`aggregators_expression.py`).
- `pair_tests.blood`: what those can't hold.
