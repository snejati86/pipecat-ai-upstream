# Status of the turns area

Ports `pipecat/turns/` from upstream, except for what is listed here.

## Not ported

- `KrispVivaIPUserTurnStartStrategy`: needs Krisp's proprietary SDK and model.
- Deprecated APIs: `ProcessFrameResult`'s warning, `BaseUserTurnStrategy.reset()`, the `trigger_*` aliases, the
  `enable_user_speaking_frames` constructor argument, `user_turn_completion_mixin`, and
  `EagerEndOfTurnSTTServiceMixin.recommended_user_turn_strategies`. A start strategy that hides a frame in a `.First`
  list still does, without a warning.
- Debug logs. Warnings are returned as `TurnAction.Warning`.

## Different from upstream

- A turn analyzer is analyzed synchronously, inside `process_frame`. Upstream awaits the model, so frames can arrive
  before its verdict.
- The default stop strategy needs a turn analyzer from the caller (`make_analyzer`); upstream loads its own model.
- `ClassifierStop` returns `TurnAction.Classify`, and the host asks the classifier and pushes its metrics.
  `UserTurnProcessor` does with a `TurnClassifier`, such as `pipecat.classifiers.ClassifierTurns`. It connects the
  classifier in `setup`, holds `StartFrame` until that is over, and stops it when the session ends.
- Turn prediction metrics are the `MetricsData` the analyzer returns, with `MetricsValue.Turn`.
- The LLM extensions are plain structs that an LLM service hosts. `LLMTurnCompletionStop` describes the one it needs as
  JSON in `LLMUpdateSettingsFrame.delta`, because a frame can't carry the extension itself.
- `PerceptionMetadataFrame.perception` is taken as the list of signals the producer reports.
- `deferred` returns its strategy unchanged: the controller only ever used the wrapper to unwrap it.
- A VAD stop that repeats without a start between replaces the timer of the one before. Upstream leaks the old timer,
  which then fires too.
- With a stop timeout of zero, a turn that waits for a strategy's scheduled decision isn't held open by a timer.
  Upstream polls without pause until the decision comes.
- A classifier question that is asked and cancelled within one call is never returned. Upstream's task may or may not
  get to ask it.
- When two timers are due at the same moment, strategies run in list order. Upstream leaves that to the event loop.
- A `CancelFrame` stops the timers at once. Upstream's run until the pipeline is cleaned up.
- After `InferenceTriggered` or `TurnStopped`, the host gives the controller its `LLMContextFrame` once it has performed
  the returned actions. Upstream does it from inside the event handler.

## Checked against upstream

The scripts in `tools/oracle/turns_*.py` run upstream in virtual time and record what it does in `testdata/turns/`. The
tests replay that.

- `controller.txt` covers every start and stop strategy, alone and combined, in both modes.
- `edge.txt` covers zero and endless waits, `UserAudioRawFrame`, late VAD stops, blank transcripts, and strategies
  replaced in the middle of a turn.
- `processor.txt` has every frame and event that `UserTurnProcessor` gives. The order between directions and events of
  one moment isn't compared.

None of the recordings has a question that is cancelled at the moment it is asked.

After a change, run larger sets with another seed: `turns_controller.py 80 1`, `turns_edge.py 3000 1` and
`turns_processor.py 300 1`. In `turns_edge.py`, about one case in a thousand differs because two timers are due at the
same moment.
