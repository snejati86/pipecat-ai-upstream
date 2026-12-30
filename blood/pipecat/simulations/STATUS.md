# pipecat.simulations

Ports `persona.py`, `simulation.py`, `simulation_driver.py`, `simulation_judge.py` and `simulation_session.py` of `pipecat.evals`, for text-mode runs.

| File | Ports |
|---|---|
| `scenario.blood`, `config.blood`, `text.blood` | `simulation.py`, and the `user:`, `judge:` and `client_functions:` blocks of `scenario_config.py` |
| `persona.blood` | `persona.py` |
| `driver.blood` | `simulation_driver.py`, as a state machine over events and time |
| `simulation_judge.blood` | `simulation_judge.py` |
| `judge.blood` | `EvalJudge.evaluate_run` and the explainer behind it (`judge.py`) |
| `stream.blood` | `EvalEventStream` as far as a simulation reads it (`events.py`) |
| `conversation.blood`, `results.blood` | `EvalConversation`; `EvalSimulationResult`, its scores, `EvalTrace` |
| `desk.blood` | `EvalSession.run`, `EvalClient`, `_BotFrameSink`, `_PersonaTurnRelay` |
| `session.blood` | `simulation_session.py`, and `run_simulation` for a live bot |

## To unify with pipecat.evals

These parts belong to the rest of `evals`, which was ported at the same time elsewhere. They are kept to what a simulation needs: `judge.blood`, `stream.blood`, `conversation.blood`, `results.blood`, `config.blood`, and in `desk.blood` everything but the persona's side.

## Not ported

- Audio runs. Scenarios with audio parse, and the driver measures and ends them as upstream does (its tests cover that), but `Desk.new` refuses them. They need `client_transport.py` (paced audio, the recorder), the caching TTS, the segmented STT with `_BotSpeechGate` and the audio-support check, which are part of the rest of `evals`.
- `factory:` and `judge.classifier:` in a scenario name Python code to import. Build the service or the classifier in code and pass it to `SimulationSession.new` or `EvalJudge.new`. The deprecated `service: openai` is refused with the same advice.
- `EvalSimulationScenario.load`, which is deprecated upstream, and scenario files: `Scenario.from_json` and `Rubric.from_json` take the mapping of one entry. `EvalScenarioFile` is part of the rest of `evals`.
- The judge's cache of a run already judged. A run is judged once here. `evaluate` and `evaluate_call` serve scripts, not simulations.
- Events a simulation has no use for: `llm_marker`, `image` and `expression`, and the stream's bookkeeping of turns talked over, which scripts match against.
- `EvalSessionParams.record_path`, `cache_dir` and `use_cache`, which are for audio.
- Warnings for deprecated keys.

## Differences

- Upstream waits for the bot with TCP connections that it throws away, then connects once. There is no plain TCP connect in the kernel's I/O, so the desk retries the WebSocket itself, and keeps the first connection that opens.
- The reason of a failed connect ends in the driver's words (`failed to connect to ws://...: Connection refused`), not in a Python class name. Its kind, `connect_failed`, is the same.
- Upstream's driver sleeps until an event or the deadline it saw when it fell asleep. The driver here works its deadline out again after anything that happens, so an instant that makes no event can end a run a little sooner or later.
- A failure of the harness's own that surfaces after the desk's `EndFrame` has come back is not in the result. Upstream has the same window at the end of `EvalClient.stop`.
- There is no traceback in the log when the harness itself fails.
