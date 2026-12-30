# pipecat.simulations

Ports `persona.py`, `simulation.py`, `simulation_driver.py`, `simulation_judge.py` and `simulation_session.py` of
`pipecat.evals`. The session, client, judge, event stream and results are those of `pipecat.evals`.

| File | Ports |
|---|---|
| `scenario.blood`, `text.blood` | `simulation.py`, and rubrics |
| `persona.blood` | `persona.py` |
| `driver.blood` | `simulation_driver.py`, as a state machine over events and time |
| `simulation_judge.blood` | `simulation_judge.py` |
| `caller.blood` | The persona's LLM and voice, between the bot's words and the client: `_PersonaTurnRelay` |
| `player.blood` | What `EvalClient` and `_BotFrameSink` do for a simulation: `SimulationPlayer`, an `EvalPlayer` |
| `session.blood` | `simulation_session.py`: `run_simulation` |

## Using it

- `Scenario.of_file` and `Rubric.of_file` take an entry of an `EvalScenarioFile`; `from_json` takes its mapping.
- `run_simulation(scenario, url, params, persona_llm(..), judge, listener, voice, watch)` holds the call. In text, `listener`
  and `voice` are `pipecat.evals.eval_silent()`. For audio they are ears around a `SegmentedStt` whose `EvalBotTurns` has
  `persona_strategies`, and an `EvalVoice`. `audio_tests.blood` shows both.
- The persona's LLM may be any `LLMService` with the `EndCall` handler.
- `SimulationJudge` scores a conversation recorded elsewhere.
- From a terminal, in text: `pipecat eval run` (`pipecat.cli`).

## Not ported

- `factory:` in a `simulator`, `judge.eval` or `judge.eval.explainer` block names Python code to import. Build the service or
  the classifier in code instead.
- `EvalSimulationScenario.load`, `EvalSimulationDriver.transcript` and `EvalSimulationJudge(explain_below=...)`, which are
  deprecated upstream.
- Local models for ears and voice, as in `pipecat.evals`.

## Differences

- The persona's speech is not cached: no two calls say the same.
- An event at the very instant a wait runs out: here the wait has run out, upstream depends on which its loop sees first.
- There is no traceback in the log when the harness itself fails.
- What is listed for `pipecat.evals` applies too.
