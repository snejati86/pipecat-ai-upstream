# Status of the evals area

Ports `pipecat/evals/` except the simulations, the rubrics and the persona, which are `pipecat.simulations` and run on the
session, the judge and the results of this area: `scenario.py`,
`scenario_config.py`, `script.py`, `script_driver.py`, `matcher.py`, `events.py`, `judge.py`, `results.py`, `client.py`,
`client_transport.py`, `conversation.py`, `conversation_observer.py`, `serializer.py`, `transport.py`, `audio.py`, `tts.py`,
`services.py`, `session.py`, `script_session.py` and `suite.py`.

- To test a bot, `EvalScenarioFile.load` a file and `run_script` an `EvalScriptPlayer` against the bot's address.
  `eval_silent()` is a user who types and a bot that is read. `EvalVoice` around a `pipecat.tts` service speaks for the user;
  `EvalBotSpeech` around a `SegmentedStt`, followed by an `EvalBotTurns`, hears the bot.
- To be tested, a bot serves the transport of `transport.blood`. It takes the flags from the query of the address that the
  harness asked for (`eval_query_flags`), or from its first message.
- `pipecat eval run` and `pipecat eval suite` (`pipecat.cli`) do the same from a terminal, for scenarios in text.
- `EvalSuite` runs a manifest. Its harness is a program, which loads an `EvalWorkerJob`, plays it and saves the
  result; upstream's own worker process does as well.
- `EvalCall` with an `EvalPlayer` is the pipeline of any run, scripted or not.

`tools/oracle/evals_{scenario,judge,matching,suite}.py` record upstream's results in `testdata/evals`. `evals_matching.py`
takes `full` for 800 cases instead of the 55 kept here. `live_tests.blood` runs a session and a suite with real processes.

## Not ported

- The local models: Whisper, Moonshine and Kokoro. Silero and smart turn are in `pipecat.onnx`. A program brings its own, through the traits of
  `pipecat.audio`, `pipecat.turns`, `pipecat.stt` and `pipecat.tts`. `eval_transcriber` and `eval_voice` read the settings
  that a scenario has for them.
- `factory:`, the dotted path of a Python function. The block comes back with the path, and the program builds the service.
- `<run>.debug.log`, which is what upstream's logger writes during a run. A suite records the file if a harness writes one.
- A ready harness for scenarios with audio. A harness has to choose its ears and its voice when it is compiled, and
  `pipecat eval` has neither.
- Recordings of the user in anything but WAV.
- `harness.py` and the other deprecated names and arguments of a run: `stop_bot`, `use_cache` and the like, `on_update` as a callback of its own. Deprecated forms of the files still load, with a
  warning in `warnings`.
- Stopping a suite with Ctrl+C. The caller's own exit ends it, and leaves the processes to their process group.

## Different from upstream

- Loading a scenario checks more: `within_ms` is a whole number from 0, `text_contains` and `text_excludes` are text, a
  function's `name` is text and its `args` a mapping. The details of YAML and regular expression errors are worded otherwise.
- A file with a simulation that `pipecat.simulations` would refuse still loads here, so a suite gives it a run of that name,
  and the harness reports what is wrong.
- A value of YAML's own, such as a date without quotes, is its text wherever upstream would keep the Python object: in the
  arguments of a call, a client function's result, the context, the blocks of the services and `runner_body: {data: …}`.
- An explainer's answer with a bare `NaN` or `Infinity` in its JSON counts as plain text.
- `user.speech.sample_rate` must be from 1000 to 384000, or the run does not start.
- What cannot be read of an image or a recording is worded otherwise in the failure's reason.
- A manifest's numbers must be whole; upstream passes them to `int()`. Paths given to `EvalManifest.load` are absolute.
- The bot is waited for with plain connections, and the WebSocket is opened once there is one. Reasons for a failure to
  connect use the names of Python's exceptions for a refusal, a timeout and an unknown host, and `OSError` for the rest.
- Speech of the bot that gives no audio to transcribe is settled at once. Upstream waits for a transcript until the
  turn's budget is spent.
- The last line of the trace is written once the bot is gone, for runs that failed to connect as well.
- A suite's processes are polled every 10 ms. The cores that `OMP_NUM_THREADS` divides are counted on Linux; elsewhere it is 1.
