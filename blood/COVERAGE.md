# Coverage of upstream

Every module of upstream Pipecat's `src/pipecat` (`7d96b51`), and where it lives in `blood/pipecat`. Written by
`tools/coverage.py` from `tools/coverage_map.txt`; edit that file, not this one.

- **Ported**: all of it, except logs, event handlers, deprecated names, and what the area's `STATUS.md` lists as
  different. Those files have the details, and say how each area was compared with upstream. No provider's live API was
  called by the tests.
- **Partly ported**: the note says what is missing.
- **Not ported**: the note says why.
- **Nothing to port**: package files and deprecated names.

| | Modules | Lines of Python |
|---|---:|---:|
| Ported | 470 | 184838 |
| Partly ported | 88 | 52855 |
| Not ported | 51 | 25479 |
| Nothing to port | 236 | 2044 |
| All | 845 | 265216 |

## adapters

| Module | | Where | Note |
|---|---|---|---|
| `base_llm_adapter.py` | Nothing to port |  | Deprecated name |
| `llm/base_llm_adapter.py` | Ported | `context/adapter.blood` |  |
| `llm/schemas/direct_function.py` | Partly ported | `context/tools.blood` | Blood cannot inspect a function; `tool_from_params` makes the same schemas from declared parameters |
| `llm/schemas/function_schema.py` | Partly ported | `types.blood`, `context/tools.blood` | A schema holds no handler |
| `llm/schemas/tools_schema.py` | Ported | `context/tools.blood` |  |
| `llm/services/anthropic_adapter.py` | Ported | `anthropic/adapter.blood` |  |
| `llm/services/aws_nova_sonic_adapter.py` | Ported | `aws/nova_adapter.blood` |  |
| `llm/services/azure_voice_live_adapter.py` | Ported | `azure/voice_live_adapter.blood` |  |
| `llm/services/bedrock_adapter.py` | Ported | `aws/bedrock_adapter.blood`, `aws/messages.blood` |  |
| `llm/services/deepseek_adapter.py` | Ported | `llm_providers/chat.blood` |  |
| `llm/services/gemini_adapter.py` | Ported | `google/adapter.blood` |  |
| `llm/services/gemini_interactions_adapter.py` | Ported | `google/interactions_adapter.blood` |  |
| `llm/services/gemini_live_adapter.py` | Ported | `gemini_live/adapter.blood` |  |
| `llm/services/grok_realtime_adapter.py` | Ported | `realtime_xai/grok.blood` |  |
| `llm/services/inworld_realtime_adapter.py` | Ported | `realtime_xai/inworld.blood` |  |
| `llm/services/meta_realtime_adapter.py` | Ported | `realtime_meta/meta_adapter.blood` |  |
| `llm/services/mistral_adapter.py` | Ported | `llm_providers/chat.blood` |  |
| `llm/services/nvidia_omni_adapter.py` | Ported | `realtime_more/nvidia_parts.blood` |  |
| `llm/services/open_ai_adapter.py` | Ported | `context/openai_adapter.blood` |  |
| `llm/services/open_ai_live_adapter.py` | Ported | `openai_realtime/` |  |
| `llm/services/open_ai_realtime_adapter.py` | Ported | `openai_realtime/` |  |
| `llm/services/open_ai_responses_adapter.py` | Ported | `llm_providers/responses_adapter.blood` |  |
| `llm/services/perplexity_adapter.py` | Ported | `llm_providers/chat.blood` |  |
| `llm/services/soniox_omnio_adapter.py` | Ported | `realtime_more/omnio_adapter.blood` |  |
| `schemas/direct_function.py` | Nothing to port |  | Deprecated name |
| `schemas/function_schema.py` | Nothing to port |  | Deprecated name |
| `schemas/tools_schema.py` | Nothing to port |  | Deprecated name |
| `services/anthropic_adapter.py` | Nothing to port |  | Deprecated name |
| `services/aws_nova_sonic_adapter.py` | Nothing to port |  | Deprecated name |
| `services/azure_voice_live_adapter.py` | Nothing to port |  | Deprecated name |
| `services/bedrock_adapter.py` | Nothing to port |  | Deprecated name |
| `services/deepseek_adapter.py` | Nothing to port |  | Deprecated name |
| `services/gemini_adapter.py` | Nothing to port |  | Deprecated name |
| `services/gemini_live_adapter.py` | Nothing to port |  | Deprecated name |
| `services/grok_realtime_adapter.py` | Nothing to port |  | Deprecated name |
| `services/inworld_realtime_adapter.py` | Nothing to port |  | Deprecated name |
| `services/mistral_adapter.py` | Nothing to port |  | Deprecated name |
| `services/nvidia_omni_adapter.py` | Nothing to port |  | Deprecated name |
| `services/open_ai_adapter.py` | Nothing to port |  | Deprecated name |
| `services/open_ai_live_adapter.py` | Nothing to port |  | Deprecated name |
| `services/open_ai_realtime_adapter.py` | Nothing to port |  | Deprecated name |
| `services/open_ai_responses_adapter.py` | Nothing to port |  | Deprecated name |
| `services/perplexity_adapter.py` | Nothing to port |  | Deprecated name |
| `tts/base_expression_adapter.py` | Ported | `expressive/adapter.blood` |  |
| `tts/services/azure_adapter.py` | Ported | `azure/expression.blood` |  |
| `tts/services/camb_adapter.py` | Ported | `tts_more/camb.blood` |  |
| `tts/services/cartesia_adapter.py` | Ported | `tts/cartesia.blood` |  |
| `tts/services/elevenlabs_adapter.py` | Ported | `tts/elevenlabs.blood` |  |
| `tts/services/fish_adapter.py` | Ported | `tts_more/fish.blood` |  |
| `tts/services/gemini_adapter.py` | Ported | `tts_more/google.blood` |  |
| `tts/services/gradium_adapter.py` | Ported | `tts_streaming/gradium.blood` |  |
| `tts/services/inworld_adapter.py` | Ported | `tts_streaming/inworld.blood` |  |
| `tts/services/minimax_adapter.py` | Ported | `tts_more/minimax.blood` |  |
| `tts/services/mistral_adapter.py` | Ported | `tts_more/mistral.blood` |  |
| `tts/services/soniox_adapter.py` | Ported | `tts_streaming/soniox.blood` |  |

## audio

| Module | | Where | Note |
|---|---|---|---|
| `dtmf/types.py` | Ported | `audio/dtmf.blood`, `types.blood` | Tones are generated, within 2 units of upstream's files |
| `dtmf/utils.py` | Ported | `audio/dtmf.blood`, `types.blood` | Tones are generated, within 2 units of upstream's files |
| `filters/aic_filter.py` | Not ported |  | Proprietary ai-coustics SDK |
| `filters/base_audio_filter.py` | Ported | `audio/mixer.blood` |  |
| `filters/koala_filter.py` | Not ported |  | Native Koala library |
| `filters/krisp_viva_availability.py` | Not ported |  | Proprietary Krisp SDK |
| `filters/krisp_viva_filter.py` | Not ported |  | Proprietary Krisp SDK |
| `filters/rnnoise_filter.py` | Not ported |  | Native RNNoise library |
| `g711.py` | Ported | `audio/g711.blood` |  |
| `krisp_instance.py` | Not ported |  | Proprietary Krisp SDK |
| `mixers/base_audio_mixer.py` | Ported | `audio/mixer.blood` |  |
| `mixers/soundfile_mixer.py` | Partly ported | `audio/mixer.blood` | Reads WAV only, not FLAC, Ogg or MP3 |
| `recording/base_recording_storage.py` | Ported | `processors/recording_storage.blood` |  |
| `recording/s3.py` | Partly ported | `tracing/s3.blood` | Credentials come from the caller or `AWS_*` variables, not from roles or credential files; does not ask a bucket for its region; tries again at once, not after a wait |
| `resamplers/base_audio_resampler.py` | Ported | `audio/resampler.blood` |  |
| `resamplers/resampy_resampler.py` | Not ported |  | Deprecated upstream, wraps a Python library; use the sinc resamplers |
| `resamplers/sinc_resampler.py` | Ported | `audio/resampler.blood` | The `generic` kernel; upstream's SIMD kernels round a few samples differently |
| `resamplers/sinc_stream_resampler.py` | Ported | `audio/resampler.blood` | The `generic` kernel; upstream's SIMD kernels round a few samples differently |
| `resamplers/soxr_resampler.py` | Not ported |  | Deprecated upstream, wraps a native library; use the sinc resamplers |
| `resamplers/soxr_stream_resampler.py` | Not ported |  | Deprecated upstream, wraps a native library; use the sinc resamplers |
| `speech_segment_buffer.py` | Ported | `audio/speech_segment.blood` |  |
| `turn/base_turn_analyzer.py` | Ported | `audio/turn.blood` |  |
| `turn/krisp_viva_turn.py` | Not ported |  | Proprietary Krisp SDK |
| `turn/smart_turn/_whisper_features.py` | Ported | `onnx/whisper_features.blood` |  |
| `turn/smart_turn/base_smart_turn.py` | Ported | `audio/turn.blood` |  |
| `turn/smart_turn/http_smart_turn.py` | Ported | `audio/turn.blood` |  |
| `turn/smart_turn/local_coreml_smart_turn.py` | Not ported |  | Runs a model with PyTorch or Core ML; the turns area takes any `TurnAnalyzer` |
| `turn/smart_turn/local_smart_turn_v2.py` | Not ported |  | Runs a model with PyTorch or Core ML; the turns area takes any `TurnAnalyzer` |
| `turn/smart_turn/local_smart_turn_v3.py` | Ported | `onnx/smart_turn.blood` | Does not write audio to files; one thread |
| `utils.py` | Ported | `audio/pcm.blood`, `audio/loudness.blood`, `audio/wav.blood` |  |
| `vad/aic_quail_vad.py` | Not ported |  | Proprietary ai-coustics SDK |
| `vad/krisp_viva_vad.py` | Not ported |  | Proprietary Krisp SDK |
| `vad/silero.py` | Ported | `onnx/silero.blood` |  |
| `vad/vad_analyzer.py` | Ported | `audio/vad.blood` |  |
| `vad/vad_controller.py` | Ported | `audio/vad_controller.blood` |  |
| `volume.py` | Ported | `audio/loudness.blood` |  |

## bus

| Module | | Where | Note |
|---|---|---|---|
| `adapters/base.py` | Partly ported | `workers/serializer.blood` | A closed set of types; no `register_adapter` |
| `adapters/llm_context_adapter.py` | Partly ported | `workers/serializer.blood` | A closed set of types; no `register_adapter` |
| `adapters/tools_schema_adapter.py` | Partly ported | `workers/serializer.blood` | A closed set of types; no `register_adapter` |
| `bridge_processor.py` | Ported | `workers/bridge.blood` |  |
| `bus.py` | Ported | `workers/bus.blood` |  |
| `local/async_queue.py` | Ported | `workers/bus.blood` |  |
| `messages.py` | Ported | `workers/messages.blood` |  |
| `network/pgmq.py` | Ported | `workers/pgmq.blood` |  |
| `network/pgmq_backends.py` | Partly ported | `workers/pgmq.blood` | Gives out SQL and takes results; no connection to Postgres, and never run against a real PGMQ |
| `network/redis.py` | Partly ported | `workers/redis.blood`, `workers/redis_link.blood` | Plain TCP: no TLS, no reconnection |
| `queue.py` | Ported | `workers/bus.blood` |  |
| `serializers/base.py` | Partly ported | `workers/serializer.blood` | Functions in place of an interface |
| `serializers/json.py` | Partly ported | `workers/serializer.blood` | A closed set of types; no `register_adapter` |
| `subscriber.py` | Ported | `workers/bus.blood` |  |
| `ui/messages.py` | Ported | `workers/messages.blood` |  |

## classifiers

| Module | | Where | Note |
|---|---|---|---|
| `base_classifier.py` | Ported | `classifiers/base.blood`, `classifiers/classifier.blood` |  |
| `cloudflare/clef/classifier.py` | Ported | `classifiers/clef.blood` |  |
| `cloudflare/clef/client.py` | Ported | `classifiers/clef.blood` |  |
| `google/decisions/classifier.py` | Ported | `classifiers/google.blood` |  |
| `google/decisions/client.py` | Ported | `classifiers/google.blood` |  |
| `hume/audio_decisions/classifier.py` | Ported | `classifiers/hume.blood` |  |
| `hume/audio_decisions/client.py` | Ported | `classifiers/hume.blood` |  |
| `jev/classifier.py` | Nothing to port |  | Deprecated name |
| `jev/client.py` | Nothing to port |  | Deprecated name |
| `llm/classifier.py` | Ported | `classifiers/llm.blood` |  |
| `nvidia/nemotron_decision/classifier.py` | Ported | `classifiers/nemotron.blood` |  |
| `nvidia/nemotron_decision/client.py` | Ported | `classifiers/nemotron.blood` |  |
| `openai/decisions/classifier.py` | Ported | `classifiers/openai.blood` |  |
| `openai/decisions/client.py` | Ported | `classifiers/openai.blood` |  |
| `tone/classifier.py` | Partly ported | `classifiers/tone.blood` | No choice of variant, threads or shared model: the application brings the network |
| `tone/model.py` | Partly ported | `classifiers/tone.blood` | The network is the application's, as a `ToneNetwork`; `pipecat.onnx` was made for Silero and Smart Turn, and not tried with it |
| `typesafe/jev/classifier.py` | Ported | `classifiers/jev.blood` |  |
| `typesafe/jev/client.py` | Ported | `classifiers/jev.blood` |  |
| `voice/classifier.py` | Partly ported | `classifiers/voice.blood` | No choice of variant, threads or shared model: the application brings the network |
| `voice/model.py` | Partly ported | `classifiers/voice.blood` | The network is the application's, as a `VoiceNetwork`; `pipecat.onnx` was made for Silero and Smart Turn, and not tried with it |
| `zoom/decisions/classifier.py` | Ported | `classifiers/zoom.blood` |  |
| `zoom/decisions/client.py` | Ported | `classifiers/zoom.blood` |  |

## cli

| Module | | Where | Note |
|---|---|---|---|
| `commands/eval.py` | Partly ported | `cli/eval.blood` | Text scenarios only; no `judge` command, live display, recordings or audio options |
| `commands/init.py` | Partly ported | `cli/init.blood` | Writes projects in Blood, without web clients or upstream's guide for agents |
| `config_validator.py` | Partly ported | `cli/config.blood` | Refuses what a Blood project can't have, after upstream's checks |
| `generators/project.py` | Partly ported | `cli/project.blood` | Writes projects in Blood, without web clients, `Dockerfile` or deployment files |
| `hub_status.py` | Partly ported | `cli/hub.blood` | No `project_pipecat_version`, which reads a Python virtual environment |
| `main.py` | Ported | `cli/main.blood` |  |
| `prompts/questions.py` | Partly ported | `cli/wizard.blood` | Questions on a line, without menus |
| `registry/_configs.py` | Partly ported | `cli/code.blood` | The services that exist in Blood |
| `registry/_imports.py` | Not ported |  | Python's import statements |
| `registry/service_loader.py` | Partly ported | `cli/registry.blood` | Lists and finds services; none of its Python imports, configuration or package extras |
| `registry/service_metadata.py` | Ported | `cli/services_generated.blood` |  |
| `scaffold.py` | Partly ported | `cli/init.blood`, `cli/args.blood` | Writes projects in Blood, without web clients |

## clocks

| Module | | Where | Note |
|---|---|---|---|
| `base_clock.py` | Ported | `processor.blood` | `Ctx.now`; a driver sets it |
| `system_clock.py` | Ported | `processor.blood` | `Ctx.now`; a driver sets it |

## evals

| Module | | Where | Note |
|---|---|---|---|
| `__main__.py` | Ported | `cli/eval/main.blood` |  |
| `_session_subprocess.py` | Partly ported | `cli/eval.blood` | Text scenarios only: hearing and speaking need services that a program of yours chooses |
| `audio.py` | Ported | `evals/audio.blood` |  |
| `base_driver.py` | Ported | `evals/driver.blood` |  |
| `client.py` | Ported | `evals/client.blood` |  |
| `client_transport.py` | Ported | `evals/pacing.blood`, `evals/recorder.blood` |  |
| `conversation.py` | Ported | `evals/conversation.blood` |  |
| `conversation_observer.py` | Ported | `evals/conversation_observer.blood` |  |
| `events.py` | Ported | `evals/events.blood` |  |
| `fastapi_transport.py` | Ported | `evals/transport.blood` | The same transport: it takes the flags from the address or from the first message |
| `harness.py` | Nothing to port |  | Deprecated name |
| `judge.py` | Partly ported | `evals/judge.blood`, `evals/explainer.blood` | No `factory:`; the program builds the service |
| `matcher.py` | Ported | `evals/matcher.blood` |  |
| `persona.py` | Ported | `simulations/persona.blood` |  |
| `results.py` | Ported | `evals/results.blood`, `evals/records.blood` |  |
| `scenario.py` | Ported | `evals/scenario.blood` |  |
| `scenario_config.py` | Ported | `evals/config.blood` |  |
| `script.py` | Ported | `evals/script.blood` |  |
| `script_driver.py` | Ported | `evals/driver.blood` |  |
| `script_session.py` | Ported | `evals/session.blood` |  |
| `serializer.py` | Ported | `evals/serializer.blood` |  |
| `services.py` | Partly ported | `evals/services.blood` | No local models (Whisper, Moonshine, Kokoro) and no `factory:`; the program brings its services |
| `session.py` | Ported | `evals/session.blood` |  |
| `simulation.py` | Ported | `simulations/scenario.blood` |  |
| `simulation_driver.py` | Ported | `simulations/driver.blood` |  |
| `simulation_judge.py` | Ported | `simulations/simulation_judge.blood` |  |
| `simulation_session.py` | Ported | `simulations/session.blood`, `simulations/player.blood`, `simulations/caller.blood` |  |
| `suite.py` | Partly ported | `evals/suite.blood`, `evals/manifest.blood` | No debug log of a run, as there is no logger |
| `transport.py` | Ported | `evals/transport.blood` |  |
| `tts.py` | Ported | `evals/tts.blood` |  |

## expressive

| Module | | Where | Note |
|---|---|---|---|
| `expression.py` | Ported | `expressive/expression.blood` |  |
| `formatter.py` | Ported | `expressive/formatter.blood` |  |
| `instructions.py` | Ported | `expressive/instructions.blood` |  |
| `perception.py` | Ported | `expressive/perception.blood` |  |
| `policy.py` | Ported | `expressive/policy.blood` |  |
| `processors/perception_reader.py` | Ported | `expressive/perception_reader.blood` |  |
| `processors/tone_reader.py` | Partly ported | `expressive/tone_reader.blood` | No choice of size, threads or shared model: the application brings the network |
| `processors/tone_tagger/_input.py` | Ported | `expressive/tagger_input.blood` |  |
| `processors/tone_tagger/_labels.py` | Ported | `expressive/tagger_labels.blood` |  |
| `processors/tone_tagger/model.py` | Partly ported | `expressive/tagger_model.blood` | The network and its tokenizer are the application's; `pipecat.onnx` was made for Silero and Smart Turn, and not tried with it |
| `processors/tone_tagger/processor.py` | Partly ported | `expressive/tone_tagger.blood` | No choice of size, threads or shared model: the application brings the network |
| `processors/voice_reader.py` | Partly ported | `expressive/voice_reader.blood` | No choice of size, threads or shared model: the application brings the network |
| `spoken.py` | Ported | `expressive/spoken.blood` |  |

## extensions

| Module | | Where | Note |
|---|---|---|---|
| `ivr/ivr_navigator.py` | Ported | `extensions/ivr.blood` |  |
| `voicemail/voicemail_detector.py` | Ported | `extensions/voicemail.blood` |  |

## flows

| Module | | Where | Note |
|---|---|---|---|
| `actions.py` | Ported | `flows/manager.blood` |  |
| `adapters.py` | Partly ported | `flows/` | Summaries are asked of the application |
| `config.py` | Ported | `flows/config.blood` |  |
| `exceptions.py` | Ported | `flows/errors.blood` |  |
| `flow.py` | Ported | `flows/flow.blood` |  |
| `manager.py` | Partly ported | `flows/manager.blood` | No `transport`; summaries are asked of the application, and handlers are names |
| `types.py` | Partly ported | `flows/types.blood` | Handlers are names; Blood cannot inspect a function |

## frames

| Module | | Where | Note |
|---|---|---|---|
| `frames.py` | Ported | `frames.blood`, `types.blood` | Generated |
| `protobufs/frames_pb2.py` | Ported | `wire/protobuf.blood` |  |

## metrics

| Module | | Where | Note |
|---|---|---|---|
| `metrics.py` | Ported | `types.blood` | `MetricsValue` |

## observers

| Module | | Where | Note |
|---|---|---|---|
| `aic_tyto_observer.py` | Not ported |  | Proprietary ai-coustics SDK |
| `base_observer.py` | Ported | `observers/observer.blood`, `flow_control/observer.blood` |  |
| `bot_speech_observer.py` | Ported | `observers/bot_speech.blood` |  |
| `error_observer.py` | Ported | `observers/error.blood` |  |
| `function_call_observer.py` | Ported | `observers/function_call.blood` |  |
| `loggers/debug_log_observer.py` | Ported | `observers/loggers.blood` |  |
| `loggers/llm_log_observer.py` | Ported | `observers/loggers.blood` |  |
| `loggers/metrics_log_observer.py` | Ported | `observers/loggers.blood` |  |
| `loggers/transcription_log_observer.py` | Ported | `observers/loggers.blood` |  |
| `service_metrics_observer.py` | Ported | `observers/service_metrics.blood` |  |
| `speaking_observer.py` | Ported | `observers/speaking.blood` |  |
| `startup_timing_observer.py` | Partly ported | `observers/startup_timing.blood` | No `warmup` report: the kernel has no warming phase |
| `turn_tracking_observer.py` | Ported | `observers/turn_tracking.blood` |  |
| `user_bot_latency_observer.py` | Ported | `observers/latency.blood` |  |

## pipeline

| Module | | Where | Note |
|---|---|---|---|
| `base_pipeline.py` | Ported | `stage.blood` |  |
| `capabilities.py` | Ported | `rtvi/capabilities.blood` |  |
| `job_context.py` | Ported | `workers/jobs.blood` |  |
| `job_decorator.py` | Partly ported | `workers/jobs.blood` | Job names are matched by a trait, not found by a decorator |
| `llm_switcher.py` | Partly ported | `flow_control/service_switcher.blood` | No `register_function` or `run_inference` for all: reach each LLM through `services()` |
| `llm_with_backend/connector.py` | Ported | `llm_workers/connector.blood` |  |
| `llm_with_backend/llm_extension.py` | Ported | `llm_workers/with_backend.blood` |  |
| `llm_with_backend/llm_with_backend.py` | Partly ported | `llm_workers/with_backend.blood` | The frontend is an `LLMService`, not a speech to speech one |
| `llm_with_backend/predictive_delegation/llm_extension.py` | Ported | `llm_workers/with_backend.blood`, `llm_workers/stages.blood` |  |
| `llm_with_backend/predictive_delegation/predictive_delegation.py` | Ported | `llm_workers/with_backend.blood`, `llm_workers/stages.blood` |  |
| `llm_with_backend/prompts.py` | Ported | `llm_workers/prompts.blood` |  |
| `llm_with_backend/request_strategies.py` | Ported | `llm_workers/connector.blood` |  |
| `parallel_pipeline.py` | Ported | `flow_control/parallel.blood` |  |
| `pipeline.py` | Ported | `pipeline.blood`, `stage.blood` |  |
| `runner.py` | Nothing to port |  | Deprecated name |
| `service_switcher.py` | Partly ported | `flow_control/service_switcher.blood` | No failover when a service fails to set up, as a `Processor` cannot fail there |
| `service_switcher_request_tracker.py` | Ported | `flow_control/request_tracker.blood` |  |
| `sync_parallel_pipeline.py` | Ported | `flow_control/sync_parallel.blood` |  |
| `task.py` | Nothing to port |  | Deprecated name |
| `worker.py` | Partly ported | `flow_control/worker.blood` | No setup timeout, and RTVI, tracing and the bus are joined by the application |
| `worker_observer.py` | Ported | `flow_control/observer.blood` |  |
| `worker_ready_decorator.py` | Partly ported | `workers/worker.blood` | An event, not a decorator |

## processors

| Module | | Where | Note |
|---|---|---|---|
| `aggregators/async_tool_messages.py` | Ported | `context/async_tools.blood` |  |
| `aggregators/dtmf_aggregator.py` | Ported | `processors/dtmf.blood` |  |
| `aggregators/gated.py` | Ported | `processors/gated.blood` |  |
| `aggregators/gated_llm_context.py` | Ported | `processors/gated.blood` |  |
| `aggregators/llm_context.py` | Ported | `types.blood`, `context/messages.blood` |  |
| `aggregators/llm_context_realtime_patch.py` | Ported | `context/realtime_patch.blood` |  |
| `aggregators/llm_context_summarizer.py` | Ported | `context/summarizer.blood` |  |
| `aggregators/llm_response.py` | Ported | `aggregators/full_response.blood` |  |
| `aggregators/llm_response_universal.py` | Ported | `aggregators/` |  |
| `aggregators/llm_text_processor.py` | Ported | `processors/llm_text.blood` |  |
| `aggregators/sentence.py` | Ported | `processors/sentence.blood` |  |
| `async_generator.py` | Ported | `processors/payloads.blood` |  |
| `audio/audio_buffer_processor.py` | Ported | `processors/audio_buffer.blood` |  |
| `audio/vad_processor.py` | Ported | `audio/vad_controller.blood` |  |
| `consumer_processor.py` | Ported | `processors/producer_consumer.blood` |  |
| `filters/frame_filter.py` | Ported | `processors/filters.blood`, `processors/predicate.blood` |  |
| `filters/function_filter.py` | Ported | `processors/filters.blood`, `processors/predicate.blood` |  |
| `filters/identity_filter.py` | Ported | `processors/filters.blood`, `processors/predicate.blood` |  |
| `filters/null_filter.py` | Ported | `processors/filters.blood`, `processors/predicate.blood` |  |
| `filters/wake_check_filter.py` | Ported | `processors/wake_check.blood` |  |
| `filters/wake_notifier_filter.py` | Ported | `processors/filters.blood`, `processors/predicate.blood` |  |
| `frame_processor.py` | Partly ported | `processor.blood`, `stage.blood` | No `pause_processing_all_frames_until`, pausing of system frames, `has_queued_frame`, `is_usable` or frame callbacks; see `STATUS.md` |
| `frameworks/langchain.py` | Not ported |  | Runs a LangChain runnable, a Python object |
| `frameworks/rtvi/frames.py` | Ported | `rtvi/frames.blood`, `frames.blood` |  |
| `frameworks/rtvi/models.py` | Ported | `rtvi/server_messages.blood`, `rtvi/client_messages.blood`, `rtvi/validation.blood` |  |
| `frameworks/rtvi/observer.py` | Ported | `rtvi/observer.blood` |  |
| `frameworks/rtvi/processor.py` | Ported | `rtvi/processor.blood` |  |
| `frameworks/rtvi/spec/__init__.py` | Not ported |  | Generates the protocol documents from the Python models |
| `frameworks/strands_agents.py` | Not ported |  | Runs a Strands agent, a Python object |
| `gstreamer/pipeline_source.py` | Not ported |  | Needs GStreamer |
| `idle_frame_processor.py` | Ported | `processors/idle.blood` |  |
| `logger.py` | Ported | `processors/logger.blood` |  |
| `metrics/frame_processor_metrics.py` | Ported | `observers/metrics.blood` |  |
| `metrics/sentry.py` | Partly ported | `tracing/sentry.blood` | Makes the transactions; sending them to Sentry is the program's, as there is no SDK |
| `producer_processor.py` | Ported | `processors/producer_consumer.blood` |  |
| `text_transformer.py` | Ported | `processors/text_transformer.blood` |  |

## registry

| Module | | Where | Note |
|---|---|---|---|
| `registry.py` | Ported | `workers/registry.blood` |  |
| `types.py` | Ported | `workers/registry.blood` |  |

## runner

| Module | | Where | Note |
|---|---|---|---|
| `daily.py` | Ported | `avatars/daily_room.blood`, `runner/daily.blood` |  |
| `livekit.py` | Partly ported | `avatars/livekit.blood`, `runner/rooms.blood` | No command line of its own |
| `moq.py` | Ported | `runner/moq.blood` | The settings; there is no MoQ transport to use them |
| `run.py` | Partly ported | `runner/` | WebSocket and telephony sessions; no WebRTC, WhatsApp or prebuilt page, and Daily, LiveKit, SIP, Vonage and MoQ need a transport of the bot's |
| `sip.py` | Ported | `sip/runner.blood` |  |
| `types.py` | Partly ported | `runner/session.blood`, `runner/options.blood`, `runner/daily.blood`, `sip/runner.blood` | One `Session` in place of a class of arguments for each transport, and none for WebRTC |
| `utils.py` | Partly ported | `transports/telephony.blood`, `runner/session.blood` | WebSocket and telephony; nothing for the native SDKs' transports, and no SDP changes |
| `vonage.py` | Ported | `runner/rooms.blood` | The settings; there is no Vonage transport to use them |

## serializers

| Module | | Where | Note |
|---|---|---|---|
| `amazon_connect.py` | Ported | `wire/amazon_connect.blood` |  |
| `base_serializer.py` | Ported | `serializers/base.blood` |  |
| `exotel.py` | Ported | `serializers/exotel.blood` |  |
| `genesys.py` | Ported | `wire/genesys.blood` |  |
| `jambonz.py` | Ported | `serializers/jambonz.blood` |  |
| `plivo.py` | Ported | `serializers/plivo.blood` |  |
| `protobuf.py` | Ported | `wire/protobuf.blood` |  |
| `rtvi_client.py` | Ported | `wire/rtvi_client.blood` |  |
| `telnyx.py` | Ported | `serializers/telnyx.blood` |  |
| `twilio.py` | Ported | `serializers/twilio.blood` |  |
| `vonage.py` | Ported | `serializers/vonage.blood` |  |

## services

| Module | | Where | Note |
|---|---|---|---|
| `ai_service.py` | Ported | `llm/service.blood`, `stt/core.blood`, `tts/service.blood` | Each kind of service has its own |
| `anthropic/llm.py` | Ported | `anthropic/` |  |
| `assemblyai/models.py` | Ported | `stt_streaming/assemblyai.blood` |  |
| `assemblyai/stt.py` | Ported | `stt_streaming/assemblyai.blood`, `stt_streaming/assemblyai_sync.blood` |  |
| `assemblyai/tts.py` | Ported | `tts_streaming/assemblyai.blood` |  |
| `async_tool_llm_extension.py` | Ported | `llm/async_tools.blood` |  |
| `asyncai/tts.py` | Ported | `tts_more/asyncai.blood` |  |
| `aws/agent_core.py` | Ported | `aws/agent_core.blood` |  |
| `aws/llm.py` | Ported | `aws/bedrock.blood`, `aws/converse.blood` |  |
| `aws/nova_sonic/llm.py` | Ported | `aws/nova_sonic.blood`, `aws/nova_session.blood` |  |
| `aws/nova_sonic/session_continuation.py` | Ported | `aws/continuation.blood` |  |
| `aws/sagemaker/bidi_client.py` | Ported | `aws/sagemaker.blood`, `aws/duplex.blood` |  |
| `aws/stt.py` | Ported | `aws/transcribe.blood` |  |
| `aws/tts.py` | Ported | `aws/polly.blood` |  |
| `aws/utils.py` | Partly ported | `aws/signing.blood`, `aws/event_stream.blood`, `aws/client.blood` | Credentials come from the caller or `AWS_*` variables, not from profiles or roles |
| `azure/common.py` | Ported | `azure/languages.blood` |  |
| `azure/image.py` | Ported | `azure/image.blood` |  |
| `azure/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `azure/realtime/llm.py` | Ported | `openai_realtime/azure.blood` |  |
| `azure/stt.py` | Ported | `azure/stt.blood`, `azure/speech_protocol.blood` |  |
| `azure/tts.py` | Ported | `azure/tts.blood`, `azure/tts_http.blood`, `azure/ssml.blood`, `azure/words.blood` |  |
| `azure/voice_live/events.py` | Ported | `azure/voice_live_events.blood`, `azure/voice_live_session.blood` |  |
| `azure/voice_live/llm.py` | Ported | `azure/voice_live.blood` |  |
| `base_llm_extension.py` | Ported | `extensions/extension.blood` |  |
| `baseten/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `bland/tts.py` | Ported | `tts_more/bland.blood` |  |
| `camb/tts.py` | Ported | `tts_more/camb.blood` |  |
| `cartesia/stt.py` | Ported | `stt_streaming/cartesia.blood` |  |
| `cartesia/tts.py` | Ported | `tts/cartesia.blood` |  |
| `cartesia/turns/stt.py` | Ported | `stt_streaming/cartesia_turns.blood` |  |
| `cerebras/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `crusoe/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `deepgram/_errors.py` | Ported | `stt/deepgram.blood` |  |
| `deepgram/flux/sagemaker/stt.py` | Ported | `aws/sagemaker_stt.blood` |  |
| `deepgram/flux/sagemaker/tts.py` | Ported | `aws/sagemaker_tts.blood` |  |
| `deepgram/flux/stt.py` | Ported | `stt/deepgram_flux.blood` |  |
| `deepgram/flux/stt_base.py` | Ported | `stt/deepgram_flux.blood` |  |
| `deepgram/flux/tts.py` | Ported | `tts_streaming/deepgram_flux.blood` |  |
| `deepgram/flux/tts_base.py` | Ported | `tts_streaming/deepgram_flux.blood` |  |
| `deepgram/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `deepgram/sagemaker/stt.py` | Ported | `aws/sagemaker_stt.blood` |  |
| `deepgram/sagemaker/tts.py` | Ported | `aws/sagemaker_tts.blood` |  |
| `deepgram/stt.py` | Ported | `stt/deepgram.blood`, `stt/deepgram_segmented.blood` |  |
| `deepgram/tts.py` | Ported | `tts_streaming/deepgram.blood` |  |
| `deepseek/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `elevenlabs/dialogue/tts.py` | Ported | `tts_streaming/elevenlabs_dialogue.blood` |  |
| `elevenlabs/stt.py` | Ported | `stt_streaming/elevenlabs.blood` |  |
| `elevenlabs/tts.py` | Partly ported | `tts/elevenlabs.blood` | No pronunciation dictionary locators |
| `elevenlabs/tts_base.py` | Ported | `tts/elevenlabs.blood` |  |
| `fal/image.py` | Ported | `extensions/image.blood` |  |
| `fal/stt.py` | Ported | `stt_more/fal.blood` |  |
| `fireworks/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `fish/tts.py` | Ported | `tts_more/fish.blood` |  |
| `funasr/stt.py` | Not ported |  | Runs a local model |
| `gladia/config.py` | Ported | `stt_streaming/gladia.blood` |  |
| `gladia/stt.py` | Ported | `stt_streaming/gladia.blood` |  |
| `google/frames.py` | Ported | `frames.blood`, `google/search.blood` |  |
| `google/gemini_live/file_api.py` | Ported | `gemini_live/file_api.blood` |  |
| `google/gemini_live/llm.py` | Ported | `gemini_live/` |  |
| `google/gemini_live/stt.py` | Ported | `gemini_live/stt.blood` |  |
| `google/gemini_live/vertex/llm.py` | Partly ported | `gemini_live/` | The caller gives the access token |
| `google/image.py` | Ported | `google/image.blood` |  |
| `google/interactions/llm.py` | Ported | `google/interactions.blood` |  |
| `google/interactions/vertex/llm.py` | Partly ported | `google/client.blood` | The caller gives the access token |
| `google/llm.py` | Ported | `google/gemini.blood` |  |
| `google/rtvi.py` | Ported | `rtvi/google.blood` |  |
| `google/stt.py` | Not ported |  | Speaks gRPC, which `IoCommand` does not have |
| `google/tts.py` | Partly ported | `tts_more/google.blood` | Google over HTTP, and Gemini with an API key; the streaming services speak gRPC, which `IoCommand` does not have |
| `google/utils.py` | Ported | `google/client.blood`, `google/models.blood` |  |
| `google/vertex/llm.py` | Partly ported | `google/client.blood` | The caller gives the access token |
| `gradium/stt.py` | Ported | `stt_more/gradium.blood` |  |
| `gradium/tts/common.py` | Ported | `tts_streaming/gradium.blood` |  |
| `gradium/tts/multi_speaker.py` | Ported | `tts_streaming/gradium.blood` |  |
| `gradium/tts/single.py` | Ported | `tts_streaming/gradium.blood` |  |
| `gradium/utils.py` | Ported | `stt_more/gradium.blood` |  |
| `grok/llm.py` | Nothing to port |  | Deprecated name |
| `grok/realtime/events.py` | Nothing to port |  | Deprecated name |
| `grok/realtime/llm.py` | Nothing to port |  | Deprecated name |
| `groq/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `groq/stt.py` | Ported | `stt/whisper.blood` |  |
| `groq/tts.py` | Ported | `tts_more/groq.blood` |  |
| `heygen/api_interactive_avatar.py` | Ported | `avatars/heygen_api.blood` |  |
| `heygen/api_liveavatar.py` | Ported | `avatars/heygen_api.blood` |  |
| `heygen/base_api.py` | Ported | `avatars/heygen_api.blood` |  |
| `heygen/client.py` | Partly ported | `avatars/heygen_client.blood` | The room is behind the trait `MediaRoom`: there is no LiveKit client |
| `heygen/tts.py` | Ported | `avatars/heygen_tts.blood` |  |
| `heygen/video.py` | Partly ported | `avatars/heygen_video.blood` | The room is behind the trait `MediaRoom`: there is no LiveKit client |
| `image_service.py` | Ported | `extensions/image.blood` |  |
| `inception/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `inworld/realtime/events.py` | Ported | `realtime_xai/events.blood`, `realtime_xai/shape.blood` |  |
| `inworld/realtime/llm.py` | Partly ported | `realtime_xai/inworld.blood`, `realtime_xai/service.blood` | No `llm_with_backend_role_objection`: `LLMWithBackend` hosts no realtime service |
| `inworld/stt.py` | Ported | `stt_more/inworld.blood` |  |
| `inworld/tts.py` | Ported | `tts_streaming/inworld.blood` |  |
| `keenable/search.py` | Ported | `extensions/keenable.blood` |  |
| `kokoro/tts.py` | Not ported |  | Runs a local model |
| `llm_service.py` | Partly ported | `llm/` | No handlers inside tool schemas, no downloads of attachments; `WebsocketLLMService` is only in `pipecat.llm_providers.ResponsesService` |
| `mcp_service.py` | Ported | `extensions/mcp.blood` |  |
| `mem0/memory.py` | Partly ported | `extensions/mem0.blood` | The cloud API only, not a local Mem0 |
| `meta/realtime/events.py` | Ported | `realtime_meta/meta_events.blood` |  |
| `meta/realtime/llm.py` | Partly ported | `realtime_meta/meta.blood` | No `llm_with_backend_role_objection`: `LLMWithBackend` hosts no realtime service |
| `meta/stt.py` | Ported | `stt_more/meta.blood` |  |
| `minimax/tts.py` | Ported | `tts_more/minimax.blood` |  |
| `mistral/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `mistral/stt.py` | Ported | `stt_more/mistral.blood` |  |
| `mistral/tts.py` | Ported | `tts_more/mistral.blood` |  |
| `modal/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `moondream/vision.py` | Not ported |  | Runs a local model |
| `moonshine/stt.py` | Not ported |  | Runs a local model |
| `nebius/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `neuphonic/tts.py` | Ported | `tts_more/neuphonic.blood` |  |
| `novita/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `nvidia/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `nvidia/omni/llm.py` | Ported | `realtime_more/nvidia.blood`, `realtime_more/nvidia_parts.blood` |  |
| `nvidia/sagemaker/stt.py` | Ported | `aws/sagemaker_stt.blood` |  |
| `nvidia/sagemaker/tts.py` | Ported | `aws/sagemaker_tts.blood` |  |
| `nvidia/stt.py` | Not ported |  | Speaks gRPC, which `IoCommand` does not have |
| `nvidia/tts.py` | Not ported |  | Speaks gRPC, which `IoCommand` does not have |
| `ollama/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `openai/_constants.py` | Ported | `llm/openai.blood` |  |
| `openai/_errors.py` | Ported | `llm/errors.blood` |  |
| `openai/base_llm.py` | Ported | `llm/openai.blood`, `llm/service.blood` |  |
| `openai/image.py` | Ported | `extensions/image.blood` |  |
| `openai/live/events.py` | Partly ported | `openai_realtime/` | No `llm_with_backend_role_objection`: `LLMWithBackend` hosts no realtime service. Events are read as JSON, without types of their own |
| `openai/live/llm.py` | Partly ported | `openai_realtime/` | No `llm_with_backend_role_objection`: `LLMWithBackend` hosts no realtime service. Events are read as JSON, without types of their own |
| `openai/llm.py` | Ported | `llm/openai.blood` |  |
| `openai/realtime/events.py` | Ported | `openai_realtime/` | Events are read as JSON, without types of their own |
| `openai/realtime/llm.py` | Ported | `openai_realtime/` | Events are read as JSON, without types of their own |
| `openai/responses/llm.py` | Ported | `llm_providers/responses.blood`, `llm_providers/responses_socket.blood` |  |
| `openai/stt.py` | Ported | `stt/whisper.blood`, `stt_more/openai_realtime.blood` |  |
| `openai/tts.py` | Ported | `tts/openai.blood` |  |
| `openclaw/client.py` | Ported | `realtime_more/openclaw_client.blood` |  |
| `openclaw/frames.py` | Partly ported | `realtime_more/openclaw.blood` | Methods of the service in place of frames, which are a closed set |
| `openclaw/gateway.py` | Ported | `realtime_more/openclaw.blood` |  |
| `openrouter/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `perplexity/llm.py` | Ported | `llm_providers/chat.blood`, `llm_providers/responses.blood` |  |
| `piper/tts.py` | Partly ported | `tts_more/piper.blood` | A Piper server only: the other service runs a local model |
| `plivo/stt.py` | Ported | `stt_more/plivo.blood` |  |
| `plivo/tts.py` | Ported | `tts_more/plivo.blood` |  |
| `pocket_tts/tts.py` | Not ported |  | Runs a local model |
| `qwen/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `realtime_context_sync.py` | Ported | `context/realtime_sync.blood` |  |
| `resembleai/tts.py` | Ported | `tts_more/resembleai.blood` |  |
| `rime/realtime/_adapter.py` | Ported | `realtime_meta/rime.blood`, `realtime_meta/rime_adapter.blood`, `realtime_meta/rime_session.blood`, `realtime_meta/rime_audio.blood` | With its own Prism client in place of Rime's SDK |
| `rime/realtime/_conversation.py` | Ported | `realtime_meta/rime.blood`, `realtime_meta/rime_adapter.blood`, `realtime_meta/rime_session.blood`, `realtime_meta/rime_audio.blood` | With its own Prism client in place of Rime's SDK |
| `rime/realtime/_history.py` | Ported | `realtime_meta/rime.blood`, `realtime_meta/rime_adapter.blood`, `realtime_meta/rime_session.blood`, `realtime_meta/rime_audio.blood` | With its own Prism client in place of Rime's SDK |
| `rime/realtime/_playback.py` | Ported | `realtime_meta/rime.blood`, `realtime_meta/rime_adapter.blood`, `realtime_meta/rime_session.blood`, `realtime_meta/rime_audio.blood` | With its own Prism client in place of Rime's SDK |
| `rime/realtime/llm.py` | Ported | `realtime_meta/rime.blood`, `realtime_meta/rime_adapter.blood`, `realtime_meta/rime_session.blood`, `realtime_meta/rime_audio.blood` | With its own Prism client in place of Rime's SDK |
| `rime/stt.py` | Not ported |  | Speaks gRPC, which `IoCommand` does not have |
| `rime/tts.py` | Ported | `tts_streaming/rime.blood` |  |
| `rime/tts_v1.py` | Ported | `tts_streaming/rime_v1.blood`, `tts_streaming/rime_v1_wire.blood` |  |
| `sambanova/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `sarvam/_sdk.py` | Ported | `stt_more/sarvam.blood` |  |
| `sarvam/llm.py` | Ported | `llm_providers/sarvam.blood` |  |
| `sarvam/stt.py` | Ported | `stt_more/sarvam.blood` |  |
| `sarvam/tts.py` | Ported | `tts_streaming/sarvam.blood` |  |
| `settings.py` | Ported | `llm/settings.blood`, `stt/settings.blood` | JSON objects with upstream's names |
| `simli/video.py` | Partly ported | `avatars/simli.blood`, `avatars/simli_wire.blood` | The room is behind the trait `MediaRoom`: there is no LiveKit client |
| `smallest/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `smallest/stt.py` | Ported | `stt_more/smallest.blood` |  |
| `smallest/tts.py` | Ported | `tts_streaming/smallest.blood` |  |
| `soniox/errors.py` | Ported | `stt_streaming/soniox.blood` |  |
| `soniox/omnio/events.py` | Ported | `realtime_more/omnio_events.blood` |  |
| `soniox/omnio/frames.py` | Partly ported | `realtime_more/omnio.blood` | Methods of the service in place of frames, which are a closed set |
| `soniox/omnio/llm.py` | Partly ported | `realtime_more/omnio.blood` | No `llm_with_backend_role_objection`: `LLMWithBackend` hosts no realtime service |
| `soniox/omnio/playback.py` | Ported | `realtime_more/omnio_playback.blood` |  |
| `soniox/stream_reconnect.py` | Ported | `stt_streaming/soniox_reconnect.blood` |  |
| `soniox/stt.py` | Ported | `stt_streaming/soniox.blood` |  |
| `soniox/tts.py` | Ported | `tts_streaming/soniox.blood` |  |
| `speechify/tts.py` | Ported | `tts_more/speechify.blood` |  |
| `speechmatics/stt.py` | Ported | `stt_streaming/speechmatics.blood` |  |
| `speechmatics/tts.py` | Ported | `tts_more/speechmatics.blood` |  |
| `stt_latency.py` | Ported | `stt/`, `stt_more/`, `stt_streaming/` | Each service has its own constant |
| `stt_service.py` | Ported | `stt/core.blood`, `stt/stream.blood`, `stt/segmented.blood` |  |
| `tavus/video.py` | Partly ported | `avatars/tavus_video.blood` | The room is behind the trait `MediaRoom`: there is no Daily client |
| `together/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `together/stt.py` | Ported | `stt_more/together.blood` |  |
| `together/tts.py` | Ported | `tts_more/together.blood` |  |
| `tts_service.py` | Ported | `tts/service.blood`, `tts/core.blood` |  |
| `ultravox/llm.py` | Partly ported | `realtime_more/ultravox.blood` | No `llm_with_backend_role_objection`: `LLMWithBackend` hosts no realtime service |
| `vision_service.py` | Ported | `extensions/image.blood` |  |
| `websocket_service.py` | Ported | `stt/ws_link.blood` |  |
| `whisper/base_stt.py` | Ported | `stt/whisper.blood` |  |
| `whisper/stt.py` | Not ported |  | Runs a local model |
| `whisper/utils.py` | Ported | `stt/probability.blood` |  |
| `xai/llm.py` | Ported | `llm_providers/chat.blood` |  |
| `xai/realtime/events.py` | Ported | `realtime_xai/events.blood`, `realtime_xai/shape.blood` |  |
| `xai/realtime/llm.py` | Ported | `realtime_xai/grok.blood`, `realtime_xai/service.blood` |  |
| `xai/stt.py` | Ported | `stt_more/xai.blood` |  |
| `xai/tts.py` | Ported | `tts_more/xai.blood` |  |
| `xtts/tts.py` | Ported | `tts_more/xtts.blood` |  |
| `zoom_ai/decisions.py` | Nothing to port |  | Deprecated name |
| `zoom_ai/realtime/events.py` | Ported | `realtime_meta/zoom.blood` |  |
| `zoom_ai/realtime/llm.py` | Ported | `realtime_meta/zoom.blood` |  |
| `zoom_ai/stt.py` | Ported | `stt_more/zoom_ai.blood` |  |
| `zoom_ai/tts.py` | Ported | `tts_more/zoom_ai.blood` |  |
| `zoom_ai/utils.py` | Ported | `stt_more/zoom_ai.blood` |  |

## tests

| Module | | Where | Note |
|---|---|---|---|
| `utils.py` | Ported | `testing.blood`, `pipeline.blood` | `Pipeline` runs a test in virtual time |

## transcriptions

| Module | | Where | Note |
|---|---|---|---|
| `language.py` | Ported | `stt/languages.blood` | `resolve_language` and `resolve_full_language`; a language is its code |

## transports

| Module | | Where | Note |
|---|---|---|---|
| `base_input.py` | Ported | `transports/input.blood` |  |
| `base_output.py` | Ported | `transports/output.blood`, `live/playout.blood` |  |
| `base_transport.py` | Ported | `transports/params.blood` |  |
| `daily/transport.py` | Not ported |  | Wraps Daily's native SDK |
| `daily/utils.py` | Ported | `avatars/daily.blood` |  |
| `heygen/transport.py` | Partly ported | `avatars/links.blood`, `avatars/transport.blood` | The room is behind the trait `MediaRoom`: there is no LiveKit client |
| `lemonslice/api.py` | Ported | `avatars/lemonslice.blood` |  |
| `lemonslice/transport.py` | Partly ported | `avatars/lemonslice.blood`, `avatars/links.blood`, `avatars/transport.blood` | The room is behind the trait `MediaRoom`: there is no Daily client |
| `livekit/transport.py` | Not ported |  | Wraps LiveKit's native SDK |
| `livekit/utils.py` | Ported | `avatars/livekit.blood` |  |
| `local/audio.py` | Not ported |  | Needs PyAudio or Tk |
| `local/tk.py` | Not ported |  | Needs PyAudio or Tk |
| `moq/transport.py` | Not ported |  | Wraps a native Media over QUIC library |
| `sip/connection.py` | Partly ported | `sip/stack.blood`, `sip/media.blood`, `sip/driver.blood` | No Opus or G.722, no video, ICE or DTLS; one account in an endpoint |
| `sip/media_encryption.py` | Ported | `sip/config.blood` |  |
| `sip/transport.py` | Partly ported | `sip/transport.blood`, `sip/phone.blood` | No video |
| `smallwebrtc/connection.py` | Not ported |  | Needs WebRTC, from `aiortc` |
| `smallwebrtc/request_handler.py` | Not ported |  | Needs WebRTC, from `aiortc` |
| `smallwebrtc/transport.py` | Not ported |  | Needs WebRTC, from `aiortc` |
| `tavus/transport.py` | Partly ported | `avatars/tavus.blood`, `avatars/links.blood`, `avatars/transport.blood` | The room is behind the trait `MediaRoom`: there is no Daily client |
| `video_in_sampler.py` | Ported | `transports/video_in_sampler.blood` |  |
| `vonage/client.py` | Not ported |  | Wraps Vonage's native SDK |
| `vonage/utils.py` | Not ported |  | Wraps Vonage's native SDK |
| `vonage/video_connector.py` | Not ported |  | Wraps Vonage's native SDK |
| `websocket/client.py` | Ported | `transports/websocket.blood`, `live/` |  |
| `websocket/fastapi.py` | Ported | `transports/websocket.blood`, `live/` |  |
| `websocket/rtvi_client.py` | Ported | `transports/websocket.blood`, `live/` |  |
| `websocket/server.py` | Ported | `transports/websocket.blood`, `live/` |  |
| `whatsapp/api.py` | Ported | `avatars/whatsapp.blood` |  |
| `whatsapp/client.py` | Partly ported | `avatars/whatsapp.blood` | Asks the program for the SDP answer: there is no WebRTC connection |

## turns

| Module | | Where | Note |
|---|---|---|---|
| `eager_end_of_turn_mixin.py` | Ported | `turns/eager.blood` |  |
| `empty_user_turn.py` | Ported | `turns/types.blood`, `aggregators/user.blood` |  |
| `speculation_gate.py` | Ported | `llm/gate.blood`, `turns/gate.blood` |  |
| `types.py` | Ported | `turns/types.blood` |  |
| `user_idle_controller.py` | Ported | `turns/idle.blood` |  |
| `user_mute/always_user_mute_strategy.py` | Ported | `turns/mute.blood` |  |
| `user_mute/base_user_mute_strategy.py` | Ported | `turns/mute.blood` |  |
| `user_mute/first_speech_user_mute_strategy.py` | Ported | `turns/mute.blood` |  |
| `user_mute/function_call_user_mute_strategy.py` | Ported | `turns/mute.blood` |  |
| `user_mute/mute_until_first_bot_complete_user_mute_strategy.py` | Ported | `turns/mute.blood` |  |
| `user_start/base_user_turn_start_strategy.py` | Ported | `turns/start.blood` |  |
| `user_start/external_user_turn_start_strategy.py` | Ported | `turns/start.blood` |  |
| `user_start/krisp_viva_ip_user_turn_start_strategy.py` | Not ported |  | Proprietary Krisp SDK |
| `user_start/min_words_user_turn_start_strategy.py` | Ported | `turns/start.blood` |  |
| `user_start/transcription_user_turn_start_strategy.py` | Ported | `turns/start.blood` |  |
| `user_start/vad_user_turn_start_strategy.py` | Ported | `turns/start.blood` |  |
| `user_start/wake_phrase_user_turn_start_strategy.py` | Ported | `turns/start.blood` |  |
| `user_stop/base_user_turn_stop_strategy.py` | Ported | `turns/stop.blood`, `turns/eager.blood` | The default needs a turn analyzer from the caller |
| `user_stop/classifier_user_turn_stop_strategy.py` | Ported | `turns/stop.blood`, `turns/eager.blood` | The default needs a turn analyzer from the caller |
| `user_stop/deferred_user_turn_stop_strategy.py` | Ported | `turns/stop.blood`, `turns/eager.blood` | The default needs a turn analyzer from the caller |
| `user_stop/eager_match_policy.py` | Ported | `turns/stop.blood`, `turns/eager.blood` | The default needs a turn analyzer from the caller |
| `user_stop/eager_user_turn_stop_strategy.py` | Ported | `turns/stop.blood`, `turns/eager.blood` | The default needs a turn analyzer from the caller |
| `user_stop/external_user_turn_completion_stop_strategy.py` | Ported | `turns/stop.blood`, `turns/eager.blood` | The default needs a turn analyzer from the caller |
| `user_stop/external_user_turn_stop_strategy.py` | Ported | `turns/stop.blood`, `turns/eager.blood` | The default needs a turn analyzer from the caller |
| `user_stop/llm_turn_completion/llm_extension.py` | Ported | `turns/stop.blood`, `turns/completion.blood`, `extensions/standard.blood` |  |
| `user_stop/llm_turn_completion/llm_turn_completion_user_turn_stop_strategy.py` | Ported | `turns/stop.blood`, `turns/completion.blood`, `extensions/standard.blood` |  |
| `user_stop/llm_turn_completion_user_turn_stop_strategy.py` | Nothing to port |  | Deprecated name |
| `user_stop/speech_timeout_user_turn_stop_strategy.py` | Ported | `turns/stop.blood`, `turns/eager.blood` | The default needs a turn analyzer from the caller |
| `user_stop/turn_analyzer_user_turn_stop_strategy.py` | Ported | `turns/stop.blood`, `turns/eager.blood` | The default needs a turn analyzer from the caller |
| `user_turn_completion.py` | Ported | `turns/completion.blood` |  |
| `user_turn_completion_mixin.py` | Nothing to port |  | Deprecated name |
| `user_turn_controller.py` | Ported | `turns/controller.blood` |  |
| `user_turn_processor.py` | Ported | `turns/user_turn_processor.blood` |  |
| `user_turn_strategies.py` | Ported | `turns/strategies.blood` |  |
| `wait_reassurance/llm_extension.py` | Ported | `turns/wait_reassurance.blood`, `extensions/standard.blood` |  |

## utils

| Module | | Where | Note |
|---|---|---|---|
| `async_tool_cancellation.py` | Ported | `llm/async_tools.blood` |  |
| `asyncio/task_manager.py` | Not ported |  | There are no tasks: timers and I/O are data |
| `base_object.py` | Not ported |  | Names are fields, and event handlers are values to take |
| `context/aggregated_frame_sequencer.py` | Ported | `textctx/` |  |
| `context/audio_context_manager.py` | Ported | `textctx/` |  |
| `context/llm_context_summarization.py` | Ported | `context/summarization.blood` |  |
| `context/text_segment_map.py` | Ported | `textctx/` |  |
| `context/word_completion_tracker.py` | Ported | `textctx/` |  |
| `context/word_timestamp_tracker.py` | Ported | `textctx/` |  |
| `deprecation.py` | Not ported |  | Nothing here is deprecated |
| `env.py` | Ported | `tracing/env.blood` |  |
| `errors.py` | Ported | `types.blood`, `llm/errors.blood` |  |
| `file_resolver.py` | Ported | `extensions/files.blood`, `context/files.blood` |  |
| `file_storage.py` | Ported | `extensions/files.blood` |  |
| `frame_queue.py` | Ported | `stage.blood` | The two queues of a `Node` |
| `http.py` | Not ported |  | Works around Python packaging |
| `image.py` | Partly ported | `context/messages.blood` | Other modes of raw images than `L`, `RGB`, `RGBA`, `RGBX` and `CMYK` are refused |
| `log_config.py` | Ported | `tracing/env.blood` | `llm_log_line` gives the line; the program logs it |
| `models.py` | Not ported |  | Shares local models, which need a runtime that Blood lacks |
| `network.py` | Ported | `stt/ws_link.blood` |  |
| `security/allowed_origins.py` | Ported | `extensions/security.blood` |  |
| `security/redaction.py` | Ported | `security/redaction.blood` |  |
| `security/ssrf.py` | Ported | `extensions/security.blood` |  |
| `shared.py` | Not ported |  | Decorators for a Python object with several owners; here a value has one |
| `startup.py` | Partly ported | `tracing/env.blood` | `setup_file_paths` lists the files; Blood cannot import one at run time |
| `string.py` | Ported | `text/strings.blood`, `text/sentence_data.blood` |  |
| `sync/base_notifier.py` | Partly ported | `processors/linked.blood` | Only what the processors that share a notifier need: items and wakes move between them |
| `sync/event_notifier.py` | Partly ported | `processors/linked.blood` | Only what the processors that share a notifier need: items and wakes move between them |
| `text/alnum_utils.py` | Ported | `text/alnum.blood` |  |
| `text/base_text_aggregator.py` | Ported | `text/aggregator.blood` |  |
| `text/base_text_filter.py` | Ported | `text/markdown_filter.blood` |  |
| `text/markdown_text_filter.py` | Ported | `text/markdown_filter.blood` |  |
| `text/markup_utils.py` | Ported | `text/markup.blood` |  |
| `text/pattern_pair_aggregator.py` | Ported | `text/pattern_pair.blood` |  |
| `text/phonemes.py` | Ported | `text/phonemes.blood` |  |
| `text/simple_text_aggregator.py` | Ported | `text/aggregator.blood` |  |
| `text/skip_tags_aggregator.py` | Ported | `text/skip_tags.blood` |  |
| `text/speakers.py` | Ported | `text/words.blood` |  |
| `text/tagged_llm_text_parser.py` | Ported | `text/tagged_thoughts.blood` |  |
| `text/transforms/_amount.py` | Ported | `transforms/` |  |
| `text/transforms/_matches.py` | Ported | `transforms/` |  |
| `text/transforms/abbreviations.py` | Ported | `transforms/` |  |
| `text/transforms/acronyms.py` | Ported | `transforms/` |  |
| `text/transforms/currency.py` | Ported | `transforms/` |  |
| `text/transforms/dates.py` | Ported | `transforms/` |  |
| `text/transforms/email.py` | Ported | `transforms/` |  |
| `text/transforms/languages/base.py` | Ported | `transforms/` |  |
| `text/transforms/languages/en.py` | Ported | `transforms/` |  |
| `text/transforms/languages/es.py` | Ported | `transforms/` |  |
| `text/transforms/languages/registry.py` | Ported | `transforms/` |  |
| `text/transforms/languages/tr.py` | Ported | `transforms/` |  |
| `text/transforms/numbers.py` | Ported | `transforms/` |  |
| `text/transforms/ordinals.py` | Ported | `transforms/` |  |
| `text/transforms/percentages.py` | Ported | `transforms/` |  |
| `text/transforms/phone.py` | Ported | `transforms/` |  |
| `text/transforms/pronunciations.py` | Ported | `transforms/` |  |
| `text/transforms/replacements.py` | Ported | `transforms/` |  |
| `text/transforms/strip_markdown.py` | Ported | `transforms/` |  |
| `text/transforms/text_transform.py` | Ported | `transforms/` |  |
| `text/transforms/times.py` | Ported | `transforms/` |  |
| `text/transforms/units.py` | Ported | `transforms/` |  |
| `text/transforms/voice_formatter.py` | Ported | `transforms/` |  |
| `text/word_count.py` | Ported | `text/words.blood` |  |
| `text/word_timestamp_utils.py` | Ported | `text/words.blood` |  |
| `time.py` | Not ported |  | `std.time`, and frames carry nanoseconds |
| `tracing/service_attributes.py` | Ported | `tracing/attributes.blood` |  |
| `tracing/service_decorators.py` | Ported | `tracing/spans.blood`, `tracing/realtime.blood`, `tracing/observer.blood` | An observer in place of decorators |
| `tracing/setup.py` | Partly ported | `tracing/otlp.blood` | OTLP over HTTP as JSON; no console exporter, gRPC or protobuf |
| `tracing/tracing_context.py` | Ported | `observers/turn_trace.blood` |  |
| `tracing/turn_trace_observer.py` | Ported | `observers/turn_trace.blood` | Cannot join a trace begun elsewhere |
| `types.py` | Not ported |  | `Option` |
| `utils.py` | Not ported |  | `Ctx.next_id`; names are the application's |
| `yaml.py` | Ported | `flows/yaml.blood` |  |

## workers

| Module | | Where | Note |
|---|---|---|---|
| `base_ui_worker.py` | Ported | `llm_workers/ui_worker.blood` |  |
| `base_worker.py` | Ported | `workers/worker.blood` |  |
| `llm/backend_llm_worker.py` | Partly ported | `llm_workers/backend.blood`, `llm_workers/backend_session.blood` | No `user_params`: requests come from the frontend, never as audio |
| `llm/llm_context_worker.py` | Partly ported | `llm_workers/context_worker.blood` | No `user_params`: turns are decided elsewhere. A worker that hears the user is a `PipelineHost` |
| `llm/llm_worker.py` | Ported | `llm_workers/host.blood`, `llm_workers/app.blood` |  |
| `llm/tool_decorator.py` | Partly ported | `llm_workers/app.blood` | Tools carry an explicit schema and are matched by name in `WorkerApp.on_tool` |
| `proxy/websocket/client.py` | Partly ported | `llm_workers/websocket_proxy.blood` | No serializers of the application's own; the server is given an accepted connection |
| `proxy/websocket/server.py` | Partly ported | `llm_workers/websocket_proxy.blood` | No serializers of the application's own; the server is given an accepted connection |
| `runner.py` | Partly ported | `workers/runner.blood` | No signal handling, setup files or warnings about tasks, which belong to the Python process |
| `ui/llm_extension.py` | Ported | `llm_workers/ui_worker.blood` |  |
| `ui/ui_event_decorator.py` | Partly ported | `llm_workers/ui_worker.blood` | Events are matched by name in `UIWorkerApp.on_ui_event`, not found by a decorator |
| `ui/ui_job_context.py` | Nothing to port |  | Deprecated name |
| `ui/ui_prompts.py` | Ported | `llm_workers/prompts.blood` |  |
| `ui/ui_tools.py` | Ported | `llm_workers/ui_tools.blood` |  |
| `ui/ui_worker.py` | Partly ported | `llm_workers/ui_worker.blood`, `llm_workers/screen.blood`, `llm_workers/job_reports.blood` | No LLM extensions of the application's own |

Left out above: 204 package files (`__init__.py`), which only import names.
