# pipecat

Rust framework for building real-time voice and multimodal conversational AI agents. This crate provides the core pipeline engine, frame system, processors, and AI service integrations.

## Quick Start

```bash
cargo build
cargo test
```

See [GETTING_STARTED.md](GETTING_STARTED.md) for the full developer onboarding guide with progressive examples.

## Python Pipecat interoperability

The OpenAI-compatible Rust services group tool calls from each model response
by default, matching Pipecat 1.18.0. Use `.with_group_parallel_tools(false)` to
resume inference independently for each tool result. For a model-cancellable
asynchronous handler, call `executor.set_cancellable_by_llm(name, true)` after
registration and `llm.add_extension(executor.llm_extension()).await` before
starting the pipeline.

For a binary WebSocket connection to Python Pipecat 1.18.0, use
`pipecat::serializers::upstream_protobuf::UpstreamProtobufFrameSerializer`.
Call `FrameSerializer::deserialize(WireData::Binary(bytes))` on each binary
WebSocket message. It returns the decoded frames for the pipeline and any
replies the protocol requires, or a `SerializerError` for a malformed message.
On output, call `serialize` and send the resulting `SerializedFrame::Binary`
as one WebSocket message.

The upstream schema carries text, PCM audio, transcriptions, JSON transport
messages, and interruptions. Incoming audio becomes an `InputAudioRawFrame`.
Send an `OutputAudioRawFrame` for playback by the peer. For connections
between Rust clients already using `serializers::protobuf::ProtobufFrameSerializer`,
keep that serializer on both ends. The two protocols assign different meanings
to some of the same field numbers. [Upstream frame schema](https://github.com/pipecat-ai/pipecat/blob/v1.18.0/src/pipecat/frames/frames.proto)

The default test suite exercises this protocol over a loopback WebSocket. To
repeat the live cross-language check, activate a Python 3.12 virtual environment
and run the following commands from the Rust checkout.

```sh
python -m pip install pipecat-ai==1.18.0
cargo test --test upstream_protobuf live_python_peer -- --exact --ignored
```

The test negotiates RTVI with the Rust server, sends PCM audio over the
WebSocket, checks the peak amplitudes returned to Python, and disconnects.
It requires no API keys.

The optional `silero-vad` feature verifies the SHA-256 of the Silero model
distributed with Pipecat 1.18.0. With `smart-turn` enabled, pass that release's
`smart-turn-v3.2-cpu.onnx` to `SmartTurn::from_path` for local turn detection.
The Rust binding downloads ONNX Runtime by default. On Linux with a local
ONNX Runtime 1.31.0 installation, set `ORT_LIB_PATH` to the directory containing
`libonnxruntime.so`, set `ORT_PREFER_DYNAMIC_LINK=1`, and include the directory
in `LD_LIBRARY_PATH`.

To check both models against Python reference predictions, use the same virtual
environment.

```sh
export PIPECAT_118_AUDIO_DIR="$(python -c 'from importlib.metadata import distribution; print(distribution("pipecat-ai").locate_file("pipecat/audio"))')"
cargo test --features smart-turn --test test_smart_turn test_pipecat_118_model_predictions -- --exact --ignored
```

Use `session::websocket::run_websocket_session` with a WebSocket that your
application has accepted or connected. Use `run_rtvi_websocket_session` for
clients that send RTVI readiness, text, raw audio, and disconnect messages.
Both accept the same Rust processors and frame serializer. The `runner` feature
exposes `session::runner::websocket_router` for Axum. The router creates a fresh
pipeline for each `/ws-client` connection and serves `/status`. Set
`SessionParams.pipeline_options` to register `StartupTimingObserver`,
`TurnTrackingObserver` or `UserBotLatencyObserver`. Use
`UserBotLatencyObserver::subscribe_breakdowns()` for turn milestones and tool
timings or `subscribe_timelines()` for attributed latency stages. Set
`SessionParams.enable_metrics` to include service timings. Call
`turn_contribution_lines(false)` on a timeline for its chronological report
or pass `true` to order the stages by duration.

WebSocket RTVI `send-file` accepts inline images for compatible LLM context
aggregators. With `OpenAILLMService`, inline PDFs reach Chat Completions
with their caption and filename. Other attachments reach application processors as
`UserFileRawFrame` values with the original file source and options. URL
sources remain unresolved until an application handles the file.
Use `run_rtvi_websocket_session_with_raw_files` to pass the original RTVI
file envelopes to application processors.

WebSocket RTVI also delivers typed UI events, accessibility snapshots, and
job-group cancellation requests. Use `WorkerBus::start_ui_job_group` to start
work and read ordered `RtviUiJobGroup` notifications from its handle. Forward
the notifications to the client and route its cancellation requests to the
handle for the group it owns. Application processors can also send
`RtviUiCommand`. A client that negotiated RTVI 2.4 receives `RtviFlowNodeEnteredFrame`
transitions. Use `RtviSessionOptions::with_audio_levels` for normalized user
and bot TTS loudness reports. Use `run_rtvi_websocket_session_with_config` and
`RtviSessionOptions::with_raw_ui_envelopes` to retain raw UI envelope dispatch.
For a shared streaming LLM, install `UiStateLlmExtension` to include the latest
accessibility snapshot once per new user turn. The extension sends the tree as
JSON in a named user message and provides the format guide separately.

Use `LLMUserContextAggregator::with_eager_turns(EagerTurnConfig::default())`
with `OpenAILLMService` and an STT processor that emits
`EagerTranscriptionFrame`. The native
`DeepgramSTTService::flux(key).with_eager_end_of_turn(true)` adapter supplies
these predictions and their withdrawals over Deepgram's v2 WebSocket.
The model can start early. The pipeline releases
the response when the downstream user-stop signal confirms the turn.
Mismatched or withdrawn predictions use the committed transcript.
Active LLM extensions use the committed path.

Register a `TurnTraceObserver` in the same pipeline options to emit
conversation and turn spans through your Rust `tracing` subscriber. A
subscriber configured for OpenTelemetry can export these spans. The observer's
`context()` exposes the conversation span and the turn last seen by the
asynchronous observer. Turn spans record duration, interruption, and
user-to-bot latency when measured. Shared streaming LLM services also emit
an `llm` request span under the conversation with the service and model names.

For Cartesia streaming raw PCM16 output, enable `with_word_timestamps(true)`
to publish RTVI progress from the waveform sent to the client.

Cartesia, ElevenLabs, and Plivo TTS services expose `text_transforms()` to
configure ordered async speech transforms. Register a text type such as
`"sentence"` or `"backchannel"`, or `"*"` for all types. A transform changes
the provider request text. Cartesia uses the original text for the RTVI
segment and maps provider timestamps onto it.
Built-in transforms expand English numbers and percentages, strip Markdown,
and format acronyms, email addresses, phone numbers, currencies, dates, and
units for speech. The configurable `voice_formatter` applies the upstream
formatter order, and `replace_text` applies application rules in order.
Use `add_pronunciations` to register word or phrase replacements with IPA.
Register the dictionary after other formatters. Cartesia and Plivo use
provider-specific markup. ElevenLabs applies the dictionary when its model
and SSML settings support it.

```rust
use pipecat::services::shared::tts_text::expand_percentages;

let transforms = service.text_transforms();
transforms.add("sentence", expand_percentages(true));
```

The `smallwebrtc` feature adds a native peer for Opus or PCMU audio and RTVI data.
Pass the client's SDP offer to `SmallWebRtcPeer::accept_offer`, send its answer
to the client, then run `run_smallwebrtc_session`. With `runner` also enabled,
`session::runner::smallwebrtc_router` handles new offers, ICE candidates,
and reoffers at `/api/offer`. Pass the current `pc_id` in a reoffer. Set
`restart_pc: true` to replace the WebRTC connection and continue the same
Rust pipeline with the new `pc_id`. To exercise the session and routes with a
real Python peer, install `aiortc>=1.17,<2` in the virtual environment and run
`cargo test --features smallwebrtc,runner --test smallwebrtc --test smallwebrtc_ice -- --include-ignored`.
Use `run_smallwebrtc_session_with_config` or `smallwebrtc_router_with_rtvi`
to set shared RTVI options such as typed UI and file dispatch. The router
keeps those options when the client replaces its peer.
Enable `smallwebrtc-video` for H.264 Baseline camera video and a compatible
incoming screen share. The pipeline receives packed RGB24 camera and screen
images in `UserImageRawFrame` with distinct transport sources. Send packed
RGB24 camera output in `OutputImageRawFrame`. Run the live video and audio
checks with
`cargo test --features smallwebrtc-video,runner --test smallwebrtc_video -- --include-ignored`.
Send `UserImageRequestFrame` upstream to correlate the next delivered image
with a request. `SmallWebRtcPeer::set_video_on_request_only` can select
request-only delivery for either source. Use `set_video_input_mode` on the
peer or its signaling handle to select continuous, request-only, or sampled
delivery per source. A camera or screen track turned
off by client signaling completes its pending requests with correlated
non-fatal errors, and capture can resume when the source is turned on.

The `sip` feature exposes `session::sip::run_sip_session` for one inbound call
on an application-bound IPv4 UDP socket. Pass the trusted peer's address and
use an 8 kHz mono pipeline for PCMU or PCMA media and bidirectional DTMF. The
session negotiates the caller's first supported G.711 codec, including
explicitly mapped dynamic RTP payload types. Use
`run_registered_sip_session` with `SipRegistration` for a registrar-backed
call. To repeat the loopback test,
install `pipecat-ai[sip]==1.18.0` in the virtual environment and run
`cargo test --features sip --test upstream_sip official_python_sip_peer -- --exact --ignored`.
Enable `sip-tls` and call `run_tls_sip_session` with a bound TCP listener and
`SipTlsConfig` for certificate-backed signaling and G.711 RTP media.
Use `run_registered_tls_sip_session` with `SipRegistrarTlsConfig` for an
authenticated connection to a registrar. The registrar must deliver the
incoming INVITE on that connection and anchor RTP at its configured IPv4
address. Use `from_ca_pem` to configure server trust and `with_client_identity`
when the registrar requires a client certificate.
Enable `sip-srtp` and use `SipTlsConfig::from_sdes_pem` for mandatory
SDES-SRTP media on a trusted inbound TLS call. Use
`from_sdes_pem_with_client_ca` when the caller must present a client
certificate. The SIP stack emits static diagnostics in TLS builds to keep
SIP message contents out of logs.
Run the TLS peer and certificate checks with
`cargo test --features sip-tls --test upstream_sip --test sip_tls_registration -- --include-ignored`.
For a blind call transfer, send the frame returned by `session::sip::blind_transfer`
downstream. Await its receipt in a separate task. The session ends the original
call after the peer confirms that the replacement call succeeded.
For attended transfer, send the `consultation_dialog` frame through an
established consultation session and obtain its dialog handle. Pass that
handle to `attended_transfer` and send the returned frame through the
original session. Await the transfer receipt outside the processing loop.
Use `run_outbound_sip_session` to dial the consultation call through a
trusted IPv4 UDP callee or proxy that anchors PCMU RTP at its own address.

The `moq` feature exposes `session::moq::run_moq_session` for a bot connecting
to a WebTransport server or relay, and `session::moq::MoqServer` for a bot
accepting connections with a configured TLS identity. Both exchange Opus audio
via the Hang catalog and RTVI messages via `transcript.json.z`. Set
`MoqClientParams.reconnect` to retain the running pipeline and replay the
session's transcript across a relay disconnect. Set `MoqClientParams.bind`
to choose the local UDP address and `tls_identity` to supply a PEM client
certificate chain and key for mutual TLS. Both settings apply on redial.
An interruption can cut a long audio frame between output chunks. The new
audio group starts with silence and replays protected PCM that the sender
estimates is still pending. A local pipeline End
announces session shutdown before draining pending audio.
The loopback tests use
`pipecat-ai[moq]==1.18.0` and run with
`cargo test --features moq --test upstream_moq --test upstream_moq_reconnect -- --include-ignored`.

The `livekit` feature exposes `session::livekit::run_livekit_session`.
Supply a LiveKit room WebSocket URL and a room-scoped join token with publish
and subscribe grants. The transport carries audio and RTVI messages, and
attaches LiveKit participant identities to incoming media frames. It receives
SIP DTMF events as `InputDTMFFrame` and publishes downstream single-button
`OutputDTMFFrame` events in order. Call
`run_livekit_session_with_params` with `LiveKitOptions.audio_in_user_tracks`
set to `false` to mix participant audio into a single input for STT or VAD.
Set `LiveKitOptions.camera` to `LiveKitCameraMode::Continuous` or `OnRequest`
to receive RGB24 camera frames tagged with the participant identity. Set
`LiveKitOptions.screen` to a `LiveKitVideoInputMode` to configure screen input
independently. Send an upstream `UserImageRequestFrame` with source `camera`
or `screenVideo` to correlate a capture. Install a `LiveKitVideoCapture`
handle in `LiveKitOptions.video_capture` to change the mode for one
participant's camera or screen while the session runs. Use the sampled mode
to set a positive frame rate. `StartupTimingObserver`
reports successful bot join and first participant arrival on the LiveKit
session clock.
To publish a camera, set `LiveKitOptions.video_out` and send
`OutputImageRawFrame` values with the configured dimensions and packed pixel
format. For RGB24, use `LiveKitVideoOutput::rgb(width, height)`.

On Linux, build this feature with Clang 21.1 or later, `pkg-config`, and the
GLib and OpenSSL development headers. The SDK normally downloads its pinned
WebRTC library. For the live verification, put `livekit-server` on `PATH` and
install `pipecat-ai[livekit]==1.18.0` in the Python environment.

```sh
CXX=clang++-21 cargo test --features livekit --test upstream_livekit --test upstream_livekit_mixing --test upstream_livekit_camera --test upstream_livekit_output --test upstream_livekit_dtmf -- --ignored
```

The local fixture requires direct loopback signaling. The current LiveKit SDK
can send local WebSocket connections through an HTTP proxy even when
`NO_PROXY` includes localhost.

The `redis-bus` feature exposes `worker::RedisWorkerBus` for
cross-runner readiness discovery and addressed text. Connect it to an existing
`WorkerBus` and a trusted Redis pub/sub channel. Python workers can also
invoke and cancel named jobs registered on the local Rust bus. A Rust worker
can call `RedisWorkerBus::start_job` to dispatch a named job to a Python
worker and wait for its final status. Both calls take a `NetworkJobOptions`
with the payload, timeout and progress-queue capacity. The Redis adapter queues
up to 64 inbound text frames awaiting a local worker mailbox. Use
`start_job_with_updates` to receive ordinary and urgent progress in separate
bounded queues. Failures are reported as `BusError` values. Call
`RedisJob::request_update` to request a fresh progress report. Run the
interoperability checks with `redis-server` on `PATH` and
`pipecat-ai[redis]==1.18.0` installed in the Python environment.

Use `queue_frame` on the Redis or PGMQ bus for addressed text and streaming
LLM responses. The remote wire supports `LLMFullResponseStartFrame`,
`LLMTextFrame`, and `LLMFullResponseEndFrame`. Use
`WorkerBus::websocket_llm_proxy` or `websocket_llm_proxy_client` to forward
these frames over WebSocket.

```sh
cargo test --features redis-bus --test upstream_redis --test upstream_redis_jobs -- --ignored
```

The `pgmq-bus` feature exposes `worker::PgmqWorkerBus` for worker discovery and
addressed text over PostgreSQL. Call `PgmqWorkerBus::attach` with a connected
`tokio_postgres::Client` and a channel name. Use a database with the PGMQ
extension installed. Call `shutdown` to withdraw the local workers and remove
the connection's queue. Python workers can request named Rust jobs and receive
progress and final results over PGMQ. A Rust worker can call `start_job` or
`start_job_with_updates` to run a named job on a Python worker with the same
progress and cancellation API. The interoperability test uses a database
configured through the standard `PG*` environment variables and
`pipecat-ai[pgmq]==1.18.0` in Python.

Use `PgmqWorkerBus::attach_isolated` to join through the five
`public.bus_*` SQL functions used by Pipecat's isolated backend. Supply
distinct PostgreSQL sessions for long-polling and publishing under the
application role. The isolated interoperability tests also use
`PIPECAT_PGMQ_ISOLATED_DATABASE` and `PIPECAT_PGMQ_ISOLATED_USER` for a
dedicated database and role with access to the wrapper functions.

```sh
cargo test --features pgmq-bus --test upstream_pgmq -- --ignored --test-threads=1
```

To use Pipecat's backend worker protocol, call `attach_backend` on the
in-process, Redis, or PGMQ bus. Send requests through the session's cloned
sender and read typed output, tool, idle, and error events from the session.
Call `close` to detach. To host a native backend, register `backend_jobs` in
the worker's options and provide an async handler. The native handler runs one
request at a time and reports its events to the attached frontend.

`WorkerBus::websocket_text_proxy` pairs a mid-pipeline bridge with a WebSocket
proxy server. Add the bridge to the named local worker and pass an upgraded
socket to `WebSocketProxyServer::serve`. An official Python proxy client can
discover the Rust worker and exchange addressed text in either direction.
Use `WorkerBus::websocket_text_proxy_client` for the server-facing peer. Call
`activate` with the WebSocket request and `wait_for_worker` for discovery.
The live tests use `pipecat-ai==1.18.0`, `starlette`, `uvicorn`, and `websockets`
in the Python environment.

The [core parity inventory](docs/upstream-core-parity.md) records the
framework features available in Rust and the work still open.

## Architecture

All data flows as `FrameEnum` values through a chain of `Processor` trait objects, connected by priority channels:

```
[Source] → [Processor1] → [Processor2] → ... → [Sink]
           ──────────── downstream ────────────→
           ←──────────── upstream ─────────────
```

Each processor runs as an independent tokio task. **Downstream** carries content (audio, text, images) from input to output. **Upstream** carries acknowledgments, errors, and feedback from output to input.

### Core Concepts

| Concept | Type | Purpose |
|---------|------|---------|
| Frame | `FrameEnum` | Unit of data flowing through the pipeline (70+ types) |
| Processor | `dyn Processor` | Receives, transforms, and sends frames via context channels |
| ChannelPipeline | `ChannelPipeline` | Chains processors with priority channels, each in its own tokio task |
| ProcessorContext | `ProcessorContext` | Carries channel senders for `send_downstream()` / `send_upstream()` |
| ProcessorWeight | `ProcessorWeight` | Categorizes processor cost (Light, Standard, Heavy) for scheduling |
| Observer | `dyn Observer` | Monitors frame flow without modifying the pipeline |

## Hello World

```rust
use async_trait::async_trait;
use pipecat::prelude::*;

struct UpperCase {
    id: u64,
    name: String,
}

impl UpperCase {
    fn new() -> Self {
        Self { id: obj_id(), name: "UpperCase".into() }
    }
}

impl_processor!(UpperCase);

#[async_trait]
impl Processor for UpperCase {
    fn name(&self) -> &str { &self.name }
    fn id(&self) -> u64 { self.id }

    async fn process(&mut self, frame: FrameEnum, direction: FrameDirection, ctx: &ProcessorContext) {
        match frame {
            FrameEnum::Text(mut text) => {
                text.text = text.text.to_uppercase();
                ctx.send(FrameEnum::Text(text), direction);
            }
            other => ctx.send(other, direction),
        }
    }
}

#[tokio::main]
async fn main() {
    let mut pipeline = ChannelPipeline::new(vec![Box::new(UpperCase::new())]);
    let mut output = pipeline.take_output().unwrap();

    pipeline.send(FrameEnum::Text(TextFrame::new("hello world"))).await;

    if let Some(directed) = output.recv().await {
        println!("{:?}", directed.frame); // Text("HELLO WORLD")
    }

    pipeline.shutdown().await;
}
```

## Available Services

| Service | Type | Constructor |
|---------|------|-------------|
| **OpenAI GPT** | LLM | `OpenAILLMService::new(api_key, model)` |
| **Deepgram** | STT | `DeepgramSTTService::new(api_key)` |
| **Cartesia** (WebSocket) | TTS | `CartesiaTTSService::new(api_key, voice_id)` |
| **Cartesia** (HTTP) | TTS | `CartesiaHttpTTSService::new(api_key, voice_id)` |
| **ElevenLabs** (WebSocket) | TTS | `ElevenLabsTTSService::new(api_key, voice_id)` |
| **ElevenLabs** (HTTP) | TTS | `ElevenLabsHttpTTSService::new(api_key, voice_id)` |

All services use the builder pattern:

```rust
let stt = DeepgramSTTService::new("key")
    .with_model("nova-2")
    .with_language("en")
    .with_vad_events(true);
```

## Module Reference

| Module | Purpose |
|--------|---------|
| `frames` | 70+ frame types (text, audio, control signals) |
| `processors` | Processor trait, aggregators, audio processors |
| `pipeline` | ChannelPipeline orchestration |
| `services` | AI service integrations (OpenAI, Deepgram, Cartesia, ElevenLabs) |
| `session` | Telephony session management (Twilio, etc.) |
| `serializers` | Frame serialization (JSON, Twilio, Vonage, etc.) |
| `observers` | Pipeline monitoring |
| `audio` | VAD, resampling, codec, mel spectrogram |
| `turns` | User turn management strategies |
| `metrics` | Telemetry data models |
| `utils` | Object IDs, shared helpers |

## License

BSD 2-Clause License. See [LICENSE](LICENSE) for details.
