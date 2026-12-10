# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Pipecat is a Rust framework for building real-time voice and multimodal conversational AI agents. It orchestrates audio/video, AI services, transports, and conversation pipelines using a frame-based architecture.

## Common Commands

```bash
# Build
cargo build

# Run all tests
cargo test

# Run the resampler integration tests
cargo test --test test_rubato_stability

# Exercise a two-processor pipeline
cargo test --lib pipeline::channel::tests::test_two_processor_chain -- --exact

# Check compilation without building
cargo check

# Lint
cargo clippy
```

## Architecture

### Frame-Based Pipeline Processing

All data flows as **Frame** objects through a pipeline of **Processors**:

```
[Processor1] → [Processor2] → ... → [ProcessorN]
```

**Key components:**

- **Frames** (`src/frames/mod.rs`): Data units (audio, text, video) and control signals. 100+ types organized as System, Data, and Control frames. Flow DOWNSTREAM (input→output) or UPSTREAM (acknowledgments/errors). Each frame struct declares its category once with `impl_frame!(Name, Kind)`; `FrameEnum`, the payload-free `FrameType` discriminant and the `From` conversions are generated from the single `define_frames!` table in `src/frames/frame_enum.rs`. To add a frame, declare the struct and add one line to that table.

- **Processor** (`src/processors/processor.rs`): Core processing trait (`Send`, not `Sync`: a processor is only driven through `&mut self` from its own task). Each processor receives `FrameEnum` frames, processes them, and sends results via `ProcessorContext` channels. Implement `name()`, `id()`, and `process()`.

- **ProcessorContext** (`src/processors/processor.rs`): Carries channel senders (`send_downstream()`, `send_upstream()`, `send()`) and cancellation/interruption tokens. Passed to `process()` by reference.

- **ProcessorWeight** (`src/processors/processor.rs`): Categorizes processor cost — `Light` (< 1ms), `Standard` (1-10ms), `Heavy` (> 10ms, network-bound). Used by the pipeline scheduler for interruption handling.

- **ChannelPipeline** (`src/pipeline/channel.rs`): Chains processors together with priority channels. Each processor runs in its own tokio task (`src/pipeline/processor_task.rs`), which guards every `process()` call against panics and reports one as a fatal `ErrorFrame`. `ChannelPipeline::new(vec![box1, box2, ...])`.

- **Services** in `src/services/` include OpenAI LLM, Deepgram STT, and Cartesia TTS. One-shot service traits return typed errors: `TTSService::run_tts` returns `Result<Vec<FrameEnum>, TtsError>` and `LLMService::run_inference` returns `Result<String, LlmError>`. Services expose builder methods such as `.with_model()` and `.with_language()`.

- **Telephony** (`src/session/telephony/`): The `telephony` feature enables WebSocket sessions for Twilio and Telnyx.

- **Serializers** (`src/serializers/`): Convert frames to/from wire formats. `FrameSerializer::deserialize(&mut self, WireData)` returns `Result<Deserialized, SerializerError>`, where `Deserialized` holds the decoded frames and any protocol replies. G.711 and resampling live in `src/audio/codec.rs`. `JsonFrameSerializer` for JSON-over-WebSocket.

- **Observers** (`src/observers/`): Monitor frame flow without modifying the pipeline. Implement `Observer` trait with `on_process_frame()` / `on_push_frame()`. Events identify frames by `FrameType` and transfer ends by `Endpoint` (`PipelineSource`, `Processor { id, name }`, `PipelineSink`); match on those, not on name strings.

### Important Patterns

- **Frame pattern matching**: Use `match frame { FrameEnum::Text(t) => ..., other => ctx.send(other, dir) }` for exhaustive handling
- **Prelude**: `use pipecat::prelude::*` for common re-exports (Processor, ProcessorContext, ProcessorWeight, FrameEnum, FrameDirection, frame types, macros)
- **impl_processor! macro**: `impl_processor!(MyProcessor)` generates `Debug` and `Display` impls from `id` and `name` fields
- **Builder pattern**: Services use builder pattern: `.with_model()`, `.with_language()`, etc.
- **Async task management**: Use `tokio` async runtime with `async_trait`
- **Context-based frame delivery**: Use `ctx.send_downstream()`, `ctx.send_upstream()`, or `ctx.send(frame, direction)` — no `push_frame()` method
- **Interruption handling**: Heavy processors should check `ctx.interruption_token()` in `tokio::select!` loops to break out early

### Key Directories

| Directory | Purpose |
|-----------|---------|
| `src/frames/` | Frame definitions (100+ types) |
| `src/processors/` | Processor trait, aggregators, audio processors |
| `src/pipeline/` | Pipeline orchestration |
| `src/services/` | AI service integrations (OpenAI, Deepgram, Cartesia) |
| `src/session/telephony/` | Twilio and Telnyx WebSocket sessions |
| `src/serializers/` | Frame serialization (JSON) |
| `src/observers/` | Pipeline observers |
| `src/audio/` | VAD, codecs, resampling, turn detection |
| `src/turns/` | User turn management |
| `src/metrics/` | Telemetry data models |
| `src/utils/` | Unique ids, error categories, shared helpers |

## Code Style

- **Formatting**: Use `cargo fmt`
- **Linting**: Use `cargo clippy`
- **Type hints**: Required for public APIs
- **Docstrings**: Use `///` doc comments with examples where helpful
- **Error handling**: Use `thiserror` for error types; no `Result<_, String>` or `Box<dyn Error>` in library code. Two boundaries are exceptions: a tool handler returns `Result<Value, String>` because its error text is the result the model reads, and `FilterError` erases the error of an application-supplied audio filter. Push `ErrorFrame` on service failures.

### Writing a Custom Processor

```rust
use pipecat::prelude::*;

struct MyProcessor {
    id: u64,
    name: String,
}

impl MyProcessor {
    fn new() -> Self {
        Self { id: obj_id(), name: "MyProcessor".into() }
    }
}

impl_processor!(MyProcessor);

#[async_trait]
impl Processor for MyProcessor {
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
```

## Testing

Test processors by creating a `ProcessorContext` with channel receivers and calling `process()` directly:

```rust
use tokio::sync::mpsc;
use pipecat::prelude::*;
use pipecat::processors::processor::ProcessorContext;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn test_my_processor() {
    let (dtx, mut drx) = mpsc::unbounded_channel();
    let (utx, mut _urx) = mpsc::unbounded_channel();
    let ctx = ProcessorContext::new(dtx, utx, CancellationToken::new());

    let mut proc = MyProcessor::new();
    proc.process(
        FrameEnum::Text(TextFrame::new("hello")),
        FrameDirection::Downstream,
        &ctx,
    ).await;

    let output = drx.recv().await.unwrap();
    assert!(matches!(output, FrameEnum::Text(t) if t.text == "HELLO"));
}
```

For integration tests with multi-processor pipelines, use `ChannelPipeline`:

```rust
use pipecat::pipeline::ChannelPipeline;

let mut pipeline = ChannelPipeline::new(vec![Box::new(MyProcessor::new())]);
let mut output = pipeline.take_output().unwrap();

pipeline.send(FrameEnum::Text(TextFrame::new("hello"))).await;

let received = output.recv().await.unwrap();
assert!(matches!(received.frame, FrameEnum::Text(t) if t.text == "HELLO"));

pipeline.shutdown().await;
```
