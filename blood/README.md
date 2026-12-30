# Pipecat in Blood

A port of [Pipecat](https://github.com/pipecat-ai/pipecat) (commit `7d96b51`), the Python framework for voice and
multimodal agents, to [Blood](https://github.com/anomalyco/blood) 0.0.27. It is separate from the Rust crate in the
repository's root, and shares no code with it.

Frames flow through processors, as in Python. A processor here is a state machine that does no I/O itself: it asks for
requests, connections and timers, and a runtime carries them out. So every service can be tested in virtual time, without a
network.

| Where | What |
|---|---|
| `pipecat/` | The library. Each folder is a namespace, such as `pipecat.tts`, with a `STATUS.md` that says how to use it, how it was checked, and what is missing |
| `bots/` | Four complete bots |
| [`PORTING.md`](PORTING.md) | The kernel's rules, and the part to use for each need. Read it before you write a service or a bot |
| [`COVERAGE.md`](COVERAGE.md) | Each module of upstream, and whether it is ported |
| `testdata/`, `tools/oracle/` | What upstream did, and the scripts that recorded it |

## Install Blood

Blood runs on Linux (x86-64 and arm64) and on macOS 15 or later (arm64). Native builds, the bots among them, need Clang 16 or
later. Download the installer of this version, read it, and run it:

    curl -fsSLO https://raw.githubusercontent.com/anomalyco/blood/v0.0.27/tools/install/install.sh
    sh install.sh --version 0.0.27
    export PATH="$HOME/.blood/bin:$PATH"
    blood --version

## Check and test

In this directory:

    blood check
    blood test                     # everything; takes minutes
    blood test pipecat/tts         # one area
    blood test -k "interruption"   # tests with this in their name
    blood lint

Some tests start `python3` programs that play the other end of a connection on 127.0.0.1. Those need no packages. With
`PIPECAT_ORACLE_PYTHON` set to a Python that has `pipecat-ai` installed, the network tests also run against upstream's own
libraries. No test needs a key.

## Run a bot

| Bot | Who calls | Environment variables |
|---|---|---|
| `bots.cascade.main` | Twilio | `DEEPGRAM_API_KEY`, `OPENAI_API_KEY`, `CARTESIA_API_KEY`, `CARTESIA_VOICE`, `TWILIO_ACCOUNT_SID`, `TWILIO_AUTH_TOKEN` |
| `bots.flow.main`, which takes a dinner order | Twilio | The same |
| `bots.realtime.main` | Twilio | `OPENAI_API_KEY`, `TWILIO_ACCOUNT_SID`, `TWILIO_AUTH_TOKEN` |
| `bots.rtvi.main` | An app that speaks RTVI in Pipecat's protobuf frames | `DEEPGRAM_API_KEY`, `ANTHROPIC_API_KEY`, `ELEVENLABS_API_KEY`, `ELEVENLABS_VOICE` |

    blood build bots.cascade.main --release -o cascade-bot
    DEEPGRAM_API_KEY=.. OPENAI_API_KEY=.. CARTESIA_API_KEY=.. CARTESIA_VOICE=.. \
        TWILIO_ACCOUNT_SID=.. TWILIO_AUTH_TOKEN=.. ./cascade-bot

A bot listens on `0.0.0.0:7860` unless `BOT_LISTEN` says otherwise, and speaks plain WebSocket: put something that ends TLS
before it, and have Twilio's `<Stream>` connect there. It does not check who connects, but `PIPECAT_ALLOWED_ORIGINS` limits which
web pages may. It takes any number of calls and
writes a journal of each as JSON lines. `BOT_SYSTEM` is the prompt. Models and addresses of providers can be set too: see
`BotConfig.from_env` in `pipecat/bots/config.blood`.

For a new project, the command line program writes one, as `pipecat init` does in Python:

    blood build pipecat.cli.main -o pipecat
    ./pipecat init my-bot -t websocket -m cascade --stt deepgram_stt --llm openai_llm --tts cartesia_tts

`pipecat/cli/STATUS.md` has the details, and also how to build `pipecat eval`, which tests such a bot with scripted and
simulated callers.

## How it was verified

Upstream is the specification, and its behaviour was recorded. A script in `tools/oracle/` runs the same inputs through the
Python package, against scripted servers and usually with a virtual clock. What it sends, pushes and returns goes to
`testdata/`. The tests replay the inputs here and compare: messages on the wire, frames and their order, errors, and often the
time of each. Many areas were also compared on random inputs, more than the recordings keep.

The four bots were written twice, with upstream and with this port. 48 scripted calls (interruptions, functions, lost
connections, refused keys and so on) run against stand-ins for the providers, and the tests compare what both bots do in each.
The stand-ins speak over real sockets in real time.

Where the port knowingly differs, the area's `STATUS.md` says so.

## Limits

- **Nothing here has talked to a real provider.** All servers in the tests are scripted from upstream's code and the
  providers' documentation. Expect surprises on the first real call.
- **No WebRTC**, so no SmallWebRTC, Daily, LiveKit, Vonage or MoQ transport. Their REST calls and tokens are ported. Clients
  connect by WebSocket, telephony WebSocket, or SIP.
- **No gRPC**: no streaming speech recognition or synthesis of Google's, and none of NVIDIA's (Riva). Their services over HTTP
  are there.
- **Few local models**: Silero voice detection and Smart Turn v3 run in the process, from their files (`pipecat.onnx`). Whisper,
  Moonshine, Kokoro and Piper do not. The bots go by loudness, which background noise fools, unless `SILERO_VAD_MODEL` names Silero's file.
- **No proprietary SDKs**, such as Krisp's and ai-coustics', and no LangChain or Strands agents.
- Blood is pre-alpha and calls its TLS and cryptography unaudited and not for production. Versions are not compatible with each
  other.
- The port has carried no production traffic. Speed and memory were measured with at most two calls at once, against stand-ins on
  the same machine; see `pipecat/bots/STATUS.md`.
- There is no log. What upstream logs as a warning is an error frame, an event, or nothing.
- Deprecated names and parameters of upstream are left out.

`tools/github-workflow.yml` runs the checks on GitHub. It is not active: someone who may add workflows has to copy it to
`.github/workflows/blood.yml`.
