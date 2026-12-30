# Status: bots

Complete bots, assembled from the public parts of the other areas, and the proof that those work together.

| Program | Client | Hears, thinks, speaks |
|---|---|---|
| `bots.cascade.main` | Twilio | Deepgram, OpenAI with two functions, Cartesia |
| `bots.rtvi.main` | an app, RTVI over protobuf | Deepgram, Anthropic with two functions, ElevenLabs |
| `bots.realtime.main` | Twilio | OpenAI Realtime with two functions |
| `bots.flow.main` | Twilio | the first, led through an order by `pipecat.flows` |

    blood build bots.cascade.main --release -o cascade-bot
    DEEPGRAM_API_KEY=.. OPENAI_API_KEY=.. CARTESIA_API_KEY=.. CARTESIA_VOICE=.. TWILIO_ACCOUNT_SID=.. TWILIO_AUTH_TOKEN=.. ./cascade-bot

The `main`s are in the package `bots`, next to this one, because projects that depend on `pipecat` may not get programs with it
that provide host services such as `std.tasks.PoolTasks`.

`BotConfig.from_env` lists all variables: keys, models, and the address of every provider. **Set `SILERO_VAD_MODEL` to the path of
`silero_vad.onnx`**, which is in `testdata/onnx`, for callers who are people: without it the bots take any sound for speech. A bot takes any number of
calls at once, prints its port and then a journal of each call as JSON lines.

To build one of your own, start from `cascade.blood`. `voice_stage` puts the parts in upstream's order,
`pipecat.live.Switchboard` runs the calls, and the bot's `attend_..` function does what upstream's event handlers would.

## How it is checked

- `tools/oracle/fake_providers.py` stands in for all providers and for Twilio's REST API, with the standard library alone. It
  hears which of a few lines was said by its tone, answers accordingly, and fails, stalls or disconnects when told to.
- `tools/oracle/bots_caller.py` is the caller, with audio in real time; `bots_run.py` has the scenarios.
- `tools/oracle/bots_upstream.py` has the same four bots written with upstream. `bots_check.py --record` runs those and keeps
  what happened in `testdata/bots`; `integration_tests.blood` compiles the bots here, runs them through the same, and compares.

Compared are the providers' requests with their bodies and order, the speech heard, the messages to an app, the frames each
processor pushed in order, and the context at the end. The 48 scenarios:

| | |
|---|---|
| all | a conversation of several turns, or an order in the flow, with a greeting, functions, and a goodbye by the bot |
| cascade, rtvi, realtime | an interruption while the bot speaks; two calls at once; a permanent provider error |
| cascade, rtvi | a passing provider error; a provider that disconnects and is connected again; a caller whose line drops |
| cascade | Cartesia lost in the middle of a sentence; Deepgram refusing the key; hanging up |
| realtime | OpenAI disconnecting for good, which neither bot survives: upstream's service does not connect again |
| flow | hanging up in the middle; sushi, with a price beyond 64 bits, a question and a change of mind; interruptions |
| cascade, rtvi, realtime | two functions at once and one after some words; the caller speaking while a provider is slow to answer |
| cascade, realtime | a function without an argument it needs, and one that does not exist; an interruption of the greeting |
| cascade | text that is hard to cut into sentences, and none at all; a transcript lost with its connection; malformed messages and one of 3 MB; OpenAI refusing the key; Twilio refusing to hang up |
| rtvi | ElevenLabs lost in the middle of a sentence; an app that types, sends malformed messages and disconnects the bot |
| realtime | an interruption while the model still writes; one of the goodbye |

All agree. `bots_compare.py` leaves out what depends on the moment and differs between two runs of one bot too: ids, times,
where an interruption cut a story off, ElevenLabs' keepalives, and the order of frames across processors. The
conversations go on in real time, so that a machine with too much to do plays others. `bots_run.py` measures how long it kept
the bot, the providers and the callers waiting. Only a scenario that differs when that was 300 ms and more is played again, at
most twice; `bots_check.py` tells of each on standard error, with the differences, and of their number at the end, also when
none was needed. One that differs on a machine that kept up fails at once. Of 96 first runs under a load of 20 one was late
and differed.

`instant_tests.blood` has the first bot in virtual time, with providers of its own: the caller speaks at any instant of a
greeting or of the goodbye, the line drops, or a provider is lost, at 50 to 70 instants each. The bot must hear and answer
what comes next, and end, with no processor left at work.

`tools/oracle/bots_soak.py <bot>` is for long runs: good and hostile callers, and strangers, at once, against providers that
spoil a share of what they say, fail, stall and disconnect. After each round it lets the bot rest and looks at its memory,
descriptors, threads and processor time. Not part of the tests. 42 minutes each,
debug builds, with 1% of the messages spoilt:

| | Calls | Memory at rest after rounds 1 to 6, MB | Descriptors at rest | Processor at rest |
|---|---|---|---|---|
| cascade | 603 | 12.9, 13.5, 14.1, 14.4, 13.9, 13.9 | 6, as before the first call | none |
| realtime | 620 | 11.2, 12.4, 11.6, 11.2, 12.1, 11.3 | 6, likewise | none |

After 3000 short calls to the first, eight at a time, memory was where it was after 300.

## Differences that remain

- The realtime bot's first `session.update` has the tools already. Upstream holds the `StartFrame` until the socket is open,
  so its context may come after the session, and the tools follow in a second update. The comparison allows either.
- The bot's goodbye and the end of the call come from the application here, after the function's result. Upstream's
  function handler pushes both itself, as a `ToolHandler` could with `take_frames`.
- Across processors, frames of the same moment can come in another order: `BotStartedSpeakingFrame` against the
  first word, an error against the end of the response. Upstream's processors are tasks; ours take turns.
- When the caller interrupts a model that is still writing, upstream's voice gets the unfinished sentence and in the same
  moment the order to drop it: the end of the response overtakes the interruption between its LLM and TTS tasks. Here the
  interruption comes first, and the sentence is not sent. Nobody hears a difference. `bots_run.py cascade slow-words` shows it.
- A client that makes no sense is closed with 1011. Upstream's web server drops the connection.
- Upstream's kitchen multiplies whatever the model gives as a count, also text. Ours fails the call if it is no number.

## Found and fixed here

- `pipecat.openai_realtime` ran a function call before the events that arrived with it, so that the call came
  before the user's words in the context.
- A `Pair` needs the stages between its halves to be separate from the transport, which is one stage around them. `Span` does
  without.
- Nothing ran more than one call at a time, or a `PipelineWorker` or `FlowRunner` on real sockets. `Switchboard` does.
- `AnthropicDialect` could not be made outside its namespace.
- A call that ended while its services were connecting left their connections open for good. `Switchboard.clear` drops them.
- A huge count of sushi rolls from the model stopped the program, and with it all calls.
- Functions ran without the arguments they need. They fail now, with the text of upstream's exception.
- With more clients than file descriptors the bots kept a processor busy until some left. They look again every second now, as
  asyncio does; `pipecat.sip` likewise.
- A `caller_name` that is no text was ignored, and messages over 1 MiB ended the call. Uvicorn's limit is 16 MiB.

## Measured

Three runs each of the release build and upstream (Python 3.12), alternating, on four shared cores with other work on them.
Averages of all answers; the providers are fakes on the same machine, and 600 ms of each latency is the silence that ends a turn.

| Cascade | Upstream | Here |
|---|---|---|
| From the end of the caller's words to the bot's voice, conversation | 1080 ms | 1053 ms |
| CPU time for its 17 s | 1.67 s | 0.26 s |
| Most memory | 132 MB | 7.3 MB |
| Latency, two calls at once | 1103 ms | 1048 ms |
| CPU time for their 16 s | 2.35 s | 0.35 s |
| Most memory | 134 MB | 8.0 MB |

One run each of the others, CPU and memory: rtvi 2.9 s and 164 MB against 0.17 s and 7.2 MB; realtime 0.8 s and 167 MB
against 0.16 s and 5.8 MB; flow 1.5 s and 132 MB against 0.26 s and 7.0 MB. Upstream's memory is mostly its imports. Start-up is
not in any of this.

## Not done

| What | Why |
|---|---|
| A call with real providers or a real phone | No keys and no calls to providers were allowed. Everything ran over plain sockets, so TLS to providers is only as tested as `pipecat.live` has it |
| The scenarios with Silero | The fakes speak in tones, which are no speech, so both bots go by loudness in them. `Detector` with Silero is tested with real speech, but not in a whole call |
| Smart-turn | `pipecat.onnx.SmartTurnV3` has it. It takes about 140 ms on the thread that all calls share |
| Audio in noise, real speech recognition | The fakes know the lines by their tone |
| The observers of `pipecat.observers` | They implement another trait than `PipelineWorker`'s observers do, and nothing converts between the two. The bots use a `Journal` and the `RTVIObserver` |
| Ending the calls on SIGTERM | The programs just end. Upstream's bot leaves that to its web server |
| A common `main` loop | Blood 0.0.27 refuses a generic loop over a `Switchboard`, so that each bot repeats 30 lines, and types are spelled out |
