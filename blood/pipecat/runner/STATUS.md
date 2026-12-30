# pipecat.runner

The development runner: a server that starts a bot for each caller. Ports `pipecat/runner/`.

A program implements `Bot` and calls `run_bot(args, more_options)`:

```blood
layer MyBot: pipecat.runner.Bot needs { pipecat.runner.World } {
    fn transports() -> Vec<pipecat.runner.Transport> { [] }
    fn run(move session: pipecat.runner.Session) fails { pipecat.runner.RunnerError } {
        let talk = session.open(pipecat.runner.voice_params())?
        let _ = talk.run(pipecat.runner.TalkOptions {}, pipecat.Node.new(MyProcessor {}))?
    }
}
```

Around `provide { pipecat.runner.Live, MyBot }`. `pipecat init` (`pipecat.cli`) writes a whole one.

| File | What |
|---|---|
| `options`, `settings`, `dotenv` | Command line, its checks, `.env` |
| `routes`, `web` | The HTTP side as a function from request to answer: `/start`, `/status`, `/files`, webhooks, sessions, tokens, origins, CORS |
| `server` | Sockets, one thread per session, `run_bot`, `serve_on`, `run_direct` |
| `session` | `Session`, `Talk.run`: RTVI, the transport, recording and `PipelineWorker` around the bot's processors |
| `conversation`, `minutes` | `voice_aggregators`, `PauseAnalyzer`, `Talk.required` and `setting`; transcript lines and WAV files |
| `daily`, `rooms`, `sip`, `ice`, `moq` | Rooms, tokens and SIP accounts by REST; LiveKit tokens; ICE servers and MoQ settings |

## Tests

`oracle_tests` replays `testdata/runner/`, which `tools/oracle/runner.py` recorded from upstream: command lines, requests with
their answers, and single functions. `server_tests` runs the server on real sockets with the client
`tools/oracle/runner_client.py` (`PIPECAT_ORACLE_PYTHON`, or `python3`). No test talked to Daily, LiveKit or a phone company.

## Not ported

| What | Why |
|---|---|
| WebRTC: `/api/offer`, WhatsApp, the prebuilt page at `/`, SDP changes for ESP32, the session proxy | There is no WebRTC transport |
| Sessions on Daily, LiveKit, SIP, Vonage and MoQ | The runner makes the room, token or account; the bot has to bring the transport (`Bot.transports`, `Session.meeting`) |
| Vonage at `/start` | As above. `vonage.py`'s configuration is read |
| Waiting for a transferred SIP call | Needs the SIP transport |
| The `eval` transport | The eval harness is not ported |
| Loading `bot.py` by name | A Blood bot is linked in |

## Different from upstream

- Without `--proxy`, the XML for phone companies names the host of the request. Upstream's says `wss://None/ws`.
- A transport in `/start` that is no string is answered with 400, a file without a name with 422, and a folder as a download
  with 404. Upstream fails with 500.
- Downloads work with all transports, and have no `ETag` or `Last-Modified`.
- What is wrong with a JSON body is not said in Python's words.
- `/start` for MoQ does not wait until the bot is there.
- At most 64 connections and sessions at a time, one thread each. Ports have to be from 0 to 65535.
- A session's host names are looked up in its own thread, so audio pauses for as long as that takes.
- The user's turn ends after a pause of 0.6 seconds. Upstream's default asks its smart turn model, which is not ported.
- The log has a "Listening" line instead of the page to open.
