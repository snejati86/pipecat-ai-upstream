# pipecat.transports

What sits between a pipeline and a peer. Everything here is pure; sockets are in `pipecat.live`.

- `WebsocketTransport` is a `Stage`: an input end, the processors between, and an output end over one connection.
  `WebsocketEnd` picks upstream's class: `Server` (`SingleClientWebsocketServerTransport`), `Accepted`
  (`FastAPIWebsocketTransport`), `Client` (`WebsocketClientTransport`) or `RtviClient` (`RTVIClientTransport`).
  What upstream reports by event handler comes from `take_events`.
- `InputTransport` and `OutputTransport` are upstream's `BaseInputTransport` and `BaseOutputTransport`. Another kind of
  connection implements `FrameWriter`. Pacing and bot speech come from `pipecat.live.Playout`, shared with `Session`.
- `VideoInSampler` samples incoming video for a model.
- `CallHandshake` tells which telephony provider is calling, and `plan_telephony` picks serializer and parameters
  (`parse_telephony_websocket` and `_create_telephony_transport` of the runner).

To answer a phone call, open a `pipecat.live.Reception`, take turns until it returns a `Visitor`, plan it, and give the
connection to `pipecat.live.Runtime.adopt`. `pipecat/live/transport_tests.blood` does this with a Python client.

`pipecat.sip` has the SIP transport.

## Recorded behaviour

| File in `testdata/transports/` | Recorded from |
|---|---|
| `telephony.json` | `parse_telephony_websocket`, for well-formed and malformed messages of each provider |
| `sampler.json` | `VideoInSampler` |
| `resize.json` | Pillow's resize, as the video output uses it |
| `capabilities.json` | What `RTVIClientTransport` makes of a bot's `bot-ready` |
| `output.json` | What `BaseOutputTransport` writes and pushes, and when, for 65 random scripts of audio, mixers, filters, volume, images, DTMF, timed frames, destinations, interruptions, and slow or refusing writers |

`tools/oracle/transports_output.py` writes the last, and `tools/oracle/transports.py telephony|sampler|resize|capabilities`
the others. The 216 scripts in `testdata/live/playout*.json`,
recorded from upstream's WebSocket output, are also played through `WebsocketTransport`.

## Not ported

| What | Why |
|---|---|
| Daily, LiveKit, WhatsApp, WebRTC, MoQ, Vonage, local audio, Tk, avatars, and their share of `create_transport` | Outside this area; most wrap native SDKs |
| SDP munging in `runner/utils.py` | Needs a WebRTC transport |
| `register_audio_destination`, `register_video_destination` | Only transports with tracks use them. Destinations are fixed by the parameters |
| `send_audio`, `send_image`, deprecated parameter and method names | Deprecated upstream; queue frames instead |
| `capture_participant_video`, `get_transport_client_id` | Only for transports with participants |
| Log messages | Nothing in the port logs. What matters is an event or an `ErrorFrame` |

## Differences

- A serializer is required. Upstream allows none, and then neither sends nor receives.
- Origins of an accepted client are checked by whoever listens (`Reception.open`), before the handshake.
- `ws_close_timeout` is `pipecat.live.NetConfig.peer_close_timeout_ns`.
- When a server ends, `ClientDisconnectedFrame` may come after the `EndFrame`.
- A client that cannot connect during setup is a permanent `ErrorFrame`; upstream raises.
- One `Runtime` serves one call, and one `Reception` admits one. A process that takes several calls moves each connection to
  a `Net` of its own (`Net.take_client`), as `pipecat.runner` does.
- With a mixer and a writer that sets no pace, or refuses, the mixer's audio is made once per chunk interval.
  Upstream's loop then runs as fast as it can.
- Only images with one byte per channel (`channels_of` in `resize.blood` lists the modes) are resized; others are dropped
  if their size differs from the output's.
- Images are resized by width first, then height. Recent versions of Pillow sometimes start with the height, which can
  differ by some levels in images of extreme contrast. Each axis is exact to the byte, and the recording is width first.
- Mixers and filters are stopped once, not again by `cleanup`.
- A system frame that arrives while the write of an earlier one is still going on is handled at once, also an
  interruption during an urgent DTMF tone. Upstream handles system frames one after the other.
- The bot's speech is timed by when its frames are due. Upstream looks at the clock once `BotSpeakingFrame` is written,
  so a writer that is slow with other frames than audio hears it a little less often.
- `write_timeout_secs` holds for each tone of a DTMF frame. Upstream's holds for all of them together.
- A DTMF frame with an empty `buttons` and a `button` plays the `button`. Upstream refuses to make one.
- With chunks of no length (`audio_out_10ms_chunks` of 0, or a rate below 100 Hz) a mixer is silent. Upstream never
  comes to rest.
- `NaN` and `Infinity` are not JSON here. A telephony message with one counts as empty.
- Where upstream's video task would die, of an image whose data do not fit its size or of a sprite without images, that
  image is left out and the next one is shown.
