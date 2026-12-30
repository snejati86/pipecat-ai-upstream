# Status of `pipecat.avatars`

Faces for bots, and the REST APIs around rooms and calls. Everything that travels over HTTP or a WebSocket is ported and
does its I/O through `pipecat.Ctx`. Pictures and voices of avatars travel over WebRTC, which this port does not have: they
stay behind the trait `MediaRoom`.

| Upstream | Here |
| --- | --- |
| `services/heygen/tts.py` | `heygen_tts`, `heygen_http_tts`: dialects of `pipecat.tts` |
| `services/heygen/{base_api,api_interactive_avatar,api_liveavatar}.py` | `HeyGenApi`, `HeyGenRequest` |
| `services/heygen/{client,video}.py`, `transports/heygen/` | `HeyGenClient`, `HeyGenVideo`, `HeyGenLink` |
| `services/tavus/video.py`, `transports/tavus/` | `TavusApi`, `TavusClient`, `TavusVideo`, `TavusLink` |
| `services/simli/video.py` and what it uses of the `simli-ai` package | `SimliVideo`, `SimliOptions` |
| `transports/lemonslice/` | `LemonSliceApi`, `LemonSliceClient`, `LemonSliceLink` |
| `transports/daily/utils.py` | `DailyRest` makes the requests, `read_*` read the answers |
| `runner/daily.py`, `runner/livekit.py` | `DailySetup`, `livekit_token`, `livekit_agent_token`, `livekit_session_tokens`, `configure_livekit`, `sign_hs256` |
| `transports/livekit/utils.py` | `LiveKitRest`, `read_deleted_livekit_room` |
| `transports/whatsapp/{api,client}.py` | `WhatsAppApi`, `WhatsAppClient`, `verify_whatsapp_webhook` |

A video service (`HeyGenVideo`, `TavusVideo`, `SimliVideo`) is a processor. A transport is
`AvatarTransport.new(link, params, media, body)`, with a pipeline's stage in the middle; `avatar_params` has the usual
parameters. The REST helpers do no I/O: send the `HttpRequest`, and give the answer to the function that reads it.

## Adding the media link

Implement `MediaRoom` for a room of LiveKit or Daily, and give it to a service or a link. `join`, `capture_audio` and
`capture_video` are what an avatar needs, and `write_audio` is for LemonSlice, whose avatar listens in the room. With
`NoRoom` everything but the media works, and joining fails with an error. `PlayedRoom` in `testkit_tests.blood` is a room
played by a test.

## Missing links

| Link | Needed by |
| --- | --- |
| LiveKit (WebRTC) | The picture and voice of HeyGen's and Simli's avatars |
| Daily (WebRTC, native SDK) | Tavus and LemonSlice altogether: Tavus takes even the bot's audio as Daily app messages |
| SmallWebRTC (`aiortc`) | The peer connection of a WhatsApp call. `WhatsAppClient` asks for its SDP answer with `WhatsAppStep.Offer` |
| Simli's own WebRTC connection | Nothing: the service goes to the LiveKit room, which the package takes when that connection fails |

## Not ported

| What | Why |
| --- | --- |
| `services/moonshine`, `services/moondream` | They run a model in the process (`moonshine_voice`, PyTorch). Neither speaks HTTP or a WebSocket |
| `transports/daily/transport.py`, `transports/livekit/transport.py`, `transports/smallwebrtc/` | Clients of native WebRTC SDKs |
| Command line of `runner/livekit.py` | `configure_livekit` takes what it would have parsed |
| Deprecated arguments: `is_trinity_avatar`, `audio_out_faster_than_realtime`, `InputParams` | Use what replaced them |
| Keeping one session for two transport objects | One `AvatarTransport` has both ends. The session ends when both have stopped |
| Logging | What matters is an `ErrorFrame`, an event, or an entry in `warnings` |

## Recorded behaviour

| File in `testdata/avatars/` | Recorded from |
| --- | --- |
| `requests.json` | The requests of every REST client above, as a local server got them |
| `tokens.json` | LiveKit tokens, equal byte for byte |
| `simli.json` | How the `simli-ai` package takes messages |
| `webhooks.json` | WhatsApp webhooks, well formed and not, and SDP answers |
| `heygen_tts.json` | 35 conversations with HeyGen's voices: wire, frames, metrics and errors, step by step |
| `readings.json` | Answers of HeyGen, LiveAvatar and Daily and webhooks of WhatsApp with something wrong in them, odd SDP and challenges |
| `playout.json` | 120 conversations with `HeyGenVideoService`, `TavusVideoService` and both transports: what the avatar is sent, and when |

`tools/oracle/avatars.py MODE` prints `requests`, `tokens`, `simli`, `webhooks` and `readings`,
`tools/oracle/avatars_playout.py` writes `playout.json`, and `tools/oracle/heygen_tts.py` writes `heygen_tts.json`. The tests that
replay the last are in `pipecat/tts/heygen_tests.blood`, beside the kit they share with the other voices.

`playout.json` has things happen at least a millisecond apart, and its transports are cancelled, not ended: how much of
the closing silence still goes out is a race upstream. The timing of audio to Simli, and LemonSlice's session, are not
compared with a recording, only with a reading of the code.

## Differences

- LemonSlice's session opens during setup. Upstream waits for the `StartFrame`.
- Simli's voice is mono. Upstream labels its stereo as one channel, so it plays at half speed.
- Simli's audio is resampled by `SincStreamAudioResampler`, not `libswresample`, so its samples differ slightly.
- `TavusClient` asks for a persona's name once, and flushes what the resampler holds at the end of a call.
- `elevenlabs_settings` of a LiveAvatar request goes out as an object. Upstream fails to encode it.
- A HeyGen session request given without a service goes to the API it is for. Upstream sends any to the Interactive
  Avatar's. One that does not match the service named is ignored with a warning, as upstream.
- A word without a delivery and one with an empty delivery look the same in a `TTSTextFrame`. `TavusVideo` and
  `TavusLink` take the emotion to neutral for either while expressive conversation is on.
- An interruption while Simli's session is not up gives an error and goes on downstream. Upstream raises, and the
  `InterruptionFrame` is lost.
- When a pipeline ends, `TavusLink` still sends the output's closing silence. Upstream has cancelled its sender by then.
- `WhatsAppClient` has fields to set in place of `update_whatsapp_token` and its kind. There is none for the phone number:
  make a new client.
- `verify_whatsapp_webhook` takes a challenge of up to 64 bits, in ASCII digits.
- Texts of validation errors are not pydantic's.
- `Accept: */*`, and the content type of a `POST` without a body, are left to the HTTP client. `aiohttp` adds both.
- A resampler starts over when the rate of the bot's audio changes.
