# Status of `pipecat.stt_streaming`

Ported: `services/assemblyai/stt.py` (the streaming and the Sync service), `services/soniox/stt.py` with
`services/soniox/stream_reconnect.py`, `services/gladia/stt.py`, `services/speechmatics/stt.py` with the parts of the
`speechmatics-agent-stt` client it uses, `services/cartesia/stt.py`, `services/cartesia/turns/stt.py`, and
`services/elevenlabs/stt.py` (the realtime and the segmented service).

| Service | Make it with | Runs in |
| --- | --- | --- |
| AssemblyAI | `assemblyai_stt(AssemblyAIOptions)` | `SttStream` |
| AssemblyAI Sync | `assemblyai_sync_stt(AssemblyAISyncOptions)` | `SegmentedStt` |
| Cartesia | `cartesia_stt(CartesiaOptions)` | `SttStream` |
| Cartesia Ink-2 turns | `cartesia_turns_stt(CartesiaTurnsOptions)` | `SttStream` |
| ElevenLabs | `elevenlabs_stt(ElevenLabsOptions)` | `SegmentedStt` |
| ElevenLabs realtime | `elevenlabs_realtime_stt(ElevenLabsRealtimeOptions)` | `SttStream` |
| Gladia | `gladia_stt(GladiaOptions)` | `SttStream` |
| Soniox | `soniox_stt(SonioxOptions)` | `SttStream` |
| Speechmatics | `speechmatics_stt(SpeechmaticsOptions)` | itself, `SpeechmaticsStt` |

Settings are a JSON object with upstream's names. Speechmatics is a processor of its own, as its sessions begin after the
handshake and its retries and errors are not those of `WebsocketSTTService`.

`tools/oracle/stt_streaming.py` runs upstream against local servers and records every address, header, message and frame.
`oracle_tests.blood` plays the same steps. The cases in `stt_streaming_odd.py` are malformed messages, unusual settings and
addresses, metrics and failing connections. `hostile_tests.blood` sends every service random messages, frames and drops,
and checks that the pipeline still ends.

## Not ported

| Part | Reason |
| --- | --- |
| Event handlers (`on_connected`, `on_speech_started`, `on_speakers_result` and the like) | The kernel has no event handlers. `SpeechmaticsStt.speakers_result` holds the last one. |
| Tracing and logging, with the warnings about settings that do nothing | There is no tracing, and the core does no I/O. |
| Deprecated arguments (`params`, `connection_params`, `live_options` and the like) | Upstream is removing them. |
| Reading keys and addresses from environment variables | Processors do no I/O. Pass them in the options. |
| Masking credentials in errors (`redact_secrets`) | It belongs in the kernel's `push_error`. No message here holds a key of ours, but one can quote what a server says. |

## Differences

- Soniox follows the bot's words through a `SonioxBotSpeechTap` between the TTS service and the output transport, where
  upstream's service adds an observer to the pipeline. A processor here sees only its own frames.
- A Soniox connection given up while resuming stays open until its server closes it or the stream is over. `IoCommand` can
  only close one in order, which would end the stream at Soniox, where upstream aborts it.
- `language_hints` go to Soniox in the order given. Upstream sends them in the order of a Python set.
- A Gladia session that cannot be opened is reported with the category of its HTTP status, where upstream gives none.
- Upstream's Soniox observer also takes untimed bot words as spoken when the transport releases them without audio. The tap
  does not see that.
- A Cartesia error whose `message` is not a string is reported as an unknown error. Upstream fails to report it.
- Audio that comes while ElevenLabs realtime reconnects for new settings is sent afterwards. Upstream drops it.
- A message that is not JSON, or that AssemblyAI's models reject, is reported in other words than Python's exceptions. The
  recordings show both as `invalid message`.
- The text of a connection error that is not an HTTP status is the driver's.
- The Cartesia Turns watchdog acts when silence is due, where upstream looks every 0.1 seconds.
