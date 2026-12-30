# Status of `pipecat.tts`

Ported: `services/tts_service.py` (`TTSService`, `WebsocketTTSService`, `InterruptibleTTSService`), `services/cartesia/tts.py`,
`services/elevenlabs/tts_base.py` and `tts.py`, `services/openai/tts.py` (HTTP and Realtime), `expressive/` as far as a
speech service needs it, `adapters/tts/` for these providers, and `utils/text/transforms/`.

`TtsService<B>` is the processor and `TtsCore` its shared state. `B` is a `TtsBackend`: `WsBackend<D>` for a provider on a
WebSocket, `HttpBackend<D>` for one with a request per text. A provider is only the dialect `D`.

| Service | Constructor |
| --- | --- |
| Cartesia | `cartesia_tts`, `cartesia_http_tts` |
| ElevenLabs | `elevenlabs_tts`, `elevenlabs_http_tts` |
| OpenAI | `openai_tts`, `openai_realtime_tts` |

More providers are in `pipecat.tts_streaming` and `pipecat.tts_more`.

All take `TtsOptions` after their own options: sentences or tokens, transforms, timeouts, silence and the rest. `settings`
is a JSON object with the names of upstream's `Settings`, and `TTSUpdateSettings` changes it with the same names.

## Adding a provider

Both providers below are complete, and tested in `example_tests.blood`.

On a WebSocket, implement `TtsWsDialect`:

```
struct AcmeSocket { api_key: str }

impl TtsWsDialect for AcmeSocket {
    fn label(d: AcmeSocket) -> str { "AcmeTTSService" }
    fn behavior(d: AcmeSocket) -> TtsBehavior { TtsBehavior { push_start_frame: true, push_stop_frames: true } }
    fn connect(mut d: AcmeSocket, core: TtsCore) -> pipecat.stt.WsEndpoint {
        pipecat.stt.WsEndpoint {
            url: "wss://acme.test/speak?voice=${core.settings.text("voice") ?? ""}&rate=${core.sample_rate}",
            headers: [pipecat.Header { name: "Authorization", value: "Bearer ${d.api_key}" }],
        }
    }
    fn speak(mut d: AcmeSocket, text: str, context_id: str, mut core: TtsCore, mut link: pipecat.stt.WsLink, mut ctx: pipecat.Ctx) {
        let message = pipecat.stt.json_object([("text", .Str(text.clone())), ("id", .Str(context_id.clone()))])
        if link.send_text(message.encode(), mut ctx) { core.report_usage(text, mut ctx) } else {
            core.append_error(context_id, "Unknown error occurred: not connected", .Unknown, mut ctx)
        }
    }
    fn on_message(mut d: AcmeSocket, text: str, mut core: TtsCore, mut link: pipecat.stt.WsLink, mut ctx: pipecat.Ctx) -> Option<str> {
        let m = std.json.Value.parse(text) catch { std.json.Bad { .. } => return .Some("not JSON") }
        let id = if m.get_view("id") is .Some(v) { v.as_str() ?? "" } else { "" }
        if m.get_view("audio") is .Some(v) && v.as_str() is .Some(audio) {
            let pcm = std.enc.base64_decode_vec(std.bytes.of_str(audio), .Standard) catch { std.Malformed { .. } => return .Some("not base64") }
            core.stop_ttfb(mut ctx)
            core.append_audio(id, move pcm, core.sample_rate, mut ctx)
        }
        if m.get_view("done").is_some() { core.finish_context(id, mut ctx) }
        .None
    }
    fn reconnects_on_interruption(d: AcmeSocket) -> bool { true }
    fn on_settings(mut d: AcmeSocket, changes: Vec<pipecat.stt.Change>, mut core: TtsCore, mut link: pipecat.stt.WsLink, mut ctx: pipecat.Ctx) {
        if pipecat.stt.changed(changes, "voice") { core.request_reconnect() }
    }
}

pub fn acme_tts(move api_key: str, move tts: TtsOptions = TtsOptions {}) -> TtsService<WsBackend<AcmeSocket>> {
    let settings = pipecat.stt.SttSettings.new([("model", .Null), ("voice", .Str("ann")), ("language", .Null)])
    tts_websocket(AcmeSocket { api_key: move api_key }, move tts, move settings, tts_link_options())
}
```

On HTTP, implement `TtsHttpDialect`. `PcmStream` turns chunks cut anywhere into whole samples:

```
struct AcmeHttp { api_key: str, pcm: PcmStream }

impl TtsHttpDialect for AcmeHttp {
    fn label(d: AcmeHttp) -> str { "AcmeHttpTTSService" }
    fn behavior(d: AcmeHttp) -> TtsBehavior { TtsBehavior { push_start_frame: true, push_stop_frames: true } }
    fn request(mut d: AcmeHttp, r: TtsRequest, core: TtsCore) -> Result<pipecat.HttpRequest, str> {
        d.pcm = PcmStream { sample_rate: .Some(core.sample_rate) }
        let body = pipecat.stt.json_object([("text", .Str(r.text.clone())), ("voice", core.settings.value("voice"))])
        .Ok(pipecat.HttpRequest {
            url: "https://acme.test/speak", body: std.bytes.of_str(body.encode()),
            headers: [pipecat.Header { name: "Authorization", value: "Bearer ${d.api_key}" }],
        })
    }
    fn describe_status(d: AcmeHttp, status: u64, body: str) -> str { "Acme error (status $status): $body" }
    fn on_chunk(mut d: AcmeHttp, move data: Vec<u8>, r: TtsRequest, mut core: TtsCore, mut ctx: pipecat.Ctx) {
        let audio = d.pcm.push(data)
        if audio.is_empty() { return }
        core.stop_ttfb(mut ctx)
        core.append_audio(r.context_id, move audio, core.sample_rate, mut ctx)
    }
    fn on_end(mut d: AcmeHttp, r: TtsRequest, mut core: TtsCore, mut ctx: pipecat.Ctx) {
        let audio = d.pcm.finish()
        if !audio.is_empty() { core.append_audio(r.context_id, move audio, core.sample_rate, mut ctx) }
    }
}
```

What upstream's providers do, and what does it here:

| Upstream | Here |
| --- | --- |
| Arguments of `super().__init__` | `behavior` |
| `run_tts` | `speak`, or `request` with `on_chunk` and `on_end` |
| `yield frame` | `core.append_audio`, `core.append_error`, `core.append` |
| `append_to_audio_context`, `remove_audio_context` | `core.append`, `core.end_context`; both with a `TTSStopped` in `core.finish_context` |
| `add_word_timestamps` | `core.add_words`, with `push_text_frames: false` |
| `flush_audio`, `on_turn_context_completed`, `on_audio_context_interrupted`, `on_audio_context_completed` | `flush`, `on_turn_completed`, `on_interrupted`, `on_completed` |
| `InterruptibleTTSService` | `reconnects_on_interruption` |
| `_disconnect` and `_connect` after a change of settings | `core.request_reconnect()` in `on_settings` |
| A keepalive task | `keepalive_interval`, `keep_alive` |
| `language_to_service_language` | `language`, with `pipecat.stt.resolve_language` |
| `expression_adapter_class`, `expression_settings` | `adapter`, `core.expression_settings` |
| `speakers`, `current_speaker` | `speakers`, `core.current_speaker(context_id)` |
| A provider with an OpenAI-compatible endpoint | `uses_openai_client` |
| A server that speaks first, or whose answer to the handshake matters | `greets` in the link's options, with `on_greeting` and `greeting` |
| Replacing a session before it expires | `renews` |
| Contexts that outlive their connection | `keeps_contexts` |
| Work of its own at a certain time | `deadline`, `on_timer` |
| What the service does once an interruption or a cancel is handled | `after_interruption`, `on_cancelled` |
| `aliases` of settings | `TtsBehavior.setting_aliases` |
| A wait the server asked for before the next connection | `link.pause_reconnect` |
| An HTTP error reported without reading its body | `reads_refusals` |
| `start_ttfb_metrics` in `run_tts`, for every request | `on_request` |
| An exception while an HTTP response is read | `take_failure` |
| `push_error` in `run_tts`, instead of yielding an `ErrorFrame` | `reports_failures_at_once` |
| `_disconnect` does more than `_disconnect_websocket` | `on_close`, with `on_lost` for a connection that ended on its own |

`TtsBehavior.skip_tags` keeps a provider's tags whole, as Cartesia keeps `<spell>`. To test a provider, add its scenarios
to `tools/oracle/tts.py` and its constructor to `differences` in `testkit_tests.blood`.

## Tests

`tools/oracle/tts.py` drives upstream's services with scripted sockets and responses. It records every message sent and
frame pushed after each step, and `oracle_tests.blood` compares all of it. The recordings hold the base class with mock
providers, each provider here, what each adapter offers, random delivery markup, and random series of input for the base class.

## Hooks for odd providers

| Hook | For |
| --- | --- |
| `TtsHttpDialect.before_request` | Usage that counts even if the request fails |
| `on_refused`, `on_failed` | Errors that are not simply queued in the context |
| `follow_up` | Long texts asked for in pieces |
| `opening`, `on_opened` | A request when the pipeline starts, which holds back `StartFrame` |
| `client` | The retries and errors of a provider's SDK |
| `TtsWsDialect.goodbye`, `goodbye_failed` | A last message before a close, and the loss of a connection before it could be sent |
| `read_delta` | Nested settings of an update, such as Fish's `prosody`, before it is applied |

## Not ported

| Part | Reason |
| --- | --- |
| Adapters of other providers | They come with their providers, in `pipecat.tts_streaming` and `pipecat.tts_more`. |
| Event handlers (`on_tts_request`, `on_connected` and the like) | The kernel has no event handlers. |
| Tracing | In `pipecat.tracing`, which observes this service from outside. |
| Logging, with its warnings about languages, pronunciations and markup that cannot be used | The core does no I/O. |
| Pronunciation dictionary locators of ElevenLabs | Deprecated upstream. Use `replace_text` of `pipecat.transforms`. |
| Instructions that teach the LLM delivery markup | They belong to the LLM side. |
| Deprecated API (`InputParams`, `set_model`, `set_voice`, constructor arguments that became settings) | Upstream is removing it. |

## Differences

- Text that is still incomplete when `EndFrame` arrives is dropped. Upstream opens a new connection for it once the
  pipeline has ended.
- An uninterruptible `TTSSpeak` frame that waits behind paused speech survives an interruption. In upstream the
  interruption can catch it before its context is marked, and cut it off.
- When a connection is closed on purpose, contexts that end with it are reported to `on_completed` after it is closed,
  so what a provider sends there is dropped. Upstream may get to send it first.
- A `TTSStopped` frame without words before it has no PTS, where upstream sets 0. The same goes for sounds reported with it.
- The words of an error about a malformed message, and of the OpenAI SDK's errors other than status 400, are not Python's.
- A field of a provider's message that is null or of the wrong type counts as absent. Upstream raises on many of these,
  which reconnects a WebSocket and is an error over HTTP.
- The body of a failed response that is not UTF-8 is shown with replacement characters. Upstream reports that it cannot
  decode it.
- `InputTextRaw` that is to be spoken waits its turn, and gives way to an interruption. In upstream it is a system frame:
  it is spoken at once, beside a request that is running, and an interruption waits for it.
- A frame that is pushed at once and one that plays from a context at the same moment may come in the other order.
- After three connections that failed at once, the last socket is closed. Upstream leaves it.
- A 2xx status other than 200 from OpenAI counts as success.
- ElevenLabs's connection is closed right after `close_socket` is sent. Upstream first waits up to two seconds for the
  server to close it.
- A context id is a version 4 UUID from the clock and the frame counter, or from `TtsOptions.id_seed`.
