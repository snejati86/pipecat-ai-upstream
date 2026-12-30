# pipecat.live

Runs a kernel `Pipeline` against real sockets and the real clock. Every other namespace stays free of I/O.

- `Runtime` performs `IoCommand`s, returns `IoEvent`s to the processor that asked, and runs processor timers.
- `Net` is the readiness loop underneath: HTTP(S) client, WebSocket client, WebSocket server.
- `Resolver` looks names up in other tasks; `Resolver.in_place()` blocks and suits literals and tests.
- `Session` is upstream's `SingleClientWebsocketServerTransport`; give it a `FrameCodec`.
- `Playout` is the part of upstream's `BaseOutputTransport` that chunks and paces audio and tracks bot speech.

## Tests

The tests start `python3 tools/oracle/live_peer.py` on 127.0.0.1. With `PIPECAT_ORACLE_PYTHON` set to a Python
that has `websockets`, the same assertions run against that library instead of the script's own WebSocket code.
Recorded behaviour, in `testdata/live/`:

| File | Recorded from | By |
|---|---|---|
| `ws_server.json` | `websockets` server | `tools/oracle/live_ws_server.py` |
| `http_client.json` | `aiohttp` client | `tools/oracle/live_http_client.py` |
| `playout.json` | upstream's WebSocket output transport | `tools/oracle/live_playout.py` |

`ca.pem`, `server.pem` and `server.key` are a throwaway authority and certificate for `localhost`, valid until 2046.

## Not ported

| What | Why |
|---|---|
| HTTP and SOCKS proxies (`HTTPS_PROXY`) | The kernel's requests name no proxy, and `http.WsClient` has no tunnel support |
| HTTP/2, response decompression, cookies | Neither is requested, so servers do not use them |
| TLS 1.2, client certificates | The available TLS backend, `tls.Unaudited`, speaks TLS 1.3 only and has not been audited |
| `wss` on the server side | Upstream serves plaintext too; put a TLS proxy in front |
| WebSocket compression | `http.WsClient` does not offer it, and our server declines it |
| Trying IPv4 and IPv6 addresses in parallel | Addresses are tried in turn, each with a share of the timeout |
| Output resampling, filters, mixers, volume, video and DTMF tones | They belong to a media transport port; audio at another rate is refused with an `ErrorFrame` |
| Several audio destinations | Same |
| FastAPI and client WebSocket transports | Only the server transport was in scope |
| Deprecated `WebsocketServer*` aliases | Deprecated upstream |

## Differences

- `localhost` listens on 127.0.0.1 only; upstream also listens on ::1.
- `session_timeout_secs` applies to every client. Upstream starts its monitor for the first client only.
- A client that stops reading is dropped by the keepalive ping or at `NetConfig.max_queued` unsent bytes;
  upstream times out a single write after 10 s.
- Bot speaking frames go upstream only, because the session sits at the end of the pipeline.
