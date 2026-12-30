# pipecat.live

Runs a kernel `Pipeline` against real sockets and the real clock. Every other namespace stays free of I/O.

- `Runtime` performs `IoCommand`s, returns `IoEvent`s to the processor that asked, and runs processor timers.
- `Net` is the readiness loop underneath: HTTP(S) client, WebSocket client, WebSocket server.
- `Resolver` looks names up in other tasks; `Resolver.in_place()` blocks and suits literals and tests.
- `Session` is upstream's `SingleClientWebsocketServerTransport`; give it any `pipecat.serializers.FrameSerializer`. It
  sets the serializer's clock, performs the requests it asks for, and ends the call when reading a message fails.
- `Reception` listens, learns from a client's first messages which telephony provider is calling, and hands the
  connection over to `Runtime.adopt`. `Runtime.finish` runs a call to its end. With `direct` its clients are apps, which say
  nothing first.
- `Switchboard` runs any number of calls at once from one `Reception`: each a `LiveCall` around a `PipelineWorker` or
  `FlowRunner` (`Driven`). `pipecat.bots` shows how. `Switchboard.clear` forgets ended calls and drops the
  connections they left open.
- `Runtime` also serves `pipecat.transports.WebsocketTransport`, the full port of upstream's WebSocket transports. Its
  requests name two addresses of ours: `WsConnect` to `listen://host:port` opens a server that reports each client to the
  node that asked, and `accepted://client` takes over a client that is connected already.
- `WsConnect` to `h2://host/path` opens one HTTP/2 POST whose body and answer both stream (`duplex.blood`). AWS's
  bidirectional services use it. `duplex_tests.blood` runs it in cleartext; over TLS it was tried by hand against
  Node's `http2` server.
- `WorkerRuntime.adopt` does what `Runtime` does for a `pipecat.flow_control.PipelineWorker`.
- `Net.take_client` moves an accepted WebSocket to a `Net` of its own, such as for another thread. `Reception.over` goes on
  from there.
- `Runtime.request` performs an HTTP request of the driver's own.
- `Playout` is the part of upstream's `BaseOutputTransport` that chunks and paces audio and tracks bot speech.

## Tests

The tests start `python3 tools/oracle/live_peer.py` on 127.0.0.1. With `PIPECAT_ORACLE_PYTHON` set to a Python
that has `websockets`, the same assertions run against that library instead of the script's own WebSocket code.
Recorded behaviour, in `testdata/live/`:

| File | Recorded from | By |
|---|---|---|
| `ws_server.json` | `websockets` server | `tools/oracle/live_ws_server.py` |
| `ws_fuzz.json` | the same, given odd handshakes, hostile frames and 250 random frame sequences | `tools/oracle/live_ws_fuzz.py` |
| `http_client.json` | `aiohttp` client | `tools/oracle/live_http_client.py` |
| `playout.json` | upstream's WebSocket output transport | `tools/oracle/live_playout.py` |
| `playout_fuzz.json` | the same, given 200 random scripts | `tools/oracle/live_playout.py fuzz` |

`ca.pem`, `server.pem` and `server.key` are a throwaway authority and certificate for `localhost`, valid until 2046.

## Not ported

| What | Why |
|---|---|
| HTTP and SOCKS proxies (`HTTPS_PROXY`) | The kernel's requests name no proxy, and `http.WsClient` has no tunnel support |
| HTTP/2 for ordinary requests, response decompression, cookies | Neither is requested, so servers do not use them |
| TLS 1.2, client certificates | The available TLS backend, `tls.Unaudited`, speaks TLS 1.3 only and has not been audited |
| `wss` on the server side | Upstream serves plaintext too; put a TLS proxy in front |
| WebSocket compression | `http.WsClient` does not offer it, and our server declines it |
| Trying IPv4 and IPv6 addresses in parallel | Addresses are tried in turn, each with a share of the timeout |
| `Session`: output resampling, filters, mixers, volume, video, DTMF tones, several destinations, and `BaseInputTransport` | They are in `pipecat.transports`. `Session` stays the small server for plain audio |
| Deprecated `WebsocketServer*` aliases | Deprecated upstream |

## Differences

- Audio is on by default in both directions, and there is no switch for input. Upstream's `audio_in_enabled` and
  `audio_out_enabled` default to off.
- A client's `InputTransportMessageFrame` enters the top of the pipeline only. Upstream also pushes a sibling
  upstream from the input transport, where nothing but the pipeline's edge is left.
- An ended session waits for its clients, for connections already closing, and for processors that say they have
  work left (`draining`). It does not wait for connections a processor merely left open.
- `NetConfig.ws_max_message` is 16 MiB, for connections whose `WsConnect.max_message` does not say otherwise.
- The HTTP client ignores bytes after a complete body and accepts a `Content-Length` given twice with one value,
  which aiohttp refuses; it wants CRLF line ends in a response head, which aiohttp does not.
- A malformed chunk right behind a response head fails the request after `HttpHead`; aiohttp may fail before.
- A refused handshake has upstream's status, but a parser's own complaint about a bad value is not repeated.
- A malformed `Sec-WebSocket-Extensions` or `Sec-WebSocket-Protocol` header is ignored, not refused.
- IPv6 has never been run: the machines used had no IPv6.
- `localhost` listens on 127.0.0.1 only; upstream also listens on ::1.
- Without a file descriptor left for one more client, a server looks again after a second, as asyncio does, and serves those it
  has meanwhile. After another fault in accepting it looks again after 200 ms; asyncio does at once.
- `session_timeout_secs` applies to every client. Upstream starts its monitor for the first client only.
- A client that stops reading is dropped by the keepalive ping or at `NetConfig.max_queued` unsent bytes;
  upstream times out a single write after 10 s. A server that stops reading is dropped as upstream does: when
  more than 32 KiB have waited for 5 s.
- Bot speaking frames go upstream only, because the session sits at the end of the pipeline.
