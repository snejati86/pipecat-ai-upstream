# pipecat.sip

Telephone calls over SIP. Upstream drives the C library baresip through `baresip-python`; here the whole endpoint is
Blood, and pure: messages and packets in, messages and packets out, with the time given from outside.

| File | Holds |
|---|---|
| `message`, `digest`, `sdp`, `srtp`, `rtp` | SIP messages, digest authentication, SDP offer and answer, SDES and SRTP, RTP, RTCP, reordering and RFC 4733 digits |
| `config` | `SipConfig`, the settings of `SIPConnection`, and their checks |
| `media` | One call's audio: codecs, playout, sending every 20 ms, hold, bridging |
| `stack` | `SipStack`: registration, transactions, calls, transfers, events. Upstream's `SIPConnection` and the runtime it shares; a line is a connection |
| `phone` | What `SIPTransport` does with its lines: dial-in and dial-out, REFER, attended and call transfers |
| `transport` | `SipTransport`, a pipeline stage with the application's processors between its two ends |
| `driver` | `SipSockets`, which performs a stack's commands on real sockets, and `SipRuntime`, which runs a pipeline with them |
| `runner` | `configure`, `sip_runner_arguments` and `cleanup` of `runner/sip.py` |

A bot: `SipTransport.new(config, entropy, ..)` in a `pipecat.Pipeline`, that in a `pipecat.live.Runtime`, that in a
`SipRuntime`. Then `start`, `turn` until the pipeline is through, and `finish`, which waits for calls the bot has connected
(`wait_for_call_transfers`). `finish` returns after its limit; on a signal, call `sip_shut_down` and `finish` again. What
upstream reports to event handlers comes from `SipTransport.take_events`.

`entropy` must be 32 bytes from `std.sys.Random`: SRTP keys and tags are made from it.

## Tests

- `stack_tests` and `transport_tests` connect two endpoints in virtual time, with lost and repeated messages, and port the
  behavioural tests of `test_sip_transport.py`.
- `oracle_tests` replays `testdata/sip/rules.json`, which `tools/oracle/sip.py` records from upstream: settings, headers,
  transfer targets, failure reasons, call quality, the ring tone, and the runner's account and arguments.
- `edge_tests` replays `testdata/sip/edges.json` from `tools/oracle/sip_edges.py`: the same rules with characters of several
  bytes, limits and near misses, and request bodies whose account is not made of texts.
- `hostile_tests` is about far ends that behave unlike ours: broken messages and packets (also at random), registrars and
  clocks with extreme values, lost ACKs, offers in the 200, a call that loses its encryption, a caller that vanishes.
- `srtp_tests` uses the vectors of RFC 3711; `message_tests`, `rtp_tests` and `sdp_tests` hold texts and packets of the same kind.
- `live_tests` makes calls on 127.0.0.1 with `tools/oracle/sip_peer.py`. By default the other end is a small endpoint of
  that script, for which a call is PCMU over UDP without encryption. With `PIPECAT_SIP_PYTHON` naming a Python that has upstream
  and `baresip-python`, it is upstream's `SIPConnection`, and the same tests also cover SRTP, PCMA, L16 at 16 kHz and TCP:
  audio both ways (checked by its frequency), digits both ways, hold, headers, refusals and who hung up. This passes
  with `baresip-python` 0.8.4. Registration runs against a registrar in that script, over UDP, TCP and TLS, with MD5 and SHA-256.

## Not ported

| What | Why |
|---|---|
| Opus, G.722, AMR | No codec for them in Blood. PCMU, PCMA and L16 are here, so `SIP_AUDIO_CODECS=opus/48000/2` is refused |
| Video: H.264 and VP8, `set_video_direction`, key frame requests, video parameters | No video codec. A video line in an offer is declined |
| `medianat=ice` and `medianat=turn`, DTLS-SRTP | Upstream has them from baresip. `medianat=stun`, plain RTP and SDES are here; other `extra_params` than `medianat`, `stunserver` and `outbound` are refused |
| NAPTR and SRV lookups, IPv6 | The standard library's resolver gives addresses only. Name the port in the domain where it is not the usual one |
| Accepting TLS connections | Needs a server certificate, which upstream has no setting for either. Calls come in over the connection of the registration. With `transport: .Tls` nothing is listened on; upstream still takes UDP and TCP at `sip_port` then |
| `extra_config`, `native_log_level`, `sip_trace`, `SIP_CA_FILE` | They set baresip up. The first is refused; for the last, see `SipSockets.set_roots` |
| Several accounts in one endpoint, and one registration shared by several pipelines | A `SipStack` has one account, and belongs to one pipeline. Upstream shares one runtime in the process. Each account can have its own `SipRuntime` |
| Bridging calls of different accounts | Follows from that |
| `Replaces` in a call that comes in | baresip's answer to it is outside what upstream uses |
| `audio_warning` | It reports trouble in baresip's audio threads, which are not here |
| `SIPCallTransferFrame` | The kernel's frames do not have it. `call_transfer_frame` makes a message frame that takes its place in the queue |
| The part of `runner/run.py` that starts a bot, and `call_data`, `cli_args`, `file_storage` of the arguments | The runner makes the account and its arguments; nothing connects a call to a session there yet. See `pipecat/runner/STATUS.md` |
| `DailyRESTHelper`'s other calls for SIP clients (get, list, rotate) | Nothing in the SIP transport uses them |

## Different

- Someone who connects over TCP has 32 s for a first message and may then be silent for 15 minutes, as with libre. When a
  connection cannot be accepted, the port is not watched for a second, or 200 ms if descriptors are not what is wanting.
- `transfer` and `attended_transfer` return once the request is sent. The outcome is an event: the call closes as
  `transferred`, or `TransferFailed` arrives. Upstream's coroutine waits for it.
- A digit sent takes the place of 100 ms of audio, as RFC 4733 permits.
- `displayName` of an incoming call is not in `CallData`: upstream always gives `None`.
- An automatic attended transfer whose caller hangs up first drops the target at once and says `TransferFailed`; upstream lets
  the target ring until it answers. A far end that does not know `Replaces` is found out before the two calls are put on hold.
- The jitter buffer holds audio for a minute at most, and a registration is renewed at least once a day, whatever is asked for.
- Audio reaches the pipeline when a packet is played out, not when a 10 ms poll finds it.
- Resampling is `pipecat.audio`'s, not soxr's `QQ`, so samples differ slightly.
- Media goes to an address in the session description; a host name there is not looked up.
- `net_interface` is an address, not the name of an interface. Without it, the local address on a host with several networks
  is the one most like the peer's, as the standard library does not tell the route.
- AES for SRTP uses tables, so its timing may tell something about the key to someone who shares the processor's cache.
- `SipRuntime` waits at most 5 ms at a time, because the pipeline's connections and the SIP sockets are in separate polls.
- Requests over UDP are sent whole. RFC 3261 wants TCP for those near the size of a packet; choose `transport` for them.

Seen in upstream while testing: `SIPConnection.dial` misses the answer to a call that is answered within a few
milliseconds, and never reports it as established.
