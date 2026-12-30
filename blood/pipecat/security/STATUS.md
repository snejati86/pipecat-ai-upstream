# pipecat.security

`redaction.blood` ports `utils/security/redaction.py`; `log.blood` makes a line of a log of text from outside. Origins and the
addresses of files that clients name are checked in `pipecat.extensions`. The tests here are about the whole port: what a
hostile peer can do to it.

- `hostile_tests.blood` gives every serializer, telephony handshake and contact centre spoiled messages, and names odd sample
  rates and call IDs.
- `bot_tests.blood` does the same to a whole RTVI bot.
- `flood_tests.blood` has JSON keys that collide.
- Elsewhere: `pipecat/live/accept_tests.blood` and `tls_tests.blood`, `pipecat/sip/hostile_tests.blood`,
  `pipecat/runner/server_tests.blood`.

`testdata/security/make.sh` makes the certificates that `tls_tests.blood` uses.

## Stricter than upstream

- Audio that a peer's sample rate would stretch to more than a million samples, 64 times or more, is refused
  (`pipecat.audio.limit_stretch`). Upstream makes 10 MB of a message of 640 bytes that names 1 Hz.
- A call ID that came over a WebSocket is one segment of the path of a hang-up request, whatever it holds. Upstream puts it in
  as it is, and `../` leads to other resources of the account.
- The runner's log writes control characters as escapes, and masks credentials in all errors, not only in those of an
  `ErrorFrame`. So do the details of its answers with status 500.

## Known limits

- There is no proof that the TLS backend is sound: `tls.Unaudited` is what its name says.
- A peer that alternates between odd sample rates makes a filter be built for each message, as with upstream. Each can take
  a tenth of a second or more.
- As upstream documents too, a host that passes the check of `pipecat.extensions` can resolve to another address afterwards.
- `RedisLink` speaks no TLS.
- `std.Map` has no seed. Keys that a peer chooses are in an ordered map where messages are read, but not everywhere.
- The fragments of one Amazon Connect message have no limit of their own, as with upstream.
