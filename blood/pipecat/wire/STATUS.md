# pipecat.wire

Ports of upstream `serializers/protobuf.py`, `genesys.py`, `amazon_connect.py` and `rtvi_client.py`
as `ProtobufCodec`, `GenesysCodec`, `ConnectCodec` and `RtviClientCodec`. Each has `setup`,
`serialize`, `deserialize` and `take_error`.

`tools/oracle/wire.py` and `tools/oracle/wire_edges.py` record upstream's behaviour in
`testdata/wire/cases.jsonl` and `edges.jsonl`, and `oracle_tests.blood` replays both, comparing every
message, frame, event, error and the final state. The second script was written apart from the port, for
input the first leaves out. Give either a second argument to multiply the random cases; the edge script
takes a seed as its third.

## Different from upstream

- Event handlers are values from `take_events`, in order. What upstream raises comes from `take_error`.
- `ConnectCodec` turns one frame into several messages, so `serialize` gives the first and
  `next_message` the rest (`deserialize` and `next_frame` likewise). `serialize_all` and
  `deserialize_all` have upstream's list shape.
- `take_raw_reply(frames)` is `raw_reply(frame)`.
- `ConnectCodec` reads no clock: call `set_time` before each call.
- IDs come from the 64-bit seed given to `new`, which must be drawn from a random source.
- Withdrawn eager turns are told apart by frame ID. The kernel numbers frames when they are pushed,
  upstream when they are made.
- The resampler matches upstream's `generic` kernel exactly. Upstream picks a SIMD kernel by default,
  which rounds the last bit of a few samples differently.
- `ProtobufCodec` drops the frame name of a received message; kernel frames have no name field. The name
  it sends is the kernel's, class and frame ID (`TextFrame#12`), where upstream numbers each class apart.
  The oracle gives upstream's frames the kernel's names.
- An input rate in `INIT_SESSION` that is not a whole number is answered `INVALID_PARAMS`. Upstream
  accepts it and fails on the audio that follows. An output rate written `8000.0` is refused, unless
  `preferred_output_rate` replaces it.
- A lone UTF-16 surrogate in a JSON text becomes U+FFFD, as a `str` holds only valid UTF-8.
- JSON nested more than 256 deep is malformed. Python's limit is its recursion limit.
- A Genesys position spelled with digits other than ASCII's reads as 0.
- Where upstream puts Python's `repr` of a list or object in a text (an unknown method, the text of an
  `on_text` event), characters past ASCII that Python escapes as unprintable are left as they are.
- Base64 follows Python 3.12: strict decoding accepts padding after a whole group, which recent 3.13 releases refuse.
- `history_to_messages` takes items and texts of the wrong type as empty. Upstream raises.

The oracle leaves out random inputs that hit the surrogate and input rate differences and prints how many.

## Not ported

- JSON in UTF-16 or UTF-32, which Python detects in bytes. No peer sends it.
- The `NaN` and `Infinity` literals Python's JSON accepts; such a message is malformed.
- Deprecated names: the Genesys parameters `genesys_sample_rate` and `sample_rate`,
  `create_resumed_response` and `on_pause`.
- Log messages.

## Duplicated

`audio.blood` holds G.711 mu-law and the stream resampler because this area could not depend on
others. `pipecat.audio` and `pipecat.serializers` have their own; keep one when the areas are joined.
