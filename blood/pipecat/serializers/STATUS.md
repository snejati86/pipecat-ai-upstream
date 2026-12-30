# Telephony serializers

Ported: `base_serializer.py`, `twilio.py`, `telnyx.py`, `plivo.py`, `vonage.py`, `exotel.py`, `jambonz.py`.

## Shaped differently from upstream

- `FrameSerializer.serialize_all` and `deserialize_all` have upstream's list shape. `serialize` and `deserialize`
  return an `Option`: none of these seven ever gives more than one item, and the lists default to it.
- A hang-up is returned by `take_request`. `pipecat.live.Session` performs it and reports `SessionEvent.Answered`;
  `hangup_result` reads the answer.
- What upstream raises, `take_error` returns. Upstream's receive loop ends the call on an exception, and so does `Session`.

## Not ported

- Warnings and debug logs. Processors here are pure, and no value depends on them.
- Deprecated parameters: `twilio_sample_rate` and its siblings, `sample_rate`, `resampler_clear_after_secs`, and the
  wrapper that turns a subclass's single result into a list. Upstream removes them in 2.0.0.
- The resampler's `flush`. No serializer calls it.

## Known differences

- A call ID in the request that hangs up is percent-encoded, so that it stays one segment of the path.
- The resampler reproduces the `generic` kernel of pipecat-resampler 0.4.0 exactly. Its SIMD kernels, which upstream
  uses on most CPUs, differ from that by 1 in the last bit of about 1 sample in 2000.
- JSON containing `NaN` or `Infinity`, or more than 256 nested containers, is ignored as malformed; Python accepts it.
  An integer of more than 4300 digits is accepted; Python raises.
- A jambonz `sampleRate` above 2^64 reads as 2^64 - 1. Either way the first audio fails, as upstream.
- `call_sid` and `trace_id` are `.None` when jambonz sends a value that is not a string. `call_meta` still has it.
