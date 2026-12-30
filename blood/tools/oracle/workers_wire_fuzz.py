#!/usr/bin/env python3
"""Records what upstream's JSONMessageSerializer writes for random payloads, and what it reads from odd ones.

Usage: python tools/oracle/workers_wire_fuzz.py [seed] [count] > testdata/workers/wire_fuzz.jsonl
(a Python with upstream pipecat installed). Each line is `[input, output]`: `output` is what upstream writes after
reading `input`, or null when it refuses it. `pipecat/workers/serializer_tests.blood` must answer the same.
"""

import json
import random
import struct
import sys

from loguru import logger

logger.remove()

import pipecat.bus.messages as M
import pipecat.bus.ui.messages as U
import pipecat.frames.frames as F
from pipecat.bus.serializers.json import JSONMessageSerializer
from pipecat.pipeline.job_context import JobStatus
from pipecat.processors.frame_processor import FrameDirection

serializer = JSONMessageSerializer()
CHARS = 'ab "\\/\b\f\n\r\t\x00\x1f\x7f\x80\u00e9\u2028\u2029\ufeff\uffff\U0001f600\U0010ffff'


def text(rng):
    return "".join(rng.choice(CHARS) for _ in range(rng.randint(0, 6)))


def number(rng):
    kind = rng.randrange(6)
    if kind == 0:
        return rng.randint(-(2**70), 2**70)
    if kind == 1:
        return rng.choice([0, -1, 2**63, 2**64 - 1, 2**64, -(2**63), 2**53 + 1])
    if kind == 2:
        return rng.choice([0.0, -0.0, 1e16, 1e15, 1e-5, 1e-4, 1e22, 5e-324, 1.7976931348623157e308, 100000.0])
    if kind == 3:
        x = struct.unpack("d", rng.randbytes(8))[0]
        return x if x == x and abs(x) != float("inf") else 0.5
    return round(rng.uniform(-1000, 1000), rng.randint(0, 6))


def value(rng, depth=0):
    kind = rng.randrange(6 if depth < 4 else 4)
    if kind == 0:
        return text(rng)
    if kind in (1, 2):
        return number(rng)
    if kind == 3:
        return rng.choice([None, True, False])
    if kind == 4:
        return [value(rng, depth + 1) for _ in range(rng.randint(0, 4))]
    return {text(rng): value(rng, depth + 1) for _ in range(rng.randint(0, 4))}


def message(rng):
    who = {"source": text(rng), "target": rng.choice([None, "", text(rng)])}
    v, job = value(rng), text(rng)
    kind = rng.randrange(8)
    if kind == 0:
        return M.BusJobRequestMessage(**who, job_id=job, job_name=rng.choice([None, text(rng)]), payload=v)
    if kind == 1:
        return M.BusJobResponseUrgentMessage(**who, job_id=job, status=rng.choice(list(JobStatus)), response=v)
    if kind == 2:
        return M.BusJobStreamDataMessage(**who, job_id=job, data=v)
    if kind == 3:
        return U.BusUIEventMessage(**who, event_name=text(rng), payload=v)
    if kind == 4:
        return M.BusActivateWorkerMessage(**who, args=v)
    if kind == 5:
        frame = F.LLMTextFrame(text(rng))
        frame.pts = rng.choice([None, 0, 2**63])
        frame.metadata = {text(rng): v}
    elif kind == 6:
        frame = F.OutputTransportMessageFrame(message=v)
    else:
        frame = F.TTSAudioRawFrame(audio=rng.randbytes(rng.randint(0, 7)), sample_rate=8000, num_channels=1)
    frame.id = rng.randrange(1000)
    frame.name = f"{type(frame).__name__}#{frame.id}"
    return M.BusFrameMessage(**who, frame=frame, direction=rng.choice(list(FrameDirection)), bridge=text(rng))


def reread(data):
    try:
        m = serializer.deserialize(data.encode())
        return serializer.serialize(m).decode() if isinstance(m, M.BusMessage) else None
    except Exception:
        return None


ID = '"id":7,"name":"n","source":"a","target":null'
ODD = [
    # A payload in JSON that upstream does not write but reads.
    '{"__type__":"pipecat.bus.messages.BusJobUpdateMessage","__data__":{%s,"job_id":"j","update":%s}}' % (ID, update)
    for update in [
        ' [ 1 , 2 ] ', '"\\u00e9\\/\\ud83d\\ude00"', "[]", "{}",
        "[01]", "[1.]", "[.5]", "[+1]", "'x'", "[1,]", '{"a":1,}', '"\\x"', '"\n"', "tru", "",
    ]
] + [
    "", " ", "{", "[]", "null", "0", '"x"', "{}", '{"__type__":"a.b"}', '{"__data__":{}}',
    '{"__type__":"","__data__":{}}', '{"__type__":".","__data__":{}}', '{"__type__":"bytes","__data__":"AA=="}',
    '{"__type__":"pipecat.bus.messages.BusDataMessage","__data__":{%s}} x' % ID,
    '{"__type__":"pipecat.bus.messages.Nope","__data__":{%s}}' % ID,
    '{"__type__":"pipecat.bus.messages.BusEndMessage","__data__":{%s}}' % ID,
    '{"__type__":"pipecat.bus.messages.BusEndMessage","__data__":{%s,"reason":"caf\u00e9 \U0001f600"}}' % ID,
    '{"__type__":"pipecat.bus.messages.BusJobResponseMessage","__data__":{%s,"job_id":"j","status":{'
    '"__type__":"pipecat.pipeline.job_context.JobStatus","__data__":"NOPE"},"response":null}}' % ID,
    # Fields that are missing, unknown or there twice.
    '{"__type__":"pipecat.bus.messages.BusEndMessage","__data__":{%s,"source":"z","reason":"x","reason":"y"}}' % ID,
    *[
        '{"__type__":"pipecat.bus.%s","__data__":{%s}}' % (name, ID)
        for name in [
            "messages.BusActivateWorkerMessage", "ui.messages.BusUIEventMessage", "ui.messages.BusUIJobCompletedMessage",
        ]
    ],
    '{"__type__":"pipecat.bus.messages.BusDataMessage","__data__":{%s,"nobody":1}}' % ID,
]


def main():
    seed = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    count = int(sys.argv[2]) if len(sys.argv) > 2 else 400
    rng = random.Random(seed)
    lines = [serializer.serialize(message(rng)).decode() for _ in range(count)] + ODD
    for line in lines:
        print(json.dumps([line, reread(line)]))


main()
