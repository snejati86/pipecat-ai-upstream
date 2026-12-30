"""Synthetic voices for the bots' end-to-end tests, made and recognized with the standard library alone.

A line of the caller's or the bot's is a buzz like a voice's, with syllables, plus a tone whose frequency says which
line it is. Fake providers and the fake caller recognize lines by that tone, after whatever codecs and resamplers the
audio has been through. So what was said is read from the sound, not from a side channel.
"""
import array, functools, math, zlib

LOW, STEP, SLOTS = 1000, 50, 40
# What a caller can say, by slot.
LINES = [
    "What is the weather in Lisbon?",
    "Tell me a long story.",
    "Wait, stop.",
    "Thank you.",
    "Goodbye.",
    "What did I just ask you?",
    "Cause a small problem.",
    "Cause a big problem.",
    "I would like a pizza.",
    "A large pepperoni, please.",
    "Yes, that is right.",
    "Hello?",
    "Read me the small print.",
    "What is the weather on Mars?",
    "Do something odd.",
    "Compare two cities.",
    "Look it up while you talk.",
    "Say nothing.",
    "Sushi for me, please.",
    "Far too many rolls.",
    "No, change it.",
    "How long does it take?",
]


def slot_of(text):
    """The slot of a line of the bot's. Two lines can share one."""
    return zlib.crc32(text.strip().encode()) % SLOTS


@functools.cache
def second_of(slot, rate, pitch):
    """A second of speech. All its frequencies are whole, so that the next one is the same."""
    tone = 2 * math.pi * (LOW + STEP * slot) / rate
    base = 2 * math.pi * pitch / rate
    out = array.array("h")
    for i in range(rate):
        syllable = 0.45 + 0.55 * abs(math.sin(math.pi * 4 * i / rate))
        voice = sum(math.sin(base * k * i) / k for k in range(1, 6))
        out.append(int(syllable * (6000 * voice + 9000 * math.sin(tone * i))))
    return out


@functools.lru_cache(64)
def speak(slot, ms, rate, pitch=140):
    """`ms` of speech in 16-bit mono, faded in and out. Making it takes time that a conversation has not got, so what was made is kept."""
    n = rate * ms // 1000
    second = second_of(slot, rate, pitch)
    out = second * (n // rate) + second[: n % rate]
    for i in range(min(n, rate // 100 + 1)):
        edge = i / (rate * 0.01)
        if edge < 1:
            out[i] = int(out[i] * edge)
        # The last sample is one step from silence.
        if edge < 1 and i:
            out[n - i] = int(out[n - i] * edge)
    return out.tobytes()


def loud(pcm):
    """Whether 16-bit audio is more than noise."""
    s = array.array("h", pcm)
    return bool(s) and math.sqrt(sum(x * x for x in s) / len(s)) > 600


def recognize(pcm, rate):
    """The slot of the strongest tone in 16-bit audio, or None where there is no speech."""
    s = array.array("h", pcm)
    if len(s) < rate // 50 or not loud(pcm):
        return None
    best, power = None, 0.0
    for slot in range(SLOTS):
        c = 2 * math.cos(2 * math.pi * (LOW + STEP * slot) / rate)
        a = b = 0.0
        for x in s:
            a, b = x + c * a - b, a
        p = a * a + b * b - c * a * b
        if p > power:
            best, power = slot, p
    return best


def recognize_line(pcm, rate):
    """The slot most windows of 100 ms agree on."""
    size = rate // 10 * 2
    votes = [recognize(pcm[i : i + size], rate) for i in range(0, max(1, len(pcm) - size), max(size, len(pcm) // 5 // 2 * 2))]
    votes = [v for v in votes if v is not None]
    return max(set(votes), key=votes.count) if votes else None


ULAW_OUT = [0] * 256
for _u in range(256):
    _v = ~_u & 0xFF
    _t = (((_v & 0x0F) << 3) + 0x84 << ((_v & 0x70) >> 4)) - 0x84
    ULAW_OUT[_u] = -_t if _v & 0x80 else _t


def ulaw_to_pcm(data):
    return array.array("h", [ULAW_OUT[b] for b in data]).tobytes()


def pcm_to_ulaw(pcm):
    out = bytearray()
    for x in array.array("h", pcm):
        sign = 0x80 if x < 0 else 0
        x = min(abs(x), 32635) + 0x84
        exponent = x.bit_length() - 8
        out.append(~(sign | exponent << 4 | (x >> (exponent + 3)) & 0x0F) & 0xFF)
    return bytes(out)
