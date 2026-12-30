"""Record what upstream's word-tracking classes answer to hostile input, for the Blood port to replay.

    python blood/tools/oracle/textctx_hostile.py [--count N] [--seed N] [--out DIR]

Where textctx_traces.py builds scenarios from words, this one builds them from single characters: half-open
tags, NULs, combining marks, odd spaces, words cut anywhere, and calls in any order on any context. Python's
`match_endofsentence` is replaced by a rule simple enough to write in the test too (`simple_end`), so the
streaming state machine is checked on far more boundaries than real sentences give.
"""

import argparse
import asyncio
import json
import random
from pathlib import Path

import textctx_traces as traces
from loguru import logger
from pipecat.frames.frames import TextFrame, TTSAudioRawFrame, TTSStoppedFrame
from pipecat.utils.context.audio_context_manager import AudioContextManager
from pipecat.utils.context.word_timestamp_tracker import WordTimestamp

CHARS = list("aAbBcé1½.,!?'\"-:;*_ ") + [
    " ", " ", "<", ">", "/", "[", "]", "\n", "\t", "\0", "\x1c", "\x1f", "\u0085", "\u00a0", "\u200b", "\u3000",
    "\u0301", "İ", "ı", "Σ", "σ", "ς", "ß", "ẞ", "ǅ", "Ⅷ", "Ⓐ", "가", "你", "。", "’", "“", "—", "😊", "\u200d", "ﬁ",
    "<b>", "</b>", "<<a: ", ">>", "[[x]]", "<#1#>", "<br", "km", "Ab",
]  # fmt: skip


def simple_end(text, *, language=None):
    """The end of the first mark that is followed by a space or nothing, or 0."""
    text = text.rstrip()
    for i, c in enumerate(text):
        if c in ".!?。" and (i + 1 == len(text) or text[i + 1].isspace()):
            return i + 1
    return 0


def scribble(rng, most):
    return "".join(rng.choice(CHARS) for _ in range(rng.randint(0, most)))


def edited(rng, text):
    """*text* with a few pieces cut, swapped for others or put in capitals."""
    for _ in range(rng.randint(0, 3)):
        a = rng.randint(0, len(text))
        b = min(len(text), a + rng.randint(0, 4))
        text = text[:a] + rng.choice(["", scribble(rng, 3), text[a:b].upper(), text[a:b].lower()]) + text[b:]
    return text


def texts(rng, most):
    tts = scribble(rng, most)
    user = tts if rng.random() < 0.4 else edited(rng, tts)
    llm = rng.choice([tts, user, edited(rng, user)])
    return user, tts, llm


def words(rng, tts):
    out, at = [], 0
    while at < len(tts):
        end = at + rng.randint(1, 5)
        word = tts[at:end]
        roll = rng.random()
        if roll < 0.15:
            word = edited(rng, word)
        elif roll < 0.25:
            word = word.strip()
        elif roll < 0.35:
            word = scribble(rng, 3)
        elif roll < 0.42:
            word += scribble(rng, 2)
        out.append(word)
        at = end if rng.random() < 0.9 else end + rng.randint(-2, 3)
    return out + [scribble(rng, 2) for _ in range(rng.randint(0, 2))]


def map_scenario(rng):
    user, tts, llm = texts(rng, 14)
    steps = []
    for word in words(rng, tts):
        steps.append(dict(op="belongs", word=rng.choice([word, scribble(rng, 2)])))
        steps.append(dict(op="advance", word=word))
        if rng.random() < 0.03:
            steps.append(dict(op="reset"))
    return dict(tts=tts, user=user, llm=rng.choice([llm, llm, None]), markup=rng.random() < 0.5, steps=steps)


def tracker_scenario(rng):
    user, tts, llm = texts(rng, 14)
    steps = []
    for word in words(rng, tts):
        steps.append(dict(op="add", word=word))
        roll = rng.random()
        if roll < 0.06:
            steps.append(dict(op=rng.choice(["reset", "take"])))
    return dict(tts=tts, user=rng.choice([user, user, None]), llm=rng.choice([llm, llm, None]),
                markup=rng.random() < 0.5, steps=steps)  # fmt: skip


def sequencer_scenario(rng):
    streaming = rng.random() < 0.6
    contexts = ["a", "b", ""][: rng.randint(1, 3)]
    steps, pts = [], 0
    pending = []
    for _ in range(rng.randint(2, 14)):
        context = rng.choice(contexts)
        roll = rng.random()
        if roll < 0.35:
            user, tts, llm = texts(rng, 10)
            if rng.random() < 0.6:
                user = llm = tts
            speaker = rng.choice([None, "Ana#1"])
            frame = dict(text=user, raw=rng.choice([llm, None, ""]), type=rng.choice(["token", "sentence", "code"]), speaker=speaker)
            steps.append(dict(op="spoken", frame=frame, context=context, tts=tts, append=rng.random() < 0.7,
                              build_tracker=rng.random() < 0.85, spaces=rng.random() < 0.3,
                              language=rng.choice([None, "en", "fr"])))  # fmt: skip
            pending += [(word, context) for word in words(rng, tts)]
        elif roll < 0.42:
            frame = dict(text=scribble(rng, 3), raw=None, type="code", speaker=None)
            steps.append(dict(op="skipped", frame=frame, context=context, destination=rng.choice([None, "screen"])))
        elif roll < 0.82:
            for _ in range(rng.randint(1, 6)):
                pts += rng.randint(0, 5)
                word, where = pending.pop(0) if pending and rng.random() < 0.9 else (scribble(rng, 2), context)
                where = where if rng.random() < 0.93 else rng.choice([None, "zzz"])
                steps.append(dict(op="word", word=word, pts=pts, context=where, spaces=rng.random() < 0.2))
        elif roll < 0.88:
            steps.append(dict(op="finalize", context=rng.choice([context, None])))
        elif roll < 0.91:
            steps.append(dict(op="complete"))
        elif roll < 0.93:
            steps.append(dict(op="flush", pts=rng.choice([None, 0, pts])))
        elif roll < 0.98:
            steps.append(dict(op="force", context=context, pts=rng.choice([pts, 0]), emit=rng.random() < 0.7))
        else:
            steps.append(dict(op="clear", keep=rng.sample(contexts, rng.randint(0, len(contexts)))))
    steps += [dict(op="force", context=c, pts=pts, emit=True) for c in contexts]
    return dict(streaming=streaming, markup=rng.random() < 0.5, steps=steps)


# --- Timestamps and audio contexts ---------------------------------------------------------------------


def times_scenario(rng):
    """Calls on a WordTimestampTracker, and its state after each. PTS below zero are recorded as zero."""
    t = traces.WordTimestampTracker()
    steps, now = [], rng.choice([0, 10**9, 10**18])
    for _ in range(rng.randint(1, 15)):
        now += rng.choice([0, 1, 10**8, 3 * 10**9])
        at = rng.choice([0.0, -0.4, rng.random() * 5, rng.randint(0, 9999) / 1000, 1e-9, 2.5e-9, 1e6])
        op = rng.choice(["start", "start", "cache", "word", "word", "end", "end", "reset", "reply", "baseline"])
        value = None
        if op == "start":
            value = [w.word for w in t.start(now)]
        elif op == "cache":
            t.cache(WordTimestamp(f"w{len(steps)}", at, None))
        elif op == "reset":
            t.reset()
        elif op == "reply":
            t.start_reply()
        elif not t.started and op != "baseline":
            continue
        elif op == "word":
            t.last_pts = max(0, t.pts(at))
        elif op == "end":
            t.end_word(at)
        want = dict(cached=value or [], last=t.last_pts, end=t.last_end_pts, baseline=t.baseline(now), started=t.started,
                    reply=t.reply_last_pts)  # fmt: skip
        steps.append(dict(op=op, now=now, at=at, want=want))
    return steps


async def audio_scenario(rng):
    """Calls on an AudioContextManager, and what each returned. `take` empties what it finds, like a reader."""
    m, steps, n = AudioContextManager(), [], 0

    def shown(item):
        if isinstance(item, TTSAudioRawFrame):
            assert item.num_frames == len(item.audio) // (2 * max(item.num_channels, 1))
            return f"audio {item.num_channels} {item.sample_rate} {list(item.audio)}"
        if isinstance(item, WordTimestamp):
            return f"word {item.word}"
        return "ended" if item is None else type(item).__name__

    async def attempt(call):
        try:
            return shown(await asyncio.wait_for(call, 0.0005))
        except asyncio.TimeoutError:
            return "nothing"

    for _ in range(rng.randint(3, 25)):
        context = rng.choice("ab")
        op = rng.choice(["create", "audio", "audio", "audio", "audio", "stopped", "word", "end", "keepalive", "text",
                         "end_playback", "next", "next", "take", "take", "remove", "reset"])  # fmt: skip
        size, channels, keep, want = 0, 0, rng.random() < 0.6, ""
        if op in ("audio", "stopped", "word", "end", "take") and not m.available(context):
            op = "create"
        if op == "create":
            await m.create(context, interruptible=keep)
        elif op == "audio":
            size, channels = rng.randint(0, 9), rng.choice([1, 1, 1, 2, 2, 3])
            frame = TTSAudioRawFrame(bytes((n + i) % 256 for i in range(size)), 16000 + n, channels)
            n += size
            await m.append(context, frame)
        elif op == "stopped":
            await m.append(context, TTSStoppedFrame())
        elif op == "word":
            await m.append(context, WordTimestamp(f"w{n}", 0.0, None))
        elif op == "end":
            await m.append(context, None)
        elif op == "keepalive":
            m.keepalive(context)
        elif op == "text":
            frame = TextFrame("x")
            frame.interruptible = keep
            await m.put_frame(frame)
        elif op == "end_playback":
            await m.end_playback()
        elif op == "next":
            want = await attempt(m.next_for_playback())
        elif op == "take":
            want = await attempt(m.get(context, timeout=1))
        elif op == "remove":
            m.remove(context)
        else:
            m.reset()
        steps.append(dict(op=op, context=context, size=size, channels=channels, keep=keep, want=want,
                          contexts=m.context_ids, playing=m.playing_context_id))  # fmt: skip
    return steps


def write(out, name, scenarios):
    lines = [json.dumps(s, ensure_ascii=False, separators=(",", ":")) for s in scenarios]
    (out / f"hostile_{name}.json").write_text("[\n" + ",\n".join(lines) + "\n]\n")
    print(name, len(lines))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=150)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--out", type=Path, default=traces.ROOT / "testdata/textctx")
    args = parser.parse_args()
    logger.remove()
    traces.seq_module.match_endofsentence = simple_end
    traces.simple_text_aggregator.match_endofsentence = simple_end
    rng = random.Random(args.seed)
    for name, make, record in [
        ("maps", map_scenario, traces.record_map),
        ("trackers", tracker_scenario, traces.record_tracker),
        ("sequencers", sequencer_scenario, traces.record_sequencer),
    ]:
        scenarios = [make(rng) for _ in range(args.count)]
        for scenario in scenarios:
            record(scenario)
        write(args.out, name, [s for s in scenarios if s["steps"]])
    write(args.out, "times", [times_scenario(rng) for _ in range(args.count)])

    async def audio():
        return [await audio_scenario(rng) for _ in range(args.count)]

    write(args.out, "audio", asyncio.run(audio()))


if __name__ == "__main__":
    main()
