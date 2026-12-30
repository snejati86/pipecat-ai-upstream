"""Record what upstream's word-tracking classes answer, for the Blood port to replay.

    python blood/tools/oracle/textctx_traces.py UPSTREAM_CHECKOUT [--fuzz N] [--seed N] [--only-fuzz]

Every text, word and call the upstream unit tests use is captured by running those tests, and random
scenarios are added. Each is then replayed on fresh upstream objects, and every observable value after
each call is written to testdata/textctx/{maps,trackers,sequencers}.json. functions.json holds random
inputs for the functions they are built on. The sentence boundaries upstream found on the way go to
pipecat/textctx/recorded_sentences_tests.blood, so streaming runs on real ones.

Upstream takes any regular expression as `llm_markup`; scenarios that have one use its
EXPRESSION_TAG_PATTERN, the pattern the port implements.
"""

import argparse
import asyncio
import difflib
import json
import random
import sys
import unicodedata
from pathlib import Path

from loguru import logger

from pipecat.expressive.formatter import EXPRESSION_TAG_PATTERN
from pipecat.frames.frames import (
    AggregatedTextFrame,
    AggregatedTextProgressFrame,
    TranscriptionSpeaker,
    TTSAudioRawFrame,
    TTSTextFrame,
)
from pipecat.utils.context import aggregated_frame_sequencer as seq_module
from pipecat.utils.context.aggregated_frame_sequencer import AggregatedFrameSequencer
from pipecat.utils.context.audio_context_manager import AudioContextManager
from pipecat.utils.context.text_segment_map import TextSegmentMap
from pipecat.utils.context.word_completion_tracker import WordCompletionTracker
from pipecat.utils.context.word_timestamp_tracker import WordTimestampTracker
from pipecat.utils.string import (
    SENTENCE_ENDING_PUNCTUATION,
    open_emphasis_runs,
    resolve_sentence_tokenizer_language,
)
from pipecat.utils.text import alnum_utils, markup_utils, simple_text_aggregator

ROOT = Path(__file__).resolve().parents[2]
TESTS = [
    "test_text_segment_map.py",
    "test_word_completion_tracker.py",
    "test_aggregated_frame_sequencer.py",
    "test_word_timestamp_utils.py",
]

# --- Capturing what the upstream tests do ------------------------------------------------------------

captured = {"map": [], "tracker": [], "sequencer": []}
depth = 0


def spoken_args(frame, context_id, tts_text, append_to_context, build_tracker=True,
                includes_inter_frame_spaces=False, *, language=None):  # fmt: skip
    return dict(op="spoken", frame=frame_input(frame), context=context_id, tts=tts_text, append=append_to_context,
                build_tracker=build_tracker, spaces=includes_inter_frame_spaces, language=language)  # fmt: skip


def frame_input(f):
    speaker = f"{f.speaker.label}#{f.speaker.number}" if f.speaker else None
    return dict(text=f.text, raw=f.raw_text, type=str(f.text_type), speaker=speaker)


def word_args(word, pts, context_id, includes_inter_frame_spaces=False):
    return dict(op="word", word=word, pts=pts, context=context_id, spaces=includes_inter_frame_spaces)


OPS = {
    "map": (TextSegmentMap, {
        "advance_word": lambda word: dict(op="advance", word=word),
        "word_belongs_current_segment": lambda word: dict(op="belongs", word=word),
        "reset": lambda: dict(op="reset"),
    }),
    "tracker": (WordCompletionTracker, {
        "add_word_and_check_complete": lambda word: dict(op="add", word=word),
        "word_belongs_here": lambda word: dict(op="belongs", word=word),
        "take_remaining_as_spoken": lambda: dict(op="take"),
        "reset": lambda: dict(op="reset"),
    }),
    "sequencer": (AggregatedFrameSequencer, {
        "register_spoken": spoken_args,
        "register_skipped": lambda frame, context_id, transport_destination: dict(
            op="skipped", frame=frame_input(frame), context=context_id, destination=transport_destination),
        "finalize": lambda context_id: dict(op="finalize", context=context_id),
        "process_word": word_args,
        "complete_spoken_slot": lambda: dict(op="complete"),
        "flush": lambda last_word_pts=None: dict(op="flush", pts=last_word_pts),
        "force_complete": lambda context_id, last_word_pts, *, emit_remaining=True: dict(
            op="force", context=context_id, pts=last_word_pts, emit=emit_remaining),
        "clear": lambda *, keep_contexts=None: dict(op="clear", keep=sorted(keep_contexts or [])),
    }),
}  # fmt: skip


def map_init(tts_text, original_text, llm_text=None, llm_markup=None):
    return dict(tts=tts_text, user=original_text, llm=llm_text, markup=bool(llm_markup), steps=[])


def tracker_init(tts_text, llm_text=None, user_facing_text=None, llm_markup=None):
    return dict(tts=tts_text, user=user_facing_text, llm=llm_text, markup=bool(llm_markup), steps=[])


def sequencer_init(name="", streaming=False):
    return dict(streaming=streaming, markup=False, steps=[])


INITS = {"map": map_init, "tracker": tracker_init, "sequencer": sequencer_init}


def instrument():
    """Patch the three classes to capture outermost calls. Returns a function that undoes it."""
    undo = []

    def patch(cls, name, new):
        old = getattr(cls, name)
        undo.append(lambda: setattr(cls, name, old))
        setattr(cls, name, new(old))

    def init(kind):
        def wrap(old):
            def run(self, *args, **kwargs):
                global depth
                if not depth:
                    self._captured = INITS[kind](*args, **kwargs)
                    captured[kind].append(self._captured)
                depth += 1
                try:
                    old(self, *args, **kwargs)
                finally:
                    depth -= 1
            return run
        return wrap

    def method(describe):
        def wrap(old):
            def note(self, args, kwargs):
                scenario = getattr(self, "_captured", None)
                if scenario is not None and not depth:
                    if getattr(self, "llm_markup", None):
                        scenario["markup"] = True
                    scenario["steps"].append(describe(*args, **kwargs))

            async def run_async(self, *args, **kwargs):
                global depth
                note(self, args, kwargs)
                depth += 1
                try:
                    return await old(self, *args, **kwargs)
                finally:
                    depth -= 1

            def run(self, *args, **kwargs):
                global depth
                note(self, args, kwargs)
                depth += 1
                try:
                    return old(self, *args, **kwargs)
                finally:
                    depth -= 1

            return run_async if asyncio.iscoroutinefunction(old) else run
        return wrap

    for kind, (cls, methods) in OPS.items():
        patch(cls, "__init__", init(kind))
        for name, describe in methods.items():
            patch(cls, name, method(describe))
    return lambda: [f() for f in undo]


def capture_upstream_tests(checkout):
    import pytest

    undo = instrument()
    code = pytest.main(["-q", "-o", "addopts=", "-p", "no:cacheprovider", *(str(checkout / "tests" / t) for t in TESTS)])
    undo()
    if code:
        sys.exit(f"upstream tests failed: {code}")


# --- Random scenarios --------------------------------------------------------------------------------

PLAIN = """Hello there how are you today I can't wait Yeah OK well-known 3.14 naïve café São Paulo João
l'été ça va Straße ΟΔΟΣ οδος İstanbul Ελλάδα Привет мир 你好 世界。 こんにちは が 안녕하세요 นี่ค่ะ คุณ don’t “quoted”
(see) wait... e.g. 50% a a the the account Accountant BACK back images: x² ½ № — – - → ### **bold** _it_
1. • & @home C++ :) 😊 👍🏽 ! ? , ; « oui » ¿Qué? end.""".split()
# What the user sees, what the TTS is sent, and what the LLM wrote.
REWRITES = [
    ("$42.50", "forty two dollars and fifty cents", None),
    ("4111 1111", "<spell>4111 1111</spell>", "<card>4111 1111</card>"),
    ("Siobhan", '<phoneme alphabet="ipa" ph="ʃɪˈvɔːn">Siobhan</phoneme>', None),
    ("NASA", "nasa", None),
    ("https://x.io", "", None),
    ("", "<break time='1s'/>", "[[pause 1000]]"),
    ("", "", "[[laugh]]"),
    ("gently now", "gently now", "<<softly: gently now>>"),
    ("stressed", "STRESSED", "^^stressed^^"),
    ("3 < 5", "3 is less than 5", None),
    ("a <= b", "a <= b", None),
    ("I <3 you", "I <3 you", None),
    ("**Note**", "Note", "**Note**"),
    ("Dr. Smith", "Doctor Smith", None),
    ("km/h", "kilometers per hour", None),
    ("ok", "<#0.5#>ok<[happy]>", None),
    ("ok", "ok", "<mood name=\"warm\">ok</mood>"),
]  # fmt: skip
STRAY = ["zzz", "", " ", ".", ",", "-", "->", "?", "</spell>", "<spell>", "<sp", "ell>", "break", "'", "\u00a0", "…"]
SPACES = [" "] * 12 + ["  ", "\n", "\n\n", "", "\u00a0", " \t"]


def random_texts(rng, most=9):
    user, tts, llm = "", "", ""
    for i in range(rng.randint(0, most)):
        space = rng.choice(SPACES) if i else rng.choice(["", "", "", " "])
        u, t, w = (p := rng.choice(PLAIN), p, p) if rng.random() < 0.8 else rng.choice(REWRITES)
        w = u if w is None else w
        user, tts, llm = user + space + u, tts + space + t, llm + space + w
    return user, tts, llm


def random_words(rng, tts):
    """Word events for *tts* as an unreliable provider would report them."""
    source = tts if rng.random() < 0.3 else markup_utils.strip_complete_markup(tts)
    words, i = [], 0
    pieces = source.split()
    while i < len(pieces):
        word = pieces[i]
        i += 1
        roll = rng.random()
        if roll < 0.08:
            continue
        if roll < 0.14 and i < len(pieces):
            word += pieces[i]
            i += 1
        elif roll < 0.18 and i < len(pieces):
            word += " " + pieces[i]
            i += 1
        elif roll < 0.23:
            word = word.lower()
        elif roll < 0.27:
            word = "".join(c for c in unicodedata.normalize("NFD", word) if unicodedata.category(c) != "Mn")
        elif roll < 0.31:
            word += rng.choice(".,!?")
        elif roll < 0.34:
            word = rng.choice([", ", "'", '"', ". "]) + word
        elif roll < 0.37:
            word = f"<b>{word}</b>"
        elif roll < 0.40 and len(word) > 1:
            cut = rng.randint(1, len(word) - 1)
            words.append(word[:cut])
            word = word[cut:]
        elif roll < 0.43:
            word = word.strip(".,!?:;*_") or word
        elif roll < 0.46:
            word = word.replace("’", "'").replace("“", '"').replace("”", '"')
        elif roll < 0.49:
            word += rng.choice(["And", "next one", "你好"])
        if rng.random() < 0.15:
            word = " " + word
        words.append(word)
        if rng.random() < 0.06:
            words.append(rng.choice(STRAY))
    if rng.random() < 0.3:
        words.append(rng.choice(STRAY + PLAIN))
    return words


def random_map(rng):
    user, tts, llm = random_texts(rng)
    markup = "<<" in llm or "[[" in llm
    steps = []
    for word in random_words(rng, tts):
        if rng.random() < 0.2:
            steps.append(dict(op="belongs", word=rng.choice([word, rng.choice(STRAY), rng.choice(PLAIN)])))
        steps.append(dict(op="advance", word=word))
    return dict(tts=tts, user=user, llm=llm if rng.random() < 0.7 or markup else None, markup=markup, steps=steps)


def random_tracker(rng):
    user, tts, llm = random_texts(rng)
    markup = "<<" in llm or "[[" in llm
    steps = [dict(op="add", word=word) for word in random_words(rng, tts)]
    if rng.random() < 0.1:
        steps += [dict(op="take"), dict(op="reset"), *steps[:3]]
    return dict(tts=tts, user=user if rng.random() < 0.8 else None, llm=llm if rng.random() < 0.8 else None,
                markup=markup, steps=steps)  # fmt: skip


ENDINGS = [".", "!", "?", ".", "...", "。", " ?", "*.*", ""]


def random_sequencer(rng):
    streaming = rng.random() < 0.6
    steps, markup, pts = [], False, 0
    contexts = ["ctx1", "ctx2"][: rng.randint(1, 2)]
    language = rng.choice([None, None, "en-US", "fr", "de", "ja"])
    for context in contexts:
        tracked = rng.random() < 0.85
        texts = [random_texts(rng, 5) for _ in range(rng.randint(1, 4))]
        texts = [tuple(t + e for t in ts) for ts, e in zip(texts, rng.choices(ENDINGS, k=len(texts)))]
        markup = markup or any("<<" in t[2] or "[[" in t[2] for t in texts)
        speaker = "Ana#1" if rng.random() < 0.2 else None
        mine, spoken = [], ""
        spaces = rng.random() < 0.2
        append = rng.random() < 0.8

        def say(user, tts, llm, kind):
            mine.append(dict(op="spoken", frame=dict(text=user, raw=llm if llm != user else None, type=kind, speaker=speaker),
                             context=context, tts=tts, append=append, build_tracker=tracked, spaces=spaces, language=language))  # fmt: skip

        for user, tts, llm in texts:
            if streaming and user == tts == llm:
                rest = user + rng.choice([" ", " ", ""])
                while rest:
                    n = rng.randint(1, 12)
                    say(rest[:n], rest[:n], rest[:n], "token")
                    rest = rest[n:]
            else:
                pad = " " if streaming else ""
                say(user + pad, tts + pad, llm + pad, "token" if streaming else "sentence")
            spoken += tts + " "
            if rng.random() < 0.25:
                code = dict(text=f"code {rng.randint(0, 9)}", raw="<code>", type="code", speaker=None)
                mine.append(dict(op="skipped", frame=code, context=context, destination=rng.choice([None, "dest"])))
        words = []
        for word in random_words(rng, spoken):
            pts += 10
            words.append(dict(op="word", word=word, pts=pts, context=context if rng.random() < 0.95 else None,
                              spaces=rng.random() < (0.7 if spaces else 0.05)))  # fmt: skip
        mine.append(dict(op="finalize", context=context))
        if not tracked:
            words = [dict(op="complete")] * rng.randint(0, len(texts) + 1)
        # Words may overtake the text still being registered.
        lead = rng.randint(0, len(mine) - 1)
        head, tail = mine[: len(mine) - lead], mine[len(mine) - lead :]
        while tail and words:
            head.append((tail if rng.random() < 0.5 else words).pop(0))
        mine = head + tail + words
        if rng.random() < 0.8:
            mine.append(dict(op="force", context=context, pts=rng.choice([pts, 0]), emit=rng.random() < 0.9))
        steps.append(mine)
    merged = []
    while any(steps):
        source = rng.choice([s for s in steps if s]) if rng.random() < 0.3 else next(s for s in steps if s)
        merged.append(source.pop(0))
    if rng.random() < 0.15:
        merged.insert(rng.randint(0, len(merged)), dict(op="clear", keep=rng.choice([[], ["ctx1"]])))
    return dict(streaming=streaming, markup=markup, steps=merged)


# --- Recording ---------------------------------------------------------------------------------------


def pattern(scenario):
    return EXPRESSION_TAG_PATTERN if scenario["markup"] else None


def record_map(s):
    m = TextSegmentMap(s["tts"], s["user"], s["llm"], llm_markup=pattern(s))
    for step in s["steps"]:
        belongs = None
        if step["op"] == "advance":
            m.advance_word(step["word"])
        elif step["op"] == "belongs":
            belongs = m.word_belongs_current_segment(step["word"])
        else:
            m.reset()
        done = m.last_completed_segment
        step["want"] = dict(
            belongs=belongs, user=m.user_facing_pos, llm=m.llm_pos, llm_spoken=m.llm_spoken_pos, raw=m.raw_pos,
            overflow=len(m.last_overflow or ""), duplicate=m.last_leading_duplicate, complete=m.is_complete,
            rewriting=m.in_transformed_segment,
            segment=done and dict(original=done.original, tts=done.tts, start=done.original_start,
                                  end=done.original_end, rewritten=done.is_transformed),
        )  # fmt: skip


def record_tracker(s):
    t = WordCompletionTracker(s["tts"], s["llm"], s["user"], llm_markup=pattern(s))
    for step in s["steps"]:
        answer = None
        if step["op"] == "add":
            answer = t.add_word_and_check_complete(step["word"])
        elif step["op"] == "belongs":
            answer = t.word_belongs_here(step["word"])
        elif step["op"] == "take":
            t.take_remaining_as_spoken()
        else:
            t.reset()
        step["want"] = dict(
            answer=answer, word=t.get_word_for_frame(), word_spaced=t.get_word_for_frame(strip=False),
            overflow=t.get_overflow_word(), llm=t.get_llm_consumed(), llm_spaced=t.get_llm_consumed(strip=False),
            suppress=t.suppress_in_context(), complete=t.is_complete,
            user_said=t.get_accumulated_user_facing_text(), user_left=t.get_remaining_user_facing_text(strip=False),
            tts_said=t.get_accumulated_tts_text(), tts_left=t.get_remaining_tts_text(strip=False),
            llm_said=t.get_accumulated_llm_text(), llm_left=t.get_remaining_llm_text(strip=False),
        )  # fmt: skip


def record_sequencer(s):
    q = AggregatedFrameSequencer(streaming=s["streaming"])
    q.llm_markup = pattern(s)
    ids = {}

    def number(frame_id):
        # Frame ids depend on how many frames came before, so they are numbered as they appear.
        return None if frame_id is None else ids.setdefault(frame_id, len(ids) + 1)

    def output(f):
        speaker = getattr(f, "speaker", None)
        out = dict(kind=type(f).__name__, text=f.text, type=str(f.text_type), context=f.context_id, pts=f.pts,
                   destination=f.transport_destination, speaker=speaker and f"{speaker.label}#{speaker.number}")  # fmt: skip
        if isinstance(f, AggregatedTextProgressFrame):
            out.update(id=number(f.segment_id), said=f.accumulated_text, left=f.remaining_text)
        else:
            frame_id = f.segment_id if isinstance(f, TTSTextFrame) else f.id
            out.update(id=number(frame_id), raw=f.raw_text, append=f.append_to_context,
                       spaces=f.includes_inter_frame_spaces, spoken=f.will_be_spoken)  # fmt: skip
        return out

    def frame(f):
        label, _, place = (f["speaker"] or "").partition("#")
        speaker = TranscriptionSpeaker(label, int(place)) if label else None
        out = AggregatedTextFrame(f["text"], f["type"], raw_text=f["raw"], speaker=speaker)
        number(out.id)
        return out

    async def run(step):
        match step["op"]:
            case "spoken":
                return await q.register_spoken(
                    frame(step["frame"]), step["context"], step["tts"], step["append"], step["build_tracker"],
                    step["spaces"], language=step["language"])  # fmt: skip
            case "skipped":
                return await q.register_skipped(frame(step["frame"]), step["context"], step["destination"])
            case "finalize":
                return await q.finalize(step["context"])
            case "word":
                return q.process_word(step["word"], step["pts"], step["context"], step["spaces"])
            case "complete":
                return q.complete_spoken_slot()
            case "flush":
                return q.flush(step["pts"])
            case "force":
                return q.force_complete(step["context"], step["pts"], emit_remaining=step["emit"])
            case "clear":
                q.clear(keep_contexts=set(step["keep"]))
                return []

    async def run_all():
        s["steps"] = [dict(step, want=[output(f) for f in await run(step)]) for step in s["steps"]]

    asyncio.run(run_all())


def record_functions(rng, count):
    """Dense random inputs for the text functions the classes are built on."""
    markup, emphasis, diffs, times, audio = [], [], [], [], []
    for _ in range(count):
        text = "".join(rng.choice("<<>>[[]]::ab1/!='-_ \t\né\0") for _ in range(rng.randint(0, 12)))
        budget = rng.randint(0, 4)
        markup.append(dict(
            text=text, n=budget, tags=[list(m.span()) for m in EXPRESSION_TAG_PATTERN.finditer(text)],
            fragment=markup_utils.strip_markup(text), complete=markup_utils.strip_complete_markup(text),
            runs=[len(run) for run in markup_utils.split_markup_runs(text)],
            offset=markup_utils.raw_offset_after_clean_chars(text, budget),
            chars=alnum_utils.advance_by_chars(text, 0, budget), alnums=alnum_utils.advance_by_alnums(text, 0, budget),
        ))  # fmt: skip
        text = "".join(rng.choice("***___ab .") for _ in range(rng.randint(0, 12)))
        emphasis.append(dict(text=text, open=open_emphasis_runs(text)))
        a, b = ([rng.choice("abcd") for _ in range(rng.randint(0, 9))] for _ in range(2))
        codes = difflib.SequenceMatcher(None, a, b, autojunk=False).get_opcodes()
        diffs.append(dict(a=a, b=b, codes=[[int(c[0] == "equal"), *c[1:]] for c in codes]))
        start, seconds = rng.randint(0, 10**12), rng.choice([rng.random() * 100, rng.randint(0, 20000) / 1000])
        tracker = WordTimestampTracker()
        tracker.start(start)
        times.append(dict(start=start, seconds=seconds, pts=tracker.pts(seconds)))
        chunks = [[rng.randint(0, 7), rng.randint(0, 2) or 1] for _ in range(rng.randint(1, 6))]
        audio.append(dict(chunks=chunks, frames=asyncio.run(aligned(chunks))))
    ends = [ord(c) for c in sorted(SENTENCE_ENDING_PUNCTUATION)]
    return dict(markup=markup, emphasis=emphasis, diffs=diffs, times=times, audio=audio, sentence_endings=ends)


async def aligned(chunks):
    """The audio frames a context holds after *chunks* of (bytes, channels), numbered byte by byte."""
    manager = AudioContextManager()
    await manager.create("a")
    n = 0
    for size, channels in chunks:
        await manager.append("a", TTSAudioRawFrame(bytes(range(n, n + size)), 16000, channels))
        n += size
    await manager.append("a", None)
    out = []
    while (frame := await manager.get("a", timeout=1)) is not None:
        out.append(dict(audio=list(frame.audio), channels=frame.num_channels))
    return out


sentence_ends = {}


def record_sentence_ends():
    """Note every sentence end upstream finds from now on."""
    real = seq_module.match_endofsentence

    def noted(text, *, language=None):
        end = real(text, language=language)
        if end:
            key = f"{resolve_sentence_tokenizer_language(language)}|{text}"
            sentence_ends[key] = len(text[:end].encode())
        return end

    seq_module.match_endofsentence = noted
    simple_text_aggregator.match_endofsentence = noted


def blood_str(text):
    return json.dumps(text, ensure_ascii=False).replace("$", "$$").replace("\\u0000", "\\0")


def write_sentence_ends(path):
    lines = [
        "// Generated by tools/oracle/textctx_traces.py. Do not edit.",
        "namespace pipecat.textctx",
        "",
        "/// The sentence ends upstream's `match_endofsentence` found in the recorded scenarios, as byte offsets.",
        "priv fn recorded_sentence_end(text: str, language: Option<str>) -> u64 {",
        '    let code = std.text.lower(language ?? "en").replace("_", "-").split("-")[0]',
        '    let key = "$code|$text"',
        "    match key {",
    ]
    by_end = {}
    for key, end in sorted(sentence_ends.items()):
        by_end.setdefault(end, []).append(blood_str(key))
    for end, keys in sorted(by_end.items()):
        for i in range(0, len(keys), 20):
            lines.append(f"        {' | '.join(keys[i : i + 20])} => {end},")
    lines += ["        _ => 0,", "    }", "}"]
    path.write_text("\n".join(lines) + "\n")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("checkout", type=Path)
    parser.add_argument("--fuzz", type=int, default=120)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--only-fuzz", action="store_true")
    args = parser.parse_args()
    if not args.only_fuzz:
        capture_upstream_tests(args.checkout)
    logger.remove()
    rng = random.Random(args.seed)
    kinds = {
        "map": ("maps", random_map, record_map),
        "tracker": ("trackers", random_tracker, record_tracker),
        "sequencer": ("sequencers", random_sequencer, record_sequencer),
    }
    record_sentence_ends()
    for kind, (name, make, record) in kinds.items():
        scenarios = captured[kind] + [make(rng) for _ in range(args.fuzz)]
        unique = {json.dumps(s, sort_keys=True): s for s in scenarios if s["steps"]}
        for scenario in unique.values():
            record(scenario)
        lines = [json.dumps(s, ensure_ascii=False, separators=(",", ":")) for s in unique.values()]
        out = ROOT / "testdata/textctx" / f"{name}.json"
        out.write_text("[\n" + ",\n".join(lines) + "\n]\n")
        print(f"{out.name}: {len(captured[kind])} captured, {len(lines)} scenarios, {out.stat().st_size} bytes")
    functions = json.dumps(record_functions(rng, args.fuzz * 2), ensure_ascii=False, separators=(",", ":"))
    (ROOT / "testdata/textctx/functions.json").write_text(functions + "\n")
    write_sentence_ends(ROOT / "pipecat/textctx/recorded_sentences_tests.blood")


if __name__ == "__main__":
    main()
