"""Record what upstream's Azure text-to-speech services do with the Speech SDK's events into testdata/azure/.

Run with upstream and its `azure` extra installed: python tools/oracle/azure_tts.py [scenario-name-prefix]
The scenarios are those of tts.py, which says how they are written, with a synthesizer of our own in the place of the
SDK's. A `server` step holds the next event: `audio` and a number of samples, `word` with its text, second and type,
`end` with the seconds of audio, or `error`. No network is used.
"""

import asyncio
import json
import queue
import random
import sys
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import tts
from azure.cognitiveservices.speech import CancellationReason, ResultReason, SpeechSynthesisBoundaryType
from tts import END, INTERRUPT, do, say, tone

import pipecat.services.azure.tts as upstream
from pipecat.adapters.tts.services.azure_adapter import AzureHDExpressionAdapter
from pipecat.services.azure.common import language_to_azure_language
from pipecat.transcriptions.language import Language

OUT = Path(__file__).resolve().parents[2] / "testdata" / "azure"
HD = "en-US-Ava:DragonHDLatestNeural"


class Signal:
    def __init__(self):
        self.handlers = []

    def connect(self, handler):
        self.handlers.append(handler)

    def __call__(self, **event):
        for handler in self.handlers:
            handler(SimpleNamespace(**event))


class Synthesizer:
    """The SDK's `SpeechSynthesizer`, told by the scenario what the service sends."""

    world = None

    def __init__(self, speech_config, audio_config):
        self.synthesizing, self.synthesis_completed, self.synthesis_canceled, self.synthesis_word_boundary = (Signal() for _ in range(4))
        self.running = self.connected = False
        self.results: queue.Queue = queue.Queue()
        self.world.socket = SimpleNamespace(inbox=self)

    def speak_ssml_async(self, ssml):
        self.world.wire.append("speak " + ssml)
        self.running = self.connected = True

    def speak_ssml(self, ssml):
        self.world.wire.append("speak " + ssml)
        try:
            return self.results.get(timeout=2)
        except queue.Empty:
            # Nobody waits for it any more, but the thread has to end.
            return SimpleNamespace(reason=None)

    def stop_speaking_async(self):
        if self.running:
            self.running = self.connected = False
            self.world.wire.append("stop")
            self.cancel(CancellationReason.CancelledByUser, "Request closed by client (499).")
        return SimpleNamespace(get=lambda: None)

    def cancel(self, reason, details):
        self.synthesis_canceled(result=SimpleNamespace(cancellation_details=SimpleNamespace(reason=reason, error_details=details)))

    def put_nowait(self, text):
        event = json.loads(text)
        if "result" in event:
            # The SDK gives raw audio without a header, whose 44 bytes upstream drops all the same.
            self.results.put(SimpleNamespace(reason=ResultReason.SynthesizingAudioCompleted, audio_data=bytes(44) + tone(event["result"])))
        elif "refusal" in event:
            details = SimpleNamespace(reason=CancellationReason.Error, error_details=event["refusal"])
            self.results.put(SimpleNamespace(reason=ResultReason.Canceled, cancellation_details=details))
        elif not self.running:
            pass
        elif "audio" in event:
            self.synthesizing(result=SimpleNamespace(audio_data=tone(event["audio"])))
        elif "word" in event:
            word, at, kind = event["word"]
            types = {"Word": SpeechSynthesisBoundaryType.Word, "Punctuation": SpeechSynthesisBoundaryType.Punctuation}
            self.synthesis_word_boundary(text=word, audio_offset=round(at * 1e7), boundary_type=types[kind])
        elif "end" in event:
            self.running = False
            self.synthesis_completed(result=SimpleNamespace(audio_duration=timedelta(seconds=event["end"])))
        elif "error" in event:
            self.running = self.connected = False
            self.cancel(CancellationReason.Error, event["error"])


make = tts.make


def make_azure(world, provider, config):
    if provider not in ("azure", "azure_http"):
        return make(world, provider, config)
    Synthesizer.world = world
    service = upstream.AzureTTSService if provider == "azure" else upstream.AzureHttpTTSService
    made = service(name="tts", api_key="key", region="eastus", settings=service.Settings(**config.get("settings", {})))
    if provider == "azure":
        for end in ("stop", "cancel"):
            setattr(made, end, closing(made, getattr(made, end)))
    return made


def closing(service, end):
    async def wrapped(frame):
        await end(frame)
        # The SDK closes its connection when the service lets go of it.
        if service._speech_synthesizer.connected:
            service._speech_synthesizer.world.wire.append("stop")

    return wrapped


def sdk(**event) -> dict:
    return do("server", text=json.dumps(event, ensure_ascii=False))


def words(*timed) -> list:
    return [sdk(word=[w, t, "Word" if any(c.isalnum() for c in w) else "Punctuation"]) for w, t in timed]


def scenarios() -> list:
    two = say("Hello there. ", "How are you?")
    first = [*words(("Hello", 0.05), ("there", 0.4), (".", 0.7)), sdk(audio=480), sdk(end=0.9)]
    second = [*words(("How", 0.05), ("are", 0.2), ("you", 0.3), ("?", 0.6)), sdk(audio=240), sdk(end=0.8)]
    out = [
        ("two sentences", "azure", {"metrics": True}, [*two, *first, *second, do("message"), do("wait", secs=3.1), *say("Again."), *words(("Again", 0.1), (".", 0.5)), sdk(audio=100), sdk(end=0.6)]),
        ("8 kHz counts the words", "azure", {"rate": 8000}, [*two, *first, *second]),
        ("a rate Azure lacks", "azure", {"rate": 32000}, [*say("Hi."), sdk(audio=100), sdk(end=0.1)]),
        ("audio before words", "azure", {}, [*two, sdk(audio=480), *words(("Hello", 0.05), ("there", 0.4)), sdk(audio=480), *words((".", 0.7)), sdk(end=0.9), *second]),
        ("no words", "azure", {}, [*two, sdk(audio=480), sdk(end=0.9), sdk(audio=480), sdk(end=0.9)]),
        ("no audio", "azure", {}, [*two, sdk(end=0), sdk(end=0), do("wait", secs=3.1)]),
        ("interrupted", "azure", {"metrics": True}, [*two, *first[:4], INTERRUPT, sdk(audio=50), *say("Next."), *words(("Next", 0.1), (".", 0.2)), sdk(audio=50), sdk(end=0.3)]),
        ("interrupted after audio", "azure", {}, [*say("Hello there."), *first, INTERRUPT, *say("Next."), *words(("Next", 0.1)), sdk(audio=50), sdk(end=0.3)]),
        ("error at once", "azure", {"metrics": True}, [*two, sdk(error="no such voice"), *second, do("wait", secs=3.1)]),
        ("error after audio", "azure", {}, [*two, *first[:4], sdk(error="gone"), *second]),
        ("error without details", "azure", {}, [*say("Hi."), sdk(error="")]),
        ("frames wait while speaking", "azure", {}, [*say("One."), *say("Two."), do("message"), sdk(audio=100), sdk(end=0.1), do("wait", secs=3.1), sdk(audio=60), sdk(end=0.1)]),
        ("Japanese", "azure", {"settings": {"language": "ja-JP"}}, [*say("こんにちは、元気ですか？"), *words(("こん", 0.1), ("にちは", 0.2), ("、", 0.4), ("元気", 0.5), ("です", 0.6), ("か", 0.7), ("？", 0.8)), sdk(audio=100), sdk(end=0.9)]),
        ("Korean", "azure", {"settings": {"language": "ko-KR"}}, [*say("안녕 하세요 여러분"), *words(("안녕", 0.1), (" 하세요", 0.2), (" 여러", 0.4), ("분", 0.5)), sdk(audio=100), sdk(end=0.9)]),
        ("punctuation first", "azure", {}, [*say("(Hi) there"), *words(("(", 0.1), ("Hi", 0.1), (")", 0.2), ("", 0.25), ("there", 0.3)), sdk(audio=100), sdk(end=0.5)]),
        ("speak frame", "azure", {"metrics": True}, [do("speak", text="Welcome home."), *words(("Welcome", 0.1), ("home", 0.3), (".", 0.5)), sdk(audio=100), sdk(end=0.6), do("speak", text="Quietly.", append=False), sdk(audio=100), sdk(end=0.6)]),
        # Not here: upstream never gets over an interruption of a text that may not be interrupted. It stops the synthesizer,
        # and with its queue it throws away the word that nothing more is coming.
        ("end waits", "azure", {}, [*say("Bye."), END, *words(("Bye", 0.1), (".", 0.2)), sdk(audio=100), sdk(end=0.3)]),
        ("cancel", "azure", {}, [*say("Bye."), sdk(audio=100), do("cancel")]),
        ("settings", "azure", {"settings": {"voice": "en-US-EmmaMultilingualNeural", "language": "fr", "rate": "1.1", "style": "cheerful"}}, [
            *say("One & two."), sdk(audio=100), sdk(end=0.1), do("update", delta={"voice": "v2", "language": Language.AR, "style": None, "emphasis": "strong"}), *say("Three."), sdk(audio=100), sdk(end=0.1)]),
        ("markers", "azure", {"settings": {"voice": HD}}, [
            *say("[calm] It is a fine day [laughter] today."), *words(("[", 0.0), ("calm] It", 0.1), ("is", 0.2), ("a", 0.3), ("fine", 0.4), ("day [laugh", 0.5), ("ter]", 0.6), ("today", 0.7), (".", 0.8)), sdk(audio=100), sdk(end=0.9)]),
        ("markers of a voice without them", "azure", {"settings": {"voice": "en-US-Ava:DragonHDFlashLatestNeural"}}, [*say("[calm] Hi."), *words(("[", 0.0), ("calm] Hi", 0.1), (".", 0.3)), sdk(audio=100), sdk(end=0.9)]),
        ("expressive", "azure", {"expressive": True, "settings": {"voice": HD}}, [
            *say("<excited>We won!</excited> ", "<slow>One two.</slow> <laugh/> Fine."),
            *words(("[", 0.0), ("excited] We", 0.1), ("won", 0.4), ("!", 0.5)), sdk(audio=100), sdk(end=0.6),
            *words(("[", 0.0), ("slow] One", 0.1), ("two", 0.4), (".", 0.5)), sdk(audio=100), sdk(end=0.6),
            *words(("[", 0.0), ("Neutral] [", 0.1), ("laughter] Fine", 0.2), (".", 0.5)), sdk(audio=100), sdk(end=0.6)]),
        ("expressive without a voice for it", "azure", {"expressive": True}, [*say("<excited>We won!</excited>"), *words(("We", 0.1), ("won", 0.4), ("!", 0.5)), sdk(audio=100), sdk(end=0.6), do("update", delta={"voice": HD})]),
        ("http", "azure_http", {"metrics": True}, [*two, sdk(result=480), sdk(result=300), do("message")]),
        ("http fails", "azure_http", {"metrics": True}, [*two, sdk(refusal="HTTP 401 no"), sdk(result=300)]),
        ("http interrupted", "azure_http", {}, [*say("Hello there."), INTERRUPT]),
        ("http expressive", "azure_http", {"expressive": True, "settings": {"voice": HD}}, [*say("<happy>Hi.</happy>"), sdk(result=480)]),
    ]
    return out


def random_scenarios(count: int = 40) -> list:
    out = []
    for n in range(count):
        rng = random.Random(n)
        language = rng.choice(["en-US", "de-DE", "zh-CN", "ja-JP", "yue-CN"])
        voice = rng.choice(["en-US-SaraNeural", HD])
        steps = [do("llm_start")]
        texts = [" ".join(rng.choice(["alpha", "beta", "don't", "42", "naïve"]) for _ in range(rng.randint(1, 5))) + rng.choice([". ", "! ", "? "]) for _ in range(rng.randint(1, 3))]
        steps += [do("llm", text=t) for t in texts] + [do("llm_end")]
        for text in texts:
            at = 0.0
            for word in text.replace(".", " .").replace("!", " !").replace("?", " ?").split():
                at += rng.randint(1, 5) / 10
                if rng.random() < 0.15:
                    steps.append(sdk(word=[rng.choice(["[", "calm]", "]", " ", "—", " x", "[a] b", "天", "，"]), at, "Word"]))
                if rng.random() < 0.85:
                    steps.append(sdk(word=[word, at, "Word"]))
                if rng.random() < 0.4:
                    steps.append(sdk(audio=rng.randint(1, 60)))
            if rng.random() < 0.1:
                steps.append(sdk(error="lost"))
            elif rng.random() < 0.1:
                steps.append(INTERRUPT)
                break
            else:
                steps += [sdk(audio=20), sdk(end=round(at + 0.2, 1))]
        out.append((f"random {n}", "azure", {"rate": rng.choice([24000, 8000]), "settings": {"language": language, "voice": voice}}, steps))
    return out


def tables() -> dict:
    texts = ["Hello", "a & b < c > d \"e\" 'f' &amp;", "", "日本語"]
    options = [
        {}, {"language": "fr-FR", "voice": "v"}, {"rate": "1.2"}, {"pitch": "+10%", "volume": "loud"}, {"rate": "slow", "pitch": "high", "volume": "x-soft"},
        {"style": "sad"}, {"style": "sad", "style_degree": "0.5"}, {"style": "sad", "role": "Boy"}, {"style": "sad", "style_degree": "2", "role": "Girl"},
        {"style_degree": "2", "role": "Girl"}, {"emphasis": "strong"}, {"effect": "eq_car"}, {"voice_parameters": "temperature=0.7;top_p=0.8"},
        {"force_locale": True, "language": "es-MX"}, {"style": "", "rate": "", "emphasis": ""}, {"language": None},
        {"force_locale": True, "style": "a", "style_degree": "1", "role": "b", "rate": "c", "pitch": "d", "volume": "e", "emphasis": "f", "effect": "g", "voice_parameters": "h"},
    ]
    ssml = []
    for given in options:
        service = upstream.AzureTTSService(api_key="k", region="r", settings=upstream.AzureTTSService.Settings(**given))
        ssml += [[given, text, service._construct_ssml(text)] for text in texts]
    adapter = AzureHDExpressionAdapter()
    deliveries = [[], ["happy"], ["calm", "slow"], ["emphasis"], ["happy", "emphasis"]]
    formatted = [[d, p, adapter.format_text("Hi", d, p)] for d in deliveries for p in deliveries]
    config = {"sounds": adapter.format_sound("laughter"), "text": formatted}
    capabilities = adapter.capabilities()
    config["delivery"] = [t.name for t in capabilities.delivery]
    config["vocabulary"] = {str(getattr(k, "value", k)): v for k, v in capabilities.service_vocabulary.items()}
    return {
        "languages": {l.value: language_to_azure_language(l) for l in Language}, "ssml": ssml, "expression": config,
        "formats": {str(r): upstream.sample_rate_to_output_format(r).name for r in (8000, 16000, 22050, 24000, 32000, 44100, 48000)},
        "defaults": {k: v for k, v in vars(upstream.AzureTTSService(api_key="k", region="r")._settings).items() if k != "extra"},
    }


async def main():
    only = sys.argv[1] if len(sys.argv) > 1 else ""
    upstream.SpeechSynthesizer = Synthesizer
    tts.make = make_azure
    OUT.mkdir(parents=True, exist_ok=True)
    recorded = []
    for name, provider, config, steps in scenarios() + random_scenarios():
        if name.startswith(only):
            recorded.append({"name": name, "provider": provider, "config": config, "steps": await tts.play(provider, config, steps)})
    if only:
        for r in recorded:
            for s in r["steps"]:
                print({k: v for k, v in s.items() if k != "out"}, *s["out"], sep="\n      ")
        return
    text = "[\n" + ",\n".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) for r in recorded) + "\n]\n"
    (OUT / "tts.json").write_text(text)
    (OUT / "tts_tables.json").write_text(json.dumps(tables(), ensure_ascii=False, separators=(",", ":")) + "\n")
    print(len(recorded), len(text))


if __name__ == "__main__":
    asyncio.run(main())
