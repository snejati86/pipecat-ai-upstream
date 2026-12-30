#!/usr/bin/env python3
"""Record how upstream's observers treat input at the edges of what `observers.py` covers.

usage: <python with pipecat installed> tools/oracle/observers_edges.py testdata/observers [seed] [count]

Writes `edges.json` (scenarios in the same form as `scenarios.json`) and `edge_audio.json` (speech onset and TTFA over
noise, odd chunk sizes and several channels). `seed` and `count` vary the random scenarios, for longer runs by hand.
"""
import asyncio, base64, json, random, sys

from observers import (EPOCH, SPEECH, Script, broadcast, detect_speech_onset, run, FrameProcessorMetrics, M)


def turned_around(s, f, src="a", **v):
    """Push a frame upstream, then the same frame back downstream: only the first is a first push."""
    s.push(f, src, up=True, **v)
    old = s.data["steps"][-1]
    s.data["steps"].append({**{k: x for k, x in old.items() if k != "up"}, "at": s.at, "src": "b"})
    return s


def first_push_scripts():
    said = dict(text="Hello", text_type="word", meta={"pts": None, "interruptible": True})
    s = Script("a frame that turned around", "speaking")
    for f in SPEECH + ["InterruptionFrame"]: turned_around(s.wait(0.5), f)
    yield s
    s = Script("a broadcast sibling that turned around", "speaking")
    yield turned_around(s, "InterruptionFrame", meta={"broadcast_sibling_id": 77}).wait(1).push("InterruptionFrame")
    s = Script("calls that turned around", "function_call")
    turned_around(s, "FunctionCallInProgressFrame", meta={"broadcast_sibling_id": 77}, function_name="f", tool_call_id="1", arguments={},
                  cancel_on_interruption=False)
    yield turned_around(s.wait(1), "FunctionCallResultFrame", function_name="f", tool_call_id="1", arguments={}, result={})
    s = Script("a cycle that turned around", "latency")
    turned_around(s, "VADUserStoppedSpeakingFrame", stop_secs=0.2, timestamp=EPOCH)
    turned_around(s.wait(0.3), "BotStartedSpeakingFrame")
    s.vad_stop().wait(0.1)
    turned_around(s, "LLMFullResponseStartFrame").wait(0.1).ask()
    turned_around(s.wait(0.2), "LLMTextFrame", text="x")
    yield s.said().wait(0.1).audio().spoke()
    s = Script("speech that turned around", "bot_speech")
    turned_around(s, "TTSTextFrame", src="OutputTransport#0", **said)
    s.push("TTSTextFrame", "TTS#0", **said)
    turned_around(s, "InterruptionFrame")
    turned_around(s, "TTSTextFrame", src="OutputTransport#0", **said)
    yield s.push("InterruptionFrame")
    yield turned_around(turned_around(Script("turns that turned around", "turn"), "StartFrame"), "UserStartedSpeakingFrame")


def turn_scripts():
    for timeout in (0.0, -1.0, 1e-9, 1e290):
        s = Script(f"timeout of {timeout}", "turn", turn_end_timeout_secs=timeout)
        s.wait(1).push("StartFrame").wait(1).push("BotStartedSpeakingFrame").wait(1).push("BotStoppedSpeakingFrame")
        yield s.wait(100).push("TextFrame", text="x").push("UserStartedSpeakingFrame").wait(1).push("EndFrame")
    s = Script("turns after the end", "turn")
    yield s.push("EndFrame").push("StartFrame").push("EndFrame").push("StartFrame").wait(1).push("UserStartedSpeakingFrame").push("CancelFrame")


def blank_scripts():
    s = Script("what python calls blank", "bot_speech")
    for text in ("", "\x1c\x1d\x1e\x1f", "\x85\xa0", "\u1680\u2007\u202f\u205f\u3000", "\u200b", "\ufeff", "\u180e", "\x00", "\x1b"):
        s.push("TTSTextFrame", "TTS#0", text=text, text_type="word").push("BotStoppedSpeakingFrame")
    yield s


def error_scripts():
    s = Script("an error raised on behalf of another processor", "error")
    E = lambda src, **v: s.wait(0.5).push("ErrorFrame", src, up=True, **v)
    E("outer", error="no key", processor="inner", category="authentication")
    E("inner", error="late", processor="inner", category="server")
    yield E("outer", error="late", processor="outer", category="server", exception="TimeoutError: a: b")


def random_latency(rng, n):
    s = Script(f"random edges {n}", "latency", min_contribution_secs=rng.choice([0.005, 0, 0.05, 1.0]))
    llms = ["LLM#0", "LLM#1"]
    for _ in range(rng.randint(10, 70)):
        s.wait(rng.choice([0, 0, 0.0004, 0.0006, 0.0051, 0.04, 0.3, 1.7]))
        k = rng.randrange(20)
        if k == 0: s.push("ClientConnectedFrame")
        elif k == 1: s.op("started")
        elif k <= 3:
            stop = rng.choice([0.0, 0.2, 0.8])
            s.push("VADUserStoppedSpeakingFrame", stop_secs=stop, timestamp=EPOCH + s.at / 1e9 + rng.choice([0, 0, -0.1, 0.25, -5]))
        elif k == 4 and rng.random() < 0.4: s.vad_start()
        elif k == 5: s.heard()
        elif k <= 7: s.push(rng.choice(["LLMFullResponseStartFrame", "LLMFullResponseStartFrame", "VisionFullResponseStartFrame"]), rng.choice(llms))
        elif k == 8:
            s.metrics(*({"kind": rng.choice(["ttfb", "ttfb", "aggregation", "processing"]), "processor": rng.choice([*llms, "TTS#0"]),
                         "value": rng.choice([-0.1, 0.0, 0.002, 0.03, 0.4, 3.0])} for _ in range(rng.randint(0, 4))))
        elif k == 9: s.marker(rng.random() < 0.5)
        elif k <= 11: s.push(rng.choice(["LLMTextFrame", "VisionTextFrame"]), rng.choice(llms), text="x")
        elif k == 12: s.audio()
        elif k <= 14: s.call(f"f{rng.randint(1, 9)}", str(rng.randint(1, 4)))
        elif k <= 16: s.returned("f", str(rng.randint(1, 4)))
        elif k == 17 and rng.random() < 0.3: broadcast(s, "InterruptionFrame")
        elif k == 18 and s.data["steps"] and s.data["steps"][-1].get("op", "push") == "push": s.again("x")
        elif k == 19: broadcast(s, "BotStartedSpeakingFrame")
    return s.spoke()


def log_scripts(rng):
    s = Script("log of strings", "debug_log")
    texts = ["", "'", "\"", "'\"", "\\", "\x00\x1f\x7f\x80\x9f\xa0\xad", "\u0600\u061c\u06dd\u070f\u08e2\u1680\u180e", "\u2028\u2060\u2065\u2066\u3000\ufeff\ufff9\ufffd",
             "\U0001f3f4\U000e0067\U000e007f", "\U0001f468\u200d\U0001f469", "\ue000\U000f0000\U0010fffd", "e\u0301 \ufe0f"]
    for text in texts: s.push("TextFrame", text=text)
    for _ in range(12): s.push("TextFrame", text="".join(chr(rng.choice([rng.randrange(0x250), rng.randrange(0x1f300, 0x1f600)])) for _ in range(12)))
    yield s
    s = Script("log of members and lists", "debug_log")
    for kind in ("word", "sentence", "backchannel", "expression_sound", "code", "Word"):
        s.push("TTSTextFrame", text="x", text_type=kind)
    s.push("TTSTextFrame", text="x", text_type="word", delivery=["calm", "it's"])
    s.push("TTSSpeakFrame", text="x").push("BotBackchannelFrame", text="mm")
    s.push("LLMUpdateSettingsFrame", settings={"temperature": 0.5, "a": [1e-05, 1e16, 100000000000000000000, -0.0]}).push("LLMUpdateSettingsFrame")
    for language in ("en", "pt-BR", "mymr", "zh-CN"):
        s.push("TranscriptionFrame", text="x", user_id="", timestamp="", language=language)
    for button in ("1", "0", "#", "*"): s.push("InputDTMFFrame", button=button)
    s.push("OutputDTMFFrame", buttons=["9", "*"])
    s.push("LLMServiceMetadataFrame", service_name="s").push("LLMServiceMetadataFrame", service_name="s", kind="audio_input")
    s.push("TTSMetadataFrame", service_name="s").push("TTSMetadataFrame", service_name="s", speakers=["Ann"])
    yield s.push("PerceptionFrame", perception=[]).push("VisionTextFrame", text="v").push("VisionFullResponseStartFrame")
    s = Script("llm log of subclasses", "llm_log")
    s.push("VisionFullResponseStartFrame", "XLLMService#0").push("VisionTextFrame", "XLLMService#0", text="it's\u200b")
    yield s.push("VisionFullResponseEndFrame", "XLLMService#0").push("LLMTextFrame", dst="XLLMService#0", text="")
    s = Script("metrics log of floats", "metrics_log")
    for x in (0, 1e-05, 0.0001, 0.1 + 0.2, 1e16, 123456789012345.678, 5e-324, 0.0005, 2.675):
        s.wait(0.0005).metrics(*({"kind": k, "processor": "p'q", "model": rng.choice([None, "", "m"]), "value": float(x)}
                                 for k in ("ttfb", "processing", "aggregation")))
    yield s


def trace_scripts(rng):
    s = Script("no conversation id to show", "trace", conversation_id="")
    yield s.push("StartFrame").wait(1).push("BotStartedSpeakingFrame").wait(1).push("UserStartedSpeakingFrame").wait(1).op("end")
    s = Script("turns outlive the conversation", "trace", conversation_id="c")
    s.push("StartFrame").wait(1).op("end").wait(1).push("BotStartedSpeakingFrame").push("BotStoppedSpeakingFrame").wait(5)
    yield s.push("UserStartedSpeakingFrame").wait(1).vad_stop().wait(1).spoke().wait(1).push("EndFrame").op("end")


async def audio_cases(rng, count):
    cases = []
    for n in range(count):
        rate, channels = rng.choice([8000, 11025, 16000, 24000, 7, 440]), rng.choice([1, 2, 3])
        frames = [0] * rng.randint(0, rate // 10 + 60)
        for _ in range(rng.randint(1, 4)):
            level, bias = rng.choice([0, 500, 566, 600, 3000, 40000]), rng.choice([0, 0, 1500, -30000])
            frames += [max(-32768, min(32767, bias + rng.randint(-level, level))) for _ in range(rng.randint(1, rate // 8 + 80))]
        data = b"".join(max(-32768, min(32767, f + rng.randint(-3, 3))).to_bytes(2, "little", signed=True)
                        for f in frames for _ in range(channels)) + b"\x07" * rng.choice([0, 0, 1, 3])
        m = FrameProcessorMetrics()
        m.set_core_metrics_data(M.MetricsData(processor="p"))
        await m.start_ttfb_metrics(start_time=1.0, report_only_initial_ttfb=False)
        await m.stop_ttfb_metrics(end_time=1.5)
        size, reported = rng.randint(101, 5000), None
        for i, at in enumerate(range(0, len(data), size)):
            frame = await m.process_ttfa_metrics(audio=data[at:at + size], sample_rate=rate, num_channels=channels)
            if frame:
                assert reported is None
                reported = {"chunk": i, "silence": frame.data[0].leading_silence, "ttfa": frame.data[0].ttfa}
        cases.append({"rate": rate, "channels": channels, "pcm": base64.b64encode(data).decode(), "size": size,
                      "onset": detect_speech_onset(data, rate, channels), "ttfa": reported})
    return cases


async def main(out, seed=7, count=60):
    rng = random.Random(seed)
    scripts = [*first_push_scripts(), *turn_scripts(), *blank_scripts(), *error_scripts(), *log_scripts(rng), *trace_scripts(rng),
               *(random_latency(rng, n) for n in range(count))]
    done = [await run(s.data) for s in scripts]
    with open(f"{out}/edges.json", "w") as f:
        f.write("[\n" + ",\n".join(json.dumps(s, separators=(",", ":")) for s in done) + "\n]\n")
    cases = await audio_cases(rng, max(count // 3, 1))
    with open(f"{out}/edge_audio.json", "w") as f:
        f.write("[\n" + ",\n".join(json.dumps(c, separators=(",", ":")) for c in cases) + "\n]\n")
    print(len(done), "scenarios,", sum(len(s["expected"]) for s in done), "reports,", len(cases), "audio cases,",
          sum(c["ttfa"] is not None for c in cases), "with speech", file=sys.stderr)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], *map(int, sys.argv[2:])))
