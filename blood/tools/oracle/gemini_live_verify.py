"""Record more of upstream Gemini Live for the `pipecat.gemini_live` tests: what `gemini_live.py` does not draw.

    python tools/oracle/gemini_live_verify.py testdata/gemini_live/verify.json
    python tools/oracle/gemini_live_verify.py /elsewhere/all.json 100 [first seed]

Uses the server and the recorder of `gemini_live.py`. With a number of random scripts it writes every script with whole
setups, for a test to replay from elsewhere. The scripts add speculative turns, cancel tools, catch-all functions, text
replies, frames meant for other services, unusual text and unusual messages.
"""

import asyncio
import json
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from websockets.exceptions import ConnectionClosed  # noqa: E402

import gemini_live as g  # noqa: E402
from gemini_live import (  # noqa: E402
    CHAT, G38, GROUNDING, HI, LIVE1, OLD, SEARCH, THINK, USAGE, WEATHER, F, aggregated, audio, bot, call, content,
    done, drop, finish, handle, heard, say, send, sleep, spoke, user, written,
)

base_frame = g.make_frame
# `sleep(30.0)` has to outlast the time after which a connection counts as good.
g.REAL[30.0] = 2.2


def make_frame(step):
    kind = step["frame"]
    if kind == "context":
        return F.LLMContextFrame(g.make_context(step["context"]), speculation=step.get("speculation", False))
    if kind == "audio":
        return F.InputAudioRawFrame(
            audio=bytes([step.get("value", 1)]) * step["bytes"], sample_rate=step.get("rate", 16000),
            num_channels=step.get("channels", 1),
        )
    if kind == "turn_cancel":
        return F.UserTurnResponseCancelFrame()
    if kind == "speakers":
        return F.TTSMetadataFrame(service_name="tts", speakers=step["speakers"])
    if kind == "foreign_result":
        return F.FunctionCallResultFrame(function_name="other", tool_call_id=step["id"], arguments={}, result=step["result"])
    if kind == "foreign_stt_settings":
        return F.STTUpdateSettingsFrame(delta=g.stt_settings(step["delta"]), service=g.GeminiSTTService(api_key="k"))
    return base_frame(step)


g.make_frame = make_frame


def build(port, script):
    service = g.build_llm(port, script)
    register = service.register_function
    asked = {f["name"]: f for f in script.get("functions", [])}

    def registered(name, handler, **kw):
        kw["cancellable_by_llm"] = asked[name].get("cancellable_by_llm", False)
        register(name, handler, **kw)

    service.register_function = registered
    return service


FUNCTIONS = [
    {"name": "weather"},
    {"name": "search", "cancel_on_interruption": False, "cancellable_by_llm": True},
    {"name": None, "cancel_on_interruption": False},
]
TOOLS = {"tools": [WEATHER, SEARCH]}


def directed():
    out = []

    def add(name, steps, **kw):
        out.append({"name": name, "steps": steps, **kw})

    add("a speculative turn is held until it is confirmed", [
        send("context", context=CHAT), send("context", context=CHAT, speculation=True), audio(1), spoke("Yes."), done(USAGE),
        send("user_stopped"), spoke("More."), done(),
    ], metrics=True)
    add("a speculative turn is withdrawn", [
        send("context", context=CHAT), send("context", context=CHAT, speculation=True), audio(1), spoke("Yes."),
        send("turn_cancel"), spoke("No."), done(), audio(1), done(), send("turn_cancel"),
    ], metrics=True)
    add("a speculative turn calls no function", [
        send("context", context={**CHAT, **TOOLS}), send("context", context={**CHAT, **TOOLS}, speculation=True),
        call({"id": "c1", "name": "weather", "args": {}}), done(),
        call({"id": "c2", "name": "weather", "args": {}}),
    ], functions=FUNCTIONS)
    add("a held result, and a server's interruption", [
        send("context", context={**CHAT, **TOOLS}), call({"id": "c1", "name": "search", "args": {}}),
        send("context", context={**CHAT, **TOOLS}, speculation=True), spoke("A"), finish("c1", "ok"),
        spoke("B", interrupted=True), call({"id": "c2", "name": "weather", "args": {}}),
    ], functions=FUNCTIONS)
    for model in (OLD, G38, THINK):
        add(f"cancel tools {model.split('/')[1][:16]}", [
            send("context", context={**HI, **TOOLS}),
            call({"id": "c1", "name": "search", "args": {}}), call({"id": "x1", "name": "cancel_search", "args": {}}),
            call({"id": "c2", "name": "search", "args": {}}, {"id": "c3", "name": "search", "args": {"a": 1}}),
            call({"id": "x2", "name": "cancel_search", "args": {}}),
            call({"id": "x3", "name": "cancel_search", "args": {"tool_call_id": "c3"}}),
            finish("c2", "late"), call({"id": "x4", "name": "cancel_search"}),
            call({"id": "c4", "name": "anything", "args": {}}), send("interruption"), finish("c4", None),
        ], settings={"model": model}, functions=FUNCTIONS)
    add("frames for others", [
        send("speakers", speakers=["A", "B"]), send("context", context=HI),
        send("foreign_result", id="f1", result={"a": 1}), send("speech_control", start_secs=0.1),
    ])
    add("the wide preroll of a stereo microphone", [
        send("context", context=HI), send("audio", bytes=400, rate=100, channels=2, value=1),
        send("audio", bytes=40, rate=100, channels=2, value=2), send("user_started"), send("user_stopped"),
        send("audio", bytes=3, value=7), send("user_started"), send("user_started"),
    ], settings={"vad": {"disabled": True}})
    add("a preroll outlives a reconnection", [
        send("context", context=HI), send("audio", bytes=40), drop(), send("user_started"), drop(), send("audio", bytes=40),
        send("user_stopped"),
    ], settings={"vad": {"disabled": True}, "model": OLD})
    add("words in many scripts", [
        send("context", context=HI), heard("\u3000 \n안녕하세요. 반갑습니다"), heard("! नमस्ते। कैसे"), heard(" हो?"),
        heard("3."), heard("14 is pi. $5."), sleep(0.5), heard("\u00a0é"), heard("\U0001f600."), heard(" e.g."), heard(" this. "),
        heard("one… two. "), sleep(0.5),
    ])
    add("mixed parts", [
        send("context", context=HI),
        content(modelTurn={"parts": [{"text": "a", "inlineData": {"data": "AQA=", "mimeType": "audio/pcm;rate=24000"}}]}), done(),
        content(modelTurn={"parts": [{"text": "b", "thought": True, "inlineData": {"data": "AQA=", "mimeType": "audio/pcm"}}]}),
        content(modelTurn={"parts": [{"inlineData": {"data": "AQA="}}]}), done(),
        content(modelTurn={"parts": [{"executableCode": {"code": "1"}}]}, groundingMetadata={}), done(),
        content(interrupted=True, turnComplete=True, outputTranscription={"text": "z"}), content(generationComplete=True),
        spoke("q", interrupted=True), done({}), done({"promptTokenCount": 3}),
        done({"responseTokensDetails": [{"modality": "AUDIO"}], "cachedContentTokenCount": 0, "thoughtsTokenCount": 0}),
        say(serverContent={"turnComplete": False}, usageMetadata=USAGE),
    ], metrics=True)
    add("held, dropped and resumed", [
        send("context", context=HI), handle(), spoke("A"), done(interactionStatus="IN_PROGRESS"), drop(),
        send("append", messages=[user("x")]), done(), sleep(30.0), spoke("B"), done(interactionStatus="IN_PROGRESS"),
        done(interactionStatus="IN_PROGRESS"), send("cancel"),
    ], settings={"model": THINK})
    add("edits on both sides of a drop", [
        send("context", context=CHAT), send("append", messages=[user("a")], run_llm=True), drop(refusals=[500]),
        send("update", messages=[user("b"), bot("c")]), aggregated(1), send("append", messages=[bot("d")], run_llm=True),
        aggregated(), send("transform", transform="keep_last", n=1), aggregated(),
    ])
    add("the plain prompt again", [
        send("context", context=HI), send("settings", delta={"system_instruction": "Own"}),
        send("settings", delta={"system_instruction": "Other"}), send("settings", delta={"system_instruction": "Other", "voice": "Puck"}),
    ], options={"system_instruction": "Own"}, functions=FUNCTIONS)
    add("a normal close is a failure", [send("context", context=HI), handle("h7"), drop(1000, ""), drop(1001, "bye")])
    add("nothing is said of empty history", [
        send("context", context={"messages": []}), drop(), send("text", text="x"), send("context", context=HI, dir="up"), drop(),
    ])
    return out


WORDS = ["Yes.", " and", " then", "Ok!", " Mr.", " no?", "so", "\u3000", " 好。", "é", " $3.", "50 ", "...", "\n", " a.b", "?!"]


def scripts(count, first):
    out = []
    for seed in range(first, first + count):
        r = random.Random(seed)
        model = r.choice([OLD, LIVE1, G38, THINK, "gemini-3.1-flash-live-preview"])
        text = lambda: r.choice(WORDS)
        ids = iter(range(1, 1000))
        vertex = r.random() < 0.2
        usage = {("candidatesTokenCount" if vertex and k == "responseTokenCount" else k): v for k, v in USAGE.items()}
        running, failures, ended = [], 0, False
        steps = [send("context", context={**r.choice([HI, CHAT, {}]), **r.choice([{}, TOOLS])}, speculation=False)]
        if r.random() < 0.2:
            steps.insert(0, r.choice([send("user_started"), send("append", messages=[user("early")]), drop(), send("audio", bytes=20)]))
            failures = steps[0]["op"] == "drop"
        sticky = r.random() < 0.4
        for _ in range(r.randint(10, 22)):
            kind = r.choice(["say"] * 7 + ["send"] * 6 + ["call", "call", "finish", "finish", "drop", "held", "held", "sleep", "spec"])
            if kind == "say":
                steps.append(r.choice([
                    audio(r.choice([1, 24])), spoke(text()), heard(text()), heard(text()), done(), done(usage), written("t", thought=True),
                    written(text()), content(interrupted=True), handle(f"h{next(ids)}", r.random() < 0.7),
                    spoke(text(), turnComplete=True), spoke(text(), interrupted=True),
                    heard(text(), outputTranscription={"text": text()}), content(groundingMetadata=GROUNDING),
                    spoke(text(), groundingMetadata=GROUNDING),
                    content(interrupted=True, turnComplete=True, interactionStatus="IDLE"),
                    say(goAway={"timeLeft": "5s"}), say(toolCallCancellation={"ids": ["c1"]}),
                ]))
            elif kind == "held":
                steps.append(r.choice([
                    done(interactionStatus="IN_PROGRESS"), content(interactionStatus="IDLE"), done(interactionStatus="IDLE"),
                    spoke(text(), interactionStatus="IN_PROGRESS"), content(interactionStatus="REQUIRES_ACTION", interrupted=True),
                ]))
            elif kind == "spec":
                steps.append(r.choice([send("context", context=HI, speculation=True), send("turn_cancel"), send("user_stopped")]))
            elif kind == "send":
                steps.append(r.choice([
                    send("audio", bytes=r.choice([0, 64, 9000])), send("text", text=text()), send("user_started"), send("user_stopped"),
                    send("interruption"), send("append", messages=[user(f"m{next(ids)}"), bot("b")], run_llm=True),
                    send("append", messages=[{"role": "developer", "content": f"d{next(ids)}"}]),
                    aggregated(r.choice([0, 1, 100])), send("configure", skip_tts=r.random() < 0.5),
                    send("update", messages=[user(f"u{next(ids)}")]), send("transform", transform="keep_last", n=1),
                    send("speech_control", start_secs=r.choice([0.0, 0.2])), send("bot_started"), send("set_tools", tools=[]),
                ]))
                if steps[-1]["frame"] == "interruption":
                    running = [i for i in running if i[1] != "weather"]
            elif kind == "call":
                names = [r.choice(["weather", "search", "other"]) for _ in range(r.choice([1, 1, 2]))]
                calls = [{"id": f"c{next(ids)}", "name": n, "args": {"city": "x"}} for n in names]
                steps.append(call(*calls))
                running += [(c["id"], c["name"]) for c in calls]
            elif kind == "finish" and running:
                id, name = running[r.randrange(len(running))]
                last = name == "weather" or r.random() < 0.6
                if last:
                    running.remove((id, name))
                extra = {} if last else {"is_final": False}
                if r.random() < 0.3:
                    extra["run_llm"] = r.random() < 0.5
                steps.append(finish(id, r.choice(["ok", {"a": 1}, None, 1.5, [], "é"]), **extra))
            elif kind == "drop" and failures < 2:
                failures += 1
                steps.append(drop())
            elif kind == "sleep":
                steps.append(sleep(r.choice([0.5, 0.5, 30.0])))
        if r.random() < 0.6:
            steps.append(send(r.choice(["end", "end", "cancel"])))
            steps += r.choice([[], [done()], [sleep(30.0)], [send("interruption")]])
        out.append({
            "name": f"verify {seed}", "steps": steps, "metrics": r.random() < 0.5, "vertex": vertex,
            "settings": {"model": model, "modalities": r.choice(["AUDIO", "AUDIO", "TEXT"]), **({"vad": {"disabled": True}} if r.random() < 0.4 else {})},
            "options": {"inference_on_context_initialization": r.random() < 0.6, **({"system_instruction": "Own"} if sticky else {})},
            "functions": FUNCTIONS,
        })
    return out


# What the tests replay. The rest and the random scripts are for a check by hand, as they take much room.
RECORDED = [
    "a speculative turn is held until it is confirmed", "a speculative turn is withdrawn", "a speculative turn calls no function",
    "a held result, and a server's interruption", "the wide preroll of a stereo microphone", "the plain prompt again",
]


async def attempt(script):
    try:
        return await g.run_script(script, build)
    except (KeyError, ConnectionClosed) as e:
        # The script finishes a call that its own earlier steps ended or never let start, or the session is over.
        print("left out", script["name"], repr(e))


async def main():
    out, count, first = Path(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 0, int(sys.argv[3]) if len(sys.argv) > 3 else 1000
    g.logger.remove()
    chosen = directed() + scripts(count, first) if count else [s for s in directed() if s["name"] in RECORDED]
    rows = [r for r in [await attempt(s) for s in chosen] if r]
    for r in rows:
        if count:
            r["whole_setups"] = True
        else:
            for entry in r["record"]:
                if "sent" in entry:
                    entry["sent"] = [g.brief(m) for m in entry["sent"]]
    out.write_text("[\n" + ",\n".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) for r in rows) + "\n]\n")
    print(len(rows), out.stat().st_size)


if __name__ == "__main__":
    asyncio.run(main())
