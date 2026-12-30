"""Compares runs of a bot that `bots_run.py` recorded: upstream's and this port's.

usage: python3 tools/oracle/bots_compare.py [--strict] <upstream.json> <port.json>
       python3 tools/oracle/bots_compare.py --digest <run.json> ...

Prints each difference in what the providers were asked, what the callers heard and were sent, the conversation at the
end, and the frames each processor pushed, in order. Ids that a run makes up, times, the names of the transports and how
far an interrupted story got do not count. `--strict` also compares the order of the frames across processors, which
depends on how upstream's tasks are scheduled. Exits with 1 if there is a difference.

`--digest` prints one object with what a comparison needs of each run, by file name. A digest can stand for the run.
"""
import difflib, json, re, sys
from pathlib import Path

from bots_voice import slot_of
from fake_providers import STORY as STORY_TEXT

MADE_UP = re.compile(r"[0-9a-f]{8}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{12}|\b(?:toolu|call|msg|item|resp|event|evt)_\w*\d+|\bpipecat_\w+_\d+|#\d+|(?<=\"segment_id\": )\d+|\d{4}-\d\d-\d\dT[\d:.]+(?:\+00:00|Z)")
NAMES = {
    "FastAPIWebsocketInputTransport": "input", "WebsocketInputTransport": "input", "FastAPIWebsocketOutputTransport": "output", "OutputTransport": "output",
    "WebsocketOutputTransport": "output", "PipelineWorker": "worker", "PipelineWorker::Source": "worker", "OpenAILLMService": "llm", "AnthropicLLMService": "llm",
}
# What only the HTTP library decides.
LIBRARY = {"user-agent", "accept", "accept-encoding", "connection", "content-length", "host", "x-stainless-*"}


# A story that is told until somebody interrupts.
STORY = re.compile(r"Once upon a time[^\"]*|(?<=\"audio_end_ms\": )\d+")

STORY_SENTENCES = [t.strip() for t in re.findall(r"[^.]+\.", STORY_TEXT)]
STORY_SLOTS = {slot_of(sentence) for sentence in STORY_SENTENCES}


def dump(v):
    return json.dumps(v, ensure_ascii=False, sort_keys=True)


def numbered(lines):
    """Lines with each made-up id replaced by its number of appearance."""
    seen = {}
    return [MADE_UP.sub(lambda m: f"<id{seen.setdefault(m.group(), len(seen) + 1)}>", STORY.sub("<some>", l)) for l in lines]


def brief(lines):
    """Requests to a model without what the one before had too: the tools, and the first messages."""
    out, before = [], {}
    for l in lines:
        if '"kind": "request"' in l and '"messages": ' in l:
            e = json.loads(l)
            body, now = e["body"], {k: list(v) if isinstance(v, list) else v for k, v in e["body"].items()}
            if before and body.get("tools") == before.get("tools"):
                body["tools"] = "as before"
            same = 0
            while before and same < min(len(before["messages"]), len(now["messages"])) and before["messages"][same] == now["messages"][same]:
                same += 1
            body["messages"] = [f"{same} as before"] * (same > 0) + now["messages"][same:]
            before, l = now, dump(e)
        out.append(l)
    return out


def asked(run):
    """What each service was sent, one list for each conversation with it."""
    links = {}
    for e in run["log"]:
        e = dict(e)
        body = e.get("body")
        if e["kind"] == "request":
            messages = body.get("messages") or [{}] if isinstance(body, dict) else [{}]
            key = (e["service"], dump(messages[1 if len(messages) > 1 and messages[0].get("role") == "system" else 0]) if e["service"] != "twilio" else e["path"])
        else:
            key = (e["service"], e["conn"])
        if e["kind"] == "audio":
            continue  # How much depends on the moment the call ended.
        if e["service"] == "elevenlabs" and e["kind"] == "message" and body.get("text") == "":
            continue  # Sent every ten seconds, whatever is going on.
        if e["service"] == "realtime" and body and body["type"] == "session.update" and len(links[key]) == 1:
            # Whether the context is there by the time the session is depends on who is quicker. If it isn't, another update follows.
            body["session"].pop("tools", None)
        e.pop("t"), e.pop("conn")
        if "headers" in e:
            e["headers"] = {k: v for k, v in e["headers"].items() if k not in LIBRARY and not k.startswith("x-stainless")}
        links.setdefault(key, []).append(dump(e))
    out = {}
    for (service, _), lines in links.items():
        out.setdefault(service, []).append(brief(numbered(lines)))
    return {service: sorted(groups) for service, groups in out.items()}


def pushed(run):
    """The frames of each call in order, as (processor, text). A broadcast frame counts once."""
    calls = {}
    for line in run["journal"]:
        call = calls.setdefault(line["call"], [])
        if "frame" in line:
            line = {k: NAMES.get(v, v) if k == "by" else v for k, v in line.items() if k not in ("call", "ms")}
            if line["frame"] in ("ErrorFrame", "TTSTextFrame") or line not in call[-4:]:
                call.append(line)
    return [call for _, call in sorted(calls.items())]


def told(lines):
    """Lines for frames. Words spoken together are one."""
    out = []
    for l in lines:
        if l["frame"] == "TTSTextFrame" and out and out[-1]["frame"] == "TTSTextFrame":
            out[-1]["text"] += " " + l["text"]
        else:
            out.append(dict(l))
    for l in out:
        words = " ".join(l.get("text", "").split())
        if len(words) > 20 and words in STORY_TEXT:
            l["text"] = "<some>"
        elif "text" in l:
            l["text"] = words
    out = [l for i, l in enumerate(out) if i == 0 or l != out[i - 1] or l.get("text") != "<some>"]
    return [STORY.sub("<some>", f"{l.pop('frame')} {l.pop('by')} {dump(l) if l else ''}".strip()) for l in out]


def events(run):
    """The frames of each processor, in order. Errors go the other way and overtake. A bot whose function has the call end
    says so from its tool in upstream and from the application here."""
    out = []
    for call in pushed(run):
        streams = {}
        for l in call:
            key = "application" if l["frame"] == "TTSSpeakFrame" else "errors" if l["frame"] == "ErrorFrame" else l["by"]
            streams.setdefault(key, []).append({**l, "by": key})
        # Sending into a lost connection fails for every bit of audio, however many there are.
        errors = streams.get("errors", [])
        streams["errors"] = [l for i, l in enumerate(errors) if i == 0 or l != errors[i - 1]]
        out.append([l for key in sorted(streams) for l in told(streams[key])])
    return out


def contexts(run):
    return [numbered([dump(m) for m in l["context"]]) for l in sorted(run["journal"], key=lambda l: l["call"]) if "context" in l]


def heard(run):
    """What each caller heard: which tones after which. Not how long, which depends on the moment of an interruption, nor
    where the pauses were, which depends on the load of the machine. Of a story, that it was told."""
    out = []
    for c in run["callers"]:
        tones = ["story" if tone in STORY_SLOTS else tone for turn in c["heard"] for tone, _ in turn]
        tones = [t for i, t in enumerate(tones) if i == 0 or t != tones[i - 1]]
        out.append(dump(tones) + dump({"problem": c["problem"], "clears": c["clears"], "closed": c["closed"], "sizes": sorted(c["sizes"])}))
    return out


def sent(run):
    """RTVI messages: those about the user, the model, the voice and the rest each in order. Of measurements, which there are of whom. How
    much is told of an interrupted story depends on the moment."""
    out = []
    for c in run["callers"]:
        streams = {}
        for m in c["messages"]:
            if m.get("type") == "bot-ready":
                m["data"]["about"].pop("library_version", None)
            if m.get("type") == "metrics":
                data = m.get("data") or {}
                m = {"type": "metrics", "data": {k: sorted({(x.get("processor", "").split("#")[0], x.get("model") or "") for x in v}) for k, v in data.items()}}
            else:
                m = {k: v for k, v in m.items() if k != "id"} | ({"id": "given"} if m.get("id") else {})
            kind = m.get("type", "")
            if any(sentence in dump(m) for sentence in STORY_SENTENCES):
                continue
            key = "bot-tts-text" if kind == "bot-tts-text" else  next((k for k in ("bot-llm", "bot-tts", "bot-output", "user", "metrics") if kind.startswith(k)), "other")
            if key == "metrics":
                key += " " + " ".join(sorted({x[0] for v in m["data"].values() for x in v}))
            streams.setdefault(key, []).append(m)
        for key in streams:
            if key.startswith("metrics"):
                streams[key] = sorted({dump(m): m for m in streams[key]}.values(), key=dump)
        out.append([l for key in sorted(streams) for l in numbered([dump(m) for m in streams[key]])])
    return out


def digest(run):
    """What a comparison needs of a run."""
    return run if "asked" in run else {
        "heard": heard(run), "asked": asked(run), "context": contexts(run), "messages": sent(run), "events": events(run),
        "strict": [told(call) for call in pushed(run)],
    }


def differences(up, port, strict=False):
    """The differences, by subject."""
    up, port, found = digest(up), digest(port), {}

    def compare(name, a, b):
        for i in range(max(len(a), len(b))):
            lines = [l for l in difflib.unified_diff(a[i] if i < len(a) else [], b[i] if i < len(b) else [], "upstream", "port", lineterm="", n=1)][2:]
            if lines:
                found[f"{name} {i + 1}"] = lines

    compare("heard", [up["heard"]], [port["heard"]])
    for service in sorted(up["asked"].keys() | port["asked"].keys()):
        compare(service, up["asked"].get(service, []), port["asked"].get(service, []))
    for name in ("context", "messages", "events", *(["strict"] if strict else [])):
        compare(name, up[name], port[name])
    return found


if __name__ == "__main__":
    options, paths = [a for a in sys.argv[1:] if a.startswith("--")], [a for a in sys.argv[1:] if not a.startswith("--")]
    runs = [json.load(open(p)) for p in paths]
    if "--digest" in options:
        print(json.dumps({Path(p).stem: {k: v for k, v in digest(r).items() if k != "strict"} for p, r in zip(paths, runs)}, ensure_ascii=False, indent=0))
        sys.exit()
    found = differences(*runs, strict="--strict" in options)
    for name, lines in found.items():
        print(f"== {name}")
        for l in lines:
            print("  " + l)
    sys.exit(1 if found else 0)
