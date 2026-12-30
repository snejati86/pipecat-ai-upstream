#!/usr/bin/env python3
"""Stand-ins for the providers a voice bot talks to, all on one port of 127.0.0.1 and with the standard library alone.

usage: python3 tools/oracle/fake_providers.py [port]

Prints `{"port": N}` and runs until its standard input closes. Each provider speaks its real wire format, below its name:

    ws   /deepgram/v1/listen                                Deepgram's streaming API
    POST /openai/v1/chat/completions                        OpenAI's, streaming
    ws   /openai/v1/realtime                                OpenAI's Realtime API, with server VAD
    ws   /cartesia/tts/websocket                            Cartesia's contexts, with word timestamps
    POST /anthropic/v1/messages                             Anthropic's, streaming
    ws   /elevenlabs/v1/text-to-speech/<voice>/multi-stream-input
    POST /twilio/2010-04-01/Accounts/<sid>/Calls/<sid>.json

What the user says is recognized from the sound (`bots_voice`), the model's answers follow from the conversation it is sent
(`think`), and speech has a tone that tells which text it is. Everything received is noted. The harness has its own calls:

    GET  /log       what came in, oldest first
    POST /control   {"drop": service} cuts its connections, {"fail": service, "status": n, "times": n, "after": n} makes
                    requests or handshakes fail, {"stall": service, "secs": s} delays an answer,
                    {"pace": s} sets the time a model takes for each word, {"spoil": share} makes nonsense of that share of
                    what the providers send, and {"forget": true} empties the log
"""
import asyncio, base64, json, random, re, sys, time
from urllib.parse import parse_qsl, urlsplit

from bots_voice import LINES, loud, recognize_line, slot_of, speak
from bots_spoil import spoil, spoil_bytes
from live_peer import TEXT, Closed, MiniWs, accept_key, read_head

LOG = []
SOCKETS = {}
FAILURES = {}
STALLS = {}
HITS = {}
CONNECTIONS = 0
PACE = [0.004]
SPOIL = [0.0]

STORY = (
    "Once upon a time there was a lighthouse on a very small island. "
    "Every night the keeper climbed one hundred and twelve steps to light the lamp. "
    "One winter the ships stopped coming, and the keeper began to write letters to the sea. "
    "The sea answered with shells, with driftwood, and once with a green glass bottle. "
    "Inside the bottle was a map of a place that nobody had ever drawn before."
)


# Text that is hard to cut into sentences and to tell words of.
SMALL_PRINT = 'Dr. Smith charges $4.50 for a "caf\u00e9 cr\u00e8me", i.e. 3.5% more. Is that *really* fair?! \u00dcber 1,000 guests said: yes \U0001f600! \u4f60\u597d\u3002 Bye'


def note(service, conn, kind, **more):
    LOG.append({"t": round(time.monotonic(), 4), "service": service, "conn": conn, "kind": kind, **more})


def plain(content):
    """The text of a message's content, in any provider's shape."""
    if isinstance(content, str):
        return content
    return " ".join(p.get("text") or p.get("transcript") or "" for p in content or [] if isinstance(p, dict))


def think(messages):
    """What the model says: `("say", text)`, `("call", name, arguments)`, or `("mix", text, [(name, arguments), ..])`. `messages` are `(role, text)`; a function's
    result has the role `tool` and the text `name result`."""
    role, last = messages[-1] if messages else ("developer", "")
    everything = " ".join(t for _, t in messages)
    if role == "tool":
        name, _, result = last.partition(" ")
        if name == "get_current_weather":
            try:
                r = json.loads(result)
                return "say", f"It is {r['temperature']} degrees in {r['location']}, and the sky is {r['conditions']}."
            except (ValueError, KeyError, TypeError):
                return "say", "I could not find out about the weather."
        if name == "get_delivery_estimate":
            return "say", "It takes about half an hour."
        return "say", "All right."
    if "introduce yourself" in last:
        known = re.search(r"caller's name is (\w+)", everything)
        return "say", f"Hello{' ' + known[1] if known else ''}, this is the Blue Harbor line. How can I help you today?"
    if "Greet the caller" in last:
        return "say", "Hi there! Would you like pizza or sushi today?"
    if "roll count" in last:
        return "say", "How many rolls, and of what kind?"
    if "pizza's size" in last:
        return "say", "What size and kind of pizza would you like?"
    if "Say the order back" in last:
        return "say", "So that is one large pepperoni, twenty dollars. Is that right?"
    if "Thank the caller" in last:
        return "say", "Thank you for your order. Goodbye."
    said = [l for l in LINES if last.strip().endswith(l)]
    answers = {
        "What is the weather in Lisbon?": ("call", "get_current_weather", {"location": "Lisbon", "format": "celsius"}),
        "Tell me a long story.": ("say", STORY),
        "Wait, stop.": ("say", "Okay, I stopped."),
        "Thank you.": ("say", "You are welcome."),
        "Goodbye.": ("call", "end_call", {}),
        "Cause a small problem.": ("say", "That went well after all."),
        "Cause a big problem.": ("say", "This is never said."),
        "I would like a pizza.": ("call", "choose_pizza", {}),
        "A large pepperoni, please.": ("call", "select_pizza_order", {"size": "large", "pizza_type": "pepperoni"}),
        "Yes, that is right.": ("call", "complete_order", {}),
        "Hello?": ("say", "Yes, I am here."),
        "Read me the small print.": ("say", SMALL_PRINT),
        "What is the weather on Mars?": ("call", "get_current_weather", {"location": "Mars"}),
        "Do something odd.": ("call", "open_the_pod_bay_doors", {"why": "caf\u00e9 \U0001f600"}),
        "Compare two cities.": ("mix", "", [("get_current_weather", {"location": "Lisbon", "format": "celsius"}), ("get_current_weather", {"location": "Reno", "format": "fahrenheit"})]),
        "Look it up while you talk.": ("mix", "One moment, I will look.", [("get_current_weather", {"location": "Oslo", "format": "celsius"})]),
        "Say nothing.": ("say", ""),
        "Sushi for me, please.": ("call", "choose_sushi", {}),
        "Far too many rolls.": ("call", "select_sushi_order", {"count": 4611686018427387904, "roll_type": "dragon"}),
        "No, change it.": ("call", "revise_order", {}),
        "How long does it take?": ("call", "get_delivery_estimate", {}),
    }
    if said and said[0] == "What did I just ask you?":
        asked = [t for r, t in messages[:-1] if r == "user"]
        return "say", f"Before that you said: {asked[-1]}" if asked else "You had not asked me anything."
    return answers[said[0]] if said else ("say", "I did not catch that.")


def calls_of(what):
    """The functions of an answer that is not only text."""
    return what[2] if what[0] == "mix" else [what[1:]]


def pieces(text):
    """A model's text, in tokens."""
    return re.findall(r"\s*\S+", text)


def speech_ms(text):
    """How long the fake voices take for a text."""
    return max(300, 45 * len(text.strip()))


async def stalled(service):
    if service in STALLS:
        await asyncio.sleep(STALLS.pop(service))


def failing(service):
    """The status to refuse a request with, if one is due."""
    f = FAILURES.get(service)
    if not f:
        return None
    if f.get("after", 0) > 0:
        f["after"] -= 1
        return None
    f["times"] = f.get("times", 1) - 1
    if f["times"] <= 0:
        del FAILURES[service]
    return f["status"]


# ---- Deepgram ----


async def deepgram(ws, conn, query):
    rate = int(query.get("sample_rate", 16000))
    interim = query.get("interim_results") == "true"
    state = {"speech": b"", "quiet": 0.0, "at": 0.0, "began": 0.0, "interims": 0, "bytes": 0}

    async def results(text, final, finalize=False):
        words, step = [], 0.3
        for i, w in enumerate(text.split()):
            words.append({"word": re.sub(r"\W", "", w).lower(), "start": state["began"] + i * step, "end": state["began"] + (i + 1) * step, "confidence": 0.99, "punctuated_word": w})
        await ws.send(json.dumps({
            "type": "Results", "channel_index": [0, 1], "duration": round(state["at"] - state["began"], 3), "start": round(state["began"], 3),
            "is_final": final, "speech_final": final, "channel": {"alternatives": [{"transcript": text, "confidence": 0.99 if text else 0.0, "words": words}]},
            "metadata": {"request_id": f"fake-{conn}", "model_info": {"name": "fake", "version": "1", "arch": "nova-3"}, "model_uuid": "0"}, "from_finalize": finalize,
        }))

    def heard():
        slot = recognize_line(state["speech"], rate)
        state["speech"], state["quiet"], state["interims"] = b"", 0.0, 0
        return LINES[slot] if slot is not None and slot < len(LINES) else ""

    try:
        while True:
            m = await ws.recv()
            if isinstance(m, str):
                note("deepgram", conn, "message", body=json.loads(m))
                kind = json.loads(m)["type"]
                if kind == "Finalize":
                    text = heard()
                    await asyncio.sleep(0.05)
                    await stalled("deepgram")
                    await results(text, True, True)
                elif kind == "CloseStream":
                    await ws.send(json.dumps({"type": "Metadata", "request_id": f"fake-{conn}", "duration": round(state["at"], 3), "channels": 1}))
                    await ws.close(1000)
                    return
                continue
            state["bytes"] += len(m)
            state["at"] += len(m) / 2 / rate
            if loud(m):
                if not state["speech"]:
                    state["began"] = state["at"]
                state["speech"] += m
                state["quiet"] = 0.0
            elif state["speech"]:
                state["speech"] += m
                state["quiet"] += len(m) / 2 / rate
            spoken = len(state["speech"]) / 2 / rate
            if interim and spoken >= 0.4 and state["interims"] == 0:
                state["interims"] = 1
                slot = recognize_line(state["speech"][rate // 5 * 2:], rate)
                if slot is not None and slot < len(LINES):
                    words = LINES[slot].split()
                    await results(" ".join(words[: max(1, len(words) // 2)]), False)
            # Without a `Finalize`, silence ends the utterance.
            if state["speech"] and state["quiet"] >= 1.0:
                await results(heard(), True)
    finally:
        note("deepgram", conn, "audio", bytes=state["bytes"], rate=rate)


# ---- Chat Completions ----


async def chat(conn, headers, body, reply, chunked):
    messages = []
    names = {c["id"]: c["function"]["name"] for m in body["messages"] for c in m.get("tool_calls") or []}
    for m in body["messages"]:
        text = plain(m.get("content"))
        messages.append((m["role"], f"{names.get(m['tool_call_id'])} {text}" if m["role"] == "tool" else text))
    last = messages[-1][1] if messages else ""
    HITS[last] = HITS.get(last, 0) + 1
    status = failing("openai")
    if last.endswith("Cause a small problem.") and HITS[last] == 1:
        status = 500
    if last.endswith("Cause a big problem."):
        status = 400
    if status:
        reply(status, json.dumps({"error": {"message": f"The fake model failed with {status}.", "type": "invalid_request_error" if status == 400 else "server_error", "param": None, "code": None}}).encode())
        return
    await stalled("openai")
    what = think(messages)
    base = {"id": f"chatcmpl-{conn}", "object": "chat.completion.chunk", "created": 1700000000, "model": body["model"], "service_tier": "default", "system_fingerprint": "fp_fake"}

    async def event(choices, **more):
        await chunked(f"data: {json.dumps({**base, 'choices': choices, 'usage': None, **more})}\n\n".encode())

    def delta(d, finish=None):
        return [{"index": 0, "delta": d, "logprobs": None, "finish_reason": finish}]

    await asyncio.sleep(0.05)
    if what[0] == "say":
        await event(delta({"role": "assistant", "content": "", "refusal": None}))
        for p in pieces(what[1]):
            await event(delta({"content": p}))
            await asyncio.sleep(PACE[0])
        await event(delta({}, "stop"))
    else:
        for p in pieces(what[1]) if what[0] == "mix" else []:
            await event(delta({"content": p}))
        for i, (name, arguments) in enumerate(calls_of(what)):
            call = f"call_{name}_{len(messages)}{i or ''}"
            await event(delta({"role": "assistant", "content": None, "tool_calls": [{"index": i, "id": call, "type": "function", "function": {"name": name, "arguments": ""}}], "refusal": None}))
            for p in re.findall(r".{1,7}", json.dumps(arguments)):
                await event(delta({"tool_calls": [{"index": i, "function": {"arguments": p}}]}))
        await event(delta({}, "tool_calls"))
    if (body.get("stream_options") or {}).get("include_usage"):
        used = len(pieces(" ".join(t for _, t in messages)))
        out = len(pieces(what[1]))
        await event([], usage={"prompt_tokens": used, "completion_tokens": out, "total_tokens": used + out, "prompt_tokens_details": {"cached_tokens": 0, "audio_tokens": 0}, "completion_tokens_details": {"reasoning_tokens": 0, "audio_tokens": 0}})
    await chunked(b"data: [DONE]\n\n")
    await chunked(None)


# ---- Messages ----


async def messages_api(conn, headers, body, reply, chunked):
    messages, names = [], {}
    for m in body["messages"]:
        content = m["content"] if isinstance(m["content"], list) else [{"type": "text", "text": m["content"]}]
        for block in content:
            if block["type"] == "tool_use":
                names[block["id"]] = block["name"]
            elif block["type"] == "tool_result":
                messages.append(("tool", f"{names.get(block['tool_use_id'])} {plain(block['content'])}"))
            elif block["type"] == "text":
                messages.append((m["role"], block["text"]))
    if body.get("system"):
        messages.insert(0, ("system", plain(body["system"])))
    status = failing("anthropic")
    if status:
        reply(status, json.dumps({"type": "error", "error": {"type": "api_error", "message": f"The fake model failed with {status}."}}).encode())
        return
    await stalled("anthropic")
    what = think(messages)

    async def event(kind, **more):
        await chunked(f"event: {kind}\ndata: {json.dumps({'type': kind, **more})}\n\n".encode())

    used = len(pieces(" ".join(t for _, t in messages)))
    await asyncio.sleep(0.05)
    await event("message_start", message={"id": f"msg_{conn}", "type": "message", "role": "assistant", "model": body["model"], "content": [], "stop_reason": None, "stop_sequence": None, "usage": {"input_tokens": used, "cache_creation_input_tokens": 0, "cache_read_input_tokens": 0, "output_tokens": 1}})
    if what[0] == "say":
        await event("content_block_start", index=0, content_block={"type": "text", "text": ""})
        await event("ping")
        for p in pieces(what[1]):
            await event("content_block_delta", index=0, delta={"type": "text_delta", "text": p})
            await asyncio.sleep(PACE[0])
        await event("content_block_stop", index=0)
    else:
        index = 0
        if what[0] == "mix" and what[1]:
            await event("content_block_start", index=0, content_block={"type": "text", "text": ""})
            for p in pieces(what[1]):
                await event("content_block_delta", index=0, delta={"type": "text_delta", "text": p})
            await event("content_block_stop", index=0)
            index = 1
        for i, (name, arguments) in enumerate(calls_of(what), index):
            await event("content_block_start", index=i, content_block={"type": "tool_use", "id": f"toolu_{name}_{len(messages)}{i - index or ''}", "name": name, "input": {}})
            for p in re.findall(r".{1,7}", json.dumps(arguments)) if arguments else [""]:
                await event("content_block_delta", index=i, delta={"type": "input_json_delta", "partial_json": p})
            await event("content_block_stop", index=i)
    await event("message_delta", delta={"stop_reason": "end_turn" if what[0] == "say" else "tool_use", "stop_sequence": None}, usage={"output_tokens": len(pieces(what[1]))})
    await event("message_stop")
    await chunked(None)


# ---- Cartesia ----


async def cartesia(ws, conn, query):
    contexts, tasks = {}, []

    async def generate(cid, queue):
        """One context: its texts in order, on one clock."""
        elapsed = 0.0
        while True:
            m = await queue.get()
            rate, text = m["output_format"]["sample_rate"], m["transcript"]
            base = {"context_id": cid, "status_code": 206, "done": False}
            if text.strip():
                await stalled("cartesia")
                await asyncio.sleep(0.06)
                ms = speech_ms(text)
                audio = speak(slot_of(text), ms, rate, 180)
                words = text.split()
                each = ms / 1000 / len(words)
                size = rate // 10 * 2
                for i in range(0, len(audio), size):
                    await ws.send(json.dumps({"type": "chunk", **base, "data": base64.b64encode(audio[i : i + size]).decode(), "step_time": 10.0}))
                    if i == 0 and m.get("add_timestamps"):
                        starts = [round(elapsed + k * each, 3) for k in range(len(words))]
                        await ws.send(json.dumps({"type": "timestamps", **base, "word_timestamps": {"words": words, "start": starts, "end": [round(s + each, 3) for s in starts]}}))
                    await asyncio.sleep(0.02)
                elapsed += ms / 1000
                await ws.send(json.dumps({"type": "flush_done", **base, "flush_done": True, "flush_id": 1}))
            if not m["continue"]:
                await ws.send(json.dumps({**base, "type": "done", "done": True, "status_code": 200}))
                contexts.pop(cid, None)
                return

    try:
        while True:
            m = json.loads(await ws.recv())
            note("cartesia", conn, "message", body=m)
            cid = m["context_id"]
            if m.get("cancel"):
                if cid in contexts:
                    contexts.pop(cid)[1].cancel()
                continue
            if cid not in contexts:
                queue = asyncio.Queue()
                contexts[cid] = (queue, asyncio.create_task(generate(cid, queue)))
                tasks.append(contexts[cid][1])
            contexts[cid][0].put_nowait(m)
    finally:
        for t in tasks:
            t.cancel()


# ---- ElevenLabs ----


async def elevenlabs(ws, conn, query):
    rate = int(query["output_format"].split("_")[1])
    contexts, tasks = {}, []

    async def generate(cid, queue):
        first = True
        while True:
            m = await queue.get()
            if m.get("close_context"):
                await ws.send(json.dumps({"isFinal": True, "contextId": cid}))
                contexts.pop(cid, None)
                return
            text = m.get("text", "")
            if not text.strip():
                continue
            await stalled("elevenlabs")
            await asyncio.sleep(0.06)
            ms = speech_ms(text)
            audio = speak(slot_of(text), ms, rate, 180)
            each = ms // len(text)
            size = rate // 10 * 2
            for i in range(0, len(audio), size):
                message = {"audio": base64.b64encode(audio[i : i + size]).decode(), "isFinal": None, "alignment": None, "normalizedAlignment": None, "contextId": cid}
                if i == 0:
                    chars = list(text)
                    message["alignment"] = {"chars": chars, "charStartTimesMs": [k * each for k in range(len(chars))], "charDurationsMs": [each] * (len(chars) - 1) + [ms - each * (len(chars) - 1)]}
                    message["normalizedAlignment"] = message["alignment"]
                await ws.send(json.dumps(message))
                await asyncio.sleep(0.02)

    try:
        while True:
            m = json.loads(await ws.recv())
            note("elevenlabs", conn, "message", body=m)
            if m.get("close_socket"):
                await ws.close(1000)
                return
            cid = m.get("context_id")
            if cid is None:
                continue
            if cid not in contexts:
                if m.get("close_context") or m.get("flush"):
                    continue
                queue = asyncio.Queue()
                contexts[cid] = (queue, asyncio.create_task(generate(cid, queue)))
                tasks.append(contexts[cid][1])
            contexts[cid][0].put_nowait(m)
    finally:
        for t in tasks:
            t.cancel()


# ---- OpenAI Realtime ----


async def realtime(ws, conn, query):
    """Server VAD, transcription, spoken answers and function calls, one response at a time."""
    rate = 24000
    count = [0]
    session = {"type": "realtime", "object": "realtime.session", "id": f"sess_{conn}", "model": query.get("model"), "output_modalities": ["audio"], "instructions": "", "tools": [], "tool_choice": "auto"}
    items, order = {}, []
    hearing = {"speech": b"", "quiet": 0.0, "ms": 0.0, "item": None, "bytes": 0}
    now = {"task": None, "response": None, "item": None, "text": ""}

    def fresh(prefix):
        count[0] += 1
        return f"{prefix}_{conn}_{count[0]}"

    # Events held back to go out in one piece.
    held = []

    async def tell(kind, **more):
        text = json.dumps({"type": kind, "event_id": fresh("event"), **more})
        if not held:
            return await ws.send(text)
        held.append(ws.frame(TEXT, text.encode()))
        if kind == "response.done":
            ws.writer.write(b"".join(held))
            held.clear()
            await ws.writer.drain()

    async def add(item, done=True):
        previous = order[-1] if order else None
        items[item["id"]] = item
        order.append(item["id"])
        await tell("conversation.item.added", previous_item_id=previous, item=item)
        if done:
            await tell("conversation.item.done", previous_item_id=previous, item=item)

    def history():
        names = {i["call_id"]: i["name"] for i in items.values() if i["type"] == "function_call"}
        out = [("system", session["instructions"])] if session.get("instructions") else []
        for i in order:
            i = items[i]
            if i["type"] == "message":
                out.append((i["role"], plain(i["content"])))
            elif i["type"] == "function_call_output":
                out.append(("tool", f"{names.get(i['call_id'])} {i['output']}"))
        return out

    def usage(text):
        n = len(pieces(" ".join(t for _, t in history())))
        o = len(pieces(text))
        return {"total_tokens": n + o, "input_tokens": n, "output_tokens": o, "input_token_details": {"cached_tokens": 0, "text_tokens": n, "audio_tokens": 0}, "output_token_details": {"text_tokens": o, "audio_tokens": 0}}

    async def respond():
        rid = fresh("resp")
        now["response"] = rid
        response = {"object": "realtime.response", "id": rid, "status": "in_progress", "status_details": None, "output": [], "output_modalities": ["audio"], "usage": None}
        await tell("response.created", response=response)
        await stalled("realtime")
        await asyncio.sleep(0.05)
        what = think(history())
        iid = fresh("item")
        if what[0] != "say":
            for index, (name, arguments) in enumerate(calls_of(what)):
                if index:
                    iid = fresh("item")
                item = {"id": iid, "object": "realtime.item", "type": "function_call", "status": "in_progress", "name": name, "call_id": fresh("call"), "arguments": ""}
                place = {"response_id": rid, "output_index": index}
                await tell("response.output_item.added", **place, item=item)
                await add(item, done=False)
                arguments = json.dumps(arguments)
                held.append(b"")  # The end of such a response comes at once.
                await tell("response.function_call_arguments.delta", **place, item_id=iid, call_id=item["call_id"], delta=arguments)
                await tell("response.function_call_arguments.done", **place, item_id=iid, call_id=item["call_id"], name=name, arguments=arguments)
                item = {**item, "status": "completed", "arguments": arguments}
                items[iid] = item
                await tell("conversation.item.done", previous_item_id=None, item=item)
                await tell("response.output_item.done", **place, item=item)
        else:
            text = what[1]
            item = {"id": iid, "object": "realtime.item", "type": "message", "status": "in_progress", "role": "assistant", "content": []}
            now["item"] = iid
            place = {"response_id": rid, "output_index": 0}
            part = {**place, "item_id": iid, "content_index": 0}
            await tell("response.output_item.added", **place, item=item)
            await add(item, done=False)
            await tell("response.content_part.added", **part, part={"type": "audio", "transcript": ""})
            due = time.monotonic()
            for sentence in re.findall(r"[^.?!]+[.?!]\s*", text):
                for p in pieces(sentence):
                    await tell("response.output_audio_transcript.delta", **part, delta=p)
                audio = speak(slot_of(sentence), speech_ms(sentence), rate, 180)
                for i in range(0, len(audio), 9600):
                    await tell("response.output_audio.delta", **part, delta=base64.b64encode(audio[i : i + 9600]).decode())
                    # By the clock, so that a story is told before it is interrupted on a slow machine too.
                    due += 0.02
                    await asyncio.sleep(max(0, due - time.monotonic()))
            item = {**item, "status": "completed", "content": [{"type": "output_audio", "transcript": text}]}
            items[iid] = item
            await tell("response.output_audio.done", **part)
            await tell("response.output_audio_transcript.done", **part, transcript=text)
            await tell("response.content_part.done", **part, part={"type": "audio", "transcript": text})
            await tell("conversation.item.done", previous_item_id=None, item=item)
            await tell("response.output_item.done", **place, item=item)
        now["task"] = now["response"] = None
        await tell("response.done", response={**response, "status": "completed", "output": [item], "usage": usage(what[1])})

    async def cancel():
        if now["task"]:
            now["task"].cancel()
            rid, now["task"], now["response"] = now["response"], None, None
            await asyncio.sleep(0.05)  # So that it doesn't depend on the bot's haste what it learns first.
            await tell("response.done", response={"object": "realtime.response", "id": rid, "status": "cancelled", "status_details": {"type": "cancelled", "reason": "turn_detected"}, "output": [], "output_modalities": ["audio"], "usage": usage("")})

    async def hear(pcm):
        hearing["bytes"] += len(pcm)
        hearing["ms"] += len(pcm) / 2 / rate * 1000
        detects = ((session.get("audio") or {}).get("input") or {}).get("turn_detection", True)
        if loud(pcm):
            hearing["speech"] += pcm
            hearing["quiet"] = 0.0
            if detects and hearing["item"] is None and len(hearing["speech"]) >= rate // 5 * 2:
                hearing["item"] = fresh("item")
                await tell("input_audio_buffer.speech_started", audio_start_ms=int(hearing["ms"]), item_id=hearing["item"])
                await cancel()
        elif hearing["speech"]:
            hearing["quiet"] += len(pcm) / 2 / rate
            if hearing["quiet"] >= 0.3:
                pcm, hearing["speech"], iid = hearing["speech"], b"", hearing["item"]
                hearing["item"] = None
                if iid:
                    await commit(iid, pcm)

    async def commit(iid, pcm):
        slot = recognize_line(pcm, rate)
        text = LINES[slot] if slot is not None and slot < len(LINES) else ""
        await tell("input_audio_buffer.speech_stopped", audio_end_ms=int(hearing["ms"]), item_id=iid)
        await tell("input_audio_buffer.committed", previous_item_id=order[-1] if order else None, item_id=iid)
        item = {"id": iid, "object": "realtime.item", "type": "message", "status": "completed", "role": "user", "content": [{"type": "input_audio", "transcript": None}]}
        await add(item)
        items[iid] = {**item, "content": [{"type": "input_audio", "transcript": text}]}
        now["task"] = asyncio.create_task(respond())
        if ((session.get("audio") or {}).get("input") or {}).get("transcription"):
            await asyncio.sleep(0.02)
            for p in pieces(text):
                await tell("conversation.item.input_audio_transcription.delta", item_id=iid, content_index=0, delta=p)
            await tell("conversation.item.input_audio_transcription.completed", item_id=iid, content_index=0, transcript=text, usage={"type": "duration", "seconds": 1})

    await tell("session.created", session=session)
    try:
        while True:
            m = json.loads(await ws.recv())
            kind = m["type"]
            if kind == "input_audio_buffer.append":
                await hear(base64.b64decode(m["audio"]))
                continue
            note("realtime", conn, "message", body=m)
            if kind == "session.update":
                session.update(m["session"])
                await tell("session.updated", session=session)
            elif kind == "conversation.item.create":
                await add({"object": "realtime.item", "status": "completed", **m["item"]})
            elif kind == "conversation.item.truncate":
                i = items.get(m["item_id"])
                if i:
                    items[m["item_id"]] = {**i, "content": [{"type": "output_audio", "transcript": ""}]}
                    await tell("conversation.item.truncated", item_id=m["item_id"], content_index=m["content_index"], audio_end_ms=m["audio_end_ms"])
            elif kind == "conversation.item.delete":
                items.pop(m["item_id"], None)
                if m["item_id"] in order:
                    order.remove(m["item_id"])
                    await tell("conversation.item.deleted", item_id=m["item_id"])
            elif kind == "response.create":
                if now["task"]:
                    await tell("error", error={"type": "invalid_request_error", "code": "conversation_already_has_active_response", "message": "Conversation already has an active response in progress.", "param": None, "event_id": m.get("event_id")})
                else:
                    now["task"] = asyncio.create_task(respond())
            elif kind == "response.cancel":
                if now["task"]:
                    await cancel()
                else:
                    await tell("error", error={"type": "invalid_request_error", "code": "response_cancel_not_active", "message": "Cancellation failed: no active response found", "param": None, "event_id": m.get("event_id")})
            elif kind == "input_audio_buffer.clear":
                hearing["speech"] = b""
                await tell("input_audio_buffer.cleared")
            elif kind == "input_audio_buffer.commit":
                pcm, hearing["speech"] = hearing["speech"], b""
                iid, hearing["item"] = hearing["item"] or fresh("item"), None
                await commit(iid, pcm)
    finally:
        note("realtime", conn, "audio", bytes=hearing["bytes"], rate=rate)
        if now["task"]:
            now["task"].cancel()


# ---- the server ----


class SpoiltWs(MiniWs):
    """A connection of a provider that sends nonsense when told to."""

    def frame(self, op, data, fin=True):
        if SPOIL[0] and op == TEXT and random.random() < SPOIL[0]:
            op, data = spoil(random, op, data)
        return super().frame(op, data, fin)


SOCKET_ROUTES = {"/deepgram/v1/listen": ("deepgram", deepgram), "/openai/v1/realtime": ("realtime", realtime), "/cartesia/tts/websocket": ("cartesia", cartesia)}
KEPT_HEADERS = ("authorization", "x-api-key", "xi-api-key", "cartesia-version", "anthropic-version", "anthropic-beta", "content-type", "accept", "openai-beta")


async def serve_client(reader, writer):
    global CONNECTIONS
    CONNECTIONS += 1
    conn = CONNECTIONS

    def reply(status, body, kind="application/json"):
        writer.write(f"HTTP/1.1 {status} X\r\nContent-Type: {kind}\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body)

    started = [False]

    async def chunked(data):
        if data and SPOIL[0] and random.random() < SPOIL[0]:
            data = spoil_bytes(random, data)
        if not started[0]:
            started[0] = True
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nTransfer-Encoding: chunked\r\n\r\n")
        writer.write(b"0\r\n\r\n" if data is None else f"{len(data):x}\r\n".encode() + data + b"\r\n")
        await writer.drain()

    try:
        while True:
            (method, target, _), raw = await read_head(reader)
            headers = {k.lower(): v for k, v in raw}
            kept = {k: headers[k] for k in KEPT_HEADERS if k in headers}
            url = urlsplit(target)
            query = parse_qsl(url.query, keep_blank_values=True)
            if headers.get("upgrade", "").lower() == "websocket":
                service, handler = SOCKET_ROUTES.get(url.path, (None, None))
                if re.fullmatch(r"/elevenlabs/v1/text-to-speech/[^/]+/multi-stream-input", url.path):
                    service, handler = "elevenlabs", elevenlabs
                if not handler:
                    return reply(404, b"{}")
                status = failing(service)
                note(service, conn, "open", path=url.path, query=query, headers=kept, refused=status)
                if status:
                    return reply(status, b'{"error":"refused"}')
                writer.write(f"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept_key(headers['sec-websocket-key'])}\r\n\r\n".encode())
                ws = SpoiltWs(reader, writer, False)
                SOCKETS.setdefault(service, {})[conn] = writer
                try:
                    await handler(ws, conn, dict(query))
                except Closed as e:
                    note(service, conn, "close", code=e.code)
                finally:
                    SOCKETS[service].pop(conn, None)
                return
            body = await reader.readexactly(int(headers.get("content-length", 0)))
            started[0] = False
            if url.path == "/log":
                reply(200, json.dumps(LOG).encode())
            elif url.path == "/control":
                c = json.loads(body)
                if "drop" in c:
                    for w in list(SOCKETS.get(c["drop"], {}).values()):
                        w.transport.abort()
                if "fail" in c:
                    FAILURES[c["fail"]] = c
                if "stall" in c:
                    STALLS[c["stall"]] = c["secs"]
                if "pace" in c:
                    PACE[0] = c["pace"]
                if "spoil" in c:
                    SPOIL[0] = c["spoil"]
                if "forget" in c:
                    LOG.clear()
                    HITS.clear()
                reply(200, b"{}")
            elif url.path == "/openai/v1/chat/completions":
                note("openai", conn, "request", path=url.path, headers=kept, body=json.loads(body))
                await chat(conn, headers, json.loads(body), reply, chunked)
            elif url.path == "/anthropic/v1/messages":
                note("anthropic", conn, "request", path=url.path, headers=kept, query=query, body=json.loads(body))
                await messages_api(conn, headers, json.loads(body), reply, chunked)
            elif url.path.startswith("/twilio/2010-04-01/Accounts/"):
                note("twilio", conn, "request", path=url.path, headers=kept, body=dict(parse_qsl(body.decode())))
                status = failing("twilio")
                reply(status or 200, b'{"status":"completed"}' if not status else b'{"code":20404,"message":"not found","status":404}')
            else:
                reply(404, b"{}")
            await writer.drain()
    except (asyncio.IncompleteReadError, ConnectionError):
        pass
    finally:
        writer.close()


async def main():
    server = await asyncio.start_server(serve_client, "127.0.0.1", int(sys.argv[1]) if len(sys.argv) > 1 else 0, limit=1 << 24)
    print(json.dumps({"port": server.sockets[0].getsockname()[1]}), flush=True)
    await asyncio.get_running_loop().run_in_executor(None, sys.stdin.buffer.read)


if __name__ == "__main__":
    asyncio.run(main())
