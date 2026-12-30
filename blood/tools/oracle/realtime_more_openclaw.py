"""Records what upstream's OpenClaw client and service send and say, for `realtime_more/openclaw_tests.blood`.

A case plays against a fake Gateway. Its `connections` say what becomes of each connection: `ok` answers the challenge's
`connect`, `silent` doesn't, `{"error": …}` refuses it, `{"payload": …}` answers it with that, `"no hello"` answers it
with a response to nothing that was asked, and `{"refuse": message}` refuses the socket. Later ones are `ok`. Ids the
client makes become "#1", "#2" and so on, as they first appear in what it sends. Steps:

    ["send", message, session]  frames for the service, or calls of the client, which it numbers from 0 as they start runs
    ["steer", message]          (["steer", run, message] and ["abort", run] for the client)
    ["abort"]
    ["interrupt"], ["end"], ["cancel"], ["text"]    frames of the pipeline
    ["answer", id, payload]     the Gateway's response to a request
    ["refuse", id, error]
    ["chat", id, state, more]   a chat event for a run
    ["raw", text]
    ["close", code, reason]
    ["wait", ms]

Recorded for each step are the messages sent, then for the service what it said and what went up and down, and for the
client the outcomes of its calls and each run's events.
"""

import asyncio
import copy
import json
import random
import re
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import realtime_harness as base
import realtime_more_harness as h
from realtime_harness import F, FrameDirection, FrameProcessorSetup, Neighbour, SystemClock, TaskManager, pass_time, settle
from pipecat.services import websocket_service
from pipecat.services.openclaw import client as c
from pipecat.services.openclaw import frames as own
from pipecat.services.openclaw.gateway import OpenClawGatewayService
from websockets.protocol import State

OUT = Path(__file__).parents[2] / "testdata/realtime_more/openclaw.json"
ID = re.compile(r"\buuid(\d+)\b")


class Socket(h.Connection):
    state = State.OPEN

    async def send(self, text):
        await super().send(text)
        frame = json.loads(text)
        if frame["method"] != "connect":
            return
        how = self.world.how
        if how == "ok":
            how = {"payload": {"type": "hello-ok", "protocol": 4}}
        if how == "no hello":
            self.reply({"id": "another", "ok": True, "payload": {"type": "hello-ok"}})
        elif "payload" in how:
            self.reply({"id": frame["id"], "ok": True, **how})
        elif "error" in how:
            self.reply({"id": frame["id"], "ok": False, **how})

    def reply(self, fields):
        self.queue.put_nowait(json.dumps({"type": "res", **fields}))

    async def ping(self):
        pass

    async def close(self, *args):
        await super().close(*args)
        self.state = State.CLOSED


class OpenClawWorld(h.MoreWorld):
    def __init__(self, case):
        super().__init__("pipecat.services.openclaw.client")
        self.case = case
        self.connections = list(case.get("connections", []))
        self.connection = None
        self.runs = []
        self.tasks = []
        self.ids = {}

    async def connect(self, uri, **kwargs):
        self.how = self.connections.pop(0) if self.connections else "ok"
        if isinstance(self.how, dict) and "refuse" in self.how:
            raise ConnectionRefusedError(self.how["refuse"])
        self.connection = Socket(self, uri)
        self.connection.queue.put_nowait(json.dumps({"type": "event", "event": "connect.challenge"}))
        return self.connection

    def message(self, v):
        return self.rename(v)

    def rename(self, v):
        if isinstance(v, dict):
            return {k: self.rename(x) for k, x in v.items()}
        if isinstance(v, list):
            return [self.rename(x) for x in v]
        if isinstance(v, str):
            v = ID.sub(lambda m: self.ids.setdefault(m[0], f"#{len(self.ids) + 1}"), v)
            # Upstream's names are numbered, and its timeouts have no message.
            v = re.sub(r"(OpenClawGateway(Service|Client))#\d+", r"\1", v)
            v = re.sub(r"error receiving messages: .*", "error receiving messages: the Gateway sent something other than a JSON object", v)
            return v + "timed out" if v.endswith(": ") else v
        return v

    def pushed(self, frame, way):
        if isinstance(frame, own.OpenClawStartedFrame):
            self.log.append(["said", "started", self.rename(frame.run_id)])
        elif isinstance(frame, own.OpenClawTextFrame):
            self.log.append(["said", "text", self.rename(frame.run_id), frame.text])
        elif isinstance(frame, own.OpenClawEndFrame):
            self.log.append(["said", "end", self.rename(frame.run_id), frame.status, frame.text])
        else:
            self.log.append(self.rename([way, *self.describe(frame)]))

    def real(self, v):
        """The id or ids "#1" stands for."""
        return next((k for k, n in self.ids.items() if n == v), v)

    def give(self, frame):
        self.connection.queue.put_nowait(json.dumps(frame))

    async def play(self, svc, step):
        kind, *x = step
        if kind == "answer":
            self.connection.reply({"id": self.real(x[0]), "ok": True, "payload": x[1]})
        elif kind == "refuse":
            self.connection.reply({"id": self.real(x[0]), "ok": False, "error": x[1]})
        elif kind == "chat":
            self.give({"type": "event", "event": "chat", "payload": {"runId": self.real(x[0]), "state": x[1], **x[2]}})
        elif kind in ("raw", "close", "wait"):
            if kind == "close":
                self.connection.state = State.CLOSED
            await super().play(svc, step)
        elif self.case.get("client"):
            self.call(svc, step)
        else:
            frame = {
                "send": own.OpenClawSendFrame, "steer": own.OpenClawSteerFrame, "abort": own.OpenClawAbortFrame, "interrupt": F.InterruptionFrame,
                "end": F.EndFrame, "cancel": F.CancelFrame, "text": lambda: F.TextFrame(text="a"),
            }[kind](*x)
            await svc.queue_frame(frame, FrameDirection.DOWNSTREAM)

    def call(self, client, step):
        kind, *x = step

        async def task():
            try:
                if kind == "connect":
                    await client.connect()
                    self.log.append(["said", kind, "done"])
                elif kind == "disconnect":
                    await client.disconnect()
                elif kind == "send":
                    n = len(self.runs)
                    self.runs.append(None)
                    run = self.runs[n] = await client.start(x[0], session_key=x[1] if len(x) > 1 else None)
                    self.log.append(["said", kind, "done"])
                    async for e in client.events(run):
                        self.log.append(["said", n, self.rename(run.run_id), e.kind, e.text])
                elif kind == "steer":
                    await client.steer(self.runs[x[0]], x[1])
                    self.log.append(["said", kind, "done"])
                elif kind == "abort":
                    self.log.append(["said", kind, "stopped" if await client.abort(self.runs[x[0]]) else "nothing to stop"])
            except Exception as e:
                code = getattr(e, "code", None)
                self.log.append(["said", kind, "failed", self.rename(str(e) or "timed out"), None if code is None else str(code)])

        self.tasks.append(asyncio.create_task(task()))

    def take(self):
        def of(*kinds):
            return [x for x in self.log if isinstance(x, list) and x[0] in kinds]

        said, frames = of("said"), of("up", "down")
        out = [[x for x in self.log if x not in said and x not in frames], [x[1:] for x in said], sorted(frames, key=lambda x: x[0] == "up")]
        self.log.clear()
        return json.loads(json.dumps(out))

    async def run(self, *_, **__):
        counter = iter(range(1, 10**9))
        options = self.case.get("options", {})
        out = []
        with (
            patch.object(websocket_service, "websocket_connect", self.connect),
            patch("random.uniform", lambda low, high: low),
            patch.object(websocket_service.time, "monotonic", lambda: 100 + asyncio.get_running_loop().now),
            patch("uuid.uuid4", lambda: SimpleNamespace(hex=f"uuid{next(counter)}")),
            patch.object(sys, "platform", "linux"),
        ):
            if self.case.get("client"):
                svc = c.OpenClawGatewayClient(**options)
                await svc.setup(TaskManager())
                svc.add_event_handler("on_connection_error", self.connection_error)
            else:
                svc = OpenClawGatewayService(**options)
                svc._prev, svc._next = Neighbour(self, "up"), Neighbour(self, "down")
                clock = SystemClock()
                clock.start()
                setting_up = asyncio.create_task(svc.setup(FrameProcessorSetup(clock=clock, task_manager=TaskManager(), pipeline_worker=SimpleNamespace(app_resources=None, worker_runner=None, bus=None))))
                await settle()
                await pass_time(self.case.get("setup_ms", 0) / 1000)
                assert setting_up.done()
                await svc.queue_frame(F.StartFrame(), FrameDirection.DOWNSTREAM)
                await settle()
                out.append(self.take())
            for step in self.case["script"]:
                await self.play(svc, step)
                await settle()
                out.append(self.take())
            for t in asyncio.all_tasks():
                if t is not asyncio.current_task():
                    t.cancel()
            await settle()
        return out

    async def connection_error(self, _, message, permanent):
        self.log.append(["said", "connection error", self.rename(message), permanent])


def record(case):
    return base.play(OpenClawWorld(copy.deepcopy(case)), None, None)


def message(t):
    return {"message": {"role": "assistant", "content": [{"type": "text", "text": t}]}}


def delta(run, piece, so_far=None):
    return ["chat", run, "delta", {"deltaText": piece, **message(so_far or piece)}]


def scripted():
    # "#1" is the handshake. A run's id follows that of its request.
    run, steered = {"runId": "#3"}, {"status": "started", "interruptedActiveRun": True}
    started = [["send", "hello"], ["answer", "#2", run]]
    stopped = lambda id_: ["answer", id_, {"ok": True, "aborted": True, "runIds": []}]
    client = {"client": True}
    return {
        "a run": {"options": {"token": "t"}, "script": [["text"], *started, delta("#3", "one "), delta("#3", "twö", "one twö"), ["chat", "#3", "final", {"message": "one two"}], delta("#3", "x"), ["text"], ["end"]]},
        "options": {
            "options": {"url": "ws://h:18790", "token": "t", "password": "p", "session_key": "s", "run_timeout": 1.5, "scopes": ["operator.read", "x"], "role": "r"},
            "script": [["send", "a", "other"], ["answer", "#2", {}], ["abort"], ["answer", "#4", {"aborted": False}], ["chat", "#3", "aborted", {}], ["cancel"]],
        },
        "frames wait for a run to start": {"script": [["send", "a"], ["text"], ["abort"], ["answer", "#2", run], ["steer", "b"], ["text"], ["answer", "#4", steered], ["text"]]},
        "a run is stopped": {"script": [*started, delta("#3", "a"), ["abort"], ["chat", "#3", "aborted", {"message": "stopped"}], stopped("#4"), ["abort"]]},
        "a run is steered": {"script": [*started, delta("#3", "a"), ["steer", "b"], ["chat", "#3", "aborted", {}], delta("#5", "early"), ["answer", "#4", {**steered, "runId": "#5"}], ["chat", "#5", "final", {"message": "b"}], ["steer", "late"]]},
        "a steer fails": {"script": [*started, ["steer", "b"], delta("#5", "x"), ["refuse", "#4", {"code": "busy", "message": "session is busy"}], delta("#3", "y"), ["chat", "#3", "final", {}]]},
        "a second run stops the first": {"script": [*started, delta("#3", "a"), ["send", "second"], delta("#3", "b"), stopped("#4"), ["answer", "#5", {}], delta("#3", "c"), delta("#6", "d"), ["chat", "#6", "final", {"message": "d"}]]},
        "the first run ends as it is stopped": {"script": [*started, ["send", "second"], ["chat", "#3", "aborted", {"message": "why"}], ["refuse", "#4", {"message": "x"}], ["answer", "#5", {}]]},
        "an empty session key": {"script": [["send", "a", ""]]},
        "a run fails": {"script": [*started, ["chat", "#3", "error", {"errorMessage": "the model is unavailable"}], ["send", "b"], ["answer", "#4", None], ["chat", "#5", "error", {"message": "m"}]]},
        "a run is refused": {"script": [["send", "a"], ["refuse", "#2", {"code": 7, "message": "session is busy"}], ["send", "b"], ["refuse", "#4", {"code": "x"}], ["send", "c"], ["refuse", "#6", None], ["steer", "d"], ["abort"]]},
        "the gateway is slow": {"options": {"request_timeout": 2}, "script": [["send", "a"], ["wait", 2100], ["send", "b"], ["answer", "#4", {}], ["steer", "c"], ["wait", 2100], ["abort"], ["wait", 2100], ["send", "d"], ["wait", 2100], ["answer", "#10", {}]]},
        "an interruption while it starts": {"script": [["send", "a"], ["send", "b"], ["interrupt"], ["answer", "#2", run], ["text"], ["send", "c"], ["answer", "#4", {}], ["interrupt"], delta("#5", "c")]},
        "an interruption while it steers": {"script": [*started, ["steer", "b"], ["interrupt"], delta("#5", "x"), delta("#3", "y"), ["steer", "c"], ["answer", "#6", {}], delta("#7", "z")]},
        "an interruption while it stops a run": {"script": [*started, ["send", "b"], ["interrupt"], stopped("#4"), delta("#3", "y"), ["steer", "c"], ["send", "d"], ["answer", "#5", {}], delta("#3", "z"), delta("#6", "d")]},
        "the end stops a run": {"script": [*started, ["end"], ["interrupt"], ["text"], delta("#3", "x"), ["chat", "#3", "aborted", {}], stopped("#4")]},
        "the end while it starts": {"script": [["send", "a"], ["end"], ["answer", "#2", {}], stopped("#4")]},
        "a cancel while it starts": {"script": [["send", "a"], ["cancel"]]},
        "the connection drops": {"script": [*started, delta("#3", "a"), ["wait", 6000], ["close", 1000, ""], ["send", "b"], ["answer", "#5", {}], ["chat", "#6", "final", {"message": "back"}], ["wait", 6000], ["close", 1006, ""], ["wait", 10], ["end"]]},
        "the connection drops as it asks": {"script": [["wait", 6000], ["send", "a"], ["close", 1011, "x"], ["send", "b"], ["answer", "#5", {}], ["wait", 6000], ["steer", "c"], ["close", 1000, ""], ["steer", "d"]]},
        "the gateway sends nonsense": {"script": [["wait", 6000], ["raw", "x"], ["wait", 6000], ["raw", "{}"], ["raw", '{"type": "event", "event": "chat", "payload": 1}'], ["raw", '{"type": "res"}'], ["raw", '{"type": "event", "event": "tick"}'], ["send", "a"]]},
        "it does not reconnect": {"options": {"reconnect_on_error": False}, "script": [*started, ["close", 1006, ""], ["send", "b"], ["answer", "#5", {}], ["close", 1000, ""], ["abort"], ["end"]]},
        "it reconnects in vain": {"connections": ["ok", *[{"refuse": "no"}] * 5], "script": [["wait", 6000], ["close", 1000, ""], ["wait", 400], ["wait", 200], ["wait", 1100], ["wait", 2100], ["wait", 4100], ["wait", 9000], ["send", "a"], ["answer", "#3", {}]]},
        "it drops at once": {"script": [["close", 1000, ""], ["close", 1000, ""], ["close", 1000, ""], ["send", "a"], ["answer", "#5", {}]]},
        "the gateway can't be reached": {"connections": [{"refuse": "no"}] * 3, "script": [["text"], ["send", "a"], ["send", "b"], ["wait", 600], ["send", "c"], ["wait", 1100], ["send", "d"], ["answer", "#2", {}]]},
        "the token is refused": {"connections": [{"error": {"code": "unauthorized", "message": "bad token"}}], "script": [["text"], ["send", "a"], ["answer", "#3", {}]]},
        "the handshake takes too long": {"connections": ["silent", "silent"], "options": {"connect_timeout": 2}, "setup_ms": 2100, "script": [["send", "a"], ["text"], ["wait", 1000], ["interrupt"], ["send", "b"], ["answer", "#4", {}]]},
        "another way to shake hands": {"connections": ["no hello", {"payload": None}], "options": {"reconnect_on_error": False}, "script": [*started, ["close", 1000, ""], ["send", "a"]]},
        "answers of any shape": {
            "script": [*[s for i, m in enumerate([None, "s", {"content": "c"}, {"text": 1, "message": "m"}, {"output": "o"}, {"content": [{"text": "a"}, 3, {"text": None}, {"text": "b"}]}, {"é": 1}, [1, "é"], 4, True, {}]) for s in (["send", "q"], ["answer", f"#{2 * i + 2}", {}], ["chat", f"#{2 * i + 3}", "final", {"message": m}])]],
        },
        "the gateway names the run": {"script": [["send", "a"], delta("chosen", "early"), ["chat", "", "delta", {"deltaText": "n"}], ["answer", "#2", {"runId": "chosen"}], delta("#3", "ours"), ["chat", "chosen", "queued", {}], delta("chosen", ""), ["steer", "b"], ["answer", "#4", {"runId": 12}], delta("12", "steered"), ["abort"], ["chat", "12", "final", {"message": "z"}]]},
        "the end comes before the answer": {"script": [["send", "a"], delta("#3", "x"), ["chat", "#3", "final", {"message": "y"}], delta("#3", "z"), ["answer", "#2", {}], ["text"]]},
        "more waits than is kept": {"script": [["send", "a"], *[["chat", "x", "delta", {"deltaText": str(i)}] for i in range(103)], ["answer", "#2", {"runId": "x"}]]},
        "client: calls": {**client, "script": [["connect"], ["connect"], ["send", "a"], ["answer", "#2", {}], ["abort", 0], stopped("#4"), ["chat", "#3", "final", {"message": "done"}], ["abort", 0], ["answer", "#5", {"aborted": False}], ["abort", 0], ["answer", "#6", "x'y"], ["abort", 0], ["answer", "#7", [1]], ["abort", 0], ["refuse", "#8", {"message": "no", "code": 3}], ["disconnect"]]},
        "client: a bad token": {**client, "connections": [{"error": {"code": "unauthorized", "message": "bad token"}}], "script": [["connect"], ["connect"]]},
        "client: several runs": {**client, "script": [["send", "a", "one"], ["answer", "#2", {}], ["send", "b", "two"], ["answer", "#4", {}], delta("#5", "b"), delta("#3", "a"), ["steer", 0, "c"], ["answer", "#6", {}], delta("#7", "c"), ["chat", "#5", "final", {}], ["chat", "#7", "aborted", {}]]},
        "client: a drop": {**client, "script": [["send", "a"], ["answer", "#2", {}], ["wait", 6000], ["steer", 0, "b"], ["close", 1011, "x"], ["abort", 0], ["disconnect"], ["send", "c"], ["answer", "#9", {}]]},
    }


def random_cases(count, seed):
    """Commands against a gateway that answers in its own time."""
    rng = random.Random(seed)
    for i in range(count):
        ids, waiting, runs, script = 1, [], [], []
        busy, live = None, None
        # A rough model of the service, to refer to ids that are likely in use.
        for _ in range(rng.randrange(8, 40)):
            kind = rng.randrange(12)
            if kind < 3 and busy is None:
                script.append(["send", "m"])
                if live is not None:
                    ids += 1
                    busy = ("stop", ids)
                else:
                    ids += 2
                    busy = ("start", ids - 1)
            elif kind == 3 and busy is None:
                script.append(["steer", "m"])
                if live is not None:
                    ids += 2
                    busy = ("steer", ids - 1)
            elif kind == 4:
                script.append(["abort"])
                if live is not None:
                    ids += 1
                    waiting.append(ids)
            elif kind in (5, 6) and busy:
                what, id_ = busy
                ok = rng.random() < 0.8
                script.append(["answer", f"#{id_}", {"aborted": True}] if ok else ["refuse", f"#{id_}", {"message": "no", "code": "c"}])
                busy = None
                if what == "stop":
                    live = None
                    ids += 2
                    busy = ("start", ids - 1)
                elif ok:
                    live = id_ + 1
                    runs.append(live)
            elif kind == 7 and waiting:
                script.append(["answer", f"#{waiting.pop(0)}", {"aborted": True}])
            elif kind in (8, 9) and runs:
                script.append(delta(f"#{rng.choice(runs)}", "d"))
            elif kind == 10 and live:
                script.append(["chat", f"#{live}", rng.choice(["final", "aborted", "error"]), {"message": "m"}])
                live = None
            elif kind == 11:
                # A command is no frame in the port, so it doesn't keep its place among frames that wait.
                script.append(["text"] if busy is None and rng.random() < 0.5 else ["wait", 7000])
        # Upstream reports aborts left without an answer after the EndFrame. The port has let go of them by then.
        if rng.random() < 0.3 and busy is None and not waiting:
            script.append(rng.choice([["end"], ["close", 1006, ""]]))
        yield {"name": f"random {seed}/{i}", "script": script}


if __name__ == "__main__":
    h.main(OUT, scripted(), random_cases, record, 15)
