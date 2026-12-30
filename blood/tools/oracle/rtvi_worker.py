#!/usr/bin/env python3
"""Whole sessions through upstream's PipelineWorker, with the RTVI processor and observer it adds itself.

usage: <python with pipecat installed> tools/oracle/rtvi_worker.py testdata/rtvi/worker.jsonl

Each line has the steps, and for each the messages that reached the pipeline's end and the frames the app saw. A step is
a client message, a frame of the app's, or the client leaving; the pipeline settles after it.
"""
import asyncio, json, sys

from loguru import logger

logger.remove()

import pipecat.frames.frames as F
import pipecat.processors.frameworks.rtvi.frames as RF
import pipecat.processors.frameworks.rtvi.observer as observer_module
import pipecat.processors.frameworks.rtvi.processor as processor_module
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.processors.frameworks.rtvi.observer import RTVIObserverParams
from pipecat.workers.base_worker import WorkerParams
from pipecat.utils.asyncio.task_manager import TaskManager

processor_module.pipecat_version = lambda: "0.1.0"
observer_module.time_now_iso8601 = lambda: "1970-01-01T00:00:00.000+00:00"


class App(FrameProcessor):
    """Says back text that runs the LLM, and answers client messages. Stands for the output transport too."""

    def __init__(self):
        super().__init__()
        self.log = []

    async def process_frame(self, frame, direction):
        await super().process_frame(frame, direction)
        self.log.append(type(frame).__name__)
        if isinstance(frame, RF.RTVIClientMessageFrame):
            await self.push_frame(RF.RTVIServerResponseFrame(client_msg=frame, data=frame.data, error=None if frame.data else "nothing asked"))
        if isinstance(frame, F.LLMMessagesAppendFrame) and frame.run_llm:
            for m in frame.messages: await self.push_frame(F.LLMTextFrame(text=m["content"]))
        await self.push_frame(frame, direction)


observer_module.BaseOutputTransport = App


def client(type, data=None, id="m"):
    m = {"label": "rtvi-ai", "type": type, "id": id}
    if data is not None: m["data"] = data
    return {"m": m}


def text(content, id="t", **options): return client("send-text", {"content": content, **({"options": options} if options else {})}, id)


READY = client("client-ready", {"version": "2.5.0", "about": {"library": "t"}}, "r")
OLD = client("client-ready", {"version": "1.4.0", "about": {"library": "t"}}, "old")
FILE = client("send-file", {"content": "See", "file": {"format": "text/plain", "source": {"type": "url", "url": "https://x/y"}}}, "f")
IMAGE = client("send-file", {"content": "See", "file": {"format": "image/png", "source": {"bytes": "AAEC"}}, "options": {"audio_response": False}}, "i")
SAY = {"say": "One."}
START, STOP = {"bot": True}, {"bot": False}
SESSIONS = [
    [READY, client("client-message", {"t": "w", "d": {"a": None}}, "7"), client("client-message", {"t": "w"}, "8")],
    [READY, text("Hi."), text("Quiet.", audio_response=False), text("Later", run_immediately=False)],
    [text("Before ready."), READY, text("B.", "b"), client("nope"), FILE, IMAGE, text("And."), FILE],
    [READY, SAY, START, SAY, text("Stop."), START, STOP],
    [OLD, START, SAY, {"left": None}, SAY, READY, SAY],
    [READY, {"skip": True}, text("A."), IMAGE, FILE, {"skip": False}, FILE, {"interrupt": True}],
    [READY, client("dtmf", {"buttons": ["1", "2"]}), client("raw-audio", {"base64Audio": "AAA=", "sampleRate": 8000, "numChannels": 1}), client("disconnect-bot")],
]


async def run(steps):
    app = App()
    params = RTVIObserverParams()
    worker = PipelineWorker(Pipeline([app]), params=PipelineParams(), rtvi_observer_params=params, idle_timeout_secs=None)
    worker.set_reached_downstream_filter((F.OutputTransportMessageUrgentFrame,))
    sent, finished = [], []

    @worker.event_handler("on_frame_reached_downstream")
    async def reached(_, frame):
        if isinstance(frame, F.OutputTransportMessageUrgentFrame): sent.append({k: v for k, v in frame.message.items() if k != "label"})

    task = asyncio.create_task(worker.run(WorkerParams(task_manager=TaskManager())))
    await asyncio.sleep(0.15)
    app.log.clear()
    sent.clear()
    out = []
    for s in steps:
        direction = FrameDirection.DOWNSTREAM
        if "m" in s: f = F.InputTransportMessageFrame(message=s["m"])
        elif "left" in s: f, direction = F.ClientDisconnectedFrame(client_id=s["left"]), FrameDirection.UPSTREAM
        elif "skip" in s: f = F.LLMConfigureOutputFrame(skip_tts=s["skip"])
        elif "interrupt" in s: f = F.InterruptionFrame()
        elif "bot" in s: f = F.BotStartedSpeakingFrame() if s["bot"] else F.BotStoppedSpeakingFrame()
        else:
            f = F.AggregatedTextFrame(s["say"], "sentence")
            f.will_be_spoken = True
        await worker.queue_frame(f, direction)
        await asyncio.sleep(0.15)
        out.append([list(sent), [n for n in app.log if n not in ("OutputTransportMessageUrgentFrame", "PipelineFlushFrame")], task.done()])
        sent.clear()
        app.log.clear()
    if not task.done():
        await worker.cancel()
        await task
    for messages, _, _ in out:
        for m in messages:
            if m["type"] == "bot-output": m["data"].pop("segment_id")
    return {"steps": steps, "out": out}


async def main():
    with open(sys.argv[1], "w") as f:
        for steps in SESSIONS: f.write(json.dumps(await run(steps), separators=(",", ":")) + "\n")


asyncio.run(main())
