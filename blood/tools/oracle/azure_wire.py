"""Record what upstream's Azure speech services, with Microsoft's Speech SDK, put on the wire and push into testdata/azure/.

Run with upstream and its `azure` extra installed: python tools/oracle/azure_wire.py [scenario-name-prefix]
The SDK connects to a server on this machine that plays the service; nothing leaves the machine. A scenario is a list of
steps, which the Blood tests replay: frames for the service (`audio`, `vad_start`, `vad_stop`, `speak`, `settings`, `end`),
and what the server does with the latest connection (`text`, `raw` for a body that is no JSON, `sound`, `close`). `refusals` are the statuses the first
connections are refused with, 0 for one that is accepted. A `connects` entry of the wire is a new connection.
Left out are the SDK's telemetry messages and its description of itself and the system.
"""

import asyncio
import json
import os
import re
import struct
import sys
import threading
import time
from pathlib import Path

for name in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY"):
    os.environ.pop(name, None)
os.environ["no_proxy"] = "*"

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from pipecat.frames.frames import (
    EndFrame,
    ErrorFrame,
    InputAudioRawFrame,
    InterimTranscriptionFrame,
    MetricsFrame,
    STTMetadataFrame,
    STTUpdateSettingsFrame,
    TranscriptionFrame,
    TTSAudioRawFrame,
    TTSSpeakFrame,
    TTSTextFrame,
    VADUserStartedSpeakingFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.services.azure.stt import AzureSTTService
from pipecat.services.azure.tts import AzureTTSService
from pipecat.workers.runner import WorkerRunner

OUT = Path(__file__).resolve().parents[2] / "testdata" / "azure"
SERVICES = {"stt": AzureSTTService, "tts": AzureTTSService}


# The server has a thread of its own, as letting go of a recognizer blocks upstream's until the service has answered.
SERVER = asyncio.new_event_loop()
threading.Thread(target=SERVER.run_forever, daemon=True).start()


def tone(count: int) -> bytes:
    return b"".join(struct.pack("<h", abs(i * 700 % 24000 - 12000) - 6000) for i in range(count))


class Tap(FrameProcessor):
    def __init__(self, direction, seen):
        super().__init__()
        self._direction, self._seen = direction, seen

    async def process_frame(self, frame, direction):
        await super().process_frame(frame, direction)
        if direction == self._direction:
            self._seen(frame)
        await self.push_frame(frame, direction)


class Play:
    def __init__(self, case):
        self.case = case
        self.wire, self.frames, self.requests = [], [], []
        self.changed = time.monotonic()
        self.connection = None
        self.opened = 0
        self.port = 0

    def note(self, log, entry):
        log.append(entry)
        self.changed = time.monotonic()

    def masked(self, text: str) -> str:
        return re.sub("[0-9a-f]{32}", "#", text.replace(f"127.0.0.1:{self.port}", "azure.test"))

    def frame(self, frame):
        if isinstance(frame, TranscriptionFrame):
            self.note(self.frames, {"final": frame.text, "language": frame.language, "finalized": frame.finalized})
        elif isinstance(frame, InterimTranscriptionFrame):
            self.note(self.frames, {"interim": frame.text, "language": frame.language})
        elif isinstance(frame, ErrorFrame):
            self.note(self.frames, {"error": self.masked(frame.error), "category": frame.category.value if frame.category else None})
        elif isinstance(frame, STTMetadataFrame):
            self.note(self.frames, {"metadata": frame.service_name.split("#")[0], "ttfs": frame.ttfs_p99_latency})
        elif isinstance(frame, MetricsFrame) and self.case["service"] == "stt":
            for data in frame.data:
                entry = {"metric": type(data).__name__}
                if entry["metric"] == "STTUsageMetricsData":
                    entry["value"] = round(data.value.audio_seconds if hasattr(data.value, "audio_seconds") else data.value, 6)
                self.note(self.frames, entry)
        elif isinstance(frame, TTSTextFrame):
            self.note(self.frames, {"word": frame.text})
        elif isinstance(frame, TTSAudioRawFrame):
            self.note(self.frames, {"sound": len(frame.audio), "rate": frame.sample_rate})
        elif isinstance(frame, EndFrame):
            self.note(self.frames, {"frame": "EndFrame"})

    # The server

    def refuse(self, connection, request):
        self.opened += 1
        headers = sorted(k.lower() for k, _ in request.headers.raw_items() if k.lower() in ("ocp-apim-subscription-key", "x-connectionid"))
        self.note(self.wire, {"connects": request.path, "headers": headers})
        refusals = self.case.get("refusals", [])
        status = refusals[self.opened - 1] if self.opened <= len(refusals) else 0
        return connection.respond(status, "the body\n") if status else None

    async def serve(self, connection):
        self.connection = connection
        try:
            async for message in connection:
                if isinstance(message, str):
                    head, _, body = message.partition("\r\n\r\n")
                    size = None
                else:
                    end = 2 + struct.unpack(">H", message[:2])[0]
                    head, body, size = message[2:end].decode(), message[end:], len(message) - end
                headers = {k.strip().lower(): v.strip() for k, v in (line.split(":", 1) for line in head.split("\r\n") if ":" in line)}
                path = headers.pop("path").lower()
                if path == "telemetry":
                    continue
                headers.pop("x-timestamp")
                entry = {"path": path, "type": headers.pop("content-type", "")}
                if request := headers.pop("x-requestid", None):
                    if request not in self.requests:
                        self.requests.append(request)
                    entry["request"] = self.requests.index(request) + 1
                if headers:
                    entry["headers"] = headers
                if size is None:
                    entry["body"] = body if path == "ssml" else json.loads(body)
                    if path == "speech.config":
                        for name in ("system", "os"):
                            entry["body"]["context"].pop(name, None)
                        # The SDK leaves out the type here when it speaks. The service does not mind.
                        entry["type"] = "application/json"
                else:
                    entry["body"] = body.hex() if size == 44 else size
                self.note(self.wire, entry)
                # The service says that it heard, which the SDK waits for before it takes results, and answers the end.
                if path == "ssml" or size == 44:
                    await connection.send(self.message("turn.start") + "\r\n{}")
                elif size == 0:
                    if late := self.case.get("late"):
                        await connection.send(self.message("speech.phrase") + "\r\n" + json.dumps(phrase(late)[2]))
                    await connection.send(self.message("turn.end") + "\r\n{}")
        except ConnectionClosed:
            pass

    def message(self, path: str) -> str:
        return f"X-RequestId:{self.requests[-1]}\r\nContent-Type:application/json; charset=utf-8\r\nPath:{path}\r\n"

    # The script

    async def settle(self, quiet=0.7):
        self.changed = time.monotonic()
        while time.monotonic() - self.changed < quiet:
            await asyncio.sleep(0.02)

    async def serving(self, work):
        """Run `work` where the server is."""
        await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(work, SERVER))

    async def step(self, worker, step):
        kind, *args = step
        if kind == "text":
            await self.serving(self.connection.send(self.message(args[0]) + "\r\n" + json.dumps(args[1], separators=(",", ":"))))
        elif kind == "raw":
            await self.serving(self.connection.send(self.message(args[0]) + "\r\n" + args[1]))
        elif kind == "sound":
            head = f"X-RequestId:{self.requests[-1]}\r\nContent-Type:audio/x-wav\r\nX-StreamId:1\r\nPath:audio\r\n".encode()
            await self.serving(self.connection.send(struct.pack(">H", len(head)) + head + tone(args[0])))
        elif kind == "close":
            if args[0] == 1006:
                SERVER.call_soon_threadsafe(self.connection.transport.abort)
            else:
                await self.serving(self.connection.close(*args))
        elif kind == "audio":
            await worker.queue_frame(InputAudioRawFrame(audio=tone(args[0]), sample_rate=self.case.get("rate", 16000), num_channels=1))
        elif kind == "vad_start":
            await worker.queue_frame(VADUserStartedSpeakingFrame())
        elif kind == "vad_stop":
            await worker.queue_frame(VADUserStoppedSpeakingFrame(stop_secs=0.2))
        elif kind == "speak":
            await worker.queue_frame(TTSSpeakFrame(args[0]))
        elif kind == "settings":
            await worker.queue_frame(STTUpdateSettingsFrame(delta=AzureSTTService.Settings(**args[0])))
        elif kind == "end":
            await worker.queue_frame(EndFrame())

    async def listen(self):
        server = await serve(self.serve, "127.0.0.1", 0, process_request=self.refuse)
        self.port = server.sockets[0].getsockname()[1]

    async def run(self):
        await self.serving(self.listen())
        cls = SERVICES[self.case["service"]]
        service = cls(
            name=cls.__name__, api_key="key", private_endpoint=f"ws://127.0.0.1:{self.port}{self.case.get('path', '')}",
            settings=cls.Settings(**self.case.get("settings", {})), **self.case.get("options", {}),
        )
        worker = PipelineWorker(
            Pipeline([Tap(FrameDirection.UPSTREAM, lambda f: self.frame(f) if isinstance(f, ErrorFrame) else None), service, Tap(FrameDirection.DOWNSTREAM, self.frame)]),
            cancel_on_idle_timeout=False, enable_rtvi=False,
            params=PipelineParams(audio_in_sample_rate=self.case.get("rate", 16000), audio_out_sample_rate=self.case.get("rate", 24000), enable_metrics=True, enable_usage_metrics=True),
        )
        started = asyncio.Event()

        @worker.event_handler("on_pipeline_started")
        async def on_pipeline_started(worker, frame):
            started.set()

        runner = WorkerRunner(handle_sigint=False)
        await runner.add_workers(worker)
        running = asyncio.create_task(runner.run())
        await asyncio.wait_for(started.wait(), 10)
        steps = []
        for step in [["open"], *self.case["steps"]]:
            await self.step(worker, step)
            await self.settle(1.5 if step[0] in ("open", "end") else 0.7)
            steps.append({"step": step, "wire": self.wire, "frames": self.frames})
            self.wire, self.frames = [], []
        if self.case["steps"][-1] != ["end"]:
            await runner.cancel()
        await asyncio.wait_for(running, 15)
        return {**{k: v for k, v in self.case.items() if k != "steps"}, "steps": steps}


def phrase(text, offset=0, duration=5_000_000, status="Success", **more):
    return ["text", "speech.phrase", {"RecognitionStatus": status, **({} if text is None else {"DisplayText": text}), "Offset": offset, "Duration": duration, **more}]


def hypothesis(text, path="speech.hypothesis"):
    return ["text", path, {"Text": text, "Offset": 0, "Duration": 1_000_000, "PrimaryLanguage": {"Language": "fr-FR"}}]


def word(text, offset, kind="WordBoundary"):
    return ["text", "audio.metadata", {"Metadata": [{"Type": kind, "Data": {"Offset": offset, "Duration": 1, "text": {"Text": text, "Length": len(text), "BoundaryType": kind}}}]}]


END_OF_TEXT = [["text", "audio.metadata", {"Metadata": [{"Type": "SessionEnd", "Data": {"Offset": 9_000_000}}]}], ["text", "turn.end", {}]]


def scenarios():
    stt = [
        {"name": "a turn", "late": "Too late.", "steps": [["vad_start"], ["audio", 8000], hypothesis("hello"), hypothesis(""), hypothesis("hello wor", "speech.fragment"), ["vad_stop"], phrase("Hello world."), phrase("", 0, 1), ["audio", 1000], ["end"]]},
        {"name": "other results", "steps": [["audio", 16000], *(phrase(None, 0, 10, s) for s in ("NoMatch", "InitialSilenceTimeout", "BabbleTimeout", "EndOfDictation")), phrase(None, 0, 10, NBest=[{"Display": "Of the best."}]), ["text", "speech.endDetected", {"Offset": 1}], ["audio", 1600]]},
        {"name": "the turn ends", "steps": [["audio", 16000], phrase("One.", 1_000_000, 4_000_000), ["text", "turn.end", {}], ["audio", 1600], phrase("Two.", 1_000_000, 4_000_000), ["text", "turn.end", {}], ["end"]]},
        {"name": "the connection is lost", "steps": [["audio", 16000], phrase("One.", 1_000_000, 4_000_000), ["close", 1000, "why"], ["audio", 1600], ["close", 1006]]},
        {"name": "the connection is lost before a result", "steps": [["audio", 8000], ["close", 1011, "why"]]},
        {"name": "a wrong request", "steps": [["audio", 8000], ["close", 1007, "why"], ["audio", 8000], ["settings", {"language": "de"}], ["audio", 3200], phrase("Eins."), ["end"]]},
        {"name": "refused", "refusals": [503, 500, 429, 404, 503, 0], "steps": [["audio", 1600]]},
        {"name": "refused once", "refusals": [503, 0], "steps": [["audio", 1600]]},
        {"name": "no key", "refusals": [401], "steps": [["audio", 1600]]},
        {"name": "a bad request", "refusals": [400], "steps": [["audio", 1600]]},
        {"name": "8 kHz", "rate": 8000, "steps": [["audio", 2000], phrase("Hi."), ["end"]]},
        {"name": "masked", "settings": {"profanity": "masked", "language": "ar"}, "steps": [["audio", 1600]]},
        {"name": "removed", "settings": {"profanity": "removed", "post_processing_option": "TrueText"}, "steps": [["audio", 1600]]},
        {"name": "everything", "settings": {"model": "azure-transcribe-streaming", "profanity": "raw", "segmentation_silence_timeout_ms": 300, "post_processing_option": "PostRefinement"}, "options": {"endpoint_id": "EP"}, "steps": [
            ["audio", 1600], ["settings", {"model": None, "profanity": None}], ["settings", {"profanity": None}], ["settings", {"segmentation_silence_timeout_ms": 700, "language": None}], ["audio", 1600], phrase("Hi.")]},
        # What a service that misbehaves can send.
        {"name": "the connection is lost again and again", "steps": [["audio", 1600], *[s for _ in range(5) for s in (["close", 1011, "why"], ["audio", 1600])]]},
        {"name": "answers between losses", "steps": [["audio", 1600], *[s for _ in range(5) for s in (["close", 1000, "why"], ["audio", 1600], phrase("x", 0, 1_000_000))]]},
        *({"name": f"reports {status}", "steps": [["audio", 1600], *[s for _ in range(5) for s in (phrase(None, 0, 10, status), ["audio", 1600])]]}
          for status in ("Error", "TooManyRequests", "BadRequest", "Forbidden", "ServiceUnavailable", "Odd")),
        {"name": "results that are none", "steps": [["audio", 1600], ["raw", "speech.phrase", "oops"], ["audio", 1600], ["text", "speech.phrase", {"DisplayText": "x"}], ["audio", 1600], ["raw", "speech.hypothesis", "oops"], ["raw", "turn.end", "oops"], ["audio", 1600]]},
        {"name": "a result without a place", "steps": [["audio", 3200], ["text", "speech.phrase", {"RecognitionStatus": "Success", "DisplayText": "x"}], ["close", 1011, "why"], ["audio", 1600]]},
        {"name": "a result before the start", "steps": [["audio", 3200], phrase("x", -500_000, 1_000_000), ["close", 1011, "why"], ["audio", 1600]]},
        {"name": "a result past the audio", "steps": [["audio", 3200], phrase("x", 0, 30_000_000), ["close", 1011, "why"], ["audio", 1600], phrase("y", 0, 1_000_000), ["close", 1011, "why"], ["audio", 1600]]},
        {"name": "a result out of all bounds", "steps": [["audio", 3200], phrase("x", 9 * 10**18, 1_000_000), ["audio", 1600], ["close", 1011, "why"], ["audio", 1600]]},
        {"name": "a result out of order", "steps": [["audio", 3200], phrase("x", 1_000_000, 500_000), phrase("y", 0, 500_000), ["close", 1011, "why"], ["audio", 1600]]},
        {"name": "a result amid a message", "steps": [["audio", 3300], phrase("x", 0, 1_234_567), ["audio", 50], ["close", 1011, "why"], ["audio", 1600]]},
        {"name": "late settings", "late": "Too late.", "steps": [["audio", 1600], ["settings", {"language": "de"}], ["audio", 1600]]},
    ]
    tts = [
        {"name": "two texts", "steps": [["speak", "Hi & bye."], word("Hi", 500_000), ["sound", 4800], *END_OF_TEXT, ["speak", "Again."], ["sound", 100], *END_OF_TEXT, ["end"]]},
        {"name": "8 kHz", "rate": 8000, "steps": [["speak", "Hi."], ["sound", 100], *END_OF_TEXT]},
        {"name": "idle close", "steps": [["speak", "Hi."], ["sound", 100], *END_OF_TEXT, ["close", 1000, "idle"], ["speak", "Again."], ["sound", 100], *END_OF_TEXT]},
        {"name": "refused", "refusals": [503, 503], "steps": [["speak", "Hi."]]},
        {"name": "refused once", "refusals": [500, 0], "steps": [["speak", "Hi."], ["sound", 100], *END_OF_TEXT]},
        {"name": "no key", "refusals": [401], "steps": [["speak", "Hi."]]},
        {"name": "a wrong request", "steps": [["speak", "Hi."], ["close", 1007, "why"]]},
        {"name": "closed before audio", "steps": [["speak", "Hi."], ["close", 1011, "why"], ["close", 1011, "why"]]},
        {"name": "closed after a word", "steps": [["speak", "Hi you."], word("Hi", 500_000), word("you", 900_000), ["close", 1011, "why"], word("Hi", 500_000), word("you", 900_000), ["sound", 4800], *END_OF_TEXT]},
        {"name": "a wrong request after a word", "steps": [["speak", "Hi you."], word("Hi", 500_000), ["close", 1007, "why"]]},
        {"name": "words that are none", "steps": [["speak", "Hi you."], ["raw", "audio.metadata", "oops"], ["sound", 100], *END_OF_TEXT]},
        {"name": "closed after audio", "steps": [["speak", "Hi."], ["sound", 2400], ["close", 1011, "why"]]},
    ]
    return [{"service": "stt", **c} for c in stt] + [{"service": "tts", **c} for c in tts]


async def main():
    only = sys.argv[1] if len(sys.argv) > 1 else ""
    recorded = []
    cases = [c for c in scenarios() if f"{c['service']} {c['name']}".startswith(only)]
    # A few at a time: they mostly wait.
    for at in range(0, len(cases), 6):
        recorded += await asyncio.gather(*(Play(c).run() for c in cases[at : at + 6]))
    if only:
        for r in recorded:
            print("##", r["name"])
            for s in r["steps"]:
                print(s["step"], *(json.dumps(x, ensure_ascii=False) for x in s["wire"] + s["frames"]), sep="\n      ")
        return
    (OUT / "wire.json").write_text("[\n" + ",\n".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) for r in recorded) + "\n]\n")
    print(len(recorded))


if __name__ == "__main__":
    asyncio.run(main())
    # The SDK's threads would keep the process.
    sys.stdout.flush()
    assert threading.current_thread() is threading.main_thread()
    os._exit(0)
