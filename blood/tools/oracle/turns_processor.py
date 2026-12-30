"""Record every frame and event upstream's UserTurnProcessor gives for random frames.

Run from blood/: python tools/oracle/turns_processor.py > testdata/turns/processor.txt

The output has a `case|start|stop|stop timeout|idle timeout|waiting timeout|on connect` line per case, then a
`>ms|op|arg` line per step and a `<ms|name` line for each frame pushed (`d` or `u`, and its class) or event (`e`).
"""

import asyncio
import random
import sys

from turns_controller import make_start, make_stop
from turns_lib import ERRORS, run_virtual, settle

import pipecat.frames.frames as f
from pipecat.clocks.system_clock import SystemClock
from pipecat.processors.frame_processor import FrameDirection, FrameProcessorSetup
from pipecat.turns.user_turn_processor import UserTurnProcessor
from pipecat.turns.user_turn_strategies import UserTurnStrategies
from pipecat.utils.asyncio.task_manager import TaskManager, TaskManagerParams

EVENTS = [
    "on_user_turn_started", "on_user_turn_stopped", "on_user_turn_resumed", "on_user_turn_stop_timeout",
    "on_user_turn_idle", "on_user_waiting", "on_user_turn_inference_triggered",
]


def frame_of(op, arg, wall):
    kind = {
        "vad+": lambda: f.VADUserStartedSpeakingFrame(start_secs=0.2, timestamp=wall),
        "vad-": lambda: f.VADUserStoppedSpeakingFrame(stop_secs=0.2, timestamp=wall),
        "tr": lambda: f.TranscriptionFrame(arg, "u", "t"),
        "trf": lambda: f.TranscriptionFrame(arg, "u", "t", finalized=True),
        "eager": lambda: f.EagerTranscriptionFrame(arg, "u", "t"),
        "prop+": f.ProposedUserStartedSpeakingFrame,
        "prop-": f.ProposedUserStoppedSpeakingFrame,
        "user+": f.UserStartedSpeakingFrame,
        "user-": f.UserStoppedSpeakingFrame,
        "bot+": f.BotStartedSpeakingFrame,
        "bot-": f.BotStoppedSpeakingFrame,
        "work+": lambda: f.BackgroundWorkStartedFrame(work_id="w"),
        "work-": lambda: f.BackgroundWorkFinishedFrame(work_id="w"),
        "connect": f.ClientConnectedFrame,
        "text": lambda: f.TextFrame("x"),
        "stt": lambda: f.STTMetadataFrame(service_name="s", ttfs_p99_latency=0.35),
        "end": f.EndFrame,
        "cancel": f.CancelFrame,
    }[op]
    return kind()


async def run_case(loop, config, steps):
    start, stop, timeout, idle, waiting, connect = config
    lines = []
    p = UserTurnProcessor(
        user_turn_strategies=UserTurnStrategies(
            start=[make_start(s) for s in start.split(",")], stop=[make_stop(s, None) for s in stop.split(",")]
        ),
        user_turn_stop_timeout=float(timeout), user_idle_timeout=float(idle), user_waiting_timeout=float(waiting),
        user_idle_on_client_connected=connect == "1",
    )

    def log(text):
        lines.append(f"<{round(loop.now * 1000)}|{text}")

    async def push_frame(frame, direction=FrameDirection.DOWNSTREAM):
        log(f"{'d' if direction == FrameDirection.DOWNSTREAM else 'u'} {type(frame).__name__}")

    p.push_frame = push_frame
    for event in EVENTS:
        async def handler(_, *args, event=event):
            name = [type(a).__name__ if a else "-" for a in args[:1]] if "resumed" not in event else []
            log(" ".join(["e", event.removeprefix("on_user_").removeprefix("turn_"), *name]))

        p._event_handlers[event].is_sync = True
        p.add_event_handler(event, handler)
    manager = TaskManager()
    manager.setup(TaskManagerParams(loop=loop))
    await p.setup(FrameProcessorSetup(clock=SystemClock(), task_manager=manager, pipeline_worker=None))
    await p.process_frame(f.StartFrame(), FrameDirection.DOWNSTREAM)
    for at, op, arg, up in steps:
        await asyncio.sleep(at / 1000 - loop.now)
        await settle()
        lines.append(f">{at}|{op}|{arg}|{up}")
        way = FrameDirection.UPSTREAM if up else FrameDirection.DOWNSTREAM
        await p.process_frame(frame_of(op, arg, 1000.0 + loop.now), way)
        await settle()
    # A cancelled pipeline is cleaned up at once.
    if steps[-1][1] != "cancel":
        await asyncio.sleep(30)
    await p.cleanup()
    return lines


CONFIGS = [
    ("vad,trans", "speech:0.6:w", ["vad+", "vad-", "tr", "trf", "vad+", "vad-", "user+", "user-", "prop+", "prop-"]),
    ("vad:q", "speech:0.4:n", ["vad+", "vad-", "tr", "vad+", "vad-"]),
    ("ext", "ext:0.5:w", ["prop+", "prop-", "user+", "user-", "tr", "trf"]),
    ("vad", "ext:0.5:n", ["vad+", "prop+", "prop-", "user+", "user-"]),
    ("ext", "eager:0.9:n", ["prop+", "prop-", "eager", "tr", "trf", "prop+", "prop-"]),
]


def main():
    rng = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 31)
    out = []
    for _ in range(int(sys.argv[1]) if len(sys.argv) > 1 else 12):
        for start, stop, ops in CONFIGS:
            idle, waiting = rng.choice(["0", "1.2303"]), rng.choice(["0", "2.1101"])
            config = (start, stop, rng.choice(["1.7203", "4.4401"]), idle, waiting, rng.choice(["0", "1"]))
            steps, now, vad = [(1, "stt", "", 0)], 0, False
            for residue in rng.sample(range(1, 50), 30):
                now = (now // 50 + rng.choice([1, 2, 5, 9, 30, 70])) * 50 + residue
                op = rng.choice(ops + ["bot+", "bot-", "bot-", "work+", "work-", "connect", "text"])
                if op == "vad-" and not vad:
                    op = "vad+"
                vad = op == "vad+" if op in ("vad+", "vad-") else vad
                arg = rng.choice(["hi", "Hi!", "you there", ""]) if op in ("tr", "trf", "eager") else ""
                steps.append((now, op, arg, int(op.startswith("bot") or rng.random() < 0.1)))
            if rng.random() < 0.4:
                steps.insert(rng.randrange(8, 30), None)
                at = steps.index(None)
                # Nothing but system frames is left to come once the session ends.
                steps[at:] = [(steps[at - 1][0] + 13, rng.choice(["end", "cancel"]), "", 0)]
            out.append("case|" + "|".join(config))
            out += run_virtual(lambda loop: run_case(loop, config, steps))
    if ERRORS:
        sys.exit("".join(ERRORS))
    print("\n".join(out))


if __name__ == "__main__":
    main()
