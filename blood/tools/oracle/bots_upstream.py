"""The bots of `blood/pipecat/bots`, written with upstream Python Pipecat.

usage: python bots_upstream.py cascade|rtvi|realtime|flow

Reads the same environment variables and writes the same journal as the Blood bots, so `bots_compare.py` can hold one
against the other. Needs upstream with its deepgram, cartesia, elevenlabs, openai, anthropic and websocket extras.
"""
import asyncio, dataclasses, itertools, json, math, os, re, sys

import numpy as np
import uvicorn
from fastapi import FastAPI, WebSocket
from loguru import logger

from pipecat.audio.vad.vad_analyzer import VADAnalyzer
from pipecat.flows import FlowManager, NodeConfig
from pipecat.frames.frames import *
from pipecat.observers.base_observer import BaseObserver
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker, ProcessorUnusablePolicy
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import LLMContextAggregatorPair, LLMUserAggregatorParams
from pipecat.runner.utils import parse_telephony_websocket
from pipecat.serializers.protobuf import ProtobufFrameSerializer
from pipecat.serializers.twilio import TwilioFrameSerializer
from pipecat.services.cartesia.tts import CartesiaTTSService
from pipecat.services.deepgram.stt import DeepgramSTTService
from pipecat.services.llm_service import FunctionCallParams
from pipecat.services.openai.llm import OpenAILLMService
from pipecat.transports.websocket.fastapi import FastAPIWebsocketParams, FastAPIWebsocketTransport
from pipecat.turns.user_start import TranscriptionUserTurnStartStrategy, VADUserTurnStartStrategy
from pipecat.turns.user_stop import SpeechTimeoutUserTurnStopStrategy
from pipecat.turns.user_turn_strategies import UserTurnStrategies
from pipecat.workers.runner import WorkerRunner

env = os.environ.get


class EnergyVAD(VADAnalyzer):
    """`pipecat.audio.EnergyConfidence` of the Blood port, which has no neural VAD."""

    floor = -65.0

    def num_frames_required(self):
        return self.sample_rate * 32 // 1000

    def voice_confidence(self, buffer):
        x = np.frombuffer(buffer, dtype=np.int16) / 32768.0
        variance = float(np.mean(x * x) - np.mean(x) ** 2)
        level = 10 * math.log10(variance) if variance > 1e-15 else -math.inf
        floor = max(self.floor, -65.0)
        above = level - floor
        self.floor = max(level, -65.0) if level < self.floor else max(min(level, floor + len(x) / self.sample_rate), -65.0)
        return min(max((above - 6.0) / 12.0, 0.0), 1.0)


def user_params():
    return LLMUserAggregatorParams(
        vad_analyzer=EnergyVAD(),
        user_turn_strategies=UserTurnStrategies(
            start=[VADUserTurnStartStrategy(), TranscriptionUserTurnStartStrategy()],
            stop=[SpeechTimeoutUserTurnStopStrategy(user_speech_timeout=0.6)],
        ),
    )


# ---- the journal ----

TOLD = {
    ClientConnectedFrame: [], InterruptionFrame: [], VADUserStartedSpeakingFrame: [], VADUserStoppedSpeakingFrame: [],
    UserStartedSpeakingFrame: [], UserStoppedSpeakingFrame: [], BotStartedSpeakingFrame: [], BotStoppedSpeakingFrame: [],
    InterimTranscriptionFrame: ["text"], TranscriptionFrame: ["text"], LLMContextFrame: [], LLMFullResponseStartFrame: [], LLMFullResponseEndFrame: [],
    FunctionCallInProgressFrame: ["function_name", "arguments"], FunctionCallResultFrame: ["function_name", "result"],
    TTSSpeakFrame: ["text"], TTSStartedFrame: [], TTSTextFrame: ["text"], TTSStoppedFrame: [], ErrorFrame: ["error"], EndFrame: [], CancelFrame: [],
}


class Journal(BaseObserver):
    """Notes each frame that matters where it is first pushed."""

    def __init__(self, call):
        super().__init__(observe_every_push=False)
        self.call = call

    def write(self, **line):
        print(json.dumps({"call": self.call, **line}, ensure_ascii=False), flush=True)

    async def on_push_frame(self, data):
        fields = TOLD.get(type(data.frame))
        if fields is None:
            return
        self.write(ms=round(data.timestamp / 1e6), frame=type(data.frame).__name__, by=str(data.source).split("#")[0], **{f: getattr(data.frame, f) for f in fields})


# ---- tools ----


async def get_current_weather(params: FunctionCallParams, location: str, format: str):
    """Get the current weather.

    Args:
        location: The city and state, e.g. San Francisco, CA.
        format: The temperature unit to use. Must be either "celsius" or "fahrenheit".
    """
    await params.result_callback({"location": location, "conditions": "sunny", "temperature": 21 if format == "celsius" else 70})


async def end_call(params: FunctionCallParams):
    """End the call when the caller says goodbye."""
    await params.llm.push_frame(TTSSpeakFrame("Goodbye, and take care."))
    await params.result_callback({"status": "ending"}, properties=FunctionCallResultProperties(run_llm=False))
    await params.llm.push_frame(EndWorkerFrame(), FrameDirection.UPSTREAM)


SYSTEM = "You are a helpful assistant on the phone. Your words are spoken aloud, so keep them short and plain."

from pipecat.processors.frame_processor import FrameDirection  # noqa: E402

# ---- the bots ----


def accounts():
    return {"account_sid": env("TWILIO_ACCOUNT_SID"), "auth_token": env("TWILIO_AUTH_TOKEN"), "base_url": env("TWILIO_BASE_URL")}


async def twilio(websocket):
    _, data = await parse_telephony_websocket(websocket)
    serializer = TwilioFrameSerializer(stream_sid=data["stream_id"], call_sid=data["call_id"], **accounts())
    params = FastAPIWebsocketParams(audio_in_enabled=True, audio_out_enabled=True, add_wav_header=False, serializer=serializer)
    return FastAPIWebsocketTransport(websocket, params), data["call_id"], (data.get("body") or {}).get("caller_name")


def deepgram():
    return DeepgramSTTService(api_key=env("DEEPGRAM_API_KEY"), base_url=env("DEEPGRAM_BASE_URL"))


def openai():
    return OpenAILLMService(api_key=env("OPENAI_API_KEY"), base_url=env("OPENAI_BASE_URL"), settings=OpenAILLMService.Settings(model=env("OPENAI_MODEL"), system_instruction=SYSTEM))


def cartesia():
    return CartesiaTTSService(api_key=env("CARTESIA_API_KEY"), url=env("CARTESIA_URL"), settings=CartesiaTTSService.Settings(voice=env("CARTESIA_VOICE")))


async def serve(transport, call, processors, context, *, params=None, rtvi=False, connected):
    worker = PipelineWorker(
        Pipeline(processors), params=params or PipelineParams(), observers=[Journal(call)], enable_rtvi=rtvi,
        processor_unusable_policy=ProcessorUnusablePolicy.END,
    )
    runner = WorkerRunner(handle_sigint=False)

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        await connected(worker)

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        await runner.cancel()

    await runner.add_workers(worker)
    await runner.run()
    print(json.dumps({"call": call, "context": context.get_messages()}, ensure_ascii=False), flush=True)


def greeting(context, name):
    async def go(worker):
        about = f"The caller's name is {name}. " if name else ""
        context.add_message({"role": "developer", "content": about + "Please introduce yourself to the user."})
        await worker.queue_frames([LLMRunFrame()])

    return go


async def cascade(websocket):
    transport, call, name = await twilio(websocket)
    context = LLMContext(tools=[get_current_weather, end_call])
    user, assistant = LLMContextAggregatorPair(context, user_params=user_params())
    processors = [transport.input(), deepgram(), user, openai(), cartesia(), transport.output(), assistant]
    await serve(transport, call, processors, context, connected=greeting(context, name))


apps = itertools.count(1)


async def rtvi(websocket):
    from pipecat.services.anthropic.llm import AnthropicLLMService
    from pipecat.services.elevenlabs.tts import ElevenLabsTTSService

    params = FastAPIWebsocketParams(audio_in_enabled=True, audio_out_enabled=True, add_wav_header=False, serializer=ProtobufFrameSerializer())
    transport = FastAPIWebsocketTransport(websocket, params)
    from anthropic import AsyncAnthropic

    llm = AnthropicLLMService(
        api_key=env("ANTHROPIC_API_KEY"), client=AsyncAnthropic(api_key=env("ANTHROPIC_API_KEY"), base_url=env("ANTHROPIC_BASE_URL")),
        settings=AnthropicLLMService.Settings(model=env("ANTHROPIC_MODEL"), system_instruction=SYSTEM),
    )
    tts = ElevenLabsTTSService(api_key=env("ELEVENLABS_API_KEY"), url=env("ELEVENLABS_URL"), settings=ElevenLabsTTSService.Settings(voice=env("ELEVENLABS_VOICE")))
    context = LLMContext(tools=[get_current_weather, end_call])
    user, assistant = LLMContextAggregatorPair(context, user_params=user_params())
    processors = [transport.input(), deepgram(), user, llm, tts, transport.output(), assistant]
    await serve(transport, f"app-{next(apps)}", processors, context, rtvi=True, connected=greeting(context, None))


async def realtime(websocket):
    from pipecat.services.openai.realtime.events import AudioConfiguration, AudioInput, InputAudioTranscription, SessionProperties
    from pipecat.services.openai.realtime.llm import OpenAIRealtimeLLMService

    transport, call, name = await twilio(websocket)
    llm = OpenAIRealtimeLLMService(
        api_key=env("OPENAI_API_KEY"), base_url=env("OPENAI_REALTIME_URL"),
        settings=OpenAIRealtimeLLMService.Settings(
            model=env("OPENAI_REALTIME_MODEL"), system_instruction=SYSTEM,
            session_properties=SessionProperties(audio=AudioConfiguration(input=AudioInput(transcription=InputAudioTranscription()))),
        ),
    )
    context = LLMContext(tools=[get_current_weather, end_call])
    user, assistant = LLMContextAggregatorPair(context)
    params = PipelineParams(audio_in_sample_rate=24000, audio_out_sample_rate=24000)
    await serve(transport, call, [transport.input(), user, llm, transport.output(), assistant], context, params=params, connected=greeting(context, name))


# ---- the flow ----


async def choose_pizza(flow_manager: FlowManager):
    """The caller wants to order pizza."""
    return None, pizza_node()


async def choose_sushi(flow_manager: FlowManager):
    """The caller wants to order sushi."""
    return None, sushi_node()


async def select_pizza_order(flow_manager: FlowManager, size: str, pizza_type: str):
    """Record the pizza order details.

    Args:
        size: Size of the pizza. Must be one of "small", "medium", or "large".
        pizza_type: Type of pizza.
    """
    return {"size": size, "type": pizza_type, "price": {"small": 10, "medium": 15}.get(size, 20)}, confirm_node()


async def select_sushi_order(flow_manager: FlowManager, count: int, roll_type: str):
    """Record the sushi order details.

    Args:
        count: Number of sushi rolls to order.
        roll_type: Type of sushi roll.
    """
    return {"count": count, "type": roll_type, "price": count * 8}, confirm_node()


async def complete_order(flow_manager: FlowManager):
    """The caller confirms that the order is correct."""
    return None, end_node()


async def revise_order(flow_manager: FlowManager):
    """The caller wants to change the order."""
    return None, initial_node()


async def get_delivery_estimate(flow_manager: FlowManager):
    """Say how long the delivery takes."""
    return {"time": "about 30 minutes"}, None


def node(name, task, functions, **more):
    return NodeConfig(name=name, task_messages=[{"role": "developer", "content": task}], functions=functions, **more)


def initial_node():
    return node(
        "initial", "Greet the caller briefly and ask whether they'd like pizza or sushi, then wait for them to use a function to choose.", [choose_pizza, choose_sushi],
        role_message="You are an order-taking assistant on the phone. Always use the available functions to progress the conversation.",
        pre_actions=[{"type": "tts_say", "text": "Welcome to the Blue Harbor kitchen."}],
    )


def pizza_node():
    return node("choose_pizza", "Get the pizza's size and type and call select_pizza_order with them.", [select_pizza_order])


def sushi_node():
    return node("choose_sushi", "Get the roll count and type and call select_sushi_order with them.", [select_sushi_order])


def confirm_node():
    return node("confirm", "Say the order back once with the total and ask if that's right.", [complete_order, revise_order])


def end_node():
    return node("end", "Thank the caller for the order and say goodbye.", [], post_actions=[{"type": "end_conversation"}])


async def flow(websocket):
    transport, call, _ = await twilio(websocket)
    llm = OpenAILLMService(api_key=env("OPENAI_API_KEY"), base_url=env("OPENAI_BASE_URL"), settings=OpenAILLMService.Settings(model=env("OPENAI_MODEL")))
    context = LLMContext()
    pair = LLMContextAggregatorPair(context, user_params=user_params())
    managers = []

    async def go(worker):
        manager = FlowManager(worker=worker, llm=llm, context_aggregator=pair, transport=transport, global_functions=[get_delivery_estimate])
        managers.append(manager)
        await manager.initialize(initial_node())

    processors = [transport.input(), deepgram(), pair.user(), llm, cartesia(), transport.output(), pair.assistant()]
    await serve(transport, call, processors, context, connected=go)


# ---- the server ----


async def main(bot):
    logger.remove()
    logger.add(sys.stderr, level=env("LOG_LEVEL", "WARNING"))
    app = FastAPI()

    @app.websocket("/ws")
    async def ws(websocket: WebSocket):
        await websocket.accept()
        await bot(websocket)

    host, _, port = env("BOT_LISTEN", "127.0.0.1:0").rpartition(":")
    server = uvicorn.Server(uvicorn.Config(app, host=host, port=int(port), log_level="warning"))
    serving = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0.01)
    print(json.dumps({"port": server.servers[0].sockets[0].getsockname()[1]}), flush=True)
    await serving


asyncio.run(main({"cascade": cascade, "rtvi": rtvi, "realtime": realtime, "flow": flow}[sys.argv[1]]))
