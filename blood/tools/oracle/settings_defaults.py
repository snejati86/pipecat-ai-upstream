"""Record the default settings and options of upstream's STT and TTS services in testdata/settings/defaults.json.

    env -i PATH="$PATH" HOME=/tmp python tools/oracle/settings_defaults.py

Every concrete service in `pipecat.services` is made with nothing but the arguments it requires. SDKs that are not
installed are replaced by empty stand-ins, as no default depends on them. A setting whose value comes from such an SDK is
left out. `pipecat/defaults_tests.blood` compares the port's constructors with the recording.
"""

import asyncio
import dataclasses
import enum
import importlib
import importlib.abc
import importlib.machinery
import inspect
import json
import pkgutil
import sys
import types
import warnings
from pathlib import Path
from unittest.mock import MagicMock

from loguru import logger

OUT = Path(__file__).resolve().parents[2] / "testdata" / "settings" / "defaults.json"

SDKS = """aws_sdk_bedrock_runtime aws_sdk_sagemaker_runtime_http2 smithy_aws_core smithy_core smithy_http
smithy_aws_event_stream smithy_json aiobotocore botocore boto3 azure camb ormsgpack google groq livekit mistralai
rimelabs_sdk rime_api sarvamai speechmatics av piper_tts""".split()


class StandInType(type):
    def __getattr__(cls, name):
        if name.startswith("__"):
            raise AttributeError(name)
        if name == "value":
            return cls.__name__.lower()
        made = StandInType(name, (StandIn,), {})
        setattr(cls, name, made)
        return made


class StandIn(Exception, metaclass=StandInType):
    def __init__(self, *args, **kwargs):
        self.__dict__.update(kwargs)

    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return StandIn()

    def __call__(self, *args, **kwargs):
        return StandIn()

    @classmethod
    def __get_pydantic_core_schema__(cls, source, handler):
        from pydantic_core import core_schema

        return core_schema.any_schema()


class StandInModule(types.ModuleType):
    def __getattr__(self, name):
        if name == "__version__":
            return "1"
        if name.startswith("__"):
            raise AttributeError(name)
        made = StandInType(name, (StandIn,), {"__module__": self.__name__})
        setattr(self, name, made)
        return made


class Finder(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def find_spec(self, name, path, target=None):
        if name.split(".")[0] in SDKS:
            return importlib.machinery.ModuleSpec(name, self, is_package=True)

    def create_module(self, spec):
        return StandInModule(spec.name)

    def exec_module(self, module):
        pass


sys.meta_path.append(Finder())
warnings.simplefilter("ignore")
logger.remove()

import google.auth  # noqa: E402

google.auth.default = lambda *args, **kwargs: (StandIn(), "project")

import pipecat.services  # noqa: E402
from pipecat.services.settings import is_given  # noqa: E402
from pipecat.services.stt_service import STTService  # noqa: E402
from pipecat.services.tts_service import TTSService  # noqa: E402

TTS_OPTIONS = {
    "push_text_frames": "_push_text_frames",
    "push_stop_frames": "_push_stop_frames",
    "push_start_frame": "_push_start_frame",
    "pause_frame_processing": "_pause_frame_processing",
    "append_trailing_space": "_append_trailing_space",
    "reuse_context_id_within_turn": "_reuse_context_id_within_turn",
    "processing_metrics": "supports_processing_metrics",
    "stop_frame_timeout": "_stop_frame_timeout_s",
    "push_silence_after_stop": "_push_silence_after_stop",
    "silence_time": "_silence_time_s",
    "max_consecutive_zero_audio_contexts": "_max_consecutive_zero_audio_contexts",
    "text_aggregation_mode": "_text_aggregation_mode",
}
STT_OPTIONS = {
    "audio_passthrough": "_audio_passthrough",
    "ttfb_timeout": "_stt_ttfb_timeout",
    "ttfs_p99": "_ttfs_p99_latency",
    "keepalive_timeout": "_keepalive_timeout",
    "keepalive_interval": "_keepalive_interval",
}


def plain(value):
    """`value` as JSON, or an error if it comes from a stand-in."""
    if isinstance(value, enum.Enum):
        return plain(value.value)
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, dict):
        return {k: plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    raise TypeError(type(value).__name__)


def make(cls):
    needed = {}
    for p in list(inspect.signature(cls.__init__).parameters.values())[1:]:
        if p.default is not p.empty or p.kind in (p.VAR_KEYWORD, p.VAR_POSITIONAL):
            continue
        if p.name in ("aiohttp_session", "http_client", "client"):
            needed[p.name] = MagicMock()
        else:
            needed[p.name] = "https://x.test" if "url" in p.name or "endpoint" in p.name else "x"
    if cls.__name__ == "GeminiTTSService":
        needed["use_genai"] = True
    if cls.__name__ == "RimeV1TTSService":
        needed["settings"] = cls.Settings(model="coda", voice="v")
    trials = [
        lambda: {},
        lambda: {"region": "r"},
        lambda: {"api_key": "x", "region": "r"},
        lambda: {"api_key": "x"},
        lambda: {"api_key": "x", "settings": cls.Settings(voice="v")},
        lambda: {"settings": cls.Settings(voice="v")},
    ]
    problem = None
    for more in trials:
        try:
            return cls(**needed, **more())
        except Exception as e:
            problem = e
    print("left out:", cls.__name__, repr(problem)[:100], file=sys.stderr)
    return None


async def main():
    out = {}
    for info in pkgutil.walk_packages(pipecat.services.__path__, "pipecat.services."):
        if "stt" not in info.name and "tts" not in info.name:
            continue
        try:
            module = importlib.import_module(info.name)
        except Exception as e:
            print("not imported:", info.name, repr(e)[:100], file=sys.stderr)
            continue
        for name, cls in list(vars(module).items()):
            if not inspect.isclass(cls) or cls.__module__ != info.name or inspect.isabstract(cls):
                continue
            if name != cls.__name__ or not issubclass(cls, (STTService, TTSService)):
                continue
            service = make(cls)
            if service is None:
                continue
            settings = {}
            for f in dataclasses.fields(service._settings):
                value = getattr(service._settings, f.name)
                if f.name == "extra" or not is_given(value):
                    continue
                try:
                    # "v" is the voice given to a service that does not do without one.
                    settings[f.name] = None if (f.name, value) == ("voice", "v") else plain(value)
                except TypeError:
                    print("no value:", name, f.name, file=sys.stderr)
            options = {}
            for key, attribute in (TTS_OPTIONS if issubclass(cls, TTSService) else STT_OPTIONS).items():
                value = getattr(service, attribute)
                options[key] = plain(value() if callable(value) else value)
            if not getattr(service, "supports_ttfs", True):
                options["ttfs_p99"] = 0.0
            out[name] = {"settings": settings, "options": options}
    lines = [f"{json.dumps(k)}: {json.dumps(v, sort_keys=True)}" for k, v in sorted(out.items())]
    OUT.parent.mkdir(exist_ok=True)
    OUT.write_text("{\n" + ",\n".join(lines) + "\n}\n")
    print(len(out), "services")


asyncio.run(main())
