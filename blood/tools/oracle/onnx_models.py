"""Record what ONNX Runtime computes for the two voice models, and compare pipecat.onnx with it.

Run with a Python that has upstream Pipecat and onnxruntime installed, from any directory:

    python tools/oracle/onnx_models.py
        writes testdata/onnx for pipecat/onnx/*_tests.blood.

    blood build bots.models.main --release -o /tmp/models
    python tools/oracle/onnx_models.py compare /tmp/models file.wav ...
        runs both models whole over real audio, in both implementations, and prints how far they are apart: for Silero each
        confidence, and for Smart Turn the features, every quantised value inside the model, the same again with each operator
        given ONNX Runtime's own inputs, and the probability. It also prints the time each takes. The files are mono WAV with
        16 bits. Smart Turn's model comes from the installed upstream, or from SMART_TURN_MODEL.

ONNX files are read and written here by hand, because upstream does not install the `onnx` package.
"""

import asyncio
import base64
import io
import os
import struct
import subprocess
import sys
import tempfile
import time
import wave
from importlib import resources
from pathlib import Path

import numpy as np
import onnxruntime as ort

from pipecat.audio.resamplers.sinc_resampler import SincAudioResampler
from pipecat.audio.turn.smart_turn._whisper_features import compute_whisper_log_mel_features
from pipecat.audio.turn.smart_turn.local_smart_turn_v3 import LocalSmartTurnAnalyzerV3
from pipecat.audio.vad.silero import SileroOnnxModel, SileroVADAnalyzer

OUT = Path(__file__).resolve().parents[2] / "testdata" / "onnx"
SILERO = str(resources.files("pipecat.audio.vad.data").joinpath("silero_vad.onnx"))
SMART_TURN = os.environ.get("SMART_TURN_MODEL") or str(
    resources.files("pipecat.audio.turn.smart_turn.data").joinpath("smart-turn-v3.2-cpu.onnx")
)

# Protocol buffers -----------------------------------------------------------------------------------------------------


def varint(n: int) -> bytes:
    n &= (1 << 64) - 1
    out = b""
    while n > 127:
        out += bytes([n & 127 | 128])
        n >>= 7
    return out + bytes([n])


def field(number: int, value) -> bytes:
    if isinstance(value, int):
        return varint(number << 3) + varint(value)
    if isinstance(value, float):
        return varint(number << 3 | 5) + struct.pack("<f", value)
    if isinstance(value, str):
        value = value.encode()
    return varint(number << 3 | 2) + varint(len(value)) + value


def fields(data: bytes) -> list:
    out, i = [], 0

    def read():
        nonlocal i
        n = shift = 0
        while True:
            c = data[i]
            i += 1
            n |= (c & 127) << shift
            shift += 7
            if c < 128:
                return n

    while i < len(data):
        tag = read()
        kind = tag & 7
        if kind == 0:
            value = read()
        else:
            size = {1: 8, 5: 4}.get(kind) or read()
            value = data[i : i + size]
            i += size
        out.append((tag >> 3, value))
    return out


def write(parts: list) -> bytes:
    return b"".join(field(n, v) for n, v in parts)


TYPES = {1: "<f4", 2: "u1", 3: "i1", 6: "<i4", 7: "<i8", 9: "?"}
CODES = {np.dtype(v): k for k, v in TYPES.items()}


def tensor_bytes(name: str, a) -> bytes:
    a = np.asarray(a)
    return b"".join(field(1, d) for d in a.shape) + field(2, CODES[a.dtype]) + field(8, name) + field(9, a.tobytes())


def whole_numbers(parts: list, number: int) -> list[int]:
    out = []
    for n, v in parts:
        if n == number and isinstance(v, int):
            out.append(v)
        elif n == number:  # Several, packed: read them as if each had a tag.
            data = b"".join(b"\x08" + bytes([c]) if last else bytes([c]) for c, last in zip(v, [True] + [c < 128 for c in v]))
            out += [x for _, x in fields(data)]
    return [x - (1 << 64) if x >> 63 else x for x in out]


def read_tensor(data: bytes):
    parts = fields(data)
    dims = whole_numbers(parts, 1)
    kind = next(v for n, v in parts if n == 2)
    name = next((v.decode() for n, v in parts if n == 8), "")
    raw = next((v for n, v in parts if n == 9), None)
    if raw is not None:
        a = np.frombuffer(raw, TYPES[kind])
    elif kind == 1:
        a = np.frombuffer(b"".join(v for n, v in parts if n == 4), "<f4")
    else:
        a = np.array(whole_numbers(parts, 7 if kind == 7 else 5), TYPES[kind])
    return name, a.reshape(dims)


def attribute(name: str, value) -> bytes:
    if isinstance(value, float):
        return write([(1, name), (2, value), (20, 1)])
    if isinstance(value, int):
        return write([(1, name), (3, value), (20, 2)])
    if isinstance(value, str):
        return write([(1, name), (4, value), (20, 3)])
    if isinstance(value, bytes):  # A graph.
        return write([(1, name), (6, value), (20, 5)])
    if isinstance(value, np.ndarray):
        return write([(1, name), (5, tensor_bytes("", value)), (20, 4)])
    return write([(1, name), *((8, v) for v in value), (20, 7)])


def node(op: str, inputs, outputs, **attributes) -> bytes:
    return write(
        [*((1, i) for i in inputs), *((2, o) for o in outputs), (4, op)]
        + [(5, attribute(k, v)) for k, v in attributes.items()]
    )


def port(name: str, code: int | None = None, rank: int = 0) -> bytes:
    """An input or output, with its type if there is one."""
    if code is None:
        return field(1, name)
    shape = b"".join(field(1, field(2, f"{name}_{i}")) for i in range(rank))
    return write([(1, name), (2, field(1, field(1, code) + field(2, shape)))])


def graph(nodes, constants: dict, inputs: list, outputs: list) -> bytes:
    return write(
        [(1, n) for n in nodes]
        + [(2, "g")]
        + [(5, tensor_bytes(k, v)) for k, v in constants.items()]
        + [(11, i) for i in inputs]
        + [(12, port(o)) for o in outputs]
    )


def model(g: bytes, opset: int = 18) -> bytes:
    return write([(1, 8), (8, field(2, opset)), (7, g)])


def session(data: bytes, level=ort.GraphOptimizationLevel.ORT_ENABLE_ALL):
    options = ort.SessionOptions()
    options.intra_op_num_threads = 1
    options.inter_op_num_threads = 1
    options.graph_optimization_level = level
    options.log_severity_level = 3
    return ort.InferenceSession(data, options)


class Graph:
    """A graph that was read: its nodes as (op, inputs, outputs, bytes), and its constants."""

    def __init__(self, data: bytes):
        self.parts = fields(data)
        self.nodes = []
        self.constants = {}
        for n, v in self.parts:
            if n == 1:
                f = fields(v)
                op = next(x.decode() for k, x in f if k == 4)
                self.nodes.append((op, [x.decode() for k, x in f if k == 1], [x.decode() for k, x in f if k == 2], v))
            elif n == 5:
                name, value = read_tensor(v)
                self.constants[name] = value
        self.maker = {o: i for i, n in enumerate(self.nodes) for o in n[2]}

    def attributes(self, i: int) -> dict:
        return {next(x for k, x in fields(a) if k == 1).decode(): fields(a) for n, a in fields(self.nodes[i][3]) if n == 5}

    def unit(self, output: str) -> tuple[list, list]:
        """The nodes that compute a quantised value from quantised ones, and what those read."""
        seen, leaves = set(), []

        def visit(name):
            if name not in self.maker:
                leaves.append(name)
                return
            i = self.maker[name]
            if i in seen:
                return
            seen.add(i)
            op, inputs, _, _ = self.nodes[i]
            for x in inputs:
                if op == "DequantizeLinear":
                    leaves.append(x)
                elif x:
                    visit(x)

        visit(output)
        return sorted(seen), list(dict.fromkeys(leaves))


def graph_of(path: str) -> bytes:
    return next(v for n, v in fields(Path(path).read_bytes()) if n == 7)


# Files of cases ---------------------------------------------------------------------------------------------------------


def packed(name: str, a: np.ndarray) -> str:
    a = np.asarray(a)
    return f"{name}:{CODES[a.dtype]}:{','.join(map(str, a.shape))}:{base64.b64encode(a.tobytes()).decode()}"


def case(name: str, data: bytes, inputs: dict, outputs: dict) -> str:
    """One line of a file that `pipecat.onnx.read_cases` reads."""
    parts = [name, base64.b64encode(data).decode()]
    return "\t".join(parts + ["<" + packed(k, v) for k, v in inputs.items()] + [">" + packed(k, v) for k, v in outputs.items()])


def solved(name: str, data: bytes, inputs: dict, outputs: list) -> str:
    return case(name, data, inputs, dict(zip(outputs, session(data).run(outputs, inputs))))


# Audio ------------------------------------------------------------------------------------------------------------------


def read_wav(path) -> tuple[np.ndarray, int]:
    with wave.open(str(path)) as w:
        assert w.getnchannels() == 1 and w.getsampwidth() == 2, f"{path} is not mono with 16 bits"
        return np.frombuffer(w.readframes(w.getnframes()), "<i2"), w.getframerate()


def resampled(audio: np.ndarray, rate: int, wanted: int) -> np.ndarray:
    if rate == wanted:
        return audio
    return np.frombuffer(asyncio.run(SincAudioResampler().resample(audio.tobytes(), rate, wanted)), "<i2")


def scores(audio: np.ndarray, rate: int) -> np.ndarray:
    m = SileroOnnxModel(SILERO)
    n = 512 if rate == 16000 else 256
    return np.array([m(audio[i : i + n].astype("f4") / 32768, rate).item() for i in range(0, len(audio) - n + 1, n)], "f4")


class Lcg:
    """The generator the Blood tests use."""

    def __init__(self, seed: int):
        self.s = seed

    def noise(self, n: int, amp: int) -> np.ndarray:
        out = np.empty(n, np.int64)
        for i in range(n):
            self.s = (self.s * 1103515245 + 12345) & 0x7FFFFFFF
            out[i] = (self.s >> 8) % (2 * amp + 1) - amp
        return out


def chord(n: int, rate: int, amp: int) -> np.ndarray:
    """Music, after `chord` in the Blood tests: three held notes and a plucked one each quarter of a second."""
    t = np.arange(n) / rate
    held = sum(np.sin(2 * np.pi * f * t) for f in (130.8, 164.8, 196.0))
    notes = np.array([261.6, 392.0, 329.6, 523.3, 293.7, 440.0])
    beat = np.arange(n) // (rate // 4)
    u = (np.arange(n) % (rate // 4)) / rate
    f = notes[beat % 6]
    plucked = sum(np.sin(2 * np.pi * f * h * u) / h for h in range(1, 6)) * np.exp(-6 * u)
    return np.rint((0.3 * held + plucked) * amp / 2.5).astype(np.int64)


# Recording ----------------------------------------------------------------------------------------------------------------


def branch(which: str) -> tuple[bytes, Graph]:
    """One of the two halves of Silero as a model of its own, so that ONNX Runtime can give out what is inside."""
    top = Graph(graph_of(SILERO))
    i = next(i for i, n in enumerate(top.nodes) if n[0] == "If")
    data = next(v for k, v in top.attributes(i)[which] if k == 6)
    return data, Graph(data)


def silero_inside(which: str, rate: int, audio: np.ndarray, windows: list[int]) -> list[str]:
    data, g = branch(which)
    prefix = next(o for n in g.nodes for o in n[2] if "/stft/Sqrt_output_0" in o)[: -len("/stft/Sqrt_output_0")]
    inner = [prefix + "/stft/Sqrt_output_0"]
    inner += [prefix + f"/encoder/{i}/activation/Relu_output_0" for i in range(4)]
    inner += [prefix + "/decoder/decoder/1/Relu_output_0", prefix + "/decoder/decoder/2/Conv_output_0"]
    outputs = [fields(v)[0][1].decode() for n, v in g.parts if n == 12]
    parts = g.parts + [(11, port("input", 1, 2)), (11, port("state", 1, 3))] + [(12, port(n)) for n in inner]
    s = session(model(write(parts), 16))
    n, overlap = (512, 64) if rate == 16000 else (256, 32)
    state = np.zeros((2, 1, 128), "f4")
    x = np.concatenate([np.zeros(overlap, "f4"), audio.astype("f4") / 32768])
    lines = []
    for w in range(max(windows) + 1):
        given = {"input": x[w * n : w * n + n + overlap][None], "state": state}
        out = s.run(outputs + inner, given)
        if w in windows:
            values = dict(zip(["output", "stateN"] + inner, out))
            lines.append(case(f"silero {rate} {w}", b"", given | {"sr": np.array(rate, "<i8")}, values))
        state = out[1]
    return lines


async def silero_stream(rate: int, audio: np.ndarray) -> tuple[list, list]:
    """The states after each 20 ms of a stream, as (state, count), and the windows after which the model was reset."""
    analyzer = SileroVADAnalyzer(sample_rate=rate)
    analyzer.set_sample_rate(rate)
    resets, seen, states = [], 0, []
    reset, score = analyzer._model.reset_states, analyzer.voice_confidence

    def counted(buffer):
        nonlocal seen
        seen += 1
        return score(buffer)

    def noted(*args, **kwargs):
        if not args and not kwargs:
            resets.append(seen)
        reset(*args, **kwargs)

    analyzer._model.reset_states, analyzer.voice_confidence = noted, counted
    n = rate // 50
    for i in range(0, len(audio) - n + 1, n):
        state = (await analyzer.analyze_audio(audio[i : i + n].tobytes())).name
        if not states or states[-1][0] != state:
            states.append([state, 0])
        states[-1][1] += 1
    await analyzer.cleanup()
    return states, resets


def stream_audio(name: str, speech: np.ndarray, rate: int) -> np.ndarray:
    """The same streams as `stream_audio` in the Blood tests."""
    g = Lcg(7)
    quiet = np.rint(speech * 0.15).astype(np.int64)
    if name == "noise":
        parts = [g.noise(12 * rate, 100), quiet + g.noise(len(speech), 100)]
    elif name == "music":
        parts = [chord(10 * rate, rate, 6000), g.noise(5 * rate // 2, 100), quiet]
    else:  # speech, with a pause
        parts = [g.noise(3 * rate, 100), speech, g.noise(rate // 10, 100), speech, g.noise(5 * rate, 100)]
    return np.clip(np.concatenate(parts), -32768, 32767).astype("<i2")


def record_silero():
    audio, rate = read_wav(OUT / "speech_16k.wav")
    lines, inside = [], []
    for r, which in ((16000, "then_branch"), (8000, "else_branch")):
        x = resampled(audio, rate, r)
        lines.append(f"scores\t{r}\t" + " ".join(repr(float(v)) for v in scores(x, r)))
        for name in ("noise", "music", "speech"):
            states, resets = asyncio.run(silero_stream(r, stream_audio(name, x.astype(np.int64), r)))
            runs = " ".join(f"{s}*{n}" for s, n in states)
            lines.append(f"stream\t{r}\t{name}\t{runs}\t{' '.join(map(str, resets))}")
        inside += silero_inside(which, r, x, [0, 20])
    (OUT / "silero.txt").write_text("\n".join(lines) + "\n")
    (OUT / "silero_inside.txt").write_text("\n".join(inside) + "\n")


def record_features():
    """Every 50th frame of the features of some sounds."""
    speech, _ = read_wav(OUT / "speech_16k.wav")
    sounds = {
        "speech": speech,
        "silence": np.zeros(128000, "<i2"),
        "noise": Lcg(3).noise(128000, 3000),
        "short": Lcg(4).noise(48000, 3000),
        "long": np.concatenate([Lcg(5).noise(100, 20000), Lcg(6).noise(128000, 400)]),
        "chord": chord(128000, 16000, 9000),
    }
    lines = []
    for name, x in sounds.items():
        x = x[-128000:].astype("f4") / 32768
        f = compute_whisper_log_mel_features(np.pad(x, (128000 - len(x), 0)))
        lines.append(f"{name}\t{base64.b64encode(f[:, ::50].astype('<f4').tobytes()).decode()}")
    (OUT / "features.txt").write_text("\n".join(lines) + "\n")


def record_turns():
    """What upstream's analyzer says with a small model in the place of Smart Turn, which is too large to keep here.

    The model weighs the mean of each mel over time, so that it hears both what is said and how long the silence before is.
    """
    m = Small()
    m.inputs = [port("input_features", 1, 3)]
    mean = m.op("Transpose", [m.op("ReduceMean", ["input_features", m.constant("axes", np.array([2]))], keepdims=1)], perm=[0, 2, 1])
    y = m.op("MatMul", [mean, m.constant("w", np.linspace(-0.2, 0.25, 80).astype("f4").reshape(80, 1))])
    y = m.op("Add", [y, m.constant("more", np.float32(1.0))])
    m.op("Sigmoid", [m.op("Squeeze", [y, m.constant("one", np.array([1]))])], "logits")
    data = model(graph(m.nodes, m.constants, m.inputs, ["logits"]))
    lines = [case("stand-in", data, {}, {})]
    speech, rate = read_wav(OUT / "speech_16k.wav")
    with tempfile.TemporaryDirectory() as d:
        path = Path(d) / "m.onnx"
        path.write_bytes(data)
        analyzer = LocalSmartTurnAnalyzerV3(smart_turn_model_path=str(path))
    for r in (8000, 16000, 24000, 48000):
        for name, x in (("all", speech), ("start", speech[:16000]), ("twice", np.concatenate([speech, speech]))):
            analyzer.set_sample_rate(r)
            x = resampled(x, rate, r)
            out = analyzer._predict_endpoint(x.astype("f4") / 32768)
            lines.append(f"{r}\t{name}\t{out['prediction']}\t{out['probability']!r}")
    (OUT / "turns.txt").write_text("\n".join(lines) + "\n")


# Cases of single operators ------------------------------------------------------------------------------------------------


class Small:
    """Builds a small model in the way Smart Turn is quantised."""

    def __init__(self, opset=18):
        self.nodes, self.constants, self.inputs, self.given, self.opset = [], {}, [], {}, opset

    def input(self, name, value):
        value = np.asarray(value)
        self.inputs.append(port(name, CODES[value.dtype], value.ndim))
        self.given[name] = value
        return name

    def constant(self, name, value):
        self.constants[name] = np.asarray(value)
        return name

    def op(self, op, inputs, outputs="", **attributes):
        outputs = outputs or f"v{len(self.nodes)}"
        self.nodes.append(node(op, inputs, outputs.split(), **attributes))
        return outputs.split()[0]

    def dequantized(self, x, scale, zero, **attributes):
        k = len(self.nodes)
        return self.op("DequantizeLinear", [x, self.constant(f"s{k}", scale), self.constant(f"z{k}", zero)], **attributes)

    def quantized(self, x, scale, zero, name):
        k = len(self.nodes)
        self.op("QuantizeLinear", [x, self.constant(f"s{k}", scale), self.constant(f"z{k}", zero)], name)

    def line(self, name, outputs):
        g = graph(self.nodes, self.constants, self.inputs, outputs)
        return solved(name, model(g, self.opset), self.given, outputs)


def smart_turn_inside(features: np.ndarray, names: list[str], level=ort.GraphOptimizationLevel.ORT_ENABLE_ALL) -> dict:
    parts = fields(Path(SMART_TURN).read_bytes())
    parts = [(n, v + b"".join(field(12, port(x)) for x in names) if n == 7 else v) for n, v in parts]
    out = session(write(parts), level).run(None, {"input_features": features})
    return dict(zip(["logits"] + names, out))


def quantised_names(g: Graph) -> list[str]:
    return [n[2][0] for n in g.nodes if n[0] == "QuantizeLinear"]


def smart_turn_features(audio: np.ndarray, rate: int) -> np.ndarray:
    x = resampled(audio, rate, 16000)[-128000:].astype("f4") / 32768
    return compute_whisper_log_mel_features(np.pad(x, (128000 - len(x), 0)))[None]


def record_quantised() -> list[str]:
    """The operators of Smart Turn on parts of its own weights, and on what ONNX Runtime gives them for real speech."""
    g = Graph(graph_of(SMART_TURN))
    c = g.constants
    names = quantised_names(g)
    speech, rate = read_wav(OUT / "speech_16k.wav")
    real = smart_turn_inside(smart_turn_features(speech, rate), names)
    lines = []

    def steps(quantised):
        """The scale and zero point of a quantised value."""
        inputs = g.nodes[g.maker[quantised]][1]
        return c[inputs[1]], c[inputs[2]]

    def q(name):
        return name + "_QuantizeLinear_Output"

    def find(op, output):
        """The inputs of a node by its float output, back at what was dequantised."""
        i = g.maker[output]
        assert g.nodes[i][0] == op, g.nodes[i][0]
        return [g.nodes[g.maker[x]][1] if x in g.maker else [x] for x in g.nodes[i][1]]

    for k, (out, stride) in enumerate((("conv1d", 1), ("conv1d_1", 2))):
        x, w, b = find("Conv", out)
        rows, depth = 9, 10
        for ends in (1, 0):
            m = Small()
            xs, xz = steps(x[0])
            weight = c[w[0]][:rows, :depth]
            scales = c[w[1]][:rows]
            at = m.dequantized(m.input("x", real[x[0]][:, :depth, 100:123]), xs, xz)
            wt = m.dequantized(m.constant("w", weight), scales, c[w[2]][:rows], axis=0)
            bias = m.dequantized(m.constant("b", c[b[0]][:rows]), c[b[1]][:rows], c[b[2]][:rows], axis=0)
            y = m.op("Conv", [at, wt, bias], strides=[stride], pads=[ends, ends], kernel_shape=[3], dilations=[1], group=1)
            m.quantized(y, *steps(q(out)), "y")
            lines.append(m.line(f"conv {k} pads {ends}", ["y"]))

    x, w = find("MatMul", "linear_1")
    m = Small()
    at = m.dequantized(m.input("x", real[x[0]][:, 50:57, :48]), *steps(x[0]))
    wt = m.dequantized(m.constant("w", c[w[0]][:48, :35]), *(v[:35] if v.size > 1 else v for v in (c[w[1]], c[w[2]])), axis=1)
    m.quantized(m.op("MatMul", [at, wt]), *steps(q("linear_1")), "y")
    lines.append(m.line("matmul by weights", ["y"]))

    for out, part in (("val_68", np.s_[:, :2, :17, :]), ("scaled_dot_product_attention", np.s_[:, :2, :13, :])):
        a, b = find("MatMul", out)
        m = Small()
        left, right = real[a[0]][part], real[b[0]][:, :2]
        n = 33
        left, right = left[..., :n], right[:, :, :n, :19]
        l, r = m.dequantized(m.input("a", left), *steps(a[0])), m.dequantized(m.input("b", right), *steps(b[0]))
        m.quantized(m.op("MatMul", [l, r]), *steps(q(out)), "y")
        lines.append(m.line(f"matmul of two {out}", ["y"]))

    for out in ("val_69", "val_142", "val_215", "val_288"):
        (x,) = find("Softmax", out)
        m = Small()
        at = m.dequantized(m.input("x", real[x[0]][:, :1, :12, :]), *steps(x[0]))
        m.quantized(m.op("Softmax", [at], axis=-1), *steps(q(out)), "y")
        lines.append(m.line(f"softmax {out}", ["y"]))

    def gelu(m, x):
        half, one, root = (m.constant(k, np.float32(v)) for k, v in (("half", 0.5), ("one", 1.0), ("root", 2**0.5)))
        e = m.op("Add", [m.op("Erf", [m.op("Div", [x, root])]), one])
        return m.op("Mul", [half, m.op("Mul", [x, e])])

    m = Small()
    x = m.dequantized(m.input("x", np.arange(256, dtype="u1").reshape(1, 256)), *steps(q("conv1d")))
    m.quantized(gelu(m, x), *steps(q("gelu")), "y")
    lines.append(m.line("gelu", ["y"]))

    m = Small()
    x = m.dequantized(m.input("x", np.arange(256, dtype="u1").reshape(1, 256)), *steps(q("val_312")))
    m.quantized(m.op("Tanh", [x]), *steps(q("tanh")), "y")
    lines.append(m.line("tanh", ["y"]))

    # The two convolutions become rows, get their places in time, and are normalised.
    norm = g.nodes[g.maker["layer_norm"]][1]
    m = Small()
    x = m.dequantized(m.input("x", real[q("conv1d_1")][:, :, 30:36]), *steps(q("conv1d_1")))
    y = m.op("Transpose", [gelu(m, x)], perm=[0, 2, 1])
    y = m.op("LayerNormalization", [y, m.constant("scale", c[norm[1]]), m.constant("bias", c[norm[2]])], axis=-1, epsilon=1e-5)
    m.quantized(y, *steps(q("layer_norm")), "y")
    lines.append(m.line("layer normalisation", ["y"]))

    # Pooling over time.
    m = Small()
    x = m.dequantized(m.input("x", real[q("layer_norm_8")][:, :60, :20]), *steps(q("layer_norm_8")))
    a = m.dequantized(m.input("a", real[q("val_314")][:, :60]), *steps(q("val_314")))
    y = m.op("Mul", [x, m.op("Softmax", [a], axis=1)])
    y = m.op("ReduceSum", [y, m.constant("axes", np.array([1]))], keepdims=0)
    m.quantized(y, *steps(q("sum_1")), "y")
    lines.append(m.line("pooling", ["y"]))

    x, w, b = find("Gemm", "linear_26")
    rows, depth = 20, 50
    m = Small()
    at = m.dequantized(m.input("x", real[x[0]][:, :depth]), *steps(x[0]))
    cut = lambda v: v[:rows] if v.size > 1 else v  # noqa: E731
    wt = m.dequantized(m.constant("w", c[w[0]][:rows, :depth]), cut(c[w[1]]), cut(c[w[2]]), axis=0)
    bias = m.dequantized(m.constant("b", c[b[0]][:rows]), cut(c[b[1]]), cut(c[b[2]]), axis=0)
    m.quantized(m.op("Gemm", [at, wt, bias], transB=1, alpha=1.0, beta=1.0), *steps(q("linear_26")), "y")
    lines.append(m.line("gemm", ["y"]))

    m = Small()
    x = m.dequantized(m.input("x", np.arange(256, dtype="u1")), *steps(q("linear_28")))
    m.op("Sigmoid", [x], "y")
    lines.append(m.line("sigmoid", ["y"]))
    return lines


def record_plain() -> list[str]:
    """Every operator on plain numbers, with the shapes and attributes that are easy to get wrong.

    Neither model does what the names with "refused" say, so that pipecat.onnx has to refuse it and not to compute it.
    """
    rng = np.random.default_rng(1)

    def floats(*shape):
        return rng.normal(size=shape).astype("f4")

    i64 = lambda *v: np.array(v, "<i8")  # noqa: E731
    lines = []

    def one(name, op, inputs, constants=(), outputs="y", opset=18, **attributes):
        m = Small(opset)
        given = [m.input(f"x{k}", v) if v is not None else "" for k, v in enumerate(inputs)]
        given += [m.constant(f"c{k}", v) if v is not None else "" for k, v in enumerate(constants)]
        m.op(op, given, outputs, **attributes)
        lines.append(m.line(name, outputs.split()))

    x = floats(2, 3, 4)
    one("add broadcast", "Add", [floats(3, 1), floats(2, 1, 4)])
    one("add in the middle", "Add", [floats(2, 3, 4), floats(3, 1)])
    one("div by one", "Div", [x, np.float32(3.7)])
    one("div one by", "Div", [np.float32(3.7), x])
    one("mul", "Mul", [floats(4), x])
    one("refused: add integers", "Add", [i64(1, 2, 3), i64(-5)])
    one("refused: mul integers", "Mul", [i64(1, 2, 3), i64(-5)])
    one("refused: div integers", "Div", [i64(7, -7, 9), i64(2)])
    one("pow", "Pow", [x, np.float32(2)])
    one("pow roots", "Pow", [np.abs(x), np.float32(0.5)])
    one("equal", "Equal", [i64(1, 2, 3), i64(2)])
    one("not", "Not", [np.array([True, False])])
    one("size", "Size", [x])
    for a, b in ((0, None), (1, None), (-1, None), (0, -1), (1, 2), (2, 1), (-9, 9)):
        one(f"shape {a} {b}", "Shape", [x], start=a, **({} if b is None else {"end": b}))
    one("sqrt", "Sqrt", [np.abs(x)])
    one("relu", "Relu", [x])
    wide = np.concatenate([np.linspace(-12, 12, 401), [0, -0.0, 1e-30, 100, -100, np.inf, -np.inf]]).astype("f4")
    for op in ("Sigmoid", "Tanh", "Erf"):
        one(op.lower() + " wide", op, [wide])
    one("cast to integer", "Cast", [np.array([1.7, -1.7, 0.2, -0.0], "f4")], to=7)
    one("cast to float", "Cast", [i64(3, -4)], to=1)
    one("cast to truth", "Cast", [i64(0, 1, -4)], to=9)
    one("cast truth", "Cast", [np.array([True, False])], to=7)
    one("fill", "ConstantOfShape", [i64(2, 3)], value=i64(7))
    one("fill nothing", "ConstantOfShape", [i64(2, 0)])
    one("concat", "Concat", [x, floats(2, 1, 4)], axis=1)
    one("concat last", "Concat", [x, floats(2, 3, 2)], axis=-1)
    one("gather one", "Gather", [x, np.array(-1, "<i8")], axis=1)
    one("gather many", "Gather", [x, np.array([[0, 2], [3, 0]], "<i8")], axis=2)
    one("reshape zero", "Reshape", [x, i64(0, -1)])
    one("reshape allowzero", "Reshape", [floats(0, 3), i64(3, 0)], allowzero=1)
    one("unsqueeze", "Unsqueeze", [x, i64(0, -1)])
    one("squeeze", "Squeeze", [floats(1, 3, 1), i64(-1)])
    one("squeeze all", "Squeeze", [floats(1, 3, 1)])
    one("transpose", "Transpose", [x], perm=[2, 0, 1])
    one("transpose back", "Transpose", [x])
    one("transpose bytes", "Transpose", [rng.integers(0, 255, (3, 20, 18), "u1")], perm=[0, 2, 1])
    top, low = np.iinfo("<i8").max, np.iinfo("<i8").min
    one("slice", "Slice", [x, i64(1), i64(top), i64(1), i64(1)])
    one("slice back", "Slice", [x, i64(-1), i64(low), i64(-1), i64(-1)])
    one("slice steps", "Slice", [floats(3, 11), i64(9, -2), i64(0, top), i64(1, 0), i64(-3, 1)])
    one("slice nothing", "Slice", [x, i64(3), i64(1)])
    one("pad", "Pad", [x], [i64(0, 0, 3, 0, 1, 2)], mode="reflect")
    one("softmax", "Softmax", [x], axis=-1)
    one("softmax middle", "Softmax", [x], axis=1)
    one("mean", "ReduceMean", [x], axes=[1], keepdims=0, opset=16)
    one("mean kept", "ReduceMean", [x], axes=[0, -1], keepdims=1, opset=16)
    one("sum", "ReduceSum", [x], [i64(1)], keepdims=0)
    one("sum all", "ReduceSum", [x], keepdims=1)
    one("norm", "LayerNormalization", [floats(2, 3, 21) * 3 + 1], [floats(21), floats(21)], axis=-1, epsilon=1e-5)
    one("matmul", "MatMul", [floats(2, 7, 13), floats(2, 13, 37)])
    one("refused: matmul stretched", "MatMul", [floats(2, 1, 3, 5), floats(4, 5, 17)])
    one("refused: matmul vectors", "MatMul", [floats(5), floats(5)])
    one("matmul weights", "MatMul", [floats(2, 7, 13)], [floats(13, 37)])
    one("gemm plain", "Gemm", [floats(7, 13)], [floats(37, 13), floats(37)], transB=1)
    for pads, stride, n in (((1, 1), 1, 11), ((0, 0), 2, 9), ((2, 0), 3, 8), ((0, 2), 1, 1)):
        one(f"conv {pads} {stride}", "Conv", [floats(2, 5, n)], [floats(18, 5, 3), floats(18)], pads=pads, strides=[stride], kernel_shape=[3])
    one("conv without bias", "Conv", [floats(1, 1, 40)], [floats(18, 1, 8)], strides=[4], kernel_shape=[8])
    h = 5
    for steps, start in ((1, True), (4, True), (3, False)):
        begin = [None, floats(1, 1, h), floats(1, 1, h)] if start else []
        w = [floats(1, 4 * h, 3), floats(1, 4 * h, h), floats(1, 8 * h)]
        m = Small(16)
        names = [m.input("x", floats(steps, 1, 3))] + [m.constant(k, v) for k, v in zip("wrb", w)]
        names += [m.input(k, v) if v is not None else "" for k, v in zip(("n", "h", "c"), begin)]
        m.op("LSTM", names, "y yh yc", hidden_size=h)
        lines.append(m.line(f"lstm {steps} {start}", ["y", "yh", "yc"]))
    m = Small()
    yes = graph([node("Add", ["x", "x"], ["a"])], {}, [], ["a"])
    no = graph([node("Mul", ["x", "outer"], ["b"])], {}, [], ["b"])
    for flag in (True, False):
        m = Small()
        m.input("x", x)
        m.op("Sqrt", [m.constant("two", np.array([4.0], "f4"))], "outer")
        m.op("If", [m.input("flag", np.array(flag))], "y", then_branch=yes, else_branch=no)
        lines.append(m.line(f"if {flag}", ["y"]))
    m = Small()
    m.quantized(m.input("x", np.concatenate([np.arange(-40, 800) * 0.05, [np.inf, -np.inf]]).astype("f4")), np.float32(0.1), np.uint8(3), "y")
    lines.append(m.line("quantize", ["y"]))
    m = Small()
    m.op("Identity", [m.dequantized(m.input("x", rng.integers(-128, 127, (2, 3, 4), "i1")), floats(3), np.array([0, 5, -7], "i1"), axis=1)], "y")
    lines.append(m.line("dequantize by row", ["y"]))
    # Backwards from before the beginning is from the beginning.
    one("slice back from before", "Slice", [i64(1, 2, 3, 4), i64(-6), i64(-9), i64(0), i64(-2)])
    for end in (top, 2**31 - 1, 2**31):
        one(f"slice back to {end}", "Slice", [i64(1, 2, 3, 4), i64(2), i64(end), i64(0), i64(-1)])
    # An empty list of axes means all of them.
    one("mean of all", "ReduceMean", [x], [np.zeros(0, "<i8")], keepdims=0)
    one("mean of nothing", "ReduceMean", [np.zeros((0, 2), "f4")], [i64(0)], keepdims=0)
    one("sum of none", "ReduceSum", [x], [np.zeros(0, "<i8")], noop_with_empty_axes=1)
    # The whole is 1 / scale steps, cut off and not rounded: 18 of 18.8, and 255 of 255.8.
    for scale in (0.05322393, 1 / 255.8):
        m = Small()
        at = m.dequantized(m.input("x", np.arange(0, 256, 15, dtype="u1").reshape(3, 6)), np.float32(0.3), np.uint8(75))
        m.quantized(m.op("Softmax", [at], axis=-1), np.float32(scale), np.uint8(3), "y")
        lines.append(m.line(f"softmax in steps of {scale:.4f}", ["y"]))
    return lines


# Comparing ------------------------------------------------------------------------------------------------------------------


def run(*args) -> tuple[bytes, str]:
    r = subprocess.run([str(a) for a in args], capture_output=True)
    assert r.returncode == 0, r.stderr.decode()
    return r.stdout, r.stderr.decode().strip()


def write_wav(path, audio, rate):
    with wave.open(str(path), "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(rate)
        w.writeframes(audio.tobytes())


def timed(f, times=20):
    took = []
    for _ in range(times):
        t = time.perf_counter()
        f()
        took.append(time.perf_counter() - t)
    return f"{min(took) * 1e3:.1f} ms at least and {sorted(took)[times // 2] * 1e3:.1f} ms in the middle"


def compare(binary: str, files: list[str]):
    g = Graph(graph_of(SMART_TURN))
    names = quantised_names(g)
    here = Path(tempfile.mkdtemp())
    for path in files:
        audio, rate = read_wav(path)
        print(f"\n{Path(path).name}: {len(audio) / rate:.1f} s at {rate} Hz")
        for r in (16000, 8000):
            x = resampled(audio, rate, r)
            write_wav(here / "a.wav", x, r)
            out, err = run(binary, "silero", SILERO, here / "a.wav")
            t = time.perf_counter()
            want = scores(x, r)
            t = (time.perf_counter() - t) / len(want)
            got = np.array(out.split(), "f4")
            print(f"  Silero {r}: {len(want)} windows, at most {np.abs(got - want).max():.1e} apart")
            print(f"    here {err}; upstream {t * 1e3:.3f} ms a window")

        features = smart_turn_features(audio, rate)
        x = resampled(audio, rate, 16000)[-128000:]
        write_wav(here / "a.wav", np.pad(x, (128000 - len(x), 0)), 16000)
        got = np.frombuffer(run(binary, "features", here / "a.wav")[0], "<f4").reshape(features.shape)
        print(f"  features at most {np.abs(got - features).max():.1e} apart")

        inside = smart_turn_inside(features, names)
        plain = smart_turn_inside(features, names, ort.GraphOptimizationLevel.ORT_DISABLE_ALL)
        (here / "x.f32").write_bytes(features.astype("<f4").tobytes())
        got = np.frombuffer(run(binary, "values", SMART_TURN, here / "x.f32", *names)[0], "<f4")
        at, exact = 0, 0
        for n in names:
            want = inside[n].astype("f4")
            mine = got[at : at + want.size].reshape(want.shape)
            at += want.size
            exact += np.array_equal(mine, want)
            if n.startswith(("layer_norm", "val_69_", "val_314_", "linear_2")):
                far, other = np.abs(mine - want), np.abs(plain[n].astype("f4") - want)
                print(f"    {n[:-22]:14} {(far > 0).mean():.5f} differ, by {far.max():.0f} at most (ONNX Runtime unoptimised: {(other > 0).mean():.5f}, {other.max():.0f})")
        print(f"    {exact} of {len(names)} quantised values are exactly the same")

        # Each operator on its own, with the inputs it has in ONNX Runtime.
        lines, wants = [], []
        for n in names:
            nodes, leaves = g.unit(n)
            given = {x: features if x == "input_features" else inside[x] for x in leaves if x not in g.constants}
            ports = [port(k, CODES[v.dtype], v.ndim) for k, v in given.items()]
            constants = {x: g.constants[x] for x in leaves if x in g.constants}
            data = model(graph([g.nodes[i][3] for i in nodes], constants, ports, [n]))
            lines.append(case(n, data, given, {}))
            wants.append(inside[n])
        (here / "units.txt").write_text("\n".join(lines) + "\n")
        out, _ = run(binary, "cases", here / "units.txt")
        same, worst = 0, []
        for n, line, want in zip(names, out.decode().splitlines(), wants):
            mine = np.frombuffer(base64.b64decode(line), "u1").reshape(want.shape).astype(int)
            far = np.abs(mine - want)
            same += far.max() == 0
            if far.max() > 0:
                worst.append(f"{n[:-22]} {(far > 0).sum()} of {far.size} by {far.max()}")
        print(f"  alone: {same} of {len(names)} operators exactly the same; the others: {'; '.join(worst) or 'none'}")

        out, err = run(binary, "smart-turn", SMART_TURN, path)
        print(f"  Smart Turn {float(out):.5f}, upstream {inside['logits'].item():.5f}, unoptimised {plain['logits'].item():.5f}")
        s = session(Path(SMART_TURN).read_bytes())
        print(f"    here {err}")
        print("    upstream", timed(lambda: s.run(None, {"input_features": smart_turn_features(audio, rate)})), "on one thread")


if __name__ == "__main__":
    if sys.argv[1:2] == ["compare"]:
        compare(sys.argv[2], sys.argv[3:])
    else:
        record_silero()
        record_features()
        record_turns()
        (OUT / "operators.txt").write_text("\n".join(record_quantised() + record_plain()) + "\n")
