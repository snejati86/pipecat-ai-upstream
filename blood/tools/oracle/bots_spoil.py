"""Makes nonsense of messages, for peers that are to be hostile. `r` is a `random.Random` everywhere."""
import json, re

ODD = [
    None, True, False, 0, -1, 1, 0.5, -0.0, 1e308, -1e308, 1e19, 2**31, 2**32, 2**53, 2**63 - 1, 2**63, 2**64 - 1, 2**64, -(2**63), 10**40, "", " ", "0", "-1", "x", "\0", "\ud83d",
    "caf\u00e9 \U0001f600", "9" * 40, "NaN", "Infinity", "x" * 70_000, [], {}, [None], [[]], [0] * 300, {"": None}, {"type": "x"},
]


def places(v, at=()):
    """Every place in a JSON value, by its path."""
    out = [at]
    if isinstance(v, dict):
        for k in v:
            out += places(v[k], (*at, k))
    elif isinstance(v, list):
        for i in range(min(len(v), 8)):
            out += places(v[i], (*at, i))
    return out


def spoil_value(r, v):
    """One place of a JSON value replaced, removed, or doubled."""
    paths = places(v)
    path = r.choice(paths)
    if not path:
        return r.choice(ODD)
    v = json.loads(json.dumps(v))
    parent = v
    for k in path[:-1]:
        parent = parent[k]
    k, how = path[-1], r.randrange(6)
    if how == 0:
        del parent[k]
    elif how == 1 and isinstance(parent, list):
        parent.insert(k, parent[k])
    elif how == 2 and isinstance(parent[k], (int, float)) and not isinstance(parent[k], bool):
        parent[k] = parent[k] * r.choice([-1, 0, 1000, 10**9, 10**15, 10**18, 1e300])
    elif how == 3 and isinstance(parent[k], str):
        s = parent[k]
        n = r.randrange(len(s) + 1)
        parent[k] = r.choice([s[:n], s[n:], s + s, s[:n] + "\u20ac" + s[n:]])
    else:
        parent[k] = r.choice(ODD)
    return v


def spoil_bytes(r, data):
    """Bytes cut, doubled, or with some changed. Digits like to grow."""
    how = r.randrange(5)
    if how == 0:
        return data[: r.randrange(len(data) + 1)] or b"\n"
    if how == 1:
        return data + data
    if how == 2 and re.search(rb"\d", data):
        return re.sub(rb"\d+", lambda m: r.choice([m[0], b"18446744073709551615", b"-1", b"9223372036854775808", b"1e999"]), data)
    if how == 3:
        return bytes(r.randrange(256) for _ in range(r.randrange(1, 200)))
    out = bytearray(data)
    for _ in range(r.randrange(1, 4)):
        out[r.randrange(len(out))] = r.randrange(256)
    return bytes(out)


def spoil(r, op, data):
    """A WebSocket message made nonsense of: its opcode and payload. Mostly it is JSON still."""
    if op == 1 and r.random() < 0.8:
        try:
            return op, json.dumps(spoil_value(r, json.loads(data)), ensure_ascii=r.random() < 0.8).encode("utf-8", "surrogatepass")
        except ValueError:
            pass
    return r.choice([1, 1, 2]) if op == 1 else op, spoil_bytes(r, data)
