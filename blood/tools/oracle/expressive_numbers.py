"""Record how Python writes numbers with `:g`, as expected values for pipecat/expressive/numbers_tests.blood.

Run with any Python:

    python tools/oracle/expressive_numbers.py
"""

import json
import random
import struct
from pathlib import Path


def main() -> None:
    rng = random.Random(27)
    numbers = [0.0, 0.1, 1.5, 100000.0, 999999.4, 999999.5, 9999995.0, 0.0001, 0.00001, 1e22, 1e23, 5e-324]
    for power in range(6, 17):
        # Exactly half way between two numbers of six digits, just below and just above.
        for _ in range(12):
            half = float((rng.randrange(100000, 1000000) * 10 + 5) * 10 ** (power - 6))
            numbers += [half, half - 0.25, half + 0.25]
    for power in range(-8, 8):
        numbers += [rng.randrange(1, 10**7) * 10.0**power / 10**7 for _ in range(12)]
    numbers += [struct.unpack("<d", rng.randbytes(8))[0] for _ in range(200)]
    numbers = [x if i % 5 else -x for i, x in enumerate(numbers) if x == x and abs(x) != float("inf")]
    rows = [[repr(x), f"{x:g}"] for x in numbers]
    out = Path(__file__).resolve().parents[2] / "testdata" / "expressive" / "numbers.json"
    out.write_text(json.dumps(rows, separators=(",", ":")) + "\n")


if __name__ == "__main__":
    main()
