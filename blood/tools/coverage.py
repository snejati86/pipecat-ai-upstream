"""Write COVERAGE.md: where each module of upstream's src/pipecat lives here, from tools/coverage_map.txt.

    python3 tools/coverage.py <upstream>/src/pipecat [--check]

Fails when a module has no row, a row matches no module, or a row names a file that is not here. With --check it writes
nothing, and fails when COVERAGE.md is out of date.
"""

import re
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STATUSES = {
    "ported": "Ported",
    "partial": "Partly ported",
    "parallel": "In an area written in parallel",
    "missing": "Not ported",
    "shim": "Nothing to port",
}


def regex(pattern: str) -> re.Pattern:
    """A `*` stays within one directory, except at the start."""
    head, rest = ("(?:.*/)?", pattern[2:]) if pattern.startswith("*/") else ("", pattern)
    return re.compile(head + "[^/]*".join(map(re.escape, rest.split("*"))))


def read_map() -> tuple[list[tuple], list[str]]:
    rows, problems, seen = [], [], set()
    for number, line in enumerate((ROOT / "tools/coverage_map.txt").read_text().splitlines(), 1):
        if not line.strip() or line.startswith("#"):
            continue
        cells = [c.strip() for c in line.split("|")]
        if len(cells) != 4 or cells[1] not in STATUSES:
            problems.append(f"line {number}: not a row: {line}")
            continue
        pattern, status, where, note = cells
        if pattern in seen:
            problems.append(f"line {number}: {pattern} is there twice")
        seen.add(pattern)
        places = [w.strip() for w in where.split(",") if w.strip()]
        if status in ("ported", "partial"):
            if not places:
                problems.append(f"line {number}: {pattern} is {status}, but nowhere")
            problems += [f"line {number}: pipecat/{p} is not here" for p in places if not (ROOT / "pipecat" / p).exists()]
        if status in ("partial", "missing") and not note:
            problems.append(f"line {number}: {pattern} is {status} without a reason")
        rows.append((pattern, regex(pattern), status, places, note))
    return rows, problems


def main() -> int:
    if len(sys.argv) < 2:
        print(__doc__)
        return 2
    upstream = Path(sys.argv[1])
    rows, problems = read_map()
    modules = sorted(str(p.relative_to(upstream)) for p in upstream.rglob("*.py"))
    if not modules:
        problems.append(f"no modules in {upstream}")
    found, used, lines = {}, set(), Counter()
    for m in modules:
        matching = [r for r in rows if r[1].fullmatch(m)]
        if not matching:
            problems.append(f"{m} has no row")
            continue
        # Package files are only that, whatever else is in their directory.
        own = [r for r in matching if r[0].endswith("__init__.py")]
        best = max(own or matching, key=lambda r: ("*" not in r[0], len(r[0].replace("*", ""))))
        used.add(best[0])
        found[m] = best
        lines[best[2]] += len((upstream / m).read_text().splitlines())
    problems += [f"no module matches {r[0]}" for r in rows if r[0] not in used]
    if problems:
        print("\n".join(problems), file=sys.stderr)
        return 1

    counts = Counter(r[2] for r in found.values())
    out = [
        "# Coverage of upstream",
        "",
        "Every module of upstream Pipecat's `src/pipecat` (`7d96b51`), and where it lives in `blood/pipecat`. Written by",
        "`tools/coverage.py` from `tools/coverage_map.txt`; edit that file, not this one.",
        "",
        "- **Ported**: all of it, except logs, event handlers, deprecated names, and what the area's `STATUS.md` lists as",
        "  different. Those files have the details, and say how each area was compared with upstream. No provider's live API was",
        "  called by the tests.",
        "- **Partly ported**: the note says what is missing.",
        "- **In an area written in parallel**: given to the namespace named, whose code was not here when this list was made.",
        "  The list says nothing about how far it got, and which of the areas took a module is told by its name alone. Give",
        "  the module a row of its own once the area is merged.",
        "- **Not ported**: the note says why.",
        "- **Nothing to port**: package files and deprecated names.",
        "",
        "| | Modules | Lines of Python |",
        "|---|---:|---:|",
    ]
    out += [f"| {name} | {counts[s]} | {lines[s]} |" for s, name in STATUSES.items()]
    out += [f"| All | {len(found)} | {sum(lines.values())} |"]
    package, plain = None, 0
    for m, (_, _, status, places, note) in sorted(found.items(), key=lambda i: (i[0].split("/")[0] if "/" in i[0] else "", i[0])):
        if m.endswith("__init__.py") and status == "shim":
            plain += 1
            continue
        top = m.split("/")[0]
        if top != package:
            package = top
            out += ["", f"## {top}", "", "| Module | | Where | Note |", "|---|---|---|---|"]
        where = ", ".join(f"`{p}`" for p in places) if status != "parallel" else " or ".join(f"`pipecat.{p}`" for p in places)
        out.append(f"| `{m.split('/', 1)[-1]}` | {STATUSES[status] if status != 'parallel' else 'In parallel'} | {where} | {note} |")
    out += ["", f"Left out above: {plain} package files (`__init__.py`), which only import names.", ""]
    text = "\n".join(out)
    target = ROOT / "COVERAGE.md"
    if "--check" in sys.argv:
        if not target.exists() or target.read_text() != text:
            print("COVERAGE.md is out of date", file=sys.stderr)
            return 1
        return 0
    target.write_text(text)
    print(", ".join(f"{counts[s]} {s}" for s in STATUSES))
    return 0


if __name__ == "__main__":
    sys.exit(main())
