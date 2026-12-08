"""Write each lab's starting work.py from its reference solution.

    uv run --project labs labs/_tools/make_starts.py

For every labs/solutions/<lab>/*.py, the code between "# BEGIN SOLUTION" and "# END SOLUTION"
is replaced by a TODO and a NotImplementedError naming the function, and the file is written to
labs/kit/start/<lab>/. Other files of a lab's start (schemas, templates) are written by hand in
labs/kit/start/<lab>/ and are not touched.

    uv run --project labs labs/_tools/make_starts.py --from DIR

does the same for the <lab>/*.py files of DIR: the trainer pack keeps the capstone's reference
outside this repository, and its starter is written from it this way.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

LABS = Path(__file__).resolve().parents[1]


def stub(text: str, rel: str) -> str:
    out, skipping, func = [], False, "this part"
    for line in text.splitlines():
        m = re.match(r"\s*def (\w+)\(", line)
        if m:
            func = m.group(1) + "()"
        if line.strip() == "# BEGIN SOLUTION":
            indent = line[: len(line) - len(line.lstrip())]
            out.append(f"{indent}# TODO: write {func} as its docstring says")
            out.append(f'{indent}raise NotImplementedError("{func} in {rel}")')
            skipping = True
            continue
        if line.strip() == "# END SOLUTION":
            skipping = False
            continue
        if not skipping:
            out.append(line)
    if skipping:
        raise SystemExit(f"{rel}: BEGIN SOLUTION without END SOLUTION")
    return "\n".join(out) + "\n"


def main() -> None:
    n = 0
    source = Path(sys.argv[sys.argv.index("--from") + 1]) if "--from" in sys.argv else LABS / "solutions"
    for sol in sorted(source.glob("*/*.py")):
        lab = sol.parent.name
        target = LABS / "kit" / "start" / lab / sol.name
        target.parent.mkdir(parents=True, exist_ok=True)
        text = sol.read_text(encoding="utf-8")
        if "# BEGIN SOLUTION" not in text:
            continue
        target.write_text(stub(text, sol.name), encoding="utf-8", newline="\n")
        n += 1
    print(f"make_starts: {n} starting files written")


if __name__ == "__main__":
    main()
