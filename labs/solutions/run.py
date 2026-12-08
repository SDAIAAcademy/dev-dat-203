"""Run the reference solution of one lab, or of all of them, and check each.

    uv run --project labs labs/solutions/run.py 2.2          one lab
    uv run --project labs labs/solutions/run.py all          every lab
    uv run --project labs labs/solutions/run.py all --untouched
                                                             also check each untouched start (must not pass)
    uv run --project labs labs/solutions/run.py capstone --from DIR
                                                             the capstone, from a reference kept outside
                                                             this repository (DIR/capstone/)

The capstone has no reference solution in this repository (see the README): "all" leaves it out
unless --from names a folder holding one.

Each lab is started by the kit in a workspace (DD203_WS, or dd203-solutions beside the course
folder), the reference files of labs/solutions/<lab>/ are copied over the start, the lab's
commands run as a participant would type them (run, or chaos then run), and the lab's check runs.
Run output goes to the terminal; times printed by the labs depend on the machine.
"""
from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
KIT = HERE.parent / "kit"
sys.path.insert(0, str(KIT))

from common import COURSE, LABS, copy_tree, lab_dir_name, remove  # noqa: E402

# the commands of each lab after its start, as lab.py arguments (the lab id is added)
PLAN: dict[str, list[list[str]]] = {
    "3.1": [["run", "predict"], ["run"]],
    "3.2": [["run"], ["run", "--lateness", "300"], ["run", "--bound", "10", "--lateness", "0"]],
    "4.2": [["chaos", "--kill-after", "1.5"], ["run"], ["run", "redeliver"]],
    "capstone": [["chaos", "--kill-after", "1.0"], ["run"], ["run", "reports"], ["run", "measure"],
                 ["run", "suite"]],
}


def lab_py(*args: str, ws: Path) -> int:
    return subprocess.call([sys.executable, str(KIT / "lab.py"), *args, "--ws", str(ws)])


def run_one(lab: str, ws: Path, untouched: bool, source: Path = HERE) -> bool:
    print(f"\n========== lab {lab}")
    t0 = time.monotonic()
    if untouched:
        lab_py("start", lab, "--discard", ws=ws)
        code = lab_py("check", lab, ws=ws)
        if code == 0:
            print(f"lab {lab}: the untouched start PASSES its check: the check proves nothing")
            return False
    lab_py("start", lab, "--discard", ws=ws)
    copy_tree(source / lab_dir_name(lab), ws / lab)
    example = ws / lab / ".env.example"
    if example.exists():  # the lab's first step: cp .env.example .env
        (ws / lab / ".env").write_bytes(example.read_bytes())
    for cmd in PLAN.get(lab, [["run"]]):
        code = lab_py(cmd[0], lab, *cmd[1:], ws=ws)
        if code != 0:
            print(f"lab {lab}: {' '.join(cmd)} exited with {code}")
            return False
    ok = lab_py("check", lab, ws=ws) == 0
    print(f"lab {lab}: {'PASS' if ok else 'FAIL'} in {time.monotonic() - t0:.1f} s (machine-dependent)")
    return ok


def main() -> int:
    argv = sys.argv[1:]
    source = None
    if "--from" in argv:
        i = argv.index("--from")
        source = Path(argv[i + 1]).resolve()
        del argv[i:i + 2]
    args = [a for a in argv if not a.startswith("--")]
    untouched = "--untouched" in argv
    which = [lab for lab in LABS if lab != "capstone" or source] if args == ["all"] else args
    ws = Path(os.environ.get("DD203_WS") or COURSE.parent / "dd203-solutions").resolve()
    results = {lab: run_one(lab, ws, untouched, source if lab == "capstone" and source else HERE) for lab in which}
    print("\nsummary: " + ", ".join(f"{k} {'PASS' if v else 'FAIL'}" for k, v in results.items()))
    return 0 if all(results.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
