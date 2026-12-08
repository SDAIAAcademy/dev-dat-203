"""Start a lab in its own folder, run it, crash it on purpose, and check it.

From the course folder:

    uv run --project labs labs/kit/lab.py list                  the labs and which ones you started
    uv run --project labs labs/kit/lab.py start 1.2             a fresh folder 1.2 in the workspace
    uv run --project labs labs/kit/lab.py start 1.2 --seed 57   the same, with the seed your trainer gave you
    uv run --project labs labs/kit/lab.py start 1.2 --discard   throw the old 1.2 folder away first
    uv run --project labs labs/kit/lab.py run 1.2 [args]        run the lab's work.py in its folder
    uv run --project labs labs/kit/lab.py chaos 4.2 --kill-after 2 [args]
                                                                run it and kill the process after 2 seconds
    uv run --project labs labs/kit/lab.py check 1.2             is the evidence of the lab there?

The workspace is the folder dd203-labs beside the course folder, or the folder named in the
environment variable DD203_WS, or the one given with --ws. Every lab starts from a supplied state
written by the kit (its own data, generated from the seed, and a work.py to complete), so no lab
depends on your result of another lab.
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import checks  # noqa: E402
import prepare  # noqa: E402
from common import DEFAULT_SEED, KIT, LABS, STARTS, copy_tree, default_workspace, lab_dir_name, read_json, remove, write_json  # noqa: E402

TITLES = {
    "1.1": "Addition: one stream as a queue and as a log",
    "1.2": "Producers, partitions and consumer groups (part 1 of 3)",
    "1.3": "Producers, partitions and consumer groups (part 2 of 3)",
    "1.4": "Producers, partitions and consumer groups (part 3 of 3)",
    "2.1": "Capture changes from a payments database (part 1 of 3)",
    "2.2": "Capture changes from a payments database (part 2 of 3)",
    "2.3": "Capture changes from a payments database (part 3 of 3)",
    "2.4": "Addition: an outbox for order events",
    "3.1": "Windows and watermarks on late events (AI-off) (part 1 of 3)",
    "3.2": "Windows and watermarks on late events (AI-off) (part 2 of 3)",
    "3.3": "Windows and watermarks on late events (AI-off) (part 3 of 3)",
    "3.4": "Addition: enrich deliveries with the payment status",
    "4.1": "Crash, restart and prove there is no double counting (part 1 of 2)",
    "4.2": "Crash, restart and prove there is no double counting (part 2 of 2)",
    "4.3": "Stream into a table and serve a low-latency view (part 1 of 2)",
    "4.4": "Stream into a table and serve a low-latency view (part 2 of 2)",
    "capstone": "Capstone starter: the parcel lockers",
}


def env_for_run() -> dict:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(KIT) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    return env


def start(lab: str, ws: Path, seed: int, discard: bool) -> Path:
    folder = ws / lab
    if folder.exists():
        if not discard:
            raise SystemExit(f"{lab} exists in the workspace: finish it, or start again with --discard "
                             "(your work there is lost)")
        remove(folder)
    folder.mkdir(parents=True)
    copy_tree(STARTS / lab_dir_name(lab), folder)
    write_json(folder / ".lab.json", {"lab": lab, "seed": seed})
    prepare.PREPARE[lab](folder, seed)
    print(f"lab {lab}: {TITLES[lab]}")
    print(f"started in the workspace folder {lab} with seed {seed}")
    print(f"next: open {lab}/work.py in your editor, then: uv run --project labs labs/kit/lab.py run {lab}")
    return folder


def run(folder: Path, args: list[str]) -> int:
    return subprocess.call([sys.executable, "work.py", *args], cwd=folder, env=env_for_run())


def chaos(folder: Path, kill_after: float, args: list[str]) -> int:
    """Run work.py and kill the process hard after kill_after seconds (no clean-up code runs)."""
    p = subprocess.Popen([sys.executable, "work.py", *args], cwd=folder, env=env_for_run())
    t0 = time.monotonic()
    while time.monotonic() - t0 < kill_after:
        if p.poll() is not None:
            print(f"chaos: the process finished by itself before {kill_after} s; nothing was killed")
            return p.returncode
        time.sleep(0.05)
    p.kill()
    p.wait()
    (folder / "out").mkdir(exist_ok=True)
    with open(folder / "out" / "runs.log", "a", encoding="utf-8", newline="\n") as f:
        f.write(f"chaos: process killed after {kill_after} s\n")
    print(f"chaos: process killed after {kill_after} s (exit code {p.returncode})")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["start", "run", "chaos", "check", "list"])
    parser.add_argument("lab", nargs="?")
    parser.add_argument("--ws", type=Path, default=None, help="the workspace folder")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED, help="the seed of the lab's data")
    parser.add_argument("--discard", action="store_true")
    parser.add_argument("--kill-after", type=float, default=2.0, help="chaos: seconds before the kill")
    args, rest = parser.parse_known_args()
    ws = (args.ws or default_workspace()).resolve()
    if args.command == "list":
        for lab in LABS:
            meta = read_json(ws / lab / ".lab.json")
            mark = f"started, seed {meta['seed']}" if meta else ""
            print(f"{lab:<9} {TITLES[lab]:<70} {mark}")
        return 0
    if args.lab not in LABS:
        raise SystemExit(f"which lab? one of {', '.join(LABS)}")
    if args.command == "start":
        ws.mkdir(parents=True, exist_ok=True)
        start(args.lab, ws, args.seed, args.discard)
        return 0
    folder = ws / args.lab
    if not folder.exists():
        raise SystemExit(f"lab {args.lab} is not started: uv run --project labs labs/kit/lab.py start {args.lab}")
    if args.command == "run":
        return run(folder, rest)
    if args.command == "chaos":
        return chaos(folder, args.kill_after, rest)
    meta = read_json(folder / ".lab.json") or {}
    print(f"checking lab {args.lab} (seed {meta.get('seed', '?')}): {TITLES[args.lab]}")
    passed = checks.CHECKS[args.lab](folder)
    print("PASS" if passed else "NOT DONE YET")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
