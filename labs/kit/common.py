"""Shared helpers of the course kit: paths, the workspace, JSON files written atomically, checksums.

Everything the labs write goes into the workspace (dd203-labs beside the course folder, or the
folder named in DD203_WS, or --ws), never into the course folder and never into the system's
temporary folder.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
from pathlib import Path

KIT = Path(__file__).resolve().parent
LABS_DIR = KIT.parent
COURSE = LABS_DIR.parent
STARTS = KIT / "start"
SOLUTIONS = LABS_DIR / "solutions"

LABS = ["1.1", "1.2", "1.3", "1.4", "2.1", "2.2", "2.3", "2.4",
        "3.1", "3.2", "3.3", "3.4", "4.1", "4.2", "4.3", "4.4", "capstone"]

DEFAULT_SEED = 203


def default_workspace() -> Path:
    env = os.environ.get("DD203_WS")
    return Path(env) if env else COURSE.parent / "dd203-labs"


def lab_dir_name(lab: str) -> str:
    return lab.replace(".", "_")


def write_json(path: Path, obj) -> None:
    """Write a JSON file atomically: a killed process leaves the old file or the new one, never half of one."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".part")
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        json.dump(obj, f, indent=1, sort_keys=True)
        f.write("\n")
    os.replace(tmp, path)


def read_json(path: Path, default=None):
    if not path.exists():
        return default
    return json.loads(path.read_text(encoding="utf-8"))


def write_jsonl(path: Path, rows) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    n = 0
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        for r in rows:
            f.write(json.dumps(r, sort_keys=True) + "\n")
            n += 1
    return n


def read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    out = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                out.append(json.loads(line))
    return out


def checksum_rows(rows, key=None) -> str:
    """An order-independent checksum of a set of rows: 16 hex characters of SHA-256 over the sorted rows."""
    lines = sorted(json.dumps(r, sort_keys=True) for r in rows)
    h = hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()
    return "sha256:" + h[:16]


def copy_tree(src: Path, dest: Path) -> None:
    if not src.exists():
        return
    for p in src.rglob("*"):
        if p.is_file() and "__pycache__" not in p.parts:
            target = dest / p.relative_to(src)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(p, target)


def remove(path: Path) -> None:
    if path.is_dir():
        shutil.rmtree(path)
    elif path.exists():
        path.unlink()


def percentile(values: list[float], q: float) -> float:
    if not values:
        return float("nan")
    s = sorted(values)
    i = min(len(s) - 1, max(0, round(q / 100 * (len(s) - 1))))
    return s[i]


def table(rows: list[list], header: list[str]) -> str:
    """A plain text table for the terminal."""
    cells = [header] + [[str(c) for c in r] for r in rows]
    widths = [max(len(r[i]) for r in cells) for i in range(len(header))]
    lines = ["  ".join(c.ljust(w) for c, w in zip(r, widths)).rstrip() for r in cells]
    lines.insert(1, "  ".join("-" * w for w in widths))
    return "\n".join(lines)


def guard(main, *args) -> None:
    """Run a lab's main; a part not written yet stops it with a message, not a traceback."""
    import sys
    try:
        main(*args)
    except NotImplementedError as exc:
        print(f"\nnot written yet: {exc}. Write it in work.py, then run the lab again.")
        sys.exit(3)


def normalise(rows, cols: list[str]) -> list[dict]:
    """Rows with exactly the columns cols (missing ones as None): replicas compare after a schema change."""
    return [{c: r.get(c) for c in cols} for r in rows]
