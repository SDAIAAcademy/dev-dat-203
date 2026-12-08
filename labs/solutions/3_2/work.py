"""Lab 3.2 · Windows and watermarks on late events (AI-off) (part 2 of 3).

AI-off: no assistant, no generated code.

    uv run --project labs labs/kit/lab.py run 3.2                 bound 60 s, allowed lateness 120 s
    uv run --project labs labs/kit/lab.py run 3.2 --bound 10 --lateness 0

A streaming count of deliveries per zone in five-minute event-time windows, one event at a time in
arrival order. A watermark says how far event time has surely progressed; a window's result is
emitted when the watermark passes its end, updated by late events within the allowed lateness, and
closed after it. Events later than that go to a side output. At the end you compare the final
streaming figures with a batch recomputation over every event.

Stated tolerance: at most 1% of distinct delivered events may be missing from the streaming
figures (they must then be in the side output), and every window's figure plus its side-output
events must equal the batch figure exactly.
"""
from __future__ import annotations

import argparse
from collections import Counter
from pathlib import Path

from common import guard, read_jsonl, table, write_json

SIZE = 300
END_OF_STREAM = 10**9


def window_start(t: int, size: int = SIZE) -> int:
    return t - t % size


class WindowCount:
    """Keyed tumbling-window count with a bounded-out-of-orderness watermark and allowed lateness."""

    def __init__(self, bound: int, lateness: int):
        self.bound, self.lateness = bound, lateness
        self.max_seen = None
        self.open: dict[tuple, dict] = {}     # (zone, start) -> {"count", "fired"}
        self.counted: set[str] = set()         # every event_id counted so far (dedup state, kept whole here)
        self.final: Counter = Counter()        # (zone, start) -> last emitted figure
        self.emits = 0                         # results emitted, first and updates
        self.side: dict[str, dict] = {}        # event_id -> event, too late for any window

    def watermark(self) -> int:
        """max event time seen minus the bound (before any event: a value below every time)."""
        # BEGIN SOLUTION
        return -10**9 if self.max_seen is None else self.max_seen - self.bound
        # END SOLUTION

    def on_event(self, e: dict) -> None:
        """Handle one delivered event: ignore it if its event_id was counted already (a duplicate);
        send it to the side output if its window closed already; otherwise count it, and if its
        window had fired, emit the updated figure. Then move the watermark (max_seen)."""
        key = (e["zone"], window_start(e["event_time"]))
        end = key[1] + SIZE
        # BEGIN SOLUTION
        if e["event_id"] in self.counted:
            pass
        elif self.watermark() >= end + self.lateness:
            self.side.setdefault(e["event_id"], e)
        else:
            w = self.open.setdefault(key, {"count": self.final.get(key, 0), "fired": False})
            self.counted.add(e["event_id"])
            w["count"] += 1
            if w["fired"]:
                self.final[key] = w["count"]
                self.emits += 1
        self.max_seen = e["event_time"] if self.max_seen is None else max(self.max_seen, e["event_time"])
        # END SOLUTION
        self.fire(self.watermark())

    def fire(self, wm: int) -> None:
        """Given: emit every window whose end the watermark has passed; close those past their lateness."""
        for key, w in list(self.open.items()):
            end = key[1] + SIZE
            if not w["fired"] and wm >= end:
                w["fired"] = True
                self.final[key] = w["count"]
                self.emits += 1
            if wm >= end + self.lateness:
                del self.open[key]


def batch(arrivals: list[dict]) -> Counter:
    """The batch recomputation: every delivered event, once, by event time."""
    # BEGIN SOLUTION
    seen, out = set(), Counter()
    for a in arrivals:
        e = a["event"]
        if e["type"] == "delivered" and e["event_id"] not in seen:
            seen.add(e["event_id"])
            out[(e["zone"], window_start(e["event_time"]))] += 1
    return out
    # END SOLUTION


def stream(arrivals: list[dict], bound: int, lateness: int) -> WindowCount:
    op = WindowCount(bound, lateness)
    for a in arrivals:
        if a["event"]["type"] == "delivered":
            op.on_event(a["event"])
    op.fire(END_OF_STREAM)
    return op


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bound", type=int, default=60)
    ap.add_argument("--lateness", type=int, default=120)
    args = ap.parse_args()
    arrivals = read_jsonl(Path("data") / "arrivals.jsonl")
    op = stream(arrivals, args.bound, args.lateness)
    truth = batch(arrivals)
    side = Counter((e["zone"], window_start(e["event_time"])) for e in op.side.values())
    keys = set(truth) | set(op.final)
    exact = sum(1 for k in keys if op.final.get(k, 0) == truth.get(k, 0))
    reconciled = all(op.final.get(k, 0) + side.get(k, 0) == truth.get(k, 0) for k in keys)
    total = sum(truth.values())
    missing = total - sum(op.final.values())
    rows = [["bound / allowed lateness (s)", f"{args.bound} / {args.lateness}"],
            ["distinct delivered events (batch)", total],
            ["counted by the stream", sum(op.final.values())],
            ["in the side output", len(op.side)],
            ["missing from the stream (share)", f"{missing} ({missing / total:.2%})"],
            ["windows exactly equal to batch", f"{exact} of {len(keys)}"],
            ["stream + side output equals batch everywhere", reconciled],
            ["results emitted (first and updates)", op.emits]]
    print(table(rows, ["measure", "value"]))
    write_json(Path("out") / f"watermarks_b{args.bound}_l{args.lateness}.json",
               {"bound": args.bound, "lateness": args.lateness, "batch_total": total,
                "stream_total": sum(op.final.values()), "side_output": sorted(op.side),
                "windows": len(keys), "windows_exact": exact, "reconciled": reconciled,
                "missing_share": round(missing / total, 4), "emits": op.emits,
                "final": {f"{k[0]}|{k[1]}": v for k, v in sorted(op.final.items())}})


if __name__ == "__main__":
    guard(main)
