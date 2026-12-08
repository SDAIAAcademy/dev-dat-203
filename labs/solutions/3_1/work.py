"""Lab 3.1 · Windows and watermarks on late events (AI-off) (part 1 of 3).

AI-off: no assistant, no generated code. Paper, this file and the lab page.

    uv run --project labs labs/kit/lab.py run 3.1 predict    the eight events of the lab page, your functions
    uv run --project labs labs/kit/lab.py run 3.1            the whole replay

Deliveries per zone in five-minute tumbling windows, counted once by event time and once by
processing time (the time each event arrived), over the replay as it was received: out of order,
some events late, some delivered twice.
"""
from __future__ import annotations

import random
import sys
from collections import Counter
from pathlib import Path

from common import guard, read_jsonl, table, write_json

SIZE = 300  # seconds: five-minute windows

# the lab page's timeline: (event_id, zone, event_time, arrival), listed in arrival order
TIMELINE = [("E-a1", "Z01", 50, 52), ("E-a2", "Z01", 70, 71), ("E-a3", "Z02", 110, 290),
            ("E-a4", "Z01", 295, 298), ("E-a5", "Z01", 280, 305), ("E-a2", "Z01", 70, 320),
            ("E-a6", "Z02", 330, 331), ("E-a7", "Z01", 240, 610)]


def window_start(t: int, size: int = SIZE) -> int:
    """The start of the tumbling window of length size that holds time t (windows start at 0)."""
    # BEGIN SOLUTION
    return t - t % size
    # END SOLUTION


def count_by_event_time(arrivals: list[dict], size: int = SIZE) -> Counter:
    """Delivered events per (zone, window start), by EVENT time; each event_id counted once."""
    # BEGIN SOLUTION
    seen, out = set(), Counter()
    for a in arrivals:
        e = a["event"]
        if e["type"] != "delivered" or e["event_id"] in seen:
            continue
        seen.add(e["event_id"])
        out[(e["zone"], window_start(e["event_time"], size))] += 1
    return out
    # END SOLUTION


def count_by_processing_time(arrivals: list[dict], size: int = SIZE) -> Counter:
    """Given: the same count by ARRIVAL time, as a processor that reads its own clock would do."""
    out = Counter()
    for a in arrivals:
        if a["event"]["type"] == "delivered":
            out[(a["event"]["zone"], window_start(a["arrival"], size))] += 1
    return out


def predict() -> None:
    arr = [{"arrival": ar, "event": {"event_id": i, "zone": z, "event_time": t, "type": "delivered"}}
           for i, z, t, ar in TIMELINE]
    ev, pt = count_by_event_time(arr, 60 * 5), count_by_processing_time(arr, 60 * 5)
    keys = sorted(set(ev) | set(pt))
    print("the lab page's eight events, five-minute windows")
    print(table([[z, f"{s} to {s + SIZE} s", ev.get((z, s), 0), pt.get((z, s), 0)] for z, s in keys],
                ["zone", "window", "event time", "processing time"]))


def main() -> None:
    arrivals = read_jsonl(Path("data") / "arrivals.jsonl")
    ev = count_by_event_time(arrivals)
    pt = count_by_processing_time(arrivals)
    shuffled = list(arrivals)
    random.Random(7).shuffle(shuffled)
    ev_again = count_by_event_time(shuffled)
    pt_again = count_by_processing_time([{"arrival": i, "event": a["event"]} for i, a in enumerate(shuffled)])
    keys = set(ev) | set(pt)
    differ = sum(1 for k in keys if ev.get(k, 0) != pt.get(k, 0))
    rows = [
        ["deliveries counted", sum(ev.values()), sum(pt.values())],
        ["(zone, window) cells", len(ev), len(pt)],
        ["cells that differ between the two", differ, differ],
        ["same result when the arrival order changes", ev_again == ev, pt_again == pt],
    ]
    print(table(rows, ["", "event time", "processing time"]))
    z = "Z03"
    print(f"\nzone {z}, first six windows (event time / processing time):")
    print(table([[f"{s} to {s + SIZE} s", ev.get((z, s), 0), pt.get((z, s), 0)] for s in range(0, 6 * SIZE, SIZE)],
                ["window", "event time", "processing time"]))
    write_json(Path("out") / "windows_event_time.json",
               {f"{k[0]}|{k[1]}": v for k, v in sorted(ev.items())})
    write_json(Path("out") / "summary.json", {"cells_differ": differ, "event_time_stable": ev_again == ev,
                                               "processing_time_stable": pt_again == pt,
                                               "event_time_total": sum(ev.values()),
                                               "processing_time_total": sum(pt.values())})


if __name__ == "__main__":
    guard(predict if sys.argv[1:] == ["predict"] else main)
