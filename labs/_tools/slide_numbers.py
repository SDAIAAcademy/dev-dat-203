"""Every number on the slides, computed. The examples differ from the labs' data on purpose.

    uv run --project labs labs/_tools/slide_numbers.py

Day 1: which partition a merchant key lands on (the kit's partitioner; the labs key orders and couriers).
Day 1: a notification sender crashing between its two steps (the lab uses order events).
Day 3: a ten-minute window on one zone's timeline, its watermark and a late event (the lab uses
       five-minute windows and other events).
Day 4: freshness of three commit intervals on an even stream, and the cost model with other
       work figures than the lab's measurements.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "kit"))

from common import percentile, table  # noqa: E402
from eventlog import Log  # noqa: E402


def day1_partitions() -> None:
    keys = ["M-003", "M-011", "M-017", "M-020"]
    print("Day 1 · merchant keys on 6 and on 8 partitions (crc32 of the key, modulo the count)")
    print(table([[k, Log.partition_for(k, 6), Log.partition_for(k, 8)] for k in keys], ["key", "of 6", "of 8"]))


def day1_crash() -> None:
    """Ten notifications; the sender dies between its two steps on the fourth, then restarts."""
    for mode in ("commit first", "send first"):
        sent, committed, crashed = [], 0, False
        while committed < 10:
            n = committed + 1
            if mode == "commit first":
                committed = n
                if n == 4 and not crashed:
                    crashed = True
                    continue                                # died after the commit, before the send
                sent.append(n)
            else:
                sent.append(n)
                if n == 4 and not crashed:
                    crashed = True
                    continue                                # died after the send, before the commit
                committed = n
        lost = [i for i in range(1, 11) if i not in sent]
        twice = sorted({i for i in sent if sent.count(i) > 1})
        print(f"Day 1 · {mode}: sent {len(sent)} times, lost {lost or 'none'}, sent twice {twice or 'none'}")


def day3_watermark() -> None:
    size, bound, lateness = 600, 30, 60
    # (event, event time, arrival time), in arrival order
    timeline = [("a", 520, 522), ("b", 560, 565), ("c", 590, 640), ("d", 610, 612), ("e", 650, 655),
                ("f", 580, 668), ("g", 700, 702), ("h", 595, 760)]
    timeline.sort(key=lambda e: e[2])
    seen_max, closed = -1, set()
    rows = []
    for name, t, arr in timeline:
        window = t - t % size
        wm_before = seen_max - bound
        if window + size + lateness <= wm_before:
            fate = "side output (later than the lateness)"
        elif window + size <= wm_before:
            fate = "late, inside the lateness: the window's result is updated"
        else:
            fate = "on time"
        seen_max = max(seen_max, t)
        wm = seen_max - bound
        fires = [w for w in (0, 600) if w + size <= wm and w not in closed]
        closed.update(fires)
        rows.append([name, t, arr, f"{window} to {window + size}", fate, wm, ", ".join(f"{w} to {w + size}" for w in fires)])
    print(f"Day 3 · windows of {size} s, bound {bound} s, allowed lateness {lateness} s")
    print(table(rows, ["event", "event time", "arrival", "window", "fate", "watermark after", "window fires"]))


def day4_freshness() -> None:
    arrivals = list(range(0, 3600, 2))                      # one event every 2 s for an hour
    rows = []
    for interval in (10, 60, 300):
        fresh = [(-(-a // interval) * interval) - a for a in arrivals]
        rows.append([interval, 3600 // interval, percentile(fresh, 50), percentile(fresh, 95)])
    print("Day 4 · an even stream, one event every 2 s, committed every T seconds")
    print(table(rows, ["T (s)", "commits per hour", "freshness p50 (s)", "p95 (s)"]))


def day4_cost() -> None:
    per_hour_inc, per_run_full, startup = 3.6, 1.2, 20
    rows = [["streaming, always on", 24.0],
            ["micro-batch every 15 minutes", round(96 * (startup + per_hour_inc / 4) / 3600, 3)],
            ["batch once a night", round((startup + 24 * per_run_full) / 3600, 4)]]
    print(f"Day 4 · cost per day in core-hours: {per_hour_inc} s of work per hour of data, "
          f"{per_run_full} s per hour of data for a full run, {startup} s start-up per run")
    print(table(rows, ["mode", "core-hours per day"]))


if __name__ == "__main__":
    day1_partitions()
    day1_crash()
    day3_watermark()
    day4_freshness()
    day4_cost()
