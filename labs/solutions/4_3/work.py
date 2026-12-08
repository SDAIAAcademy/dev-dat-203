"""Lab 4.3 · Stream into a table and serve a low-latency view (part 1 of 2). AI-tutor.

    uv run --project labs labs/kit/lab.py run 4.3

The delivered events stream into the table format in micro-batches: a commit every T seconds of
arrival time. You compare three commit intervals (how fresh the table is, how many files and
commits it makes), then compact the small files and prove that readers see the same rows before
and after, and that an older version still reads as it was.
"""
from __future__ import annotations

from pathlib import Path

from common import checksum_rows, guard, percentile, read_jsonl, remove, table, write_json
from tablefmt import Table

INTERVALS = [5, 30, 120]
FIELDS = ("event_id", "order_id", "courier_id", "zone", "event_time", "late")


def micro_batches(arrivals: list[dict], interval: int) -> list[tuple[int, list[dict]]]:
    """Group the delivered events (each event_id once) into micro-batches by ARRIVAL time.

    Every event arriving in the span (k*interval - interval, k*interval] is committed at time
    k*interval, together with the other events of that span.
    Returns [(commit_time, [{"arrival", "event"}, ...]), ...] in time order, empty batches left out.
    """
    # BEGIN SOLUTION
    seen, out, current, close = set(), [], [], None
    for a in arrivals:
        e = a["event"]
        if e["type"] != "delivered" or e["event_id"] in seen:
            continue
        seen.add(e["event_id"])
        at = -(-a["arrival"] // interval) * interval      # the next multiple of interval, or this one
        if close is not None and at != close:
            out.append((close, current))
            current = []
        close = at
        current.append(a)
    if current:
        out.append((close, current))
    return out
    # END SOLUTION


def compact_and_verify(t: Table, target_rows: int = 500) -> dict:
    """Compact t to files of about target_rows. Return {"files_before", "files_after",
    "same_rows" (the latest version reads the same rows, by checksum, before and after),
    "old_version_reads" (the version before the compaction still reads the same rows)}."""
    # BEGIN SOLUTION
    before_version = t.version()
    before = checksum_rows(t.read())
    files_before, files_after = t.compact(target_rows)
    return {"files_before": files_before, "files_after": files_after,
            "same_rows": checksum_rows(t.read()) == before,
            "old_version_reads": checksum_rows(t.read(before_version)) == before}
    # END SOLUTION


def main() -> None:
    arrivals = read_jsonl(Path("data") / "arrivals.jsonl")
    remove(Path("tables"))
    results = []
    for interval in INTERVALS:
        t = Table(Path("tables") / f"deliveries_{interval}s")
        freshness = []
        for commit_time, batch in micro_batches(arrivals, interval):
            t.append([{k: a["event"].get(k) for k in FIELDS} for a in batch])
            freshness.extend(commit_time - a["arrival"] for a in batch)
        sizes = [t._count(f) for f in t.files()]
        results.append({"interval_s": interval, "commits": t.version(), "files": len(t.files()),
                        "rows": sum(sizes), "median_rows_per_file": int(percentile(sizes, 50)),
                        "freshness_p50_s": percentile(freshness, 50), "freshness_p95_s": percentile(freshness, 95)})
    print("micro-batches into the table (seconds of the replay's arrival time, not of this computer)")
    print(table([[r["interval_s"], r["commits"], r["files"], r["median_rows_per_file"], r["freshness_p50_s"],
                  r["freshness_p95_s"]] for r in results],
                ["interval (s)", "commits", "files", "median rows/file", "freshness p50 (s)", "freshness p95 (s)"]))
    t = Table(Path("tables") / "deliveries_5s")
    comp = compact_and_verify(t)
    print(f"\ncompaction of the 5-second table: {comp['files_before']} files -> {comp['files_after']}; "
          f"same rows: {comp['same_rows']}; the version before still reads the same: {comp['old_version_reads']}")
    write_json(Path("out") / "commit_interval.json", {"intervals": results, "compaction": comp})


if __name__ == "__main__":
    guard(main)
