"""Lab 4.4 · Stream into a table and serve a low-latency view (part 2 of 2). AI-tutor.

    uv run --project labs labs/kit/lab.py run 4.4

The table receives a micro-batch every 30 seconds of the replay. The dispatch screen reads a
small view, deliveries and late deliveries per zone, from a serving database. You maintain that
view incrementally from each commit's new files, check it against a full recomputation in SQL
after every commit, and measure what each costs. Then you write decision.md for three requests.

Times in milliseconds are measured on this computer and change from run to run and machine to
machine; compare them with each other, not with another computer's.
"""
from __future__ import annotations

import sqlite3
import time
from pathlib import Path

from common import guard, percentile, read_jsonl, remove, table, write_json
from tablefmt import Table

INTERVAL = 30
FIELDS = ("event_id", "order_id", "courier_id", "zone", "event_time", "late")
VIEW_SQL = "SELECT zone, COUNT(*) AS delivered, SUM(late) AS late FROM deliveries GROUP BY zone"


def build_table(arrivals: list[dict]) -> list[tuple[int, int]]:
    """Given: the stream into the table, one commit per 30 s of arrival time. Returns [(version, commit time)]."""
    t = Table(Path("tables") / "deliveries")
    seen, batch, close, commits = set(), [], None, []
    for a in arrivals + [{"arrival": 10**9, "event": {"type": "end"}}]:
        e = a["event"]
        at = -(-a["arrival"] // INTERVAL) * INTERVAL
        if close is not None and at != close and batch:
            commits.append((t.append(batch), close))
            batch = []
        close = at
        if e["type"] == "delivered" and e["event_id"] not in seen:
            seen.add(e["event_id"])
            batch.append({k: e.get(k) for k in FIELDS})
    return commits


def open_serving(path: Path) -> sqlite3.Connection:
    remove(path)
    conn = sqlite3.connect(str(path), isolation_level=None)
    conn.execute("CREATE TABLE zone_live (zone TEXT PRIMARY KEY, delivered INTEGER NOT NULL, late INTEGER NOT NULL)")
    conn.execute("CREATE TABLE deliveries (event_id TEXT PRIMARY KEY, zone TEXT, late INTEGER)")
    return conn


def apply_increment(conn: sqlite3.Connection, rows: list[dict]) -> None:
    """Fold the new rows of one commit into zone_live, in ONE transaction:
    for each row, add 1 to its zone's delivered and 1 to late if row["late"] is true (insert the zone if new)."""
    # BEGIN SOLUTION
    conn.execute("BEGIN")
    for r in rows:
        conn.execute("INSERT INTO zone_live VALUES (?, 1, ?) ON CONFLICT(zone) DO UPDATE SET "
                     "delivered = delivered + 1, late = late + excluded.late", (r["zone"], 1 if r["late"] else 0))
    conn.execute("COMMIT")
    # END SOLUTION


def recompute(conn: sqlite3.Connection, all_rows: list[dict]) -> dict:
    """Given: the full recomputation: reload every row of the table and run the view's SQL."""
    conn.execute("BEGIN")
    conn.execute("DELETE FROM deliveries")
    conn.executemany("INSERT INTO deliveries VALUES (?, ?, ?)",
                     [(r["event_id"], r["zone"], 1 if r["late"] else 0) for r in all_rows])
    conn.execute("COMMIT")
    return {z: (d, l) for z, d, l in conn.execute(VIEW_SQL)}


def main() -> None:
    arrivals = read_jsonl(Path("data") / "arrivals.jsonl")
    remove(Path("tables"))
    commits = build_table(arrivals)
    t = Table(Path("tables") / "deliveries")
    conn = open_serving(Path("serving.db"))
    inc_ms, full_ms, mismatches, last = [], [], 0, 0
    for version, _ in commits:
        new = t.read_files(t.new_files(last, version))
        t0 = time.perf_counter()
        apply_increment(conn, new)
        inc_ms.append((time.perf_counter() - t0) * 1000)
        t0 = time.perf_counter()
        full = recompute(conn, t.read(version))
        full_ms.append((time.perf_counter() - t0) * 1000)
        live = {z: (d, l) for z, d, l in conn.execute("SELECT zone, delivered, late FROM zone_live")}
        mismatches += live != full
        last = version
    q_view, q_full = [], []
    for _ in range(200):
        t0 = time.perf_counter()
        conn.execute("SELECT zone, delivered, late FROM zone_live").fetchall()
        q_view.append((time.perf_counter() - t0) * 1000)
        t0 = time.perf_counter()
        conn.execute(VIEW_SQL).fetchall()
        q_full.append((time.perf_counter() - t0) * 1000)
    rows = len(t.read())
    print(f"{len(commits)} commits, {rows} rows; view checked against the full SQL after every commit: "
          f"{mismatches} mismatches")
    print(table([["keep the view up to date, per commit", f"{percentile(inc_ms, 50):.2f}", f"{percentile(inc_ms, 95):.2f}"],
                 ["recompute everything, per commit", f"{percentile(full_ms, 50):.2f}", f"{percentile(full_ms, 95):.2f}"],
                 ["answer the screen from the view", f"{percentile(q_view, 50):.3f}", f"{percentile(q_view, 95):.3f}"],
                 ["answer the screen with the GROUP BY", f"{percentile(q_full, 50):.3f}", f"{percentile(q_full, 95):.3f}"]],
                ["work (milliseconds, this computer)", "p50", "p95"]))
    # a day of running cost, in the course's own unit: one processor core busy for one hour
    per_hour_inc = sum(inc_ms) / 1000                      # seconds of work for one hour of replay
    per_run_full = full_ms[-1] / 1000                      # seconds for one full recomputation at the hour's size
    cost = {"streaming (always on, 1 core)": 24.0,
            "micro-batch every 15 min (20 s start-up each)": round(96 * (20 + per_hour_inc / 4) / 3600, 3),
            "batch once a night (20 s start-up)": round((20 + 24 * per_run_full) / 3600, 4)}
    print("\nrunning cost for a day, in core-hours (course assumption: start-up 20 s a run; the streaming")
    print(f"process holds a core all day; it was busy {per_hour_inc:.2f} s per hour of replay here)")
    print(table([[k, v] for k, v in cost.items()], ["mode", "core-hours per day"]))
    decision = Path("decision.md").read_text(encoding="utf-8") if Path("decision.md").exists() else ""
    write_json(Path("out") / "serving.json", {"commits": len(commits), "rows": rows, "mismatches": mismatches,
                                              "incremental_ms_p50": round(percentile(inc_ms, 50), 3),
                                              "full_ms_p50": round(percentile(full_ms, 50), 3),
                                              "cost_core_hours_per_day": cost,
                                              "decision_chars": len(decision)})
    conn.close()


if __name__ == "__main__":
    guard(main)
