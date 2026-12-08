"""Capstone · the parcel lockers. Starter for your own repository.

    uv run --project labs labs/kit/lab.py start capstone --seed N      N: the seed your trainer gives you
    uv run --project labs labs/kit/lab.py run capstone                  start or resume the loader
    uv run --project labs labs/kit/lab.py chaos capstone --kill-after 1.5
                                                                        start the loader and kill it hard
    uv run --project labs labs/kit/lab.py run capstone status           counts, checksums, dead letters, lag
    uv run --project labs labs/kit/lab.py run capstone reports          requests C2 and C3 from the table
    uv run --project labs labs/kit/lab.py run capstone measure          freshness, work per commit, cost
    uv run --project labs labs/kit/lab.py run capstone suite            your correctness suite

The parcel lockers send their events (deposited, collected, expired, door_reopened) to the
topic locker-in, keyed by locker, late and sometimes twice. A loader of your design puts them in
the table tables/locker_events exactly once, through any crash, and keeps the live view of
request C1 in serving.db. The reports of C2 and C3 are computed from the table. Your
correctness suite proves it on replays. Read labs/capstone/README.md for the brief.

The parts marked "given" are the course's; change them if your design needs it and say why in
your decision record. Everything that raises NotImplementedError is yours to write.
"""
from __future__ import annotations

import random
import shutil
import sqlite3
import sys
import time
from pathlib import Path

from common import checksum_rows, guard, percentile, read_jsonl, remove, table, write_json
from eventlog import Log
from tablefmt import Table

TOPIC, DLQ, GROUP, APP = "locker-in", "locker-dlq", "locker-loader", "locker-loader"
BATCH = 50
TYPES = ("deposited", "collected", "expired", "door_reopened")
KEEP = ("event_id", "parcel_id", "locker_id", "zone", "type", "event_time", "compartment")
AS_OF = (4800, 7200, 9600)           # request C2 is read at these event times (seconds of the replay)
INTERVAL = 30                        # your choice of commit interval for request C1, in seconds


class Crash(Exception):
    """Raised by the suite to stop a loader at a chosen point, as a kill would."""


def log_line(root: Path, text: str) -> None:
    (root / "out").mkdir(exist_ok=True)
    with open(root / "out" / "runs.log", "a", encoding="utf-8", newline="\n") as f:
        f.write(text + "\n")


# ---------------------------------------------------------------- given: the source
def setup(root: Path) -> Log:
    """Given: the first call fills locker-in from the replay (late events, redeliveries and two
    records a loader cannot use); later calls reuse it."""
    log = Log(root / "log")
    if (root / "log" / "topics" / TOPIC).exists():
        return log
    log.create_topic(TOPIC, 4)
    log.create_topic(DLQ, 1)
    arrivals = read_jsonl(Path("data") / "locker_arrivals.jsonl")
    recs = [(a["event"]["locker_id"], a["event"], a["arrival"]) for a in arrivals]
    first, second = dict(recs[150][1]), dict(recs[900][1])
    first.update(event_id="LE-BROKEN1", type="door_forced")
    first.pop("recipient_phone", None)
    first.pop("customer_id", None)
    second.update(event_id="LE-BROKEN2", event_time=None)
    second.pop("recipient_phone", None)
    second.pop("customer_id", None)
    recs.insert(151, (first["locker_id"], first, recs[150][2]))
    recs.insert(902, (second["locker_id"], second, recs[900][2]))
    log.produce_many(TOPIC, recs)
    return log


# ---------------------------------------------------------------- the loader: to_row() and the view are yours
def to_row(value: dict) -> dict:
    """The row for the table, or ValueError for a record the loader cannot use.

    Keep only the fields the requests need (KEEP; compartment is None when absent): no personal field
    reaches the table."""
    # TODO: write to_row() as its docstring says
    raise NotImplementedError("to_row() in work.py")


def load_batch(log: Log, t: Table, p: int, records: list[dict], seen: set[str], hook=None) -> None:
    """Given (Lab 4.2's loader, with to_row): one batch of partition p into the table, exactly once
    through any crash. One writer id per partition and the offset after the batch as its version,
    so a batch read again after a crash is skipped by the table; offsets committed after the table.
    hook, if given, is called with a stage name at the two worst moments (the suite crashes there)."""
    rows, ids = [], set()
    for r in records:
        try:
            row = to_row(r["value"])
        except ValueError as exc:
            log.produce(DLQ, r["key"], {"error": str(exc), "event_id": r["value"].get("event_id"),
                                        "partition": p, "offset": r["offset"]})
            continue
        if row["event_id"] in seen or row["event_id"] in ids:
            continue
        ids.add(row["event_id"])
        rows.append(row)
    t.append(rows, app_id=f"{APP}-{p}", txn_version=records[-1]["offset"] + 1,
             before_commit=(lambda: hook("before table commit")) if hook else None)
    if hook:
        hook("before offsets")
    log.commit(GROUP, TOPIC, p, records[-1]["offset"] + 1)
    seen.update(ids)


def open_view(path: Path) -> sqlite3.Connection:
    """Open (or create) the serving database of request C1. It holds the view
    locker_live (locker_id, zone, occupied, deposits, collections, expiries), one row per locker,
    and whatever else you need to recover after a crash."""
    # TODO: write open_view() as its docstring says
    raise NotImplementedError("open_view() in work.py")


def refresh_view(t: Table, conn: sqlite3.Connection) -> int:
    """Bring the C1 view up to the table's latest version from the commits it has not applied yet,
    so that a crash between the table and the view loses nothing and counts nothing twice.
    Returns the number of rows applied."""
    # TODO: write refresh_view() as its docstring says
    raise NotImplementedError("refresh_view() in work.py")


def run_loader(root: Path, crash=None, pace: float = 0.05) -> None:
    """Given: the loader's loop. crash, if given, is called with (batch number, stage) and may raise Crash.
    pace: seconds of pretend work per batch, so that a kill can land in the middle of a run."""
    log = setup(root)
    t = Table(root / "tables" / "locker_events")
    conn = open_view(root / "serving.db")
    seen = {r["event_id"] for r in t.read()}
    refresh_view(t, conn)                                   # a crash may have left the view behind the table
    log_line(root, f"start: table version {t.version()}, rows {len(seen)}, lag {sum(log.lag(GROUP, TOPIC).values())}")
    n = 0
    while True:
        progressed = False
        for p in range(log.partitions(TOPIC)):
            records = log.read(TOPIC, p, log.committed(GROUP, TOPIC, p) or 0, BATCH)
            if not records:
                continue
            n += 1
            hook = (lambda stage, k=n: crash(k, stage)) if crash else None
            load_batch(log, t, p, records, seen, hook)
            if crash:
                crash(n, "before view")
            refresh_view(t, conn)
            progressed = True
            time.sleep(pace)                                # the work a real loader does per batch
        if not progressed:
            break
    log_line(root, f"done: {n} batches, table version {t.version()}, rows {len(t.read())}")
    conn.close()


# ---------------------------------------------------------------- yours: requests C2 and C3
def waiting_by_zone(rows: list[dict], as_of: int, longer_than: int = 3600) -> dict[str, int]:
    """C2: per zone, the parcels deposited at or before as_of - longer_than and neither collected
    nor expired at or before as_of (event time)."""
    # TODO: write waiting_by_zone() as its docstring says
    raise NotImplementedError("waiting_by_zone() in work.py")


def locker_report(rows: list[dict]) -> list[dict]:
    """C3: per locker, deposits, collections, expiries, door reopenings and the median minutes from
    deposit to collection (one decimal), sorted by locker."""
    # TODO: write locker_report() as its docstring says
    raise NotImplementedError("locker_report() in work.py")


# ---------------------------------------------------------------- yours: the correctness suite
def recompute_view(rows: list[dict]) -> dict[str, tuple]:
    step = {"deposited": 1, "collected": -1, "expired": -1, "door_reopened": 0}
    out: dict[str, list] = {}
    for r in rows:
        v = out.setdefault(r["locker_id"], [r["zone"], 0, 0, 0, 0])
        v[1] += step[r["type"]]
        v[2] += r["type"] == "deposited"
        v[3] += r["type"] == "collected"
        v[4] += r["type"] == "expired"
    return {k: tuple(v) for k, v in out.items()}


def view_of(path: Path) -> dict[str, tuple]:
    conn = sqlite3.connect(str(path))
    out = {r[0]: tuple(r[1:]) for r in conn.execute(
        "SELECT locker_id, zone, occupied, deposits, collections, expiries FROM locker_live")}
    conn.close()
    return out


def fresh_copy(name: str) -> Path:
    """A scratch folder with the topic as the producer wrote it, for one replay of the suite."""
    root = Path("suite") / name
    remove(root)
    root.mkdir(parents=True)
    src = Log(Path("log"))
    log = Log(root / "log")
    log.create_topic(TOPIC, src.partitions(TOPIC))
    log.create_topic(DLQ, 1)
    for p in range(src.partitions(TOPIC)):
        log.produce_many(TOPIC, [(r["key"], r["value"], r["ts"]) for r in src.read(TOPIC, p, 0, 10**9)])
    return root


def correctness_suite() -> list[dict]:
    """At least five tests on replays of the topic; each {"name", "passed", "detail"}."""
    # TODO: write correctness_suite() as its docstring says
    raise NotImplementedError("correctness_suite() in work.py")


def _ok(value: dict) -> bool:
    try:
        to_row(value)
        return True
    except ValueError:
        return False


# ---------------------------------------------------------------- given: the modes
def status() -> dict:
    log = setup(Path("."))
    t = Table(Path("tables") / "locker_events")
    rows = t.read()
    result = {"table_rows": len(rows), "distinct_ids_in_table": len({r["event_id"] for r in rows}),
              "table_checksum": checksum_rows(rows), "dead_letters": len(log.read_all(DLQ)),
              "lag": sum(log.lag(GROUP, TOPIC).values()), "table_version": t.version()}
    print(table([[k, v] for k, v in result.items()], ["measure", "value"]))
    write_json(Path("out") / "status.json", result)
    return result


def reports() -> None:
    rows = Table(Path("tables") / "locker_events").read()
    c2 = {str(t): waiting_by_zone(rows, t) for t in AS_OF}
    c3 = locker_report(rows)
    print("C2: parcels waiting more than 60 minutes, per zone")
    zones = sorted({z for v in c2.values() for z in v})
    print(table([[z] + [c2[str(t)].get(z, 0) for t in AS_OF] for z in zones], ["zone"] + [f"at {t} s" for t in AS_OF]))
    print("\nC3: per locker")
    print(table([list(r.values()) for r in c3], list(c3[0].keys()) if c3 else []))
    write_json(Path("out") / "reports.json", {"c2": c2, "c3": c3})


def measure() -> None:
    """Given: replay the arrivals in commits every INTERVAL seconds into a scratch table and your view;
    freshness in seconds of the replay, work in milliseconds of this computer, cost in core-hours."""
    arrivals = read_jsonl(Path("data") / "locker_arrivals.jsonl")
    root = Path("measure")
    remove(root)
    t = Table(root / "table")
    conn = open_view(root / "serving.db")
    batch, close, seen, fresh, work = [], None, set(), [], []

    def commit(close_at):
        rows = []
        for a in batch:
            try:
                rows.append(to_row(a["event"]))
            except ValueError:
                pass
        t.append(rows)
        t0 = time.perf_counter()
        refresh_view(t, conn)
        work.append((time.perf_counter() - t0) * 1000)
        fresh.extend(close_at - a["arrival"] for a in batch)

    for a in arrivals:
        if a["event"]["event_id"] in seen:
            continue
        seen.add(a["event"]["event_id"])
        at = -(-a["arrival"] // INTERVAL) * INTERVAL
        if close is not None and at != close and batch:
            commit(close)
            batch = []
        close = at
        batch.append(a)
    if batch:
        commit(close)
    conn.close()
    hours = (max(a["arrival"] for a in arrivals) - min(a["arrival"] for a in arrivals)) / 3600
    per_hour = sum(work) / 1000 / hours
    result = {"interval_s": INTERVAL, "commits": len(work), "freshness_p50_s": percentile(fresh, 50),
              "freshness_p95_s": percentile(fresh, 95), "work_ms_p50": round(percentile(work, 50), 3),
              "work_ms_p95": round(percentile(work, 95), 3),
              "cost_core_hours_per_day": {"streaming (always on, 1 core)": 24.0,
                                          "micro-batch every 15 min (20 s start-up each)":
                                              round(96 * (20 + per_hour / 4) / 3600, 3),
                                          "batch once a night (20 s start-up)": round((20 + 24 * per_hour) / 3600, 4)}}
    print(table([[k, v] for k, v in result.items() if k != "cost_core_hours_per_day"], ["measure", "value"]))
    print(table([[k, v] for k, v in result["cost_core_hours_per_day"].items()], ["mode", "core-hours per day"]))
    print("work in milliseconds was measured on this computer; freshness is in seconds of the replay")
    write_json(Path("out") / "measures.json", result)
    remove(root)


def suite() -> None:
    results = correctness_suite()
    print(table([["PASS" if r["passed"] else "FAIL", r["name"], r["detail"]] for r in results],
                ["result", "test", "detail"]))
    write_json(Path("out") / "suite.json", results)


def main() -> None:
    arg = sys.argv[1] if len(sys.argv) > 1 else "run"
    if arg == "status":
        status()
    elif arg == "reports":
        reports()
    elif arg == "measure":
        measure()
    elif arg == "suite":
        suite()
    else:
        run_loader(Path("."))
        status()


if __name__ == "__main__":
    guard(main)
