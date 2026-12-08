"""Lab 4.1 · Crash, restart and prove there is no double counting (part 1 of 2). AI-tutor.

    uv run --project labs labs/kit/lab.py run 4.1

The topic deliveries-in holds the delivered events as the producer sent them, redeliveries
included. A processor counts deliveries per zone into a results database. It reads batches of 100
records and dies now and then in the middle of its work. The given processor writes each count at
once and commits its log offsets afterwards. Yours writes the counts, the event ids it has counted
and its offsets in one database transaction.
"""
from __future__ import annotations

import sqlite3
from collections import Counter
from pathlib import Path

from common import guard, read_jsonl, remove, table, write_json
from eventlog import Log

TOPIC, GROUP, BATCH = "deliveries-in", "zone-counter", 100


class Crash(Exception):
    pass


def setup_log() -> Log:
    remove(Path("log"))
    log = Log(Path("log"))
    log.create_topic(TOPIC, 3)
    recs = [(a["event"]["order_id"], a["event"], a["arrival"]) for a in read_jsonl(Path("data") / "arrivals.jsonl")
            if a["event"]["type"] == "delivered"]
    log.produce_many(TOPIC, recs)
    return log


def open_sink(path: Path) -> sqlite3.Connection:
    remove(path)
    conn = sqlite3.connect(str(path), isolation_level=None)
    conn.execute("CREATE TABLE zone_counts (zone TEXT PRIMARY KEY, delivered INTEGER NOT NULL)")
    conn.execute("CREATE TABLE counted (event_id TEXT PRIMARY KEY, zone TEXT NOT NULL)")
    conn.execute("CREATE TABLE offsets (partition INTEGER PRIMARY KEY, next INTEGER NOT NULL)")
    return conn


# ---------------------------------------------------------------- given: at least once, counted as it comes
def naive_batch(conn, log: Log, p: int, records: list[dict], crash_mid: bool) -> None:
    for i, r in enumerate(records):
        conn.execute("INSERT INTO zone_counts VALUES (?, 1) ON CONFLICT(zone) DO UPDATE SET delivered = delivered + 1",
                     (r["value"]["zone"],))
        if crash_mid and i == len(records) // 2:
            raise Crash("died half way through a batch")
    log.commit(GROUP, TOPIC, p, records[-1]["offset"] + 1)


def naive_position(conn, log: Log, p: int) -> int:
    c = log.committed(GROUP, TOPIC, p)
    return 0 if c is None else c


# ---------------------------------------------------------------- yours: effects and offsets in one transaction
def transactional_batch(conn, log: Log, p: int, records: list[dict], crash_mid: bool) -> None:
    """In ONE transaction (BEGIN ... COMMIT): for each record, count it only if its event_id is not in
    the table counted yet (insert it there, then add 1 to its zone), and store the partition's next
    offset in the table offsets. If crash_mid, raise Crash half way through the batch, BEFORE the
    commit (roll back first, as a dying process's open transaction is)."""
    # BEGIN SOLUTION
    conn.execute("BEGIN")
    try:
        for i, r in enumerate(records):
            v = r["value"]
            cur = conn.execute("INSERT OR IGNORE INTO counted VALUES (?, ?)", (v["event_id"], v["zone"]))
            if cur.rowcount == 1:
                conn.execute("INSERT INTO zone_counts VALUES (?, 1) "
                             "ON CONFLICT(zone) DO UPDATE SET delivered = delivered + 1", (v["zone"],))
            if crash_mid and i == len(records) // 2:
                raise Crash("died half way through a batch")
        conn.execute("INSERT OR REPLACE INTO offsets VALUES (?, ?)", (p, records[-1]["offset"] + 1))
        conn.execute("COMMIT")
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    # END SOLUTION


def transactional_position(conn, log: Log, p: int) -> int:
    """Where to resume partition p: the offset stored in the results database (0 if none)."""
    # BEGIN SOLUTION
    row = conn.execute("SELECT next FROM offsets WHERE partition = ?", (p,)).fetchone()
    return 0 if row is None else row[0]
    # END SOLUTION


def run(log: Log, conn, batch_fn, position_fn) -> int:
    """Given: the processor, restarted after every crash. Every 7th batch dies half way through."""
    crashes, n = 0, 0
    for p in range(log.partitions(TOPIC)):
        while True:
            pos = position_fn(conn, log, p)
            records = log.read(TOPIC, p, pos, BATCH)
            if not records:
                break
            n += 1
            try:
                batch_fn(conn, log, p, records, crash_mid=(n % 7 == 0))
            except Crash:
                crashes += 1
                n += 1  # the restarted process does not die on the same batch again
    return crashes


def main() -> None:
    log = setup_log()
    sent = log.read_all(TOPIC)
    truth = Counter()
    for eid, zone in {r["value"]["event_id"]: r["value"]["zone"] for r in sent}.items():
        truth[zone] += 1
    remove(Path("db"))
    Path("db").mkdir()
    a = open_sink(Path("db") / "naive.db")
    crashes_a = run(log, a, naive_batch, naive_position)
    b = open_sink(Path("db") / "transactional.db")
    crashes_b = run(log, b, transactional_batch, transactional_position)
    got_a = dict(a.execute("SELECT zone, delivered FROM zone_counts").fetchall())
    got_b = dict(b.execute("SELECT zone, delivered FROM zone_counts").fetchall())
    rows = [[z, truth[z], got_a.get(z, 0), got_b.get(z, 0)] for z in sorted(truth)]
    rows.append(["all", sum(truth.values()), sum(got_a.values()), sum(got_b.values())])
    print(f"records in {TOPIC}: {len(sent)} (distinct delivered events: {sum(truth.values())})")
    print(f"crashes: given processor {crashes_a}, yours {crashes_b}")
    print(table(rows, ["zone", "distinct events", "given (at least once)", "yours (one transaction)"]))
    write_json(Path("out") / "sinks.json", {"records": len(sent), "distinct": sum(truth.values()),
                                            "naive_total": sum(got_a.values()), "transactional_total": sum(got_b.values()),
                                            "crashes": [crashes_a, crashes_b]})
    a.close()
    b.close()


if __name__ == "__main__":
    guard(main)
