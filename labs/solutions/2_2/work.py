"""Lab 2.2 · Capture changes from a payments database (part 2 of 3). AI-tutor.

    uv run --project labs labs/kit/lab.py run 2.2

The payments service has been running for a while and the database has recycled its old journal,
so a new connector must start with a snapshot. The service keeps writing while the snapshot is
read, page by page. You write the connector (snapshot, then stream from the right position, with
deletes, tombstones and the schema change) and the replay that rebuilds the table from the topic.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path

from common import checksum_rows, guard, normalise, read_json, remove, table, write_json
from eventlog import Log
from paydb import PayDB, PaymentsService, rows

TOPIC, SCHEMA_TOPIC = "payments.cdc", "payments.schema"


def emit(log: Log, change: dict) -> None:
    """Publish one journal entry as change events (given)."""
    if change["op"] in ("c", "u"):
        log.produce(TOPIC, change["key"], {"op": change["op"], "before": change["before"],
                                           "after": change["after"], "lsn": change["lsn"]})
    elif change["op"] == "d":
        log.produce(TOPIC, change["key"], {"op": "d", "before": change["before"], "after": None,
                                           "lsn": change["lsn"]})
        log.produce(TOPIC, change["key"], None)  # the tombstone: lets compaction forget the key
    elif change["op"] == "ddl":
        log.produce(SCHEMA_TOPIC, "payments", {"ddl": change["after"], "lsn": change["lsn"]})
    # "commit" entries mark transaction ends; a connector of this lab does not publish them


def snapshot_then_stream(db: PayDB, service: PaymentsService, log: Log) -> dict:
    """Snapshot the table, then stream every change from the right position until the service is done.

    - Snapshot rows go out as op "r" (read), keyed by payment_id.
    - Call service.tick() after each snapshot page: the service does not stop for you.
    - Stream with db.read_changes() and emit(); call service.tick() between reads until service.done(),
      then read once more to drain the journal.
    Returns {"position": the lsn the stream started after, "snapshot_rows": n}.
    """
    # BEGIN SOLUTION
    position = db.current_lsn()          # read BEFORE the snapshot: nothing between is lost
    n = 0
    for page in db.snapshot_pages(100):
        for row in page:
            log.produce(TOPIC, row["payment_id"], {"op": "r", "before": None, "after": row, "lsn": position})
            n += 1
        service.tick()
    lsn = position
    while True:
        changes = db.read_changes(lsn, limit=500)
        for c in changes:
            emit(log, c)
            lsn = c["lsn"]
        if not changes:
            if service.done():
                break
            service.tick()
    return {"position": position, "snapshot_rows": n}
    # END SOLUTION


def replay(log: Log, replica_path: Path) -> sqlite3.Connection:
    """Rebuild the table from the topic alone, from offset 0, into a new SQLite file.

    Apply r, c and u as an upsert of "after", d as a delete; skip tombstones. A column that appears
    in "after" and is not in the replica yet is added (ALTER TABLE ... ADD COLUMN).
    """
    remove(replica_path)
    conn = sqlite3.connect(str(replica_path), isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE payments (payment_id TEXT PRIMARY KEY)")
    cols = {"payment_id"}
    conn.execute("BEGIN")
    # BEGIN SOLUTION
    for p in range(log.partitions(TOPIC)):
        for rec in log.read(TOPIC, p, 0, 10**9):
            v = rec["value"]
            if v is None:
                continue
            if v["op"] == "d":
                conn.execute("DELETE FROM payments WHERE payment_id = ?", (rec["key"],))
                continue
            row = v["after"]
            for c in row:
                if c not in cols:
                    conn.execute(f"ALTER TABLE payments ADD COLUMN {c}")
                    cols.add(c)
            names = list(row)
            conn.execute(f"INSERT OR REPLACE INTO payments ({', '.join(names)}) VALUES ({', '.join('?' * len(names))})",
                         [row[c] for c in names])
    # END SOLUTION
    conn.execute("COMMIT")
    return conn


# ---------------------------------------------------------------- given: the run and its evidence
def setup(folder: Path) -> tuple[PayDB, PaymentsService]:
    remove(folder)
    folder.mkdir(parents=True)
    workload = read_json(Path("data") / "workload.json")
    db = PayDB(folder / "payments.db")
    PaymentsService.load_initial(db, workload)
    service = PaymentsService(db, workload)
    service.run(len(workload["steps"]) // 4)     # the service has been running for a while
    db.purge_journal(db.current_lsn())            # and the old journal is gone: a snapshot is needed
    return db, service


def compare(db: PayDB, replica) -> dict:
    source = rows(db.conn)
    cols = list(source[0])
    rep = normalise([dict(r) for r in replica.execute("SELECT * FROM payments")], cols)
    return {"source_rows": len(source), "replica_rows": len(rep), "source": checksum_rows(source),
            "replica": checksum_rows(rep), "equal": checksum_rows(source) == checksum_rows(rep)}


def main() -> None:
    db, service = setup(Path("db"))
    remove(Path("log"))
    log = Log(Path("log"))
    log.create_topic(TOPIC, 3, cleanup="compact")
    log.create_topic(SCHEMA_TOPIC, 1)
    info = snapshot_then_stream(db, service, log)
    replica = replay(log, Path("db") / "replica.db")
    result = compare(db, replica)
    ops = {}
    for r in log.read_all(TOPIC):
        k = "tombstone" if r["value"] is None else r["value"]["op"]
        ops[k] = ops.get(k, 0) + 1
    print(f"snapshot: {info['snapshot_rows']} rows read at position {info['position']}; events by op: {ops}")
    print(f"schema changes published: {len(log.read_all(SCHEMA_TOPIC))}")
    print(table([["source table", result["source_rows"], result["source"]],
                 ["replica from the topic", result["replica_rows"], result["replica"]]],
                ["", "rows", "checksum"]))
    replica.close()
    db.close()
    write_json(Path("out") / "replay.json", {**info, **result, "events_by_op": ops})


if __name__ == "__main__":
    guard(main)
