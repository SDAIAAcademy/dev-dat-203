"""Lab 2.1 · Capture changes from a payments database (part 1 of 3). AI-tutor.

    uv run --project labs labs/kit/lab.py run 2.1

The payments service runs its workload against db/payments.db. Two capture processes follow it,
both waking every 6 transactions: one polls the table on updated_at (query-based), one reads the
database's change journal from its last position (log-based). Each keeps a replica. At the end
both replicas are compared with the table and with what really happened.
"""
from __future__ import annotations

from collections import Counter
from pathlib import Path

from common import checksum_rows, guard, normalise, read_json, remove, table, write_json, write_jsonl
from paydb import PayDB, PaymentsService, rows

EVERY = 6


def poll(conn, last_seen: int) -> tuple[list[dict], int]:
    """Query-based capture: the rows whose updated_at is greater than last_seen, and the new last_seen."""
    # BEGIN SOLUTION
    found = [dict(r) for r in conn.execute(
        "SELECT * FROM payments WHERE updated_at > ? ORDER BY updated_at, payment_id", (last_seen,))]
    return found, max([last_seen] + [r["updated_at"] for r in found])
    # END SOLUTION


def read_log(db: PayDB, after_lsn: int) -> tuple[list[dict], int]:
    """Log-based capture: every journal entry after after_lsn (read in pages until none is left), and the last lsn read."""
    # BEGIN SOLUTION
    out = []
    while True:
        page = db.read_changes(after_lsn, limit=500)
        if not page:
            return out, after_lsn
        out.extend(page)
        after_lsn = page[-1]["lsn"]
    # END SOLUTION


# ---------------------------------------------------------------- given: the replicas and the comparison
def main() -> None:
    remove(Path("db"))
    Path("db").mkdir()
    workload = read_json(Path("data") / "workload.json")
    db = PayDB(Path("db") / "payments.db")
    PaymentsService.load_initial(db, workload)
    service = PaymentsService(db, workload)

    poll_replica: dict[str, dict] = {}
    log_replica: dict[str, dict] = {}
    seen = {"poll": Counter(), "log": Counter()}
    last_seen, lsn, wakeups = -1, 0, 0

    def wake() -> None:
        nonlocal last_seen, lsn, wakeups
        wakeups += 1
        found, last_seen = poll(db.conn, last_seen)
        for r in found:
            poll_replica[r["payment_id"]] = r
            seen["poll"][r["status"]] += 1
        changes, lsn = read_log(db, lsn)
        for c in changes:
            if c["op"] in ("c", "u"):
                log_replica[c["key"]] = c["after"]
                seen["log"][c["after"]["status"]] += 1
            elif c["op"] == "d":
                log_replica.pop(c["key"], None)
                seen["log"]["deleted"] += 1

    wake()
    while not service.done():
        service.run(EVERY)
        wake()

    source = rows(db.conn)
    cols = list(source[0])
    truth = Counter()
    deletes = 0
    for c in db.read_changes(0, limit=10**6):
        if c["op"] in ("c", "u"):
            truth[c["after"]["status"]] += 1
        elif c["op"] == "d":
            deletes += 1
    src_ids = {r["payment_id"] for r in source}
    report = {}
    for name, rep in (("query-based (poll)", poll_replica), ("log-based (journal)", log_replica)):
        key = "poll" if name.startswith("query") else "log"
        report[name] = {
            "authorised states seen": seen[key]["authorised"],
            "failed states seen": seen[key]["failed"],
            "deletes seen": seen[key]["deleted"],
            "rows in replica": len(rep),
            "rows deleted at source still in replica": len(set(rep) - src_ids),
            "replica equals table": checksum_rows(normalise(rep.values(), cols)) == checksum_rows(source),
        }
    report["what happened"] = {"authorised states seen": truth["authorised"], "failed states seen": truth["failed"],
                               "deletes seen": deletes, "rows in replica": len(source),
                               "rows deleted at source still in replica": 0, "replica equals table": True}
    measures = list(report["what happened"])
    print(f"{wakeups} wake-ups of each capture process; {len(workload['steps'])} transactions")
    print(table([[m] + [report[k][m] for k in report] for m in measures], ["measure"] + list(report)))
    write_json(Path("out") / "capture_compare.json", report)
    write_jsonl(Path("out") / "log_replica.jsonl", sorted(log_replica.values(), key=lambda r: r["payment_id"]))
    db.close()


if __name__ == "__main__":
    guard(main)
