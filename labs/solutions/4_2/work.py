"""Lab 4.2 · Crash, restart and prove there is no double counting (part 2 of 2). AI-tutor.

    uv run --project labs labs/kit/lab.py chaos 4.2 --kill-after 1.5    start the loader, kill it hard
    uv run --project labs labs/kit/lab.py run 4.2                       restart it: it recovers and finishes
    uv run --project labs labs/kit/lab.py run 4.2 redeliver             the producer re-sends 200 records; run again
    uv run --project labs labs/kit/lab.py run 4.2 status                counts, checksums, dead letters, lag

The loader is a process of its own. It reads deliveries-in (delivered events, with the producer's
redeliveries and one malformed record), sends what it cannot parse to the dead-letter topic,
and appends the rest to the table tables/deliveries in micro-batches. The kill can land anywhere:
after a data file is written and before its commit, after a commit and before the offsets are
saved, in the middle of a batch. After every restart the table must hold each delivered event
exactly once.
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

from common import checksum_rows, guard, read_jsonl, table, write_json
from eventlog import Log
from tablefmt import Table

TOPIC, DLQ, GROUP, APP = "deliveries-in", "deliveries-dlq", "table-loader", "deliveries-loader"
BATCH = 40
FIELDS = ("event_id", "order_id", "courier_id", "zone", "event_time")


def log_line(text: str) -> None:
    Path("out").mkdir(exist_ok=True)
    with open(Path("out") / "runs.log", "a", encoding="utf-8", newline="\n") as f:
        f.write(text + "\n")


def setup() -> Log:
    """Given: the first run fills deliveries-in (and plants one malformed record); later runs reuse it."""
    log = Log(Path("log"))
    if (Path("log") / "topics" / TOPIC).exists():
        return log
    log.create_topic(TOPIC, 3)
    log.create_topic(DLQ, 1)
    recs = [(a["event"]["order_id"], a["event"], a["arrival"]) for a in read_jsonl(Path("data") / "arrivals.jsonl")
            if a["event"]["type"] == "delivered"]
    bad = dict(recs[100][1])
    bad["event_id"] = "E-BROKEN"
    bad["event_time"] = "unknown"
    recs.insert(101, (bad["order_id"], bad, recs[100][2]))
    log.produce_many(TOPIC, recs)
    return log


def parse(value: dict) -> dict:
    """Given: the row for the table, or ValueError for a record the loader cannot use."""
    if not isinstance(value.get("event_time"), int):
        raise ValueError(f"event_time is not a whole number of seconds: {value.get('event_time')!r}")
    return {k: value[k] for k in FIELDS}


def load_batch(log: Log, t: Table, p: int, records: list[dict], seen: set[str]) -> None:
    """Handle one batch read from partition p.

    1. Records that parse() refuses go to the dead-letter topic DLQ (key: the record's key, value:
       {"error": the message, "record": the value, "partition": p, "offset": the offset}).
    2. Rows whose event_id is in seen (already in the table) or repeated within the batch are dropped.
    3. Append the remaining rows with t.append(rows, app_id=f"{APP}-{p}", txn_version=V): one writer
       id per partition, and V the offset after the batch's last record. The same batch read again
       after a crash has the same id and V, and the table skips it; a batch of another partition has
       another id, so it can never be mistaken for this one.
    4. Only then commit the partition's next offset for GROUP, and add the rows' event ids to seen.
    """
    # BEGIN SOLUTION
    rows = []
    for r in records:
        try:
            row = parse(r["value"])
        except ValueError as exc:
            log.produce(DLQ, r["key"], {"error": str(exc), "record": r["value"], "partition": p, "offset": r["offset"]})
            continue
        if row["event_id"] in seen or any(x["event_id"] == row["event_id"] for x in rows):
            continue
        rows.append(row)
    t.append(rows, app_id=f"{APP}-{p}", txn_version=records[-1]["offset"] + 1)
    log.commit(GROUP, TOPIC, p, records[-1]["offset"] + 1)
    seen.update(r["event_id"] for r in rows)
    # END SOLUTION


def run_loader() -> None:
    log = setup()
    t = Table(Path("tables") / "deliveries")
    seen = {r["event_id"] for r in t.read()}          # recover: what the table already holds
    log_line(f"start: table version {t.version()}, rows {len(seen)}, lag {sum(log.lag(GROUP, TOPIC).values())}")
    batches = 0
    while True:
        progressed = False
        for p in range(log.partitions(TOPIC)):
            pos = log.committed(GROUP, TOPIC, p) or 0
            records = log.read(TOPIC, p, pos, BATCH)
            if records:
                load_batch(log, t, p, records, seen)
                batches += 1
                progressed = True
                time.sleep(0.05)                     # the work a real loader would do per batch
        if not progressed:
            break
    log_line(f"done: {batches} batches, table version {t.version()}, rows {len(t.read())}")


def redeliver() -> None:
    """Given: the producer re-sends 200 records it had already sent (a retry after a timeout)."""
    log = setup()
    again = [(r["key"], r["value"], r["ts"]) for r in log.read(TOPIC, 0, 0, 200)]
    log.produce_many(TOPIC, again)
    log_line("redeliver: the producer re-sent 200 records")
    run_loader()


def status() -> dict:
    log = setup()
    t = Table(Path("tables") / "deliveries")
    rows = t.read()
    source = {}
    for r in log.read_all(TOPIC):
        try:
            row = parse(r["value"])
        except ValueError:
            continue
        source[row["event_id"]] = row
    result = {"table_rows": len(rows), "distinct_ids_in_table": len({r["event_id"] for r in rows}),
              "distinct_valid_events_in_topic": len(source), "table_checksum": checksum_rows(rows),
              "topic_checksum": checksum_rows(source.values()), "dead_letters": len(log.read_all(DLQ)),
              "lag": sum(log.lag(GROUP, TOPIC).values()), "table_version": t.version(),
              "data_files": len(list((Path("tables") / "deliveries" / "data").glob("*.jsonl"))),
              "live_files": len(t.files())}
    print(table([[k, v] for k, v in result.items()], ["measure", "value"]))
    write_json(Path("out") / "recovery.json", result)
    return result


def main() -> None:
    arg = sys.argv[1] if len(sys.argv) > 1 else "run"
    if arg == "redeliver":
        redeliver()
        status()
    elif arg == "status":
        status()
    else:
        run_loader()
        status()


if __name__ == "__main__":
    guard(main)
