"""Lab 1.2 · Producers, partitions and consumer groups (part 1 of 3). AI-tutor.

    uv run --project labs labs/kit/lab.py run 1.2

You publish the replay's order and courier events to two topics of the course log, choose the key
of each record, and compare your keying with two others: by zone, and no key at all.
"""
from __future__ import annotations

import random
from collections import Counter, defaultdict
from pathlib import Path

from common import read_jsonl, remove, table, write_json, guard
from eventlog import Log

COURIER_TYPES = {"shift_started", "zone_changed", "shift_ended"}


def key_for(event: dict) -> str | None:
    """The key of an event: the entity whose events must stay in order."""
    # BEGIN SOLUTION
    if event["type"] in COURIER_TYPES:
        return event["courier_id"]
    return event["order_id"]
    # END SOLUTION


def produce_all(log: Log, events: list[dict]) -> None:
    """Create the topics and publish every event, keyed with key_for, with ts = its event time.

    orders: 6 partitions, retention none; couriers: 3 partitions, retention 1800 seconds.
    """
    # BEGIN SOLUTION
    log.create_topic("orders", 6)
    log.create_topic("couriers", 3, retention_s=1800)
    order_recs, courier_recs = [], []
    for e in events:
        rec = (key_for(e), e, e["event_time"])
        (courier_recs if e["type"] in COURIER_TYPES else order_recs).append(rec)
    log.produce_many("orders", order_recs)
    log.produce_many("couriers", courier_recs)
    # END SOLUTION


# ---------------------------------------------------------------- given: compare three keyings
def parallel_read(by_partition: dict[int, list[dict]], seed: int = 1) -> list[dict]:
    """Consumers read partitions at different speeds: order holds inside a partition, not across."""
    rng = random.Random(seed)
    pos = {p: 0 for p in by_partition}
    out = []
    while any(pos[p] < len(v) for p, v in by_partition.items()):
        p = rng.choice([p for p, v in by_partition.items() if pos[p] < len(v)])
        take = rng.randint(1, 30)
        out.extend(by_partition[p][pos[p]:pos[p] + take])
        pos[p] += take
    return out


def keying_report(order_events: list[dict], keyer, n: int = 6) -> dict:
    by_partition: dict[int, list[dict]] = defaultdict(list)
    rr = 0
    for e in order_events:
        k = keyer(e)
        if k is None:
            p, rr = rr % n, rr + 1
        else:
            p = Log.partition_for(k, n)
        by_partition[p].append(e)
    produced = defaultdict(list)
    for e in order_events:
        produced[e["order_id"]].append(e["event_id"])
    consumed = defaultdict(list)
    for e in parallel_read(by_partition):
        consumed[e["order_id"]].append(e["event_id"])
    out_of_order = sum(1 for o in produced if consumed[o] != produced[o])
    sizes = [len(by_partition[p]) for p in range(n)]
    return {"max_share": round(max(sizes) / sum(sizes), 3), "smallest": min(sizes), "largest": max(sizes),
            "orders_seen_out_of_order": out_of_order, "orders": len(produced)}


def main() -> None:
    events = read_jsonl(Path("data") / "events.jsonl")
    remove(Path("log"))
    log = Log(Path("log"))
    produce_all(log, events)
    for t in ("orders", "couriers"):
        ends = [log.end_offset(t, p) for p in range(log.partitions(t))]
        print(f"topic {t}: records per partition {ends}")
    orders = [e for e in events if e["type"] not in COURIER_TYPES]
    reports = {
        "yours (key_for)": keying_report(orders, key_for),
        "by zone": keying_report(orders, lambda e: e["zone"]),
        "no key": keying_report(orders, lambda e: None),
    }
    print("\nThe orders topic read by parallel consumers, three keyings:")
    print(table([[k, r["max_share"], r["smallest"], r["largest"], r["orders_seen_out_of_order"]]
                 for k, r in reports.items()],
                ["keying", "max share", "smallest", "largest", "orders out of order"]))
    removed = log.apply_retention("couriers", now=3600)
    starts = [log.start_offset("couriers", p) for p in range(3)]
    print(f"\nretention on couriers (1800 s, now = 3600 s): {removed} records removed, log start offsets {starts}")
    write_json(Path("out") / "partitions.json", {"reports": reports, "retention_removed": removed,
                                                  "courier_start_offsets": starts})


if __name__ == "__main__":
    guard(main)
