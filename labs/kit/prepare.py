"""The starting data of each lab, generated from the lab's seed into its folder."""
from __future__ import annotations

from pathlib import Path

import casegen
from common import write_json, write_jsonl
from eventlog import Log


def _events(folder: Path, seed: int, n: int | None = None) -> list[dict]:
    """The replay's events in arrival order, each once (duplicates removed), as data/events.jsonl."""
    seen, out = set(), []
    for a in casegen.arrivals(seed):
        e = a["event"]
        if e["event_id"] not in seen:
            seen.add(e["event_id"])
            out.append(e)
    if n:
        out = out[:n]
    write_jsonl(folder / "data" / "events.jsonl", out)
    return out


def _arrivals(folder: Path, seed: int) -> list[dict]:
    """The replay as received: {"arrival", "event"} in arrival order, duplicates included."""
    arr = casegen.arrivals(seed)
    write_jsonl(folder / "data" / "arrivals.jsonl", arr)
    return arr


def _workload(folder: Path, seed: int) -> dict:
    w = casegen.payments_workload(seed)
    write_json(folder / "data" / "workload.json", w)
    return w


def p1_1(folder: Path, seed: int) -> None:
    _events(folder, seed, n=600)


def p1_2(folder: Path, seed: int) -> None:
    _events(folder, seed)


def p1_3(folder: Path, seed: int) -> None:
    events = _events(folder, seed)
    log = Log(folder / "log")
    log.create_topic("orders", 6)
    log.produce_many("orders", [(e["order_id"], e, e["event_time"]) for e in events if "order_id" in e])


def p1_4(folder: Path, seed: int) -> None:
    _events(folder, seed)


def p2(folder: Path, seed: int) -> None:
    _workload(folder, seed)


def p2_4(folder: Path, seed: int) -> None:
    events = [e for e in _events(folder, seed) if e["type"] == "order_created"]
    write_jsonl(folder / "data" / "new_orders.jsonl", events[:300])


def p_arrivals(folder: Path, seed: int) -> None:
    _arrivals(folder, seed)


def p3_4(folder: Path, seed: int) -> None:
    arr = _arrivals(folder, seed)
    write_jsonl(folder / "data" / "payment_changes.jsonl", casegen.payment_status_changes(seed, arr))


def p_capstone(folder: Path, seed: int) -> None:
    events = casegen.locker_events(seed)
    write_jsonl(folder / "data" / "locker_arrivals.jsonl", casegen.arrivals(seed, events))


PREPARE = {
    "1.1": p1_1, "1.2": p1_2, "1.3": p1_3, "1.4": p1_4,
    "2.1": p2, "2.2": p2, "2.3": p2, "2.4": p2_4,
    "3.1": p_arrivals, "3.2": p_arrivals, "3.3": p_arrivals, "3.4": p3_4,
    "4.1": p_arrivals, "4.2": p_arrivals, "4.3": p_arrivals, "4.4": p_arrivals,
    "capstone": p_capstone,
}
