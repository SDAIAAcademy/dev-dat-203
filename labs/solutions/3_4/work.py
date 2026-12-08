"""Lab 3.4 · Addition: enrich deliveries with the payment status. AI-tutor.

    uv run --project labs labs/kit/lab.py run 3.4

The payments table reaches the stream as a changelog (data/payment_changes.jsonl: each status
change of each order's payment, with its event time). The operations team asks: how many orders
were handed over while their payment was not yet authorised? You join each delivered event to the
payment status two ways: the status as of the delivery's event time, and the latest status the
table holds when the join runs at the end of the replay.
"""
from __future__ import annotations

import bisect
from collections import Counter, defaultdict
from pathlib import Path

from common import guard, read_jsonl, table, write_json


def build_history(changes: list[dict]) -> dict[str, list[tuple[int, str]]]:
    """Given: the changelog as a versioned table: order id -> [(event_time, status)], in time order."""
    hist = defaultdict(list)
    for c in sorted(changes, key=lambda c: (c["event_time"], c["change_id"])):
        hist[c["order_id"]].append((c["event_time"], c["status"]))
    return hist


def status_as_of(hist: dict, order_id: str, t: int) -> str:
    """The order's payment status at event time t: the last change at or before t ("none" if there is none)."""
    # BEGIN SOLUTION
    versions = hist.get(order_id, [])
    i = bisect.bisect_right([v[0] for v in versions], t)
    return versions[i - 1][1] if i else "none"
    # END SOLUTION


def status_latest(hist: dict, order_id: str) -> str:
    """The order's latest payment status ("none" if there is none)."""
    # BEGIN SOLUTION
    versions = hist.get(order_id, [])
    return versions[-1][1] if versions else "none"
    # END SOLUTION


def main() -> None:
    arrivals = read_jsonl(Path("data") / "arrivals.jsonl")
    hist = build_history(read_jsonl(Path("data") / "payment_changes.jsonl"))
    seen, as_of, latest, disagree = set(), Counter(), Counter(), 0
    examples = []
    for a in arrivals:
        e = a["event"]
        if e["type"] != "delivered" or e["event_id"] in seen:
            continue
        seen.add(e["event_id"])
        s1, s2 = status_as_of(hist, e["order_id"], e["event_time"]), status_latest(hist, e["order_id"])
        as_of[s1] += 1
        latest[s2] += 1
        if s1 != s2:
            disagree += 1
            if len(examples) < 3:
                examples.append(f"{e['order_id']} delivered at {e['event_time']} s: as of then {s1}, latest {s2}")
    statuses = sorted(set(as_of) | set(latest))
    print(table([[s, as_of[s], latest[s]] for s in statuses], ["payment status", "as of delivery", "latest"]))
    not_authorised = sum(v for s, v in as_of.items() if s not in ("authorised", "captured"))
    print(f"\ndelivered while the payment was not authorised (as of delivery): {not_authorised}")
    print(f"deliveries whose two answers disagree: {disagree} of {len(seen)}")
    for x in examples:
        print("  " + x)
    write_json(Path("out") / "join.json", {"as_of": dict(as_of), "latest": dict(latest), "disagree": disagree,
                                           "deliveries": len(seen), "not_authorised_as_of": not_authorised})


if __name__ == "__main__":
    guard(main)
