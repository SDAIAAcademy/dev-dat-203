"""Lab 3.3 · Windows and watermarks on late events (AI-off) (part 3 of 3).

AI-off: no assistant, no generated code.

    uv run --project labs labs/kit/lab.py run 3.3                 crash at record 2600, then restore
    uv run --project labs labs/kit/lab.py run 3.3 --crash-at 900

Keyed state: for each courier, how many deliveries and which orders are still open (assigned,
not yet delivered), from the order events in arrival order, each event once. The operator takes a
checkpoint every 500 records. The run dies at a record you choose, restarts from the last
checkpoint, and must end with exactly the state of a run that never died.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from common import checksum_rows, guard, read_jsonl, remove, table, write_json

EVERY = 500
CHECKPOINT = Path("state") / "checkpoint.json"


class Crash(Exception):
    pass


def new_state() -> dict:
    return {"couriers": {}, "seen": []}


def update(state: dict, e: dict) -> None:
    """Apply one order event to the keyed state, once per event_id.

    courier_assigned: add the order to the courier's open orders; delivered: remove it and add 1 to
    the courier's deliveries. State per courier: {"delivered": int, "open": sorted list of order ids}.
    state["seen"] holds the event ids applied so far (kept as a list so the state is JSON).
    """
    # BEGIN SOLUTION
    seen = state.setdefault("_seen_set", set(state["seen"]))
    if e["event_id"] in seen or e["type"] not in ("courier_assigned", "delivered"):
        return
    seen.add(e["event_id"])
    state["seen"].append(e["event_id"])
    c = state["couriers"].setdefault(e["courier_id"], {"delivered": 0, "open": []})
    if e["type"] == "courier_assigned":
        if e["order_id"] not in c["open"]:
            c["open"] = sorted(c["open"] + [e["order_id"]])
    else:
        c["delivered"] += 1
        if e["order_id"] in c["open"]:
            c["open"].remove(e["order_id"])
    # END SOLUTION


def take_checkpoint(position: int, state: dict) -> None:
    """Save the next position to read AND the state, together, so that a crash leaves either the
    old checkpoint or the new one whole (write a new file, then rename it over the old one)."""
    # BEGIN SOLUTION
    CHECKPOINT.parent.mkdir(exist_ok=True)
    tmp = CHECKPOINT.with_name("checkpoint.json.part")
    body = {"position": position, "state": {k: v for k, v in state.items() if not k.startswith("_")}}
    tmp.write_text(json.dumps(body, sort_keys=True), encoding="utf-8")
    os.replace(tmp, CHECKPOINT)
    # END SOLUTION


def restore() -> tuple[int, dict]:
    """The position and the state of the last checkpoint, or (0, new_state()) when there is none."""
    # BEGIN SOLUTION
    if not CHECKPOINT.exists():
        return 0, new_state()
    body = json.loads(CHECKPOINT.read_text(encoding="utf-8"))
    return body["position"], body["state"]
    # END SOLUTION


def run(arrivals: list[dict], crash_at: int | None) -> dict:
    """Given: the operator loop. Reads from the restored position, checkpoints every EVERY records."""
    position, state = restore()
    for i in range(position, len(arrivals)):
        if crash_at is not None and i == crash_at:
            raise Crash(i)
        e = arrivals[i]["event"]
        if "courier_id" in e and "order_id" in e:
            update(state, e)
        if (i + 1) % EVERY == 0:
            take_checkpoint(i + 1, state)
    return state


def summary(state: dict) -> list[dict]:
    return [{"courier_id": c, "delivered": v["delivered"], "open": len(v["open"])}
            for c, v in sorted(state["couriers"].items())]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--crash-at", type=int, default=2600)
    args = ap.parse_args()
    arrivals = read_jsonl(Path("data") / "arrivals.jsonl")
    remove(Path("state"))
    clean = summary(run(arrivals, None))
    remove(Path("state"))
    try:
        run(arrivals, args.crash_at)
        raise SystemExit("the run did not crash: choose --crash-at below the number of records")
    except Crash:
        pos, _ = restore()
        print(f"crashed at record {args.crash_at}; restarting from the checkpoint at record {pos}")
    recovered = summary(run(arrivals, None))
    rows = [["couriers", len(clean), len(recovered)],
            ["deliveries", sum(r["delivered"] for r in clean), sum(r["delivered"] for r in recovered)],
            ["open orders", sum(r["open"] for r in clean), sum(r["open"] for r in recovered)],
            ["checksum", checksum_rows(clean), checksum_rows(recovered)]]
    print(table(rows, ["", "never crashed", "crashed and restored"]))
    top = sorted(clean, key=lambda r: -r["delivered"])[:3]
    print("busiest couriers:", ", ".join(f"{r['courier_id']} {r['delivered']}" for r in top))
    write_json(Path("out") / "keyed_state.json", {"crash_at": args.crash_at, "equal": clean == recovered,
                                                   "clean": checksum_rows(clean), "recovered": checksum_rows(recovered)})


if __name__ == "__main__":
    guard(main)
