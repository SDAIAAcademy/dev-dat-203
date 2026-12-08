"""Lab 1.1 · Addition: one stream as a queue and as a log. AI-tutor: an assistant may explain; it does not write the code.

    uv run --project labs labs/kit/lab.py run 1.1

Part 1 shows two consumers of one stream, once through a queue and once through a log.
Part 2 runs one consumer with injected crashes, committing before or after its work.
Part 3 is your choice table, in choices.json.
"""
from __future__ import annotations

from collections import Counter
from pathlib import Path

from common import read_json, read_jsonl, table, write_json, guard

OUT = Path("out")


class Crash(Exception):
    """The consumer process died here."""


# ---------------------------------------------------------------- part 1 (given): queue and log
def through_a_queue(events: list[dict], consumers: list[str]) -> Counter:
    """A queue hands each message to ONE waiting consumer and forgets it once acknowledged."""
    seen = Counter()
    for i, e in enumerate(events):
        seen[consumers[i % len(consumers)]] += 1
    return seen


def through_a_log(events: list[dict], groups: list[str]) -> Counter:
    """A log keeps every record; each group reads all of them from its own position."""
    seen = Counter()
    position = {g: 0 for g in groups}
    for g in groups:
        while position[g] < len(events):
            seen[g] += 1
            position[g] += 1
    return seen


# ---------------------------------------------------------------- part 2: commit before or after?
def consume(records: list[tuple[int, dict]], handle, commit, mode: str) -> None:
    """Handle each (offset, event) of records and commit the next offset to read.

    mode "at_most_once": commit first, then handle. mode "at_least_once": handle first, then commit.
    """
    # BEGIN SOLUTION
    for offset, event in records:
        if mode == "at_most_once":
            commit(offset + 1)
            handle(event)
        else:
            handle(event)
            commit(offset + 1)
    # END SOLUTION


def run_with_crashes(events: list[dict], mode: str, crash_every: int = 50) -> dict:
    """The kit's harness: a consumer that dies between its two steps on every crash_every-th event."""
    handled: Counter = Counter()
    committed = 0
    crashes = 0
    doomed = set(range(crash_every - 1, len(events), crash_every))
    calls: Counter = Counter()

    def maybe_crash(offset: int) -> None:
        nonlocal crashes
        calls[offset] += 1
        if offset in doomed and calls[offset] == 1:
            doomed.discard(offset)
            crashes += 1
            raise Crash(offset)

    def handle(event: dict) -> None:
        handled[event["event_id"]] += 1
        maybe_crash(offset_of[event["event_id"]])

    def commit(next_offset: int) -> None:
        nonlocal committed
        committed = next_offset
        maybe_crash(next_offset - 1)

    offset_of = {e["event_id"]: i for i, e in enumerate(events)}
    while committed < len(events):
        batch = list(enumerate(events))[committed:committed + 100]
        try:
            consume(batch, handle, commit, mode)
        except Crash:
            continue  # the process restarts and reads from the last committed offset
    lost = sum(1 for e in events if handled[e["event_id"]] == 0)
    dup = sum(1 for e in events if handled[e["event_id"]] > 1)
    return {"mode": mode, "events": len(events), "crashes": crashes, "lost": lost, "handled_twice": dup}


def main() -> None:
    events = read_jsonl(Path("data") / "events.jsonl")
    q = through_a_queue(events, ["dispatch", "billing"])
    lg = through_a_log(events, ["dispatch", "billing"])
    print(f"Part 1: {len(events)} events, two consumers")
    print(table([["queue", q["dispatch"], q["billing"]], ["log", lg["dispatch"], lg["billing"]]],
                ["shape", "dispatch saw", "billing saw"]))
    rows = [run_with_crashes(events, m) for m in ("at_most_once", "at_least_once")]
    print("\nPart 2: one consumer, a crash between its two steps every 50 events")
    print(table([[r["mode"], r["crashes"], r["lost"], r["handled_twice"]] for r in rows],
                ["mode", "crashes", "lost", "handled twice"]))
    write_json(OUT / "guarantees.json", rows)
    choices = read_json(Path("choices.json"), [])
    filled = sum(1 for c in choices if c.get("shape") and c.get("guarantee") and c.get("why"))
    print(f"\nPart 3: choices.json has {filled} of 5 needs filled")


if __name__ == "__main__":
    guard(main)
