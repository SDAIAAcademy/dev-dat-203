"""Lab 1.3 · Producers, partitions and consumer groups (part 2 of 3). AI-tutor.

    uv run --project labs labs/kit/lab.py run 1.3

The kit has filled the topic `orders` (6 partitions, keyed by order id). Three consumer processes
of the group `dispatch-view` share it. In phase 1 each reads about half of its partitions; member
m3 then dies after handling a few records it had not committed. In phase 2 the two survivors are
given all six partitions and read to the end. You write the member's loop.
"""
from __future__ import annotations

import json
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

from common import read_jsonl, remove, table, write_json, guard
from eventlog import Log

TOPIC, GROUP = "orders", "dispatch-view"
COMMIT_EVERY = 20


def handled_line(member: str, p: int, rec: dict) -> str:
    return json.dumps({"member": member, "partition": p, "offset": rec["offset"], "key": rec["key"],
                       "event_id": rec["value"]["event_id"]}) + "\n"


def consume_member(log: Log, member: str, members: list[str], stop_at: dict[int, int] | None,
                   out: Path, die_after_uncommitted: int = 0) -> None:
    """One member of the group: read its assigned partitions from the group's committed offsets.

    For each record, write handled_line(member, p, rec) to the file out ("handling" the record),
    and commit the next offset every COMMIT_EVERY records and at the end of each partition.
    stop_at[p], when given, is the offset at which to stop reading partition p (phase 1).
    die_after_uncommitted > 0: after the last commit, handle that many more records of the last
    assigned partition and return WITHOUT committing them (the process dies there).
    """
    assignment = Log.assign(members, log.partitions(TOPIC))[member]
    with open(out, "a", encoding="utf-8", newline="\n") as f:
        # BEGIN SOLUTION
        for p in assignment:
            pos = log.committed(GROUP, TOPIC, p)
            pos = log.start_offset(TOPIC, p) if pos is None else pos
            end = stop_at[p] if stop_at else log.end_offset(TOPIC, p)
            since_commit = 0
            while pos < end:
                for rec in log.read(TOPIC, p, pos, max_records=min(50, end - pos)):
                    f.write(handled_line(member, p, rec))
                    pos = rec["offset"] + 1
                    since_commit += 1
                    if since_commit == COMMIT_EVERY:
                        log.commit(GROUP, TOPIC, p, pos)
                        since_commit = 0
            log.commit(GROUP, TOPIC, p, pos)
        if die_after_uncommitted and assignment:
            p = assignment[-1]
            pos = log.committed(GROUP, TOPIC, p)
            for rec in log.read(TOPIC, p, pos, max_records=die_after_uncommitted):
                f.write(handled_line(member, p, rec))
        # END SOLUTION


# ---------------------------------------------------------------- given: the driver
def member_main(member: str, phase: str) -> None:
    log = Log(Path("log"))
    out = Path("out") / f"{member}-phase{phase}.jsonl"
    if phase == "1":
        stop_at = {p: log.end_offset(TOPIC, p) // 2 for p in range(log.partitions(TOPIC))}
        consume_member(log, member, ["m1", "m2", "m3"], stop_at, out,
                       die_after_uncommitted=7 if member == "m3" else 0)
    else:
        consume_member(log, member, ["m1", "m2"], None, out)


def launch(members: list[str], phase: str) -> None:
    procs = [subprocess.Popen([sys.executable, "work.py", "member", m, phase]) for m in members]
    codes = [p.wait() for p in procs]
    if any(codes):
        raise SystemExit(f"a member failed in phase {phase}: exit codes {codes}")


def main() -> None:
    log = Log(Path("log"))
    remove(Path("out"))
    Path("out").mkdir()
    remove(Path("log") / "groups" / GROUP)
    print("phase 1: members m1, m2, m3, assignment", Log.assign(["m1", "m2", "m3"], log.partitions(TOPIC)))
    launch(["m1", "m2", "m3"], "1")
    print("lag after phase 1:", log.lag(GROUP, TOPIC))
    print("phase 2: m3 is gone; members m1, m2, assignment", Log.assign(["m1", "m2"], log.partitions(TOPIC)))
    launch(["m1", "m2"], "2")
    lag = log.lag(GROUP, TOPIC)
    print("lag after phase 2:", lag)
    handled = []
    for name in ("m1-phase1", "m2-phase1", "m3-phase1", "m1-phase2", "m2-phase2"):
        handled.extend(read_jsonl(Path("out") / f"{name}.jsonl"))
    # the files are read in phase order, so each key's records appear in the order they were handled
    per_key = defaultdict(list)
    times = defaultdict(int)
    for h in handled:
        per_key[h["key"]].append(h["offset"])
        times[(h["partition"], h["offset"])] += 1
    out_of_order = 0
    for offs in per_key.values():
        first_seen = list(dict.fromkeys(offs))
        if first_seen != sorted(first_seen):
            out_of_order += 1
    total = sum(log.end_offset(TOPIC, p) for p in range(log.partitions(TOPIC)))
    summary = {"records": total, "handled": len(handled), "distinct_handled": len(times),
               "handled_twice": sum(1 for v in times.values() if v > 1), "keys": len(per_key),
               "keys_out_of_order": out_of_order, "final_lag": sum(lag.values())}
    print(table([[k, v] for k, v in summary.items()], ["measure", "value"]))
    write_json(Path("out") / "summary.json", summary)


if __name__ == "__main__":
    if len(sys.argv) > 3 and sys.argv[1] == "member":
        guard(member_main, sys.argv[2], sys.argv[3])
    else:
        guard(main)
