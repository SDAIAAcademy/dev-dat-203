---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
lab: "1.3"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/labs/D1_3_consumer_groups.html"
---

# Lab 1.3 · Producers, partitions and consumer groups (part 2 of 3)

Three consumer processes share the orders topic; one dies with records it has not committed; the other two take over and per-key order holds

Day 1 · Session 3: Consumer groups

### Goal

Three consumer processes of one group sharing the orders topic; one dies with records it handled and never committed; the two survivors take over all six partitions. Evidence: every record handled at least once, the dead member's records handled again, each order's events in order, and the group's lag at zero.

## What you need

- The topic `orders`, filled by the kit when the lab starts (6 partitions, keyed by order)
- AI policy: **tutor**
- Graded with Labs 1.2 and 1.4: start with your seed, `--seed N`

### Start the lab and read the group and offset calls 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py start 1.3 --seed N
```

In `work.py`: `Log.assign()` shares the partitions among the members; `log.committed()` and `log.commit()` read and write the group's offsets. The driver at the bottom starts each member as a process of its own.

### Write consume_member() 13 min

Read each assigned partition from the group's committed offset; write one line per record handled; commit every `COMMIT_EVERY` records and at the end of a partition. The docstring says how a member stops early (phase 1) and how it dies with uncommitted records.

### Run three members, then two after one dies 7 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 1.3
```

Phase 1 runs m1, m2 and m3 in parallel; m3 dies. Phase 2 gives all six partitions to m1 and m2, and they read to the end. Each phase writes its own file per member in `out/`.

### Read the per-key order evidence and the lag 5 min

The summary counts the records, the records handled, those handled twice and the keys seen out of order, and prints the lag per partition. Find the records handled twice in m3's file and in a survivor's.

### Run the check 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py check 1.3
```

### ✱ Stretch

Make the member commit before it processes: what does the evidence show now?

## Check yourself

1. Which partitions moved to which survivor in phase 2, and from which offset did each start?
2. Why are the repeats exactly the records m3 handled after its last commit?
3. What would a fourth member do while the group has six partitions? And a seventh?
