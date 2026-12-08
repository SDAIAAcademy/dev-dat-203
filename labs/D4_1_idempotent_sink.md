---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
lab: "4.1"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/labs/D4_1_idempotent_sink.html"
---

# Lab 4.1 · Crash, restart and prove there is no double counting (part 1 of 2)

A processor that dies mid-batch counts deliveries per zone; make it write counts, counted ids and offsets in one transaction and show it never counts twice

Day 4 · Session 1: Delivery guarantees and idempotent sinks

### Goal

Deliveries per zone counted by a processor that dies half way through some batches: the given one counts more deliveries than there were; yours writes the counts, the event ids it counted and its offsets in one database transaction, and its totals equal the distinct delivered events exactly.

## What you need

- The topic `deliveries-in`, filled by the run with the delivered events as the producer sent them, repeats included
- A results database (SQLite) with three tables: `zone_counts`, `counted` and `offsets`
- AI policy: **tutor**
- Graded: the line *Crash, restart and prove there is no double counting* (Labs 4.1 and 4.2) counts 6% of the course; start each with your seed, `--seed N`

### Start the lab, run the given processor and read its totals 4 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py start 4.1 --seed N
uv run --project labs labs/kit/lab.py run 4.1
```

The given processor adds each record to its zone at once and commits the log offsets after the batch. Every seventh batch dies half way through.

### Write transactional_batch() 12 min

In one transaction: count a record only if its event id is not yet in `counted`, store the partition's next offset in `offsets`, and commit. A crash in the middle rolls everything back, as a dying process's open transaction is.

### Write transactional_position() 4 min

Where to resume a partition: the offset stored in the results database, not the log's committed offset.

### Compare totals per zone with the distinct events 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 4.1
```

Per zone: the distinct delivered events, the given processor's count and yours.

### Run the check 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py check 4.1
```

### ✱ Stretch

Drop the counted table and keep only the offsets in the transaction: still exact?

## Check yourself

1. Where does the given processor's surplus come from: the crashes, the producer's repeats, or both?
2. Why must the offsets live in the results database and not in the log's group offsets?
3. Which of your two protections handles the crashes, and which handles the producer's repeats?
