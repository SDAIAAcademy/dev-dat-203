---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
lab: "2.2"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/labs/D2_2_snapshot_and_replay.html"
---

# Lab 2.2 · Capture changes from a payments database (part 2 of 3)

Snapshot the payments table while it changes, stream from the position read before the snapshot, and replay into a replica whose checksum matches the source

Day 2 · Session 2: Snapshots, deletes and schema changes

### Goal

A connector that starts with a snapshot while the service keeps writing, then streams every change from the right position, with deletes followed by tombstones and the column added half way through. Evidence: the table rebuilt from the topic alone has the same checksum as the source.

## What you need

- The payments database after its old journal was recycled: a new connector cannot start from the beginning
- AI policy: **tutor**. Graded with Labs 2.1 and 2.3: start with your seed

### Start the lab and read the change event format 4 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py start 2.2 --seed N
```

In `work.py`, `emit()` (given) publishes one journal entry as a change event: `op` is r, c, u or d; then `before`, `after` and the source position. After a delete it publishes a tombstone, and a schema change goes to its own topic.

### Write snapshot_then_stream() 13 min

Read the snapshot page by page as `r` events while the service keeps going (`service.tick()` after each page), then stream from the right position until the service is done. Which position is right is the point of the lab: decide it before you write the first line.

### Write replay() with deletes and the new column 10 min

Rebuild the table from the topic alone, from offset 0: upsert the after image of r, c and u, delete on d, skip tombstones, and add a column the first time an after image carries it.

### Compare the checksums 3 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 2.2
```

The run prints the operations published, the position the stream started after, and the checksums of the source table and the replica.

### Run the check 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py check 2.2
```

### ✱ Stretch

Read the position after the snapshot instead of before: which changes go missing?

## Check yourself

1. A row changed while its page was being read: which events of the topic carry that change, and why does the replay end right anyway?
2. What does a consumer of a compacted topic lose if the tombstone is never published?
3. Why did the replay need nothing but the topic?
