---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
lab: "2.1"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/labs/D2_1_poll_or_log.html"
---

# Lab 2.1 · Capture changes from a payments database (part 1 of 3)

Run the payments service under load, capture it by polling and from its change journal, and count what polling never saw

Day 2 · Session 1: Log-based versus query-based capture

### Goal

The payments database captured twice while its service runs: once by polling on `updated_at`, once from its change journal. Evidence: the log-based replica equals the table row for row; the poller never saw a delete, kept rows the table no longer has, and missed states that lasted less than its interval.

## What you need

- The kit's payments database (SQLite), whose change journal is kept by the database itself: you do not change the service's code
- AI policy: **tutor**
- Graded: the line *Capture changes from a payments database* (Labs 2.1 to 2.3) counts 6% of the course; start each with your seed, `--seed N`

### Start the lab and run the payments workload 4 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py start 2.1 --seed N
uv run --project labs labs/kit/lab.py run 2.1
```

The service authorises, captures, fails and refunds payments, and deletes failed attempts soon after. Both captures wake every six transactions.

### Write poll() 8 min

Query-based capture: the rows whose `updated_at` is greater than the last value seen, and the new last value. It is the query most teams write first.

### Write read_log() 10 min

Log-based capture: every journal entry after the last position read, page by page with `db.read_changes()` until none is left, and the last position. Each entry has an operation, a before and an after image, a position (`lsn`) and a transaction id.

### Compare both captures with the truth 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 2.1
```

The table compares authorised states seen, deletes seen, and rows still in each replica that the table no longer has.

### Run the check 3 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py check 2.1
```

### ✱ Stretch

Poll twice as often: which misses remain, and why?

## Check yourself

1. Why can no poll interval, however short, see a delete?
2. Which authorised states did the poller miss, and what happened to those rows before it woke?
3. The journal grows while no one reads it. What does that cost the database, and who decides how long it may grow?
