---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
lab: "3.4"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/labs/D3_4_stream_table_join.html"
---

# Lab 3.4 · Addition: enrich deliveries with the payment status

Enrich each delivery with the payment status as of its event time and with the latest status, and count where the two disagree

Day 3 · Session 4: Joining streams with tables

### Goal

Each delivery joined with its order's payment status two ways, as of the delivery's event time and as the table stands at the end of the replay, and the count of deliveries on which the two joins disagree, with those handed over while the payment was not authorised.

## What you need

- The payments table as a changelog: `data/payment_changes.jsonl`, each status change of each order's payment with its event time
- AI policy: **tutor**. An addition: not graded

### Start the lab and read the payment changes 4 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py start 3.4
```

`build_history()` (given) turns the changelog into a versioned table: for each order, its statuses in time order.

### Write status_as_of() 12 min

The status at a given event time: the last change at or before it. The list is sorted, so a binary search finds it.

### Write status_latest() 6 min

The latest status the table holds, as a lookup at the moment the join runs would find it.

### Compare the two enrichments 8 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 3.4
```

Statuses at delivery time against the latest statuses, and the deliveries on which they disagree.

### Run the check 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py check 3.4
```

### ✱ Stretch

List the deliveries made while their payment had failed, and say who should hear of them.

## Check yourself

1. Which question does each join answer, and which one did the operations team ask?
2. Why would running the latest-status join again tomorrow give a different answer for the same deliveries?
3. What must a streaming job keep to answer the as-of question for an event that arrives late?
