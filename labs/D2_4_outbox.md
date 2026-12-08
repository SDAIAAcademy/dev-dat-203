---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
lab: "2.4"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/labs/D2_4_outbox.html"
---

# Lab 2.4 · Addition: an outbox for order events

Place orders with a dual write and with an outbox, crash between the steps, and count lost and repeated events

Day 2 · Session 4: The outbox pattern

### Goal

The order service's events published two ways: a dual write that commits and then publishes, and an outbox written in the same transaction as the order and published by a relay. With crashes between the steps, the dual write loses events; the outbox loses none and repeats a few.

## What you need

- An order database (SQLite) and the course log
- The outbox columns of Debezium's outbox event router: id, aggregatetype, aggregateid, type, payload
- AI policy: **tutor**. An addition: not graded

### Start the lab and run the given dual write with crashes 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py start 2.4
uv run --project labs labs/kit/lab.py run 2.4
```

The run places 300 orders with a dual write that dies now and then after the commit and before the publish, then stops at your part.

### Write place_order_with_outbox() 10 min

The order row and its outbox row in one transaction: both are saved, or neither.

### Write relay_once() 10 min

Publish the outbox rows, oldest first, to `outbox.event.order`, then delete each one. The relay can die after publishing and before deleting: the docstring says where.

### Compare the two runs 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 2.4
```

For each way: orders saved, events published, events missing, events published twice.

### Run the check 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py check 2.4
```

### ✱ Stretch

Make the consumer skip outbox ids it has seen, and show the repeats vanish.

## Check yourself

1. Why can no ordering of "commit" and "publish" in the dual write avoid both losses and ghosts?
2. Where do the outbox's repeats come from, and what id lets a consumer drop them?
3. With log-based capture of the outbox table, what replaces your relay?
