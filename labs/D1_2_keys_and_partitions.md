---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
lab: "1.2"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/labs/D1_2_keys_and_partitions.html"
---

# Lab 1.2 · Producers, partitions and consumer groups (part 1 of 3)

Produce the order and courier events with a key of your choice, compare three keyings for order and balance, and apply retention

Day 1 · Session 2: Partitions, keys and offsets

### Goal

The replay's order and courier events published to two topics with keys you chose, evidence that no order's events are read out of order by parallel consumers, a comparison with keying by zone and with no key, and the courier topic's retention applied.

## What you need

- The course log in the kit: topics, partitions, offsets and retention, as files in the lab's folder
- AI policy: **tutor**
- Graded: the line *Producers, partitions and consumer groups* (Labs 1.2 to 1.4) counts 6% of the course. Start each of its labs with the seed your trainer gives you, `--seed N`, and show the check's PASS

### Start the lab and read the producer and the topic settings 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py start 1.2 --seed N
uv run --project labs labs/kit/lab.py run 1.2
```

In `work.py`, the docstring of `produce_all()` gives the two topics: `orders` with 6 partitions and no retention, `couriers` with 3 partitions and a retention of 1,800 seconds.

### Write key_for() and produce_all() 12 min

The key names the entity whose events must stay in order. Order events go to `orders`, courier shift events to `couriers`, each with `ts` set to its event time, so that retention can work on it.

### Compare keying by order, by zone and with no key 8 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 1.2
```

The given report reads the partitions at different speeds, as parallel consumers would. For each keying: records per partition, the largest share, and how many orders were seen out of order.

### Apply retention at the end of the hour; read what is left 5 min

The run applies retention to `couriers` as if the clock stood at the end of the replay. Read how many records it removed, from which offsets the partitions now start, and what a consumer starting now could no longer read.

### Run the check 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py check 1.2
```

### ✱ Stretch

Find the busiest key and its partition: would more partitions help it?

## Check yourself

1. Why does keying by zone keep order for each order and still hurt the pipeline?
2. What does a partition's start offset tell a consumer that joins after retention ran?
3. If the topic grew from 6 to 12 partitions tomorrow, which orders would be at risk, and when?
