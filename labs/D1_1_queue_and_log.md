---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
lab: "1.1"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/labs/D1_1_queue_and_log.html"
---

# Lab 1.1 · Addition: one stream as a queue and as a log

Send the same order events through a queue and a log, crash a consumer between its two steps, and fill the choice table for five integration needs

Day 1 · Session 1: Logs, queues and delivery guarantees

### Goal

The same order events sent through a queue and through a log, with two readers each; a consumer that crashes between its two steps, run in both orders; and a choice table for five integration needs of the delivery company, each with a stream shape, a guarantee and the reason.

## What you need

- The course folder, with uv installed (the setup check of Session 1)
- An editor and a terminal open in the course folder
- AI policy: **tutor**. An assistant may explain an idea; it does not write your code or your choices

### Start the lab and run the given queue and log 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py start 1.1
uv run --project labs labs/kit/lab.py run 1.1
```

The lab's folder is `dd203-labs/1.1` beside the course folder. The run stops at Part 2 with `not written yet: consume() in work.py`; Part 1 has already printed how many events each reader saw through each shape.

### Write consume() in both commit orders 10 min

Open `dd203-labs/1.1/work.py`. A consumer has two steps for each record: handle it, and commit the next offset. `consume()` takes the mode: `at_most_once` commits first, `at_least_once` handles first. Nothing else changes between the two.

### Crash every 50 events; count what is lost and what is repeated 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 1.1
```

The harness kills the consumer between its two steps on every 50th event and restarts it from the last committed offset. Read the Part 2 table: which mode loses events, which handles some twice, and why the counts are what they are.

### Fill choices.json for the five needs 7 min

For each need N1 to N5: `shape` is `log` or `queue`; `guarantee` is `at-most-once`, `at-least-once` or `exactly-once-effect`; `why` is one sentence naming what the choice costs.

### Run the check 3 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py check 1.1
```

The check looks for the evidence of both modes and five complete rows. It does not mark your choices: the trainer compares them with the reference in the debrief.

### ✱ Stretch

Add a sixth need from the case and argue its row with a neighbour.

## Check yourself

1. Through the queue, why did the two readers together see each event once, and through the log each reader see all of them?
2. In which mode does a crash lose an event, and where exactly in `consume()` does it happen?
3. Which need could tolerate losing an event, and what would it cost to guarantee none is lost?
