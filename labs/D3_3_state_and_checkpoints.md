---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
lab: "3.3"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/labs/D3_3_state_and_checkpoints.html"
---

# Lab 3.3 · Windows and watermarks on late events (AI-off) (part 3 of 3)

Keep per-courier state across the replay, checkpoint state with positions, crash, restore and prove the results equal an uninterrupted run

Day 3 · Session 3: Keyed state and checkpoints

### Goal

Keyed state per courier (deliveries made, orders still open), checkpointed together with the read position, a crash, a restore from the last checkpoint, and evidence that the final state equals a run that never died.

## What you need

- The order events of the replay in arrival order, late and repeated ones included
- AI policy: **off**. Graded with Labs 3.1 and 3.2: start with your seed

### Start the lab and read the state the job keeps 4 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py start 3.3 --seed N
```

Per courier: the number delivered and the sorted list of open orders. The state also keeps the event ids applied, so that a repeat changes nothing.

### Write update() 10 min

Apply one event, once per event id: an assignment opens the order for its courier; a delivery closes it and adds one.

### Write take_checkpoint() and restore() 10 min

The checkpoint holds the next position to read and the state, in one file that a crash leaves either old or new, never half written: write a new file, then rename it over the old one.

### Crash, restore and compare checksums 6 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 3.3
uv run --project labs labs/kit/lab.py run 3.3 --crash-at 900
```

The run dies at the record you choose, restarts from the last checkpoint, and compares its final state with an uninterrupted run.

### Run the check 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py check 3.3
```

### ✱ Stretch

Checkpoint the state without the position: show the double count it causes.

## Check yourself

1. Between the checkpoint at 2,500 and the crash at 2,600, what happens to the hundred records the job had applied?
2. Which part of the state grows without limit, and how would a real job bound it?
3. Why rename a new file instead of writing the checkpoint in place?
