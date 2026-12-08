---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
lab: "1.4"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/labs/D1_4_schemas.html"
---

# Lab 1.4 · Producers, partitions and consumer groups (part 3 of 3)

Register the courier event schema, evolve it with compatible changes, see the registry refuse a breaking proposal, and read old and new records with both readers

Day 1 · Session 4: Event schemas and compatibility

### Goal

The courier event schema registered, evolved twice under the BACKWARD rule, a breaking proposal refused with the registry's reason, and every record, written with version 1 or 2, read by an old consumer and a new one.

## What you need

- The kit's registry, which checks compatibility by resolving schemas with Avro (fastavro) on sample records
- In the lab's `schemas/`: version 1 and the fleet team's proposal
- AI policy: **tutor**. Graded with Labs 1.2 and 1.3: start with your seed

### Start the lab; register v1 and read the proposal 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py start 1.4 --seed N
uv run --project labs labs/kit/lab.py run 1.4
```

The run registers v1 and stops at `evolve()`. Open `schemas/courier_event.proposal.avsc`: what does it change, and which of its changes would break a reader?

### Write evolve(): v2 and v3 14 min

Write `schemas/courier_event.v2.avsc`, which adds the vehicle, and `v3`, the proposal made compatible: what the fleet team wants, without breaking a consumer still on an older version. Then `evolve()` registers v2, tries the proposal as it is, and registers v3.

### Try the proposal; read the refusal 6 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 1.4
```

The registry raises `Incompatible` with Avro's reason. Write the reason in your own words: which reader, which writer, which field.

### Read old and new records with both readers 5 min

The run publishes half the courier events with v1 and half with v2, then reads them all with a consumer on v1 and one on v3. Both must read every record; look at what the v3 reader shows for a field the writer did not have.

### Run the check 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py check 1.4
```

### ✱ Stretch

Set the subject to FULL and try your v3 again: what does it need?

## Check yourself

1. Under BACKWARD, who is upgraded first, producers or consumers, and why?
2. Why is a rename never compatible in either direction, and how did your v3 get the new name in anyway?
3. What does the record carry so that a reader knows which schema wrote it?
