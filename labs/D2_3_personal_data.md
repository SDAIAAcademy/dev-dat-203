---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
lab: "2.3"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/labs/D2_3_personal_data.html"
---

# Lab 2.3 · Capture changes from a payments database (part 3 of 3)

Mask payer contacts and drop card tokens at capture, carry the erasure request downstream, and set compaction and retention so the old values leave the log

Day 2 · Session 3: Personal data in change streams

### Goal

A change stream of payments that never carries a raw contact detail or a card token, a topic whose cleanup and retention match its stated purpose, and evidence that one customer's erasure request and every deleted payment are gone from the log after compaction.

## What you need

- The purpose of the stream, at the top of `work.py`: reconcile payments with deliveries for seven days
- The masking key, read from `DD203_MASK_KEY` or from a `.env` file in the lab's folder: it is a course value, not a secret, and never appears in code
- AI policy: **tutor**. Graded with Labs 2.1 and 2.2: start with your seed

### Start the lab; create .env from the example; read the erasure request 4 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py start 2.3 --seed N
cp ../dd203-labs/2.3/.env.example ../dd203-labs/2.3/.env
```

The `cp` line runs as typed in a Unix shell and in Windows PowerShell. The workload carries one erasure request: a customer's contact details are set to empty in the payments table.

### Write mask() 10 min

Replace the payer's phone and e-mail with a keyed hash, so that equal values still match each other and nobody without the key can reverse or guess them; drop the card token. The docstring gives the exact form.

### Write configure_topic() 8 min

Compaction keeps the latest change of each payment; tombstones are kept one day so that consumers see deletes; nothing is kept longer than the purpose's seven days.

### Run capture and compaction; read the evidence 8 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 2.3
```

The run captures the workload, compacts the topic two days later, and scans every file of the log for raw values and for the erased customer's hashed contact, before and after.

### Run the check 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py check 2.3
```

### ✱ Stretch

Plan a rotation of the masking key: what happens to joins on the masked field?

## Check yourself

1. Why a keyed hash and not a plain hash of the phone number?
2. Before compaction the erased customer's hashed contact was still in the log. Which records carried it, and which record removed it?
3. Why does the given capture publish only the key in the before image?
