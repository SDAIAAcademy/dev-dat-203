---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
lab: "4.2"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/labs/D4_2_kill_and_recover.html"
---

# Lab 4.2 · Crash, restart and prove there is no double counting (part 2 of 2)

Kill the table loader, restart it, let the producer send records again, and prove with counts, checksums and the run log that the table holds each event once

Day 4 · Session 2: Lag, back-pressure, dead letters and replays

### Goal

A table loader, a process of its own, killed hard at a moment you do not choose, restarted, then fed the producer's redelivery of 200 records. Evidence: the table holds every valid delivered event exactly once (same count and checksum as the topic), the malformed record is on the dead-letter topic, the lag is zero, and the run log shows the kill and the restarts.

## What you need

- The kit's table format: data files plus a commit log; a commit can carry a writer id and a version, and a write whose version is not newer than the last one of its writer is skipped
- AI policy: **tutor**. Graded with Lab 4.1: start with your seed

### Start the lab and read the loader and the run log 4 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py start 4.2 --seed N
```

The loader reads `deliveries-in` in batches of 40 per partition, appends each batch to `tables/deliveries`, and commits its offsets. Each start and end is written to `out/runs.log`.

### Write load_batch() 12 min

The docstring gives the four steps: dead letters, repeats, the append with a writer id and version, then the offsets. The writer id and version are what make a batch read again after a crash harmless; think about which crash each step protects against before you write it.

### Kill it with chaos; restart it 7 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py chaos 4.2 --kill-after 1.5
uv run --project labs labs/kit/lab.py run 4.2
```

The first command starts the loader and kills its process after 1.5 seconds; no clean-up code runs. If chaos says the process finished by itself, start again with `--discard` and a smaller `--kill-after`. The second restarts it: it recovers and finishes.

### Redeliver, run again, read the status 7 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 4.2 redeliver
uv run --project labs labs/kit/lab.py run 4.2 status
```

The producer re-sends 200 records it had sent before, and the loader runs again. The status compares the table with the topic: rows, distinct ids, checksums, dead letters, lag, data files and live files.

### Run the check 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py check 4.2
```

### ✱ Stretch

Kill it ten times at random moments: does the checksum ever differ?

## Check yourself

1. A kill lands after the table commit and before the offset commit. What does the restart read, and why does the table not change?
2. Why does the writer id include the partition?
3. The status may show more data files than live files. What are the others, and what removes them?
