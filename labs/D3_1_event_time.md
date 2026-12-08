---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
lab: "3.1"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/labs/D3_1_event_time.html"
---

# Lab 3.1 · Windows and watermarks on late events (AI-off) (part 1 of 3)

On paper first: predict per-zone counts for an eight-event timeline in event time and in processing time; then write the window functions and compare

Day 3 · Session 1: Event time and windows

### Goal

Deliveries per zone in five-minute windows, predicted on paper for eight events, then computed by event time and by processing time, first on those eight events and then on the whole replay.

## What you need

- Paper and a pen, for the prediction
- AI policy: **off**. No assistant and no generated code, for the whole lab
- Graded: the line *Windows and watermarks on late events (AI-off)* (Labs 3.1 to 3.3) counts 6% of the course; start each with your seed, `--seed N`

### Start the lab and read the timeline 3 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py start 3.1 --seed N
```

Eight delivered events, in the order they arrived. Times are seconds from the start of the replay. The same table is `TIMELINE` in `work.py`.

| Event | Zone | Event time | Arrival |
| --- | --- | --- | --- |
| E-a1 | Z01 | 50 | 52 |
| E-a2 | Z01 | 70 | 71 |
| E-a3 | Z02 | 110 | 290 |
| E-a4 | Z01 | 295 | 298 |
| E-a5 | Z01 | 280 | 305 |
| E-a2 | Z01 | 70 | 320 |
| E-a6 | Z02 | 330 | 331 |
| E-a7 | Z01 | 240 | 610 |

### Predict both tables on paper 9 min

Windows of 300 seconds starting at 0. Table one, by event time, each event id counted once. Table two, by processing time, as a processor that reads its own clock at arrival would count, repeats included. One row per zone and window; mark every cell where the two tables differ and say why.

### Write window_start() and count_by_event_time() 10 min

The count by processing time is given; yours counts by event time, once per event id.

### Run predict; compare with your paper 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 3.1 predict
uv run --project labs labs/kit/lab.py run 3.1
```

The first command runs your functions on the eight events; the second on the whole replay, where it also counts the windows on which the two clocks disagree.

### Run the check 3 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py check 3.1
```

### ✱ Stretch

Predict again with 10-minute windows that slide every 5 minutes.

## Check yourself

1. Which event moved to a later window under processing time, and by how much did it arrive late?
2. Why does the repeated E-a2 change one table and not the other?
3. On the replay, which figure would the dispatch lead trust at the end of the hour, and why?
