---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
lab: "3.2"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/labs/D3_2_watermarks.html"
---

# Lab 3.2 · Windows and watermarks on late events (AI-off) (part 2 of 3)

Count deliveries per zone in 5-minute windows with a watermark and allowed lateness, and tune both until the result is within the stated tolerance of the batch recomputation

Day 3 · Session 2: Watermarks and late data

### Goal

A streaming count of deliveries per zone in five-minute event-time windows, with a watermark and allowed lateness, whose final figures are within the stated tolerance of a batch recomputation, with every missing event accounted for in the side output.

## What you need

- The stated tolerance, at the top of `work.py`: at most 1% of the distinct delivered events missing from the streaming figures, each of them in the side output, and every window's figure plus its side-output events equal to the batch figure
- AI policy: **off**. Graded with Labs 3.1 and 3.3: start with your seed

### Start the lab and read the tolerance and the harness 3 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py start 3.2 --seed N
```

`WindowCount` keeps the open windows, the event ids counted, the emitted figures and the side output. `fire()` is given: it emits a window when the watermark passes its end and closes it when the watermark passes its end plus the allowed lateness.

### Write watermark(), on_event() and batch() 15 min

The watermark is the largest event time seen minus the bound. `on_event()` drops repeats by id, sends an event whose window has closed to the side output, counts the rest, and emits an update when the window had already fired. `batch()` is the recomputation over every event, once each.

### Run with the defaults; read what is missing and the side output 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 3.2
```

The defaults are a bound of 60 seconds and an allowed lateness of 120. Read the share missing, the side output, the windows equal to the batch and the number of emits.

### Tune the bound and the lateness until within tolerance 7 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 3.2 --bound 60 --lateness 180
```

Change the two numbers, one at a time, and keep a note of each run: what each extra second costs in emits and in how long a window stays open. Every run is kept in `out/`; the check looks for one within tolerance.

### Run the check 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py check 3.2
```

### ✱ Stretch

Count the extra emits each minute of lateness costs.

## Check yourself

1. Which setting decides when a window's first figure appears, and which decides when it can no longer change?
2. With a bound of 10 and no lateness, why is so much in the side output?
3. Why must the side output plus the streaming figure equal the batch figure exactly, while "missing" may be up to 1%?
