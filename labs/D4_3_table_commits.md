---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
lab: "4.3"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/labs/D4_3_table_commits.html"
---

# Lab 4.3 · Stream into a table and serve a low-latency view (part 1 of 2)

Stream deliveries into the table at three commit intervals, measure freshness and files, compact, and prove the rows and the older version are unchanged

Day 4 · Session 3: Streams into open table formats

### Goal

The delivered events streamed into the table in micro-batches at three commit intervals, with each interval's freshness, commits and files measured; then the small files compacted, with proof that readers see the same rows and that the version before the compaction still reads as it was.

## What you need

- The kit's table format (`labs/kit/tablefmt.py`): read its docstring first
- AI policy: **tutor**
- Graded: the line *Stream into a table and serve a low-latency view* (Labs 4.3 and 4.4) counts 6% of the course; start each with your seed, `--seed N`

### Start the lab and read the table format 4 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py start 4.3 --seed N
```

A commit is a numbered file in `_log/` listing the data files it adds and removes; a version is every file added and not removed up to it. Readers see committed versions only.

### Write micro_batches() 12 min

Group the delivered events, each once, by arrival time: everything arriving in one interval is committed together at the interval's end. Freshness is the commit time minus the arrival.

### Compare the three intervals 7 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 4.3
```

For 5, 30 and 120 seconds: commits, files, median rows per file and freshness at the median and the 95th percentile, in seconds of the replay.

### Write compact_and_verify() 7 min

Compact the 5-second table to files of about 500 rows; compare checksums of the latest version before and after, and of the version before the compaction read afterwards.

### Run the check 5 min

```bash
# file: terminal
uv run --project labs labs/kit/lab.py run 4.3
uv run --project labs labs/kit/lab.py check 4.3
```

### ✱ Stretch

Vacuum the orphan file of a writer killed before its commit.

## Check yourself

1. Why is the 95th percentile of freshness close to the interval itself?
2. What does a reader do differently with 577 small files than with 3 large ones, and what does it cost?
3. Why can the version before the compaction still be read, and what would make it unreadable in a real table format?
