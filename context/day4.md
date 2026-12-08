---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
deck: "day4"
day: 4
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/slides/day4.html"
---

# Streaming and Change Data Capture

## Day 4: Correctness, tables and views

Effects exactly once through crashes, dead letters and replays; streaming into a table; views, latency and cost

#### [day4#title] Correctness, tables and views

*SDAIA Academy · Streaming and Change Data Capture*

Day 4: Effects exactly once through crashes, dead letters and replays; streaming into a table; views, latency and cost

AI Engineering Track · 4 teaching days + capstone day · 4 sessions · 4 labs · DEV-DAT-203

#### [day4#agenda] Correctness, tables and views

*Today*

- **Session 1 · Delivery guarantees and idempotent sinks**: What must happen once is the effect, not the delivery: an idempotent sink, or results and offsets in one transaction
- **Session 2 · Lag, back-pressure, dead letters and replays**: Keep the pipeline moving: watch lag, slow the source down, set aside what cannot be read, and replay from offsets
- **Session 3 · Streams into open table formats**: A micro-batch becomes a table commit: readers see all of it or none; small files are the price of freshness
- **Session 4 · Views, latency budgets and running cost**: Keep a view up to date from each commit, measure what freshness costs, and choose streaming, micro-batch or batch per request

#### [day4#review-day3] What does the side output plus the stream account for?

*Review of Day 3*

**Question:** A windowed count of pickups per merchant runs with a watermark, allowed lateness and a side output. The batch recomputation runs the next morning.

- A. Every pickup event received, repeats included
- B. Only the events that arrived before the watermark passed their window's end
- C. Every distinct pickup: window figures plus side output equal the batch
- D. Most pickups; the side output holds errors to be thrown away

#### [day4#recap-table-formats] You have used table snapshots and compaction in batch; today a stream writes the table

*From DEV-DAT-201*

- **Already known.** Open table formats keep data files and a log of snapshots; readers see a snapshot; compaction rewrites small files.
- **New today.** A commit every few seconds, made idempotent so a crashed writer can repeat it; small files as the price of freshness.

### Session 1: Delivery guarantees and idempotent sinks

#### [day4#s1] Delivery guarantees and idempotent sinks

*Session 1*

- Say why the guarantee that matters is about effects, not deliveries
- Make a sink idempotent with a record of what it has counted
- Store offsets with the results in one transaction

#### [day4#effects] What must happen once is the effect: the count, the row, the charge

*End to end*

Messages will be delivered more than once somewhere between the source and the result; the result must still count each one once.

- From source to log: the producer's retries
- Inside the processor: restored state, Day 3
- From processor to result: this session

#### [day4#where-repeats] Three sources of repeats, each needing its own protection

*Where repeats come from*

| Source | Protection |
| --- | --- |
| The producer sends again after a timeout | the event id, recognised by the sink |
| A consumer crashes after writing, before committing | results and position in one transaction |
| Someone replays a topic on purpose | both of the above |

#### [day4#idempotent-sink] A sink is idempotent when writing the same thing twice leaves the same result

*Idempotent sink*

- **Naturally idempotent.** An upsert of a row by its key: the second write replaces the first with the same values.
- **Not idempotent.** An increment: "add one to Z05" twice adds two. Make it idempotent by recording which ids were added.

#### [day4#transactional-sink] Write the results and the position in one transaction

*Transactional sink*

```sql
-- file: pickups.sql
BEGIN;
INSERT OR IGNORE INTO applied (event_id) VALUES (:id);
-- add to the merchant's count only if a row was inserted
INSERT OR REPLACE INTO positions (partition, next)
  VALUES (:p, :next);
COMMIT;
```

On restart, read the position from the results database: it is exactly where the results stop.

#### [day4#in-the-tools] The real tools offer the same two moves under other names

*In the tools*

- **Kafka transactions**: output records and consumer offsets committed together; readers set to read committed see only committed output
- **Spark foreachBatch**: each micro-batch has an id; a sink that remembers ids skips a batch written before
- **Delta Lake**: an application id and version on each write; a repeated version is skipped

#### [day4#batch-id] A batch read again after a crash must get the same identity as before

*The batch's identity*

Derive it from where the batch ends in its partition, not from a counter in memory, which a crash resets.

#### [day4#prove-it] Prove it with counts and checksums against the source, after a real crash

*Evidence*

- Distinct ids in the source equal rows in the result
- A checksum of the result equals one of the source's valid records
- The run log shows the crash and the restart

#### [day4#check-sink] Which design never double counts a pickup?

*Checkpoint*

**Question:** A processor counts pickups per merchant from a topic with producer repeats, and can crash anywhere.

- A. Increment the counts, then commit the log offsets after each batch
- B. Counts and offsets in one transaction, without recording event ids
- C. Counts in one transaction, then the event ids appended to a file of seen ids
- D. Event ids, counts and offsets all in one transaction

#### [day4#lab-4-1] Crash, restart and prove there is no double counting (part 1 of 2)

Lab 4.1 · 30 min

A processor that dies mid-batch counts deliveries per zone; make it write counts, counted ids and offsets in one transaction and show it never counts twice

[D4_1_idempotent_sink.html](https://sdaiaacademy.github.io/dev-dat-203/labs/D4_1_idempotent_sink.html)

- [ ] Start the lab; run the given processor; read its totals (4 min)
- [ ] Write transactional_batch() (12 min)
- [ ] Write transactional_position() (4 min)
- [ ] Compare totals per zone with the distinct events (5 min)
- [ ] Run the check (5 min)
- [ ] ✱ Stretch: Drop the counted table and keep only the offsets in the transaction: still exact?

### Session 2: Lag, back-pressure, dead letters and replays

#### [day4#s2] Lag, back-pressure, dead letters and replays

*Session 2*

- Read lag and say when back-pressure is needed
- Send a record that cannot be parsed to a dead-letter topic
- Recover a loader killed at any moment with nothing lost or repeated

#### [day4#lag-day4] Lag tells you whether the pipeline keeps up, and how stale its results are

*Lag*

- Records behind, per partition, from the group's offsets
- Seconds behind: now minus the event time of the oldest unread record
- Alert on growth, not on a fixed number: a busy hour has a lag that clears

#### [day4#back-pressure] When the sink is slower than the source, something must slow down or queue up

*Back-pressure*

- **Bounded buffers.** The processor reads only as fast as it can write; the log keeps the rest. Lag grows; nothing is lost.
- **Unbounded buffers.** The processor reads ahead into memory until it falls over, and loses what it held.

#### [day4#dead-letters] A record that can never be processed goes to a dead-letter topic, with the reason

*Dead letters*

- A malformed field, an unknown type, a schema the reader cannot resolve
- Retrying it for ever blocks its partition: every later record waits
- Record the partition, the offset and the error with it, then move on

#### [day4#dlq-data] The dead-letter topic is a copy of data too

*Responsible use*

Mask or drop personal fields there as at capture, give it a retention, and name who reads it.

#### [day4#replays] Reprocess by resetting a group's offsets, after making the sink safe to repeat

*Replays*

- A bug fixed in the processor: replay the affected period into a new table or view
- A new consumer: start from the oldest retained offset
- Replay is only safe if every effect is idempotent

#### [day4#crash-points] Three moments in a loader's batch, and what each leaves behind

*Where a kill can land*

| Killed | Left behind | Made harmless by |
| --- | --- | --- |
| after writing a data file, before its commit | an orphan file in no version | readers see versions only; vacuum |
| after the table commit, before the offsets | a batch that will be read again | the writer id and version: the table skips it |
| in the middle of reading | nothing written | nothing needed |

#### [day4#run-logs] Each start and end writes one line: version, rows, lag

*Run logs*

```text
# file: out/runs.log
start: table version 0, rows 0, lag 1200
chaos: process killed after 1.5 s
start: table version 9, rows 360, lag 840
done: 21 batches, table version 30, rows 1180
```

#### [day4#check-poison] A record's event time is the word "unknown". What should the loader do?

*Checkpoint*

**Question:** The loader appends pickup events to a table in batches per partition.

- A. Set it aside on the dead-letter topic with the error, and go on
- B. Retry the whole batch until the bad record can finally be written
- C. Skip it without trace, so the rest of the batch goes through
- D. Stop the loader and wait for the producer team to fix it

#### [day4#lab-4-2] Crash, restart and prove there is no double counting (part 2 of 2)

Lab 4.2 · 35 min

Kill the table loader, restart it, let the producer send records again, and prove with counts, checksums and the run log that the table holds each event once

[D4_2_kill_and_recover.html](https://sdaiaacademy.github.io/dev-dat-203/labs/D4_2_kill_and_recover.html)

- [ ] Start the lab; read the loader and the run log (4 min)
- [ ] Write load_batch() (12 min)
- [ ] Kill it with chaos; restart it (7 min)
- [ ] Redeliver, run again, read the status (7 min)
- [ ] Run the check (5 min)
- [ ] ✱ Stretch: Kill it ten times at random moments: does the checksum ever differ?

### Session 3: Streams into open table formats

#### [day4#s3] Streams into open table formats

*Session 3*

- Commit a micro-batch to a table so that readers see all of it or none
- Trade the commit interval against freshness and small files
- Compact small files without changing what readers see

#### [day4#commit-per-batch] Each micro-batch becomes one table commit: readers see all of it or none

*Streaming into a table*

1. **Write** a data file with the batch's rows
2. **Commit** a new version that adds the file
3. **Read** any version, whole

#### [day4#versions] A reader can ask for the latest version, or for an earlier one

*Versions*

Earlier versions make reports reproducible and let you compare before and after a change.

#### [day4#idempotent-append] A commit can carry a writer id and a version, so a repeated write is skipped

*Idempotent commits*

- The writer commits its batch with (writer id, version)
- The table skips a write whose version is not newer than the writer's last
- A batch read again after a crash has the same id and version: skipped

#### [day4#small-files] Frequent commits make many small files, and every reader pays for them

*Small files*

- One file or more per commit: a commit every few seconds is thousands of files a day
- Each file is opened, listed and planned for every query
- Metadata grows with every commit too

#### [day4#compaction] Compaction rewrites small files into large ones without changing a single row

*Compaction*

- **What changes.** The files of the latest version: many small ones removed, a few large ones added, in one commit.
- **What does not.** The rows readers see, and the earlier versions, which still list the old files.

#### [day4#expire] Old versions keep old files until you expire them

*Clean-up*

Expiring snapshots, then deleting unreferenced files, frees the space and ends time travel to those versions.

#### [day4#interval-tradeoff] The commit interval trades freshness against commits and files

*The trade-off*

| Commit every | Commits per hour | Freshness, median | Freshness, p95 |
| --- | --- | --- | --- |
| 10 s | 360 | 4 s | 8 s |
| 60 s | 60 | 30 s | 56 s |
| 300 s | 12 | 150 s | 284 s |

An even stream of one event every 2 seconds: freshness grows with the interval, files shrink with it.

#### [day4#check-compaction] What must hold after compacting the pickups table?

*Checkpoint*

**Question:** The pickups table has 3,000 small files. A compaction commit rewrites them into 6.

- A. The old files are deleted by the compaction commit itself
- B. The same rows in the latest version; the version before still reads as it was
- C. Fewer rows than before, because compaction also removes the repeated events it finds
- D. No streaming writer may ever commit to the table again

#### [day4#lab-4-3] Stream into a table and serve a low-latency view (part 1 of 2)

Lab 4.3 · 35 min

Stream deliveries into the table at three commit intervals, measure freshness and files, compact, and prove the rows and the older version are unchanged

[D4_3_table_commits.html](https://sdaiaacademy.github.io/dev-dat-203/labs/D4_3_table_commits.html)

- [ ] Start the lab; read the table format (4 min)
- [ ] Write micro_batches() (12 min)
- [ ] Compare the three intervals (7 min)
- [ ] Write compact_and_verify() (7 min)
- [ ] Run the check (5 min)
- [ ] ✱ Stretch: Vacuum the orphan file of a writer killed before its commit

### Session 4: Views, latency budgets and running cost

#### [day4#s4] Views, latency budgets and running cost

*Session 4*

- Maintain a view incrementally and check it against a full recomputation
- Measure freshness, work per commit and running cost
- Choose streaming, micro-batch or batch for a request and defend it with numbers

#### [day4#incremental-view] An incrementally maintained view applies each commit's new rows instead of recomputing everything

*Views*

- **Incremental.** Work per commit grows with the commit's rows. The view must be checked against a full recomputation.
- **Full recomputation.** Work per run grows with the whole table. Simple, and correct by construction.

#### [day4#streaming-sql-view] Streaming SQL keeps such a view for you, and its state is the view

*In the tools*

```sql
-- file: pickups_per_merchant.sql
SELECT merchant_id, COUNT(*) AS pickups
FROM pickups
GROUP BY merchant_id;
```

Run continuously, the query emits an updated row for a merchant each time its count changes.

#### [day4#latency-budget] A freshness requirement is a budget, spent along the whole path

*Latency budget*

1. **Arrival** late events, a few seconds
2. **Commit interval** up to one interval
3. **View refresh** work per commit
4. **Read** the query

"No older than a minute" must hold at the 95th percentile, after every step has taken its share.

#### [day4#cost-per-day] Cost per day in core-hours: a stream holds a core; a schedule pays start-up per run

*Running cost*

| Mode | Core-hours per day |
| --- | --- |
| Streaming, always on | 24.0 |
| Micro-batch every 15 minutes | 0.557 |
| Batch once a night | 0.0136 |

With 3.6 s of work per hour of data, 1.2 s per hour of data for a full run, and 20 s of start-up per run.

#### [day4#choosing-mode] Choose the cheapest mode that meets the request's freshness and correctness

*Choosing*

| If the reader needs | Then |
| --- | --- |
| seconds to a minute, continuously | streaming |
| minutes to an hour, on a rhythm | micro-batch on a schedule |
| a final figure after a period closes | batch, from a named table version |

#### [day4#capstone-brief] The parcel lockers: a new source, your pipeline, a live kill in the defence

*The capstone*

- Lockers send deposited, collected, expired and door-reopened events, late and repeated
- Three requests: free compartments live, parcels waiting over an hour per zone, each locker's month
- A replay-based correctness suite, measurements, a decision record

- **The defence.** Six minutes of talk; during it the assessor kills a processor and you show and explain the recovery. Then four minutes of questions.

#### [day4#check-mode] Which mode for the merchant portal's pickup counts?

*Checkpoint*

**Question:** Merchants check their pickups for today a few times a day; a figure up to 20 minutes old is fine.

- A. Streaming, so that the count is never more than seconds old
- B. Batch once a night, the cheapest mode of all
- C. Micro-batch every 15 minutes, with the view refreshed after each run
- D. Recompute the count from the table whenever a merchant opens the page

#### [day4#lab-4-4] Stream into a table and serve a low-latency view (part 2 of 2)

Lab 4.4 · 35 min

Keep the dispatch screen's view up to date from each commit, check it against the full SQL, measure the cost of each mode, and write a decision record for three requests

[D4_4_views_and_cost.html](https://sdaiaacademy.github.io/dev-dat-203/labs/D4_4_views_and_cost.html)

- [ ] Start the lab; read the three requests (3 min)
- [ ] Write apply_increment() (8 min)
- [ ] Run; read the timings and the cost (6 min)
- [ ] Write decision.md (13 min)
- [ ] Run the check (5 min)
- [ ] ✱ Stretch: Price R1 again with a 60-second budget: what would you change?

#### [day4#wrap-up] What the four days built

*Day 4*

- A log with keys, groups and schemas; changes captured from a database without touching it
- Counts by event time within a stated tolerance; state that survives crashes
- A table that holds each event once through any kill; a view, its freshness and its cost

> **Next.** The capstone repository, then the capstone day: the supervised check, final preparation, and the defences.
