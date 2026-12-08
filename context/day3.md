---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
deck: "day3"
day: 3
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/slides/day3.html"
---

# Streaming and Change Data Capture

## Day 3: State and time

Event time, windows, watermarks, keyed state and checkpoints, and joins with tables; the window labs are AI-off

#### [day3#title] State and time

*SDAIA Academy · Streaming and Change Data Capture*

Day 3: Event time, windows, watermarks, keyed state and checkpoints, and joins with tables; the window labs are AI-off

AI Engineering Track · 4 teaching days + capstone day · 4 sessions · 4 labs · DEV-DAT-203

#### [day3#agenda] State and time

*Today*

- **Session 1 · Event time and windows**: Count by when things happened, not by when the platform heard of them
- **Session 2 · Watermarks and late data**: A watermark says when a window may close; allowed lateness and a side output decide what happens after
- **Session 3 · Keyed state and checkpoints**: State per key makes a stream remember; a checkpoint saves the state and the positions together
- **Session 4 · Joining streams with tables**: A table is a changelog by key: join each event with the row as it was when the event happened

#### [day3#review-day2] Why does the change stream publish a tombstone after a delete?

*Review of Day 2*

**Question:** The merchant contacts topic is compacted. Contract J is deleted in the source.

- A. So that consumers know they must remove the row from their own replica of the table
- B. So that compaction can drop every record of J, and later the tombstone itself
- C. So that retention can remove J's records once the period is over
- D. So that a replay of the topic recreates J and then removes it again

#### [day3#recap-ae306] If you took AE-306, you met watermarks in one session; today goes further

*From AE-306*

- **Seen there.** A single-broker log, event time against arrival time, and the idea of a watermark.
- **New here.** Allowed lateness and side outputs, a tolerance against a batch recomputation, keyed state, checkpoints and joins with changing tables.

### Session 1: Event time and windows

#### [day3#s1] Event time and windows

*Session 1*

- Tell event time from processing time on a timeline
- Assign events to tumbling, sliding and session windows
- Predict a windowed count before running it

#### [day3#two-clocks] Event time is when it happened; processing time is when the processor saw it

*Two clocks*

- **Event time.** Written into the event at the source. The same however late or often it arrives.
- **Processing time.** The processor's clock when the event arrives. Changes with network delays, restarts and replays.

Count by event time and a replay of last week gives last week's answer; count by processing time and it gives today's.

#### [day3#why-late] Events arrive late and out of order for ordinary reasons

*Disorder*

- A courier's phone loses signal in a basement and sends its events ten minutes later
- A producer retries after a timeout; a partition is read behind the others
- A consumer is restarted and replays an hour

#### [day3#tumbling] A tumbling window cuts time into equal pieces that do not overlap

*Windows*

**0 to 600** → **600 to 1,200** → **1,200 to 1,800**

- Each event belongs to exactly one window: start = t minus (t modulo the size)
- An event at 590 belongs to 0 to 600; one at 600 to 600 to 1,200
- Per key: one window per zone, merchant or courier

#### [day3#sliding-session] Sliding windows overlap; session windows follow activity

*Other windows*

- **Sliding.** Ten minutes long, every five minutes: each event is in two windows. A smoother trend, twice the work.
- **Session.** Closed by a gap of inactivity: a courier's stretch of work ends after ten quiet minutes. Lengths vary per key.

#### [day3#processing-time-replay] A processing-time window puts a late event in the wrong window, and a repeat in two

*What goes wrong*

- **Late event.** Happened at 590, arrived at 640: counted in 600 to 1,200 by processing time, in 0 to 600 by event time.
- **Repeat.** Sent twice, a minute apart: counted twice by a processor that does not know event ids.

#### [day3#ai-off-reminder] Labs 3.1 to 3.3: paper, your editor and the lab page only

*AI-off*

Predicting a window's output by hand is the skill the supervised check tests; an assistant would do it for you and leave you without it.

#### [day3#window-arithmetic] Two questions for every event: which window by event time, and which by arrival

*By hand*

| Event | Event time | Arrival | Event-time window | Arrival window |
| --- | --- | --- | --- | --- |
| a | 520 | 522 | 0 to 600 | 0 to 600 |
| d | 610 | 612 | 600 to 1,200 | 600 to 1,200 |
| f | 580 | 668 | 0 to 600 | 600 to 1,200 |

#### [day3#check-windows] Where does event h go?

*Checkpoint*

**Question:** Ten-minute windows from 0. Event h happened at 595 and arrived at 760. A copy of event a (event time 520) arrives at 700.

- A. h in 600 to 1,200 by event time; the copy counted again
- B. h in 0 to 600 by event time; the copy counted again
- C. h in 0 to 600 by event time, 600 to 1,200 by arrival; copy ignored
- D. h in 0 to 600 by event time and by arrival; the copy ignored as a repeat

#### [day3#lab-3-1] Windows and watermarks on late events (AI-off) (part 1 of 3)

Lab 3.1 · 30 min

On paper first: predict per-zone counts for an eight-event timeline in event time and in processing time; then write the window functions and compare

[D3_1_event_time.html](https://sdaiaacademy.github.io/dev-dat-203/labs/D3_1_event_time.html)

- [ ] Start the lab; read the timeline (3 min)
- [ ] Predict both tables on paper (9 min)
- [ ] Write window_start() and count_by_event_time() (10 min)
- [ ] Run predict; compare with your paper (5 min)
- [ ] Run the check (3 min)
- [ ] ✱ Stretch: Predict again with 10-minute windows that slide every 5 minutes

### Session 2: Watermarks and late data

#### [day3#s2] Watermarks and late data

*Session 2*

- Compute a watermark from a bound on disorder
- Send events later than the allowed lateness to a side output
- State a tolerance and compare a streaming result with a batch recomputation

#### [day3#when-to-close] A window can never be sure that its last event has arrived

*The problem*

Wait too little and late events are missed; wait too long and nobody sees a result in time.

#### [day3#watermark] A watermark says: events older than this are not expected any more

*Watermarks*

- Watermark = the largest event time seen so far, minus a bound on disorder
- It only moves forward, as newer events arrive
- When it passes a window's end, the window emits its result

> **A guess, not a fact.** The bound is your estimate of how late events can be; events later than it still arrive.

#### [day3#watermark-example] Bound 30 s, ten-minute windows: the watermark passes 600 at event e

*Worked example*

| Event | Event time | Arrival | Watermark after | What happens |
| --- | --- | --- | --- | --- |
| a, b | 520, 560 | 522, 565 | 530 | counted in 0 to 600 |
| d | 610 | 612 | 580 | counted in 600 to 1,200 |
| c | 590 | 640 | 580 | counted in 0 to 600: still open |
| e | 650 | 655 | 620 | 0 to 600 emits 3 |
| f | 580 | 668 | 620 | late: 0 to 600 updated to 4 |
| h | 595 | 760 | 670 | too late: side output |

#### [day3#allowed-lateness] Allowed lateness keeps a fired window open for updates a little longer

*Allowed lateness*

- The first result comes when the watermark passes the window's end
- A late event within the lateness updates it: consumers get a corrected figure
- When the watermark passes end plus lateness, the window is closed and its state dropped

#### [day3#side-output] Events later than everything go to a side output, not to the floor

*Side output*

The side output keeps every event the windows could not take, so that the stream's result plus the side output still accounts for everything.

#### [day3#tolerance] State a tolerance, then compare the stream with a batch recomputation

*Correctness*

- **The batch recomputation.** Every event, once, by event time, after the fact: the reference figure.
- **The tolerance.** Agreed with the users before the build: how much may be missing from the stream, and that the side output accounts for all of it.

#### [day3#settings-tradeoff] The bound sets when the first figure appears; the lateness sets how long it can still change

*Tuning*

| Raise | Gain | Cost |
| --- | --- | --- |
| Bound | fewer late events | every result appears later |
| Allowed lateness | fewer events lost to the side output | more updates, more state kept open |

#### [day3#check-watermark] When does the window 600 to 1,200 emit, and until when can it change?

*Checkpoint*

**Question:** Bound 30 s, allowed lateness 60 s, ten-minute windows.

- A. It emits when an event with time 1,200 arrives; it can change until one with 1,260 arrives
- B. It emits when an event with time 1,230 arrives; it can change until one with 1,290 arrives
- C. It emits when an event with time 1,290 arrives, only once, and it never changes after that point
- D. It emits when an event with time 1,170 arrives; it can change until one with 1,230 arrives

#### [day3#lab-3-2] Windows and watermarks on late events (AI-off) (part 2 of 3)

Lab 3.2 · 35 min

Count deliveries per zone in 5-minute windows with a watermark and allowed lateness, and tune both until the result is within the stated tolerance of the batch recomputation

[D3_2_watermarks.html](https://sdaiaacademy.github.io/dev-dat-203/labs/D3_2_watermarks.html)

- [ ] Start the lab; read the tolerance and the harness (3 min)
- [ ] Write watermark(), on_event() and batch() (15 min)
- [ ] Run with the defaults; read what is missing and the side output (5 min)
- [ ] Tune the bound and the lateness until within tolerance (7 min)
- [ ] Run the check (5 min)
- [ ] ✱ Stretch: Count the extra emits each minute of lateness costs

### Session 3: Keyed state and checkpoints

#### [day3#s3] Keyed state and checkpoints

*Session 3*

- Keep per-key state and say how it grows
- Take a checkpoint of state and positions together
- Restore after a crash with nothing lost and nothing repeated

#### [day3#keyed-state] Keyed state lets a stream remember, one key at a time

*State*

- Per merchant: orders open now, picked up today, the last status
- Each key's state lives with the partition that holds the key
- The processor reads and updates it for every event of that key

```json
// file: state for M-011
{"open": ["O-000512", "O-000530"],
 "picked_up_today": 41}
```

#### [day3#state-grows] State grows with the keys and with what each key remembers

*Size*

- A set of every event id seen grows for ever unless it expires
- Expire state a little after the allowed lateness: nothing older can still arrive

#### [day3#checkpoint-concept] A checkpoint saves the state and the read positions together, as one consistent snapshot

*Checkpoints*

1. **Positions** next offset of each partition
2. **State** every key's state at that point
3. **Checkpoint** where to resume, and what was known there

#### [day3#restore] After a crash: load the last checkpoint, then read again from its positions

*Recovery*

- Events applied after the checkpoint are read again, and applied to the state as it was then
- So the state ends exactly as if the crash never happened
- The cost: the work since the checkpoint is done twice

> **The trap.** State and position saved separately: a crash between the two writes applies some events twice, or never.

#### [day3#atomic-file] Write the new checkpoint beside the old one, then rename it over

*Writing it safely*

A rename replaces a file whole: a crash leaves the old checkpoint or the new one, never half of each.

#### [day3#state-vs-effects] A checkpoint makes the state exact; what the job already sent out is another matter

*The limit*

Results written to a database or a topic before the crash are written again after the restore, unless the sink takes part.

#### [day3#alignment] A consistent checkpoint across parallel inputs needs coordination

*In real processors*

Processors align the checkpoint across their inputs; modes that skip alignment are faster and can apply some records twice after a restore.

#### [day3#check-checkpoint] What does this job count after its crash?

*Checkpoint*

**Question:** A job counting pickups per merchant saves its state at record 4,000, then its position in a second file. It crashes after the first write and before the second; the last saved position is 3,000.

- A. Every pickup exactly once, because the state was saved first
- B. Records 3,000 to 3,999 lost from the counts
- C. Records 3,000 to 3,999 counted twice
- D. Every pickup from record 0 counted twice

#### [day3#lab-3-3] Windows and watermarks on late events (AI-off) (part 3 of 3)

Lab 3.3 · 35 min

Keep per-courier state across the replay, checkpoint state with positions, crash, restore and prove the results equal an uninterrupted run

[D3_3_state_and_checkpoints.html](https://sdaiaacademy.github.io/dev-dat-203/labs/D3_3_state_and_checkpoints.html)

- [ ] Start the lab; read the state the job keeps (4 min)
- [ ] Write update() (10 min)
- [ ] Write take_checkpoint() and restore() (10 min)
- [ ] Crash, restore and compare checksums (6 min)
- [ ] Run the check (5 min)
- [ ] ✱ Stretch: Checkpoint the state without the position: show the double count it causes

### Session 4: Joining streams with tables

#### [day3#s4] Joining streams with tables

*Session 4*

- Treat a table as a changelog keyed by its primary key
- Join each event with the row as it was at the event's time
- Say when the latest value is the right join and when it is wrong

#### [day3#table-changelog] A table is the latest state of a changelog; a changelog is a table's history

*Tables and streams*

- **Stream to table.** Apply each change by key: the table is what is left.
- **Table to stream.** Capture each change, as on Day 2: the stream is how it got there.

#### [day3#lookup-join] Joining an event with a table asks: which version of the row?

*Enrichment*

- **Latest.** The row as the table holds it when the join runs. Simple; changes if the join runs again later.
- **As of the event.** The row as it was at the event's time. Needs the table's history, not only its current state.

#### [day3#as-of] For each event, the last version of the row at or before the event's time

*As-of join*

| M-011's fee rate | valid from |
| --- | --- |
| 8% | 0 |
| 7% | 1,800 |
| 9% | 3,000 |

An order at 2,400 is charged 7%, whatever the rate is when the statement runs.

#### [day3#which-question] The two joins answer different questions; pick by the question

*Choosing*

| Question | Join |
| --- | --- |
| What fee applied when the order was placed? | as of the event |
| Which merchants are on the 9% rate now? | latest |
| Was the merchant suspended when the courier collected? | as of the event |

#### [day3#history-retention] An as-of join must keep each key's versions as long as events can be late

*State again*

A version dropped too early leaves a late event with the wrong row, or none.

#### [day3#streaming-sql-join] Streaming SQL offers both joins; the as-of one is usually called a temporal join

*In the tools*

- The table side is a versioned table, built from a changelog with event times
- The engine keeps the versions as state and expires them with the watermark

#### [day3#join-cost] The table side of a join is state, and costs memory per key

*Cost*

A small table with few versions is cheap to keep; a large one with many versions may be better looked up in a database, at a cost in latency.

#### [day3#check-join] Which fee does the monthly statement apply?

*Checkpoint*

**Question:** M-011's rate was 8% from 0, 7% from 1,800 and 9% from 3,000. The statement runs at the end of the month and must charge each order the rate in force when it was placed.

- A. 9% on every order, the rate the table holds when the statement runs
- B. 8% on every order, since that was M-011's rate when it signed up
- C. The time-weighted average of the three rates over the month
- D. 8% before 1,800, 7% from 1,800, 9% from 3,000, per order

#### [day3#lab-3-4] Addition: enrich deliveries with the payment status

Lab 3.4 · 35 min

Enrich each delivery with the payment status as of its event time and with the latest status, and count where the two disagree

[D3_4_stream_table_join.html](https://sdaiaacademy.github.io/dev-dat-203/labs/D3_4_stream_table_join.html)

- [ ] Start the lab; read the payment changes (4 min)
- [ ] Write status_as_of() (12 min)
- [ ] Write status_latest() (6 min)
- [ ] Compare the two enrichments (8 min)
- [ ] Run the check (5 min)
- [ ] ✱ Stretch: List the deliveries made while their payment had failed, and say who should hear of them

#### [day3#wrap-up] What today built

*Day 3*

- Counts by event time, the same on every replay
- Watermarks and allowed lateness tuned to a stated tolerance, with a side output and a batch reference
- Keyed state checkpointed with its positions, restored exactly
- Joins that pick the row's version by the question

> **Tomorrow.** Effects outside the processor: sinks that never double count, dead letters, tables and views, and what freshness costs.
