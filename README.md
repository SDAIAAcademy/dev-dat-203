<!-- academy:title -->
# Streaming and Change Data Capture

المعالجة التدفقية والتقاط تغيرات البيانات

AI Engineering Track · SDAIA Academy · DEV-DAT-203 · Level 200

Build an event pipeline that keeps each order's events in order, captures a database's changes, counts late events correctly, survives crashes without double counting and serves fresh views at a known cost

Participants build the event backbone of a fictional delivery company. They publish order and courier events to a partitioned log, capture changes from the payments database without touching its code, and process both streams with event-time windows, watermarks and keyed state. They make the pipeline survive crashes and duplicate deliveries without double counting, write results into an open table format and serve a low-latency view in streaming SQL. Generators replay synthetic events, some late, out of order or duplicated.

**Format:** Intensive: 4 teaching days and a capstone day, with guided pre-work and a tracked follow-up task

**Course page:** https://sdaiaacademy.github.io/dev-dat-203/
<!-- /academy:title -->

## Outcomes

| | Outcomes | Level | Evidence |
|---|---|---|---|
| LO1 | Distinguish logs from queues and the three delivery guarantees, and state what each costs, given five described integration needs | Awareness | a choice table matching the reference on four of five |
| LO2 | Configure a partitioned log with keys, schemas and consumer groups that preserve per-entity ordering, given order and courier producers | Applied | consumer output showing per-key order under parallel consumers |
| LO3 | Implement log-based change data capture, including deletes and schema changes, given a payments database under synthetic load | Applied | a change stream whose replay reproduces the source table |
| LO4 | Implement event-time windows with watermarks and keyed state, and compare them with a batch recomputation, given a replay with late and out-of-order events | Applied | results within the stated tolerance |
| LO5 | Build a stream into an open table format that loses and duplicates nothing after a crash, given an injected crash and duplicate redelivery | Performance | matching counts and checksums after recovery, with run logs |
| LO6 | Decide between streaming, micro-batch and batch from latency, cost and correctness evidence, given three business requests and the measured pipeline | Performance | a decision record defended in the capstone |

<!-- academy:units -->
## Units

| Unit | Title | Sessions | Slides |
|---|---|---|---|
| Day 1 | Logs, queues and events | Logs, queues and delivery guarantees; Partitions, keys and offsets; Consumer groups; Event schemas and compatibility | [`slides/day1.html`](slides/day1.html) |
| Day 2 | Change data capture | Log-based versus query-based capture; Snapshots, deletes and schema changes; Personal data in change streams; The outbox pattern | [`slides/day2.html`](slides/day2.html) |
| Day 3 | State and time | Event time and windows; Watermarks and late data; Keyed state and checkpoints; Joining streams with tables | [`slides/day3.html`](slides/day3.html) |
| Day 4 | Correctness, tables and views | Delivery guarantees and idempotent sinks; Lag, back-pressure, dead letters and replays; Streams into open table formats; Views, latency budgets and running cost | [`slides/day4.html`](slides/day4.html) |
| Capstone | Capstone: the parcel lockers, defended with a live kill |  | [`slides/capstone.html`](slides/capstone.html) |
<!-- /academy:units -->

## Case study

**The same-day delivery company.** A private on-demand courier in one unnamed city that collects
parcels and documents from shops and offices and delivers them the same day, across twelve zones
coded Z01 to Z12. Every lab works on its event backbone: order and courier events on a partitioned
log, the payments database captured without touching its code, windows over late events, crash-proof
loads into a table and a live view; the capstone adds a new source, the company's parcel lockers.
All data is synthetic and generated from a seed: merchants, couriers, customers, orders and lockers
are codes (M-001, C-0001, K-00001, O-000001, L-01), contact fields are codes such as `PHONE-K00412`,
and people appear only as roles (the head of operations, the payments engineer, the data protection
officer, the dispatch lead; the participant is the data engineer).

<!-- academy:labs -->
## Labs

Every lab is a page in `labs/`, opened from the course page and from the lab slide of its session.

| | Session | Lab | File |
|---|---|---|---|
| 1.1 | Day 1 · Session 1 | Addition: one stream as a queue and as a log | [`D1_1_queue_and_log.html`](labs/D1_1_queue_and_log.html) |
| 1.2 | Day 1 · Session 2 | Producers, partitions and consumer groups (part 1 of 3) | [`D1_2_keys_and_partitions.html`](labs/D1_2_keys_and_partitions.html) |
| 1.3 | Day 1 · Session 3 | Producers, partitions and consumer groups (part 2 of 3) | [`D1_3_consumer_groups.html`](labs/D1_3_consumer_groups.html) |
| 1.4 | Day 1 · Session 4 | Producers, partitions and consumer groups (part 3 of 3) | [`D1_4_schemas.html`](labs/D1_4_schemas.html) |
| 2.1 | Day 2 · Session 1 | Capture changes from a payments database (part 1 of 3) | [`D2_1_poll_or_log.html`](labs/D2_1_poll_or_log.html) |
| 2.2 | Day 2 · Session 2 | Capture changes from a payments database (part 2 of 3) | [`D2_2_snapshot_and_replay.html`](labs/D2_2_snapshot_and_replay.html) |
| 2.3 | Day 2 · Session 3 | Capture changes from a payments database (part 3 of 3) | [`D2_3_personal_data.html`](labs/D2_3_personal_data.html) |
| 2.4 | Day 2 · Session 4 | Addition: an outbox for order events | [`D2_4_outbox.html`](labs/D2_4_outbox.html) |
| 3.1 | Day 3 · Session 1 | Windows and watermarks on late events (AI-off) (part 1 of 3) | [`D3_1_event_time.html`](labs/D3_1_event_time.html) |
| 3.2 | Day 3 · Session 2 | Windows and watermarks on late events (AI-off) (part 2 of 3) | [`D3_2_watermarks.html`](labs/D3_2_watermarks.html) |
| 3.3 | Day 3 · Session 3 | Windows and watermarks on late events (AI-off) (part 3 of 3) | [`D3_3_state_and_checkpoints.html`](labs/D3_3_state_and_checkpoints.html) |
| 3.4 | Day 3 · Session 4 | Addition: enrich deliveries with the payment status | [`D3_4_stream_table_join.html`](labs/D3_4_stream_table_join.html) |
| 4.1 | Day 4 · Session 1 | Crash, restart and prove there is no double counting (part 1 of 2) | [`D4_1_idempotent_sink.html`](labs/D4_1_idempotent_sink.html) |
| 4.2 | Day 4 · Session 2 | Crash, restart and prove there is no double counting (part 2 of 2) | [`D4_2_kill_and_recover.html`](labs/D4_2_kill_and_recover.html) |
| 4.3 | Day 4 · Session 3 | Stream into a table and serve a low-latency view (part 1 of 2) | [`D4_3_table_commits.html`](labs/D4_3_table_commits.html) |
| 4.4 | Day 4 · Session 4 | Stream into a table and serve a low-latency view (part 2 of 2) | [`D4_4_views_and_cost.html`](labs/D4_4_views_and_cost.html) |
<!-- /academy:labs -->

## Capstone

A streaming pipeline for a new event source with a replay-based correctness suite, latency and cost measurements and a decision record, defended in ten minutes

The new source is the parcel lockers, L-01 to L-20, which send deposits, collections, expiries
and door reopenings, late and sometimes twice. Three requests are given: C1, free compartments per
locker no older than one minute; C2, parcels waiting more than an hour per zone, read hourly; C3,
each locker's month. Each participant builds the loader, the live view and the reports from the
capstone starter on a seed the trainer issues, writes the correctness suite and the decision record,
and measures freshness and cost. The brief is [`labs/capstone/README.md`](labs/capstone/README.md).

**Submission:** Individual. A public GitHub repository link holding the parcel-locker pipeline built from the capstone starter on the seed the trainer issues: the loader and its live view, the reports of requests C2 and C3, the correctness suite with its last run, the measurements, the run log with at least one kill and its recovery, and the decision record for C1 to C3, with the history kept. On the capstone day: six minutes of talk, during which the assessor kills a processor and the participant shows and explains the recovery, then four minutes of questions.

| Rubric criterion (capstone repository) | Weight |
|---|---|
| Correctness suite: at least five replay-based tests, crashes at the worst moments among them, that pass on the trainer's seed and would fail on a loader or view that loses or repeats | 30 |
| Recovery: after the assessor's kill the pipeline restarts, and the participant shows with counts, checksums and the run log that nothing was lost or counted twice, and explains why | 25 |
| Latency and cost: freshness and work per commit measured on the replay, and running cost per day stated with its assumptions | 15 |
| Decision record: a choice for each of C1 to C3 backed by the measured numbers, with what would change it and who proposes and who approves | 20 |
| Responsible handling: no recipient contact in the table, the view, the reports or the logs; only the fields the requests need are kept; only Public data given to an assistant | 10 |

The defence is part of the capstone: the Recovery criterion is marked from the live kill, and the
questions test the other four against the participant's own code.

## Assessment

| Component | Weight |
|---|---|
| Supervised AI-off check: predict window outputs and failure effects from event timelines | 20% |
| Graded labs | 30% |
| Capstone repository on a five-criterion rubric with defence | 50% |

- **Passing:** 70% overall and at least 60% on both the check and the capstone.
- **Authenticity:** Run logs and checksums; in the live defence the assessor kills a processor and the participant shows and explains the recovery.
- **Certificate:** completion with assessed work.
- **AI use:** AI-off for the supervised check and the windows lab. AI-tutor in the other labs. AI-full in the capstone, defended live.
- **Graded labs:** the five lab lines of the catalog entry, 6% each. A line counts when the check of
  each of its labs prints PASS, in the room, on the seed the trainer gave the participant (the
  check's first line shows the seed): producers, partitions and consumer groups (Labs 1.2 to 1.4),
  capture changes from a payments database (2.1 to 2.3), windows and watermarks on late events,
  AI-off (3.1 to 3.3), crash, restart and prove there is no double counting (4.1 and 4.2), and
  stream into a table and serve a low-latency view (4.3 and 4.4). The three labs titled "Addition"
  (1.1, 2.4 and 3.4) are practice and are not scored.
- **Why public solutions do not undo the graded labs:** the reference solutions are in this
  repository, so a participant could copy one and run it on their seed. The labs are graded on
  evidence shown in the room, as practice towards the two components that establish authenticity:
  the AI-off supervised check, which asks for the same reasoning on new timelines without a
  computer, and the capstone. Its starter gives the loader (Lab 4.2's design), and its view
  builds on Lab 4.4's, but it must also survive a crash between the table and the view, which no
  lab solution does; the new source, the reports, the correctness suite and the decision record
  are the participant's own, and the recovery is shown live after the assessor's kill. The check
  and the capstone together carry 70% and each
  needs 60%, so copied lab work cannot pass the course on its own.
- **Not written yet:** the supervised AI-off check, its paper and its key. The capstone deck marks
  its 40-minute slot.

## Public and private material

Decided before the first commit:

- **Public, in this repository:** every lab's reference solution (`labs/solutions/`), the run of
  all of them (`uv run --project labs labs/solutions/run.py all`), the kit and its checks, and the
  capstone starter. Lab answers are public because the labs are practice with automatic checks;
  the checks test properties of a participant's results on their own seed and print no expected
  figure.
- **Private, kept by the Academy outside this repository (the trainer's pack):** the capstone's
  reference pipeline and suite, a reference decision record, the trainer's verification script
  that compares a participant's table, view and reports with the truth for their seed, and the
  rubric and defence marking notes. Publishing them would answer the capstone.
- The practice questions in `assessments/bank.json` are public; exam items are not kept here. The
  bank is written by `uv run --project labs labs/_tools/make_bank.py`, which holds every question;
  edit the script, not the JSON.

## Responsible use

Change streams copy personal data as it changes, so participants mask personal fields at capture, propagate deletions downstream and set log retention to match the stated purpose.

In the labs this is practised on the payments database (Lab 2.3 masks the contact fields at capture
with a keyed hash, carries deletes downstream as tombstones and sets the topic's retention) and in
the capstone, where no recipient contact may reach the table, the view, the reports or the logs.
These practices are the engineering side of the PDPL's minimum-data, correction-notice and
destruction rules (Articles 11, 17 and 18) and of the NDMO standards' retention policy and right
to erasure (controls DO.2.1 and PDP.4.2).

Only the course's synthetic data is ever given to an assistant. The rule follows section 3.5
(Privacy and Security) of SDAIA's Generative AI Guidelines for Government, which limits generative
AI tools to data classified as public
(https://sdaia.gov.sa/en/SDAIA/about/Files/GenAIGuidelinesForGovernmentENCompressed.pdf); the
course applies it to the case company, a private company, as its own rule. No lab calls a model.
The masking key of Lab 2.3, `dd203_demo_mask_key_not_a_secret`, is a course value and protects
nothing.

## How the course is organised

Four teaching days of four one-hour sessions (the first session of each day 30 minutes of ideas
and a 30-minute lab, the other three 25 and 35), then a capstone day. Minutes: instruction 420,
labs 540 (twelve of 35 and four of 30), guided self-study 360 (pre-work 90, after Days 1, 2 and 3
30 each, the capstone repository 120, the tracked follow-up task 60), assessment 120 (the
supervised check 40, and the live kill-and-recover part of each defence, 5 minutes for 16
participants), capstone 360 (opening 15, final preparation 150, the rest of each defence 5 minutes
and a changeover of 1 minute for 16 participants, peer review 45, trainer review 34, follow-up
brief 20). Total 1,800 minutes, the entry's 30 hours.

**Pre-work (90 minutes, guided):** install uv and git, clone this repository, run
`uv run --project labs labs/kit/lab.py list`, start Lab 1.1 once to check that the kit works on
your computer, and read `labs/README.md`, in particular the table of stand-ins.

**After each of Days 1 to 3 (30 minutes):** the stretch task of one lab of the day, and the
practice questions on the day's outcomes in the course's practice page.

## How the labs work

The labs are pages in `labs/`. Each one starts from its own folder, written by the course's kit
from a seed, so no lab needs the result of another:

    uv run --project labs labs/kit/lab.py start 4.2 --seed N
    uv run --project labs labs/kit/lab.py run 4.2
    uv run --project labs labs/kit/lab.py chaos 4.2 --kill-after 1.5
    uv run --project labs labs/kit/lab.py check 4.2

The catalog's tools are capability slots. The labs run on small stand-ins in plain Python (a
partitioned log, a payments database with a change journal, an Avro registry, a table format with
idempotent commits), so that participants write the mechanism the real tool hides, on a laptop,
without containers; the slides name the real tools the stand-ins replace. See `labs/README.md` for the
kit, the stand-ins, the reference solutions and how they are run.

The catalog entry's five lab lines are carried by the labs below, each marked "part n of m" with
the entry's wording; the three labs that are not under an entry line are titled "Addition".

| Entry lab line | Labs |
|---|---|
| Producers, partitions and consumer groups | 1.2, 1.3, 1.4 |
| Capture changes from a payments database | 2.1, 2.2, 2.3 |
| Windows and watermarks on late events (AI-off) | 3.1, 3.2, 3.3 |
| Crash, restart and prove there is no double counting | 4.1, 4.2 |
| Stream into a table and serve a low-latency view | 4.3, 4.4 |
| Additions | 1.1, 2.4, 3.4 |

**Run and not run.** Every lab's reference solution was run end to end with the kit, in full, and
its check passed, as was the capstone reference kept in the trainer's pack. No lab was run against
Apache Kafka, Debezium, Apache Flink, Spark, Iceberg or Delta Lake: the stand-ins replace them, and
the container stack named in the prerequisites is not used by any lab. Times printed by the labs
are measured on the computer that runs them.

**National references, read.** The three official files listed under the sources were opened on
2026-12-08 at the addresses given (the NDMO address holds the Data Management and Personal Data
Protection Standards, version 1.5). The Day 2 notes paraphrase only passages read there: the
PDPL's Articles 11, 17 and 18 (minimum data for the purpose, notice of corrections to the parties
the data was transferred to, destruction when the purpose ends) and the standards' controls DO.2.1
(storage and retention policy) and PDP.4.2 (data subject rights, erasure among them). No text is
copied from them, and their legal reading is left to a data protection officer.

## Prerequisites

- DEV-DAT-201 Modern Data Engineering
- Runs multi-service applications with containers on a laptop
- A laptop with about 16 GB of memory for the container stack, or a provided remote workspace

<!-- academy:tools -->
## Tools

Each line is a capability; the examples are interchangeable.

- **Distributed log:** Apache Kafka, a Kafka-compatible broker
- **Change data capture:** Debezium, database-native logical replication
- **Event schemas with a compatibility-checking registry:** Apache Avro, Protocol Buffers
- **Stream processor and streaming SQL:** Apache Flink, Apache Spark Structured Streaming
- **Open table format:** Apache Iceberg, Delta Lake
- **Local multi-service environment:** Docker Compose, Podman
<!-- /academy:tools -->

<!-- academy:sources -->
## Sources

### Logs, queues and schemas

- [Apache Kafka 4.4 documentation: design (delivery semantics, idempotent producer, log compaction)](https://kafka.apache.org/44/design/design/)
- [Apache Avro 1.12.0 specification: schema resolution](https://avro.apache.org/docs/1.12.0/specification/)
- [Confluent documentation: schema evolution and compatibility](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)
- [fastavro documentation: reader (schemaless_reader with a reader schema)](https://fastavro.readthedocs.io/en/latest/reader.html)
- [POSIX (The Open Group Base Specifications): rename(), atomic replacement of an existing file](https://pubs.opengroup.org/onlinepubs/9799919799/functions/rename.html)

### Change data capture

- [Debezium documentation: connector for PostgreSQL (change events, snapshots, tombstones)](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- [Debezium documentation: outbox event router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)
- [PostgreSQL documentation: logical decoding concepts (replication slots)](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html)
- [PostgreSQL documentation: ALTER TABLE (REPLICA IDENTITY and its default)](https://www.postgresql.org/docs/current/sql-altertable.html)

### Stream processing

- [Apache Flink documentation: timely stream processing (event time and watermarks)](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/time/)
- [Apache Flink documentation: stateful stream processing (keyed state and checkpoints)](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/stateful-stream-processing/)
- [Apache Spark documentation: Structured Streaming APIs (watermarks, output modes, foreachBatch)](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html)
- [Apache Flink 2.3 documentation: SQL joins (temporal joins with FOR SYSTEM_TIME AS OF)](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/sql/reference/queries/joins/)

### Open table formats

- [Delta Lake documentation: table streaming reads and writes (idempotent writes with txnAppId and txnVersion)](https://docs.delta.io/delta-streaming/)
- [Apache Iceberg documentation: maintenance (compaction, expiring snapshots)](https://iceberg.apache.org/docs/latest/maintenance/)

### National references

- [Personal Data Protection Law (PDPL)](https://sdaia.gov.sa/en/SDAIA/about/Documents/PersonalDataProtectionLaw.pdf)
- [NDMO Data Management and Personal Data Protection Standards](https://sdaia.gov.sa/en/SDAIA/about/Documents/DataManagementPersonalDataProtectionStandards.pdf)
- [SDAIA: Generative Artificial Intelligence Guidelines for Government (2025), section 3.5 Privacy and Security](https://sdaia.gov.sa/en/SDAIA/about/Files/GenAIGuidelinesForGovernmentENCompressed.pdf)
<!-- /academy:sources -->
