---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/index.html"
---

# Streaming and Change Data Capture

المعالجة التدفقية والتقاط تغيرات البيانات

AI Engineering Track · 4 teaching days + capstone day · 30 hours · Level 200

Build an event pipeline that keeps each order's events in order, captures a database's changes, counts late events correctly, survives crashes without double counting and serves fresh views at a known cost

Participants build the event backbone of a fictional delivery company. They publish order and courier events to a partitioned log, capture changes from the payments database without touching its code, and process both streams with event-time windows, watermarks and keyed state. They make the pipeline survive crashes and duplicate deliveries without double counting, write results into an open table format and serve a low-latency view in streaming SQL. Generators replay synthetic events, some late, out of order or duplicated.

**Who it is for:** Practitioners. Software, data and analytics engineers, BI developers and data modellers who move data from source systems to the people, models and agents that use it.

**Format:** Intensive: 4 teaching days and a capstone day, with guided pre-work and a tracked follow-up task

## The case study

**The same-day delivery company.** A courier company in one unnamed city that collects parcels and documents from shops and offices and delivers them the same day, in zones Z01 to Z12. Every lab replays its synthetic events, generated from a seed: orders, courier shifts and deliveries, some late, out of order or sent twice; a payments database under load; and, in the capstone, a new source, its parcel lockers. Merchants, couriers, customers and lockers are codes, and people are roles.

## The course

### Day 1: Logs, queues and events

Slides: https://sdaiaacademy.github.io/dev-dat-203/slides/day1.md

- **Session 1: Logs, queues and delivery guarantees**
  - Tell a queue from a log by what happens to a message after it is read
  - Say which delivery guarantee a consumer gets from the order of its two steps, process and commit
  - Choose a stream type and a guarantee for an integration need, and name its cost
  - [Lab 1.1: Addition: one stream as a queue and as a log (30 min)](https://sdaiaacademy.github.io/dev-dat-203/labs/D1_1_queue_and_log.html)
- **Session 2: Partitions, keys and offsets**
  - Pick a key that keeps each entity's events in order
  - Read a partition's offsets and say what retention removes
  - Spot a hot partition from the record counts
  - [Lab 1.2: Producers, partitions and consumer groups (part 1 of 3) (35 min)](https://sdaiaacademy.github.io/dev-dat-203/labs/D1_2_keys_and_partitions.html)
- **Session 3: Consumer groups**
  - Explain how a group shares partitions and what a rebalance moves
  - Commit offsets so that a member's crash repeats records rather than losing them
  - Read lag per partition and say what it means
  - [Lab 1.3: Producers, partitions and consumer groups (part 2 of 3) (35 min)](https://sdaiaacademy.github.io/dev-dat-203/labs/D1_3_consumer_groups.html)
- **Session 4: Event schemas and compatibility**
  - Register a schema and read records written with an older version
  - Say whether a change is backward, forward or fully compatible
  - Order the upgrade of producers and consumers for a compatibility mode
  - [Lab 1.4: Producers, partitions and consumer groups (part 3 of 3) (35 min)](https://sdaiaacademy.github.io/dev-dat-203/labs/D1_4_schemas.html)

### Day 2: Change data capture

Slides: https://sdaiaacademy.github.io/dev-dat-203/slides/day2.md

- **Session 1: Log-based versus query-based capture**
  - Show what polling on a timestamp column misses
  - Read a change event: operation, before, after, position and transaction
  - Explain what a replication slot holds back, and what that costs
  - [Lab 2.1: Capture changes from a payments database (part 1 of 3) (30 min)](https://sdaiaacademy.github.io/dev-dat-203/labs/D2_1_poll_or_log.html)
- **Session 2: Snapshots, deletes and schema changes**
  - Take a snapshot and stream from its position with no gap and no overlap
  - Carry deletes downstream as tombstones
  - Apply a column added mid-stream in the replica
  - [Lab 2.2: Capture changes from a payments database (part 2 of 3) (35 min)](https://sdaiaacademy.github.io/dev-dat-203/labs/D2_2_snapshot_and_replay.html)
- **Session 3: Personal data in change streams**
  - Mask personal fields at capture with a keyed hash
  - Propagate an erasure downstream through a compacted topic
  - Set topic retention to match the stated purpose
  - [Lab 2.3: Capture changes from a payments database (part 3 of 3) (35 min)](https://sdaiaacademy.github.io/dev-dat-203/labs/D2_3_personal_data.html)
- **Session 4: The outbox pattern**
  - Explain the dual-write problem
  - Write a row and its event in one database transaction
  - Relay outbox rows at least once and say what consumers must do about repeats
  - [Lab 2.4: Addition: an outbox for order events (35 min)](https://sdaiaacademy.github.io/dev-dat-203/labs/D2_4_outbox.html)

### Day 3: State and time

Slides: https://sdaiaacademy.github.io/dev-dat-203/slides/day3.md

- **Session 1: Event time and windows**
  - Tell event time from processing time on a timeline
  - Assign events to tumbling, sliding and session windows
  - Predict a windowed count before running it
  - [Lab 3.1: Windows and watermarks on late events (AI-off) (part 1 of 3) (30 min)](https://sdaiaacademy.github.io/dev-dat-203/labs/D3_1_event_time.html)
- **Session 2: Watermarks and late data**
  - Compute a watermark from a bound on disorder
  - Send events later than the allowed lateness to a side output
  - State a tolerance and compare a streaming result with a batch recomputation
  - [Lab 3.2: Windows and watermarks on late events (AI-off) (part 2 of 3) (35 min)](https://sdaiaacademy.github.io/dev-dat-203/labs/D3_2_watermarks.html)
- **Session 3: Keyed state and checkpoints**
  - Keep per-key state and say how it grows
  - Take a checkpoint of state and positions together
  - Restore after a crash with nothing lost and nothing repeated
  - [Lab 3.3: Windows and watermarks on late events (AI-off) (part 3 of 3) (35 min)](https://sdaiaacademy.github.io/dev-dat-203/labs/D3_3_state_and_checkpoints.html)
- **Session 4: Joining streams with tables**
  - Treat a table as a changelog keyed by its primary key
  - Join each event with the row as it was at the event's time
  - Say when the latest value is the right join and when it is wrong
  - [Lab 3.4: Addition: enrich deliveries with the payment status (35 min)](https://sdaiaacademy.github.io/dev-dat-203/labs/D3_4_stream_table_join.html)

### Day 4: Correctness, tables and views

Slides: https://sdaiaacademy.github.io/dev-dat-203/slides/day4.md

- **Session 1: Delivery guarantees and idempotent sinks**
  - Say why the guarantee that matters is about effects, not deliveries
  - Make a sink idempotent with a record of what it has counted
  - Store offsets with the results in one transaction
  - [Lab 4.1: Crash, restart and prove there is no double counting (part 1 of 2) (30 min)](https://sdaiaacademy.github.io/dev-dat-203/labs/D4_1_idempotent_sink.html)
- **Session 2: Lag, back-pressure, dead letters and replays**
  - Read lag and say when back-pressure is needed
  - Send a record that cannot be parsed to a dead-letter topic
  - Recover a loader killed at any moment with nothing lost or repeated
  - [Lab 4.2: Crash, restart and prove there is no double counting (part 2 of 2) (35 min)](https://sdaiaacademy.github.io/dev-dat-203/labs/D4_2_kill_and_recover.html)
- **Session 3: Streams into open table formats**
  - Commit a micro-batch to a table so that readers see all of it or none
  - Trade the commit interval against freshness and small files
  - Compact small files without changing what readers see
  - [Lab 4.3: Stream into a table and serve a low-latency view (part 1 of 2) (35 min)](https://sdaiaacademy.github.io/dev-dat-203/labs/D4_3_table_commits.html)
- **Session 4: Views, latency budgets and running cost**
  - Maintain a view incrementally and check it against a full recomputation
  - Measure freshness, work per commit and running cost
  - Choose streaming, micro-batch or batch for a request and defend it with numbers
  - [Lab 4.4: Stream into a table and serve a low-latency view (part 2 of 2) (35 min)](https://sdaiaacademy.github.io/dev-dat-203/labs/D4_4_views_and_cost.html)

### Capstone: Capstone: the parcel lockers, defended with a live kill

Slides: https://sdaiaacademy.github.io/dev-dat-203/slides/capstone.md

## Capstone

A streaming pipeline for a new event source with a replay-based correctness suite, latency and cost measurements and a decision record, defended in ten minutes

**What you submit:** Individual. A public GitHub repository link holding the parcel-locker pipeline built from the capstone starter on the seed the trainer issues: the loader and its live view, the reports of requests C2 and C3, the correctness suite with its last run, the measurements, the run log with at least one kill and its recovery, and the decision record for C1 to C3, with the history kept. On the capstone day: six minutes of talk, during which the assessor kills a processor and the participant shows and explains the recovery, then four minutes of questions.

**Rubric:**

- Correctness suite: at least five replay-based tests, crashes at the worst moments among them, that pass on the trainer's seed and would fail on a loader or view that loses or repeats: 30%
- Recovery: after the assessor's kill the pipeline restarts, and the participant shows with counts, checksums and the run log that nothing was lost or counted twice, and explains why: 25%
- Latency and cost: freshness and work per commit measured on the replay, and running cost per day stated with its assumptions: 15%
- Decision record: a choice for each of C1 to C3 backed by the measured numbers, with what would change it and who proposes and who approves: 20%
- Responsible handling: no recipient contact in the table, the view, the reports or the logs; only the fields the requests need are kept; only Public data given to an assistant: 10%

## Outcomes

- **LO1** Distinguish logs from queues and the three delivery guarantees, and state what each costs, given five described integration needs (Awareness) Evidence: a choice table matching the reference on four of five
- **LO2** Configure a partitioned log with keys, schemas and consumer groups that preserve per-entity ordering, given order and courier producers (Applied) Evidence: consumer output showing per-key order under parallel consumers
- **LO3** Implement log-based change data capture, including deletes and schema changes, given a payments database under synthetic load (Applied) Evidence: a change stream whose replay reproduces the source table
- **LO4** Implement event-time windows with watermarks and keyed state, and compare them with a batch recomputation, given a replay with late and out-of-order events (Applied) Evidence: results within the stated tolerance
- **LO5** Build a stream into an open table format that loses and duplicates nothing after a crash, given an injected crash and duplicate redelivery (Performance) Evidence: matching counts and checksums after recovery, with run logs
- **LO6** Decide between streaming, micro-batch and batch from latency, cost and correctness evidence, given three business requests and the measured pipeline (Performance) Evidence: a decision record defended in the capstone

## Tools

- **Distributed log:** Apache Kafka, a Kafka-compatible broker
- **Change data capture:** Debezium, database-native logical replication
- **Event schemas with a compatibility-checking registry:** Apache Avro, Protocol Buffers
- **Stream processor and streaming SQL:** Apache Flink, Apache Spark Structured Streaming
- **Open table format:** Apache Iceberg, Delta Lake
- **Local multi-service environment:** Docker Compose, Podman

## Prerequisites

- DEV-DAT-201 Modern Data Engineering
- Runs multi-service applications with containers on a laptop
- A laptop with about 16 GB of memory for the container stack, or a provided remote workspace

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

---

SDAIA Academy · AI Engineering Track · Streaming and Change Data Capture

Course version 2027.1.0 · engine 1.0.0 · built 2026-12-08 · commit 4b461b2
