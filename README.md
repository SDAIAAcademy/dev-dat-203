<!-- academy:title -->
# Streaming and Change Data Capture

المعالجة التدفقية والتقاط تغيرات البيانات

AI Engineering Track · SDAIA Academy · DEV-DAT-203 · Level 200

REPLACE: one line under the title: what participants can do after the course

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
| Day 1 | REPLACE: the theme of this unit, in a few words | REPLACE: the title of Session 1; REPLACE: the title of Session 2; REPLACE: the title of Session 3; REPLACE: the title of Session 4 | [`slides/day1.html`](slides/day1.html) |
| Day 2 | REPLACE: the theme of this unit, in a few words | REPLACE: the title of Session 1; REPLACE: the title of Session 2; REPLACE: the title of Session 3; REPLACE: the title of Session 4 | [`slides/day2.html`](slides/day2.html) |
| Day 3 | REPLACE: the theme of this unit, in a few words | REPLACE: the title of Session 1; REPLACE: the title of Session 2; REPLACE: the title of Session 3; REPLACE: the title of Session 4 | [`slides/day3.html`](slides/day3.html) |
| Day 4 | REPLACE: the theme of this unit, in a few words | REPLACE: the title of Session 1; REPLACE: the title of Session 2; REPLACE: the title of Session 3; REPLACE: the title of Session 4 | [`slides/day4.html`](slides/day4.html) |
| Capstone | Capstone project presentations |  | [`slides/capstone.html`](slides/capstone.html) |
<!-- /academy:units -->

## Case study

**REPLACE: the name of the fictional organisation every lab works on.** REPLACE: two sentences on the case study and its synthetic data

<!-- academy:labs -->
## Labs

Every lab is a page in `labs/`, opened from the course page and from the lab slide of its session.

| | Session | Lab | File |
|---|---|---|---|
| 1.1 | Day 1 · Session 1 | REPLACE: what participants build in lab 1.1 | [`D1_1.html`](labs/D1_1.html) |
| 1.2 | Day 1 · Session 2 | REPLACE: what participants build in lab 1.2 | [`D1_2.html`](labs/D1_2.html) |
| 1.3 | Day 1 · Session 3 | REPLACE: what participants build in lab 1.3 | [`D1_3.html`](labs/D1_3.html) |
| 1.4 | Day 1 · Session 4 | REPLACE: what participants build in lab 1.4 | [`D1_4.html`](labs/D1_4.html) |
| 2.1 | Day 2 · Session 1 | REPLACE: what participants build in lab 2.1 | [`D2_1.html`](labs/D2_1.html) |
| 2.2 | Day 2 · Session 2 | REPLACE: what participants build in lab 2.2 | [`D2_2.html`](labs/D2_2.html) |
| 2.3 | Day 2 · Session 3 | REPLACE: what participants build in lab 2.3 | [`D2_3.html`](labs/D2_3.html) |
| 2.4 | Day 2 · Session 4 | REPLACE: what participants build in lab 2.4 | [`D2_4.html`](labs/D2_4.html) |
| 3.1 | Day 3 · Session 1 | REPLACE: what participants build in lab 3.1 | [`D3_1.html`](labs/D3_1.html) |
| 3.2 | Day 3 · Session 2 | REPLACE: what participants build in lab 3.2 | [`D3_2.html`](labs/D3_2.html) |
| 3.3 | Day 3 · Session 3 | REPLACE: what participants build in lab 3.3 | [`D3_3.html`](labs/D3_3.html) |
| 3.4 | Day 3 · Session 4 | REPLACE: what participants build in lab 3.4 | [`D3_4.html`](labs/D3_4.html) |
| 4.1 | Day 4 · Session 1 | REPLACE: what participants build in lab 4.1 | [`D4_1.html`](labs/D4_1.html) |
| 4.2 | Day 4 · Session 2 | REPLACE: what participants build in lab 4.2 | [`D4_2.html`](labs/D4_2.html) |
| 4.3 | Day 4 · Session 3 | REPLACE: what participants build in lab 4.3 | [`D4_3.html`](labs/D4_3.html) |
| 4.4 | Day 4 · Session 4 | REPLACE: what participants build in lab 4.4 | [`D4_4.html`](labs/D4_4.html) |
<!-- /academy:labs -->

## Capstone

A streaming pipeline for a new event source with a replay-based correctness suite, latency and cost measurements and a decision record, defended in ten minutes

**Submission:** REPLACE: what participants submit and how: a public repository link, or a shared folder for a course without code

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

- REPLACE: every source the course cites, with its address, in course.json under "sources"; this list is written from there
<!-- /academy:sources -->

### National references

- Personal Data Protection Law (PDPL): REPLACE: the address of the official text
- NDMO Data Management and Personal Data Protection Standards: REPLACE: the address of the official text
