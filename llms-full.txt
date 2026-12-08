---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
scope: "course"
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/"
---

# Streaming and Change Data Capture

Build an event pipeline that keeps each order's events in order, captures a database's changes, counts late events correctly, survives crashes without double counting and serves fresh views at a known cost

Participants build the event backbone of a fictional delivery company. They publish order and courier events to a partitioned log, capture changes from the payments database without touching its code, and process both streams with event-time windows, watermarks and keyed state. They make the pipeline survive crashes and duplicate deliveries without double counting, write results into an open table format and serve a low-latency view in streaming SQL. Generators replay synthetic events, some late, out of order or duplicated.

- **Audience:** Practitioners. Software, data and analytics engineers, BI developers and data modellers who move data from source systems to the people, models and agents that use it.
- **Prerequisites:** DEV-DAT-201 Modern Data Engineering; Runs multi-service applications with containers on a laptop; A laptop with about 16 GB of memory for the container stack, or a provided remote workspace
- **Case study:** The same-day delivery company: A courier company in one unnamed city that collects parcels and documents from shops and offices and delivers them the same day, in zones Z01 to Z12. Every lab replays its synthetic events, generated from a seed: orders, courier shifts and deliveries, some late, out of order or sent twice; a payments database under load; and, in the capstone, a new source, its parcel lockers. Merchants, couriers, customers and lockers are codes, and people are roles.

## Outcomes

- LO1 (Awareness): Distinguish logs from queues and the three delivery guarantees, and state what each costs, given five described integration needs
- LO2 (Applied): Configure a partitioned log with keys, schemas and consumer groups that preserve per-entity ordering, given order and courier producers
- LO3 (Applied): Implement log-based change data capture, including deletes and schema changes, given a payments database under synthetic load
- LO4 (Applied): Implement event-time windows with watermarks and keyed state, and compare them with a batch recomputation, given a replay with late and out-of-order events
- LO5 (Performance): Build a stream into an open table format that loses and duplicates nothing after a crash, given an injected crash and duplicate redelivery
- LO6 (Performance): Decide between streaming, micro-batch and batch from latency, cost and correctness evidence, given three business requests and the measured pipeline

## Day 1: Logs, queues and events

Four sessions on the log: delivery guarantees, partitions and keys, consumer groups, and event schemas

#### [day1#title] Logs, queues and events

*SDAIA Academy · Streaming and Change Data Capture*

Day 1: Four sessions on the log: delivery guarantees, partitions and keys, consumer groups, and event schemas

AI Engineering Track · 4 teaching days + capstone day · 4 sessions · 4 labs · DEV-DAT-203

#### [day1#agenda] Logs, queues and events

*Today*

- **Session 1 · Logs, queues and delivery guarantees**: A queue forgets what it delivered; a log keeps it for every reader. Three guarantees, and what each costs
- **Session 2 · Partitions, keys and offsets**: The partition is the unit of order and of parallel work; the key decides which partition an event joins
- **Session 3 · Consumer groups**: A group shares the partitions among its members; committed offsets decide what a crash repeats
- **Session 4 · Event schemas and compatibility**: A registry checks each new schema against the old ones, so producers and consumers can change at different times

#### [day1#setup-check] Two tools, and one command that proves they work

*Before the first lab*

- **uv** runs Python and installs the one library the labs use
- **git** fetches the course and keeps your capstone's history
- An editor with a terminal beside it, open in the course folder
- No container stack: the kit's stand-ins run in plain Python

```bash
# file: terminal
uv --version
git clone https://github.com/SDAIAAcademy/dev-dat-203
cd dev-dat-203
git config core.longpaths true
uv run --project labs labs/kit/lab.py list
```

> **Proof.** `lab.py list` prints sixteen labs and the capstone starter. Every lab starts from its own supplied state, so a lab you miss never blocks the next one.

### Session 1: Logs, queues and delivery guarantees

#### [day1#s1] Logs, queues and delivery guarantees

*Session 1*

- Tell a queue from a log by what happens to a message after it is read
- Say which delivery guarantee a consumer gets from the order of its two steps, process and commit
- Choose a stream type and a guarantee for an integration need, and name its cost

#### [day1#the-case] A same-day delivery company runs on events

*The case*

- Shops and offices order a pickup; a courier delivers it the same day, in zones Z01 to Z12
- Every step is an event: order created, courier assigned, picked up, delivered, cancelled
- A separate payments database authorises, captures and refunds
- Dispatch, billing and analytics need these events, fresh and exact

- **What goes wrong today.** A nightly export misses refunds made and reversed in the same day; the dispatch screen counts a delivery twice after a restart; a late event lands in the wrong hour.

> **All synthetic.** Merchants, couriers, customers and lockers are codes such as `M-003` or `C-0042`; people are roles; the city has no name.

#### [day1#events-are-facts] An event is a fact that already happened, with the time it happened

*Events*

```json
// file: an event
{"event_id": "E-000731",
 "type": "picked_up",
 "order_id": "O-000214",
 "courier_id": "C-0042",
 "zone": "Z05",
 "event_time": 1260}
```

- Named in the past tense; never changed after it is written
- An id of its own, so a repeat can be recognised
- The time it happened, which is not the time it arrives

#### [day1#queue-or-log] A queue hands each message to one worker; a log keeps every event for every reader

*Two shapes*

- **Queue.** A message is removed once a worker acknowledges it. Workers share the load; a reader that arrives later sees only what is left. Good for tasks.
- **Log.** Events are appended and kept for a retention period. Each reader keeps its own position and can read again from any kept offset. Good for facts many systems need.

The question to ask: will a second reader, or the same reader next month, need what was already read?

#### [day1#three-guarantees] Three guarantees, named by what a crash can do

*Delivery guarantees*

- **At most once.** A crash can lose a message; nothing is handled twice.
- **At least once.** A crash can repeat a message; nothing is lost. Kafka's default.
- **Exactly once, as an effect.** Messages may still repeat, but the result counts each once: the sink recognises repeats or commits with its position.

#### [day1#commit-order] The order of two steps decides the guarantee: handle, and record your position

*Where the guarantee comes from*

- **Commit first, then send.** A notification sender with ten messages dies between the steps on the fourth. It restarts after message 4: message 4 is never sent.
- **Send first, then commit.** Same crash. It restarts at message 4 and sends it again: eleven sends, message 4 twice, none lost.

> **The cost.** At most once costs data; at least once costs repeats that someone downstream must absorb.

#### [day1#what-each-costs] Each guarantee is paid for somewhere

*Cost*

| Guarantee | Paid with |
| --- | --- |
| At most once | Lost events; cheapest, lowest latency |
| At least once | Retries and repeats; every consumer must tolerate a second copy |
| Exactly-once effect | An idempotent or transactional sink, kept state of what was applied, and slower commits |

#### [day1#tool-slots] Six capability slots; the course kit stands in for each

*Tools*

| Slot | Examples | In the labs |
| --- | --- | --- |
| Distributed log | Apache Kafka, a Kafka-compatible broker | the kit's partitioned log |
| Change data capture | Debezium, database-native logical replication | a change journal in the payments database |
| Schemas with a registry | Apache Avro, Protocol Buffers | Avro through fastavro |
| Stream processor, streaming SQL | Apache Flink, Spark Structured Streaming | your own operators |
| Open table format | Apache Iceberg, Delta Lake | a table with a commit log |
| Local multi-service environment | Docker Compose, Podman | none needed |

#### [day1#ai-policy] Where an assistant may help, and where it may not

*AI policy*

- **AI-off.** The supervised check, and the windows labs of Day 3.
- **AI-tutor.** The other labs: an assistant may explain; you write the code.
- **AI-full.** The capstone, defended live: you explain every line, including generated ones.

Only Public data goes into an assistant: the course's synthetic data qualifies; a real payments table never does.

#### [day1#check-guarantee] Which shape and guarantee fit this need?

*Checkpoint*

**Question:** Every refund must reach finance; an audit service starting next quarter must read the year's refunds. A refund recorded twice is wrong.

- A. A queue, at least once, with finance dropping refunds it has already recorded
- B. A log, at most once, so no refund is ever recorded twice
- C. A log kept for the year, at least once, each refund applied once by its id
- D. A log kept for the year, at least once, and nothing else

#### [day1#lab-1-1] Addition: one stream as a queue and as a log

Lab 1.1 · 30 min

Send the same order events through a queue and a log, crash a consumer between its two steps, and fill the choice table for five integration needs

[D1_1_queue_and_log.html](https://sdaiaacademy.github.io/dev-dat-203/labs/D1_1_queue_and_log.html)

- [ ] Start the lab; run the given queue and log (5 min)
- [ ] Write consume() in both commit orders (10 min)
- [ ] Crash every 50 events; count what is lost and what is repeated (5 min)
- [ ] Fill choices.json for the five needs (7 min)
- [ ] Run the check (3 min)
- [ ] ✱ Stretch: Add a sixth need from the case and argue its row with a neighbour

### Session 2: Partitions, keys and offsets

#### [day1#s2] Partitions, keys and offsets

*Session 2*

- Pick a key that keeps each entity's events in order
- Read a partition's offsets and say what retention removes
- Spot a hot partition from the record counts

#### [day1#partition-unit] A topic is split into partitions; order holds inside a partition, not across them

*Partitions*

1. **Partition 0** offsets 0, 1, 2, 3 …
2. **Partition 1** offsets 0, 1, 2 …
3. **Partition 2** offsets 0, 1, 2, 3, 4 …

- Each partition is an append-only sequence with its own offsets
- Partitions are read in parallel, so two partitions' events interleave in any order
- More partitions, more parallel readers; one partition, one reader per group at a time

#### [day1#key-to-partition] The key picks the partition, so all events of one key stay in order

*Keys*

| Key | of 6 partitions | of 8 partitions |
| --- | --- | --- |
| M-003 | 5 | 3 |
| M-011 | 0 | 6 |
| M-017 | 3 | 3 |
| M-020 | 1 | 3 |

- Partition = hash(key) modulo the number of partitions
- Same key, same partition, as long as the count does not change
- No key: records are spread for balance, and order between them is lost

#### [day1#choose-the-key] Key by the entity whose events must stay in order, and nothing coarser

*Choosing the key*

- **Fine enough to spread.** Many keys of similar size spread evenly over the partitions.
- **Coarse keys make hot partitions.** A few large keys send most of the traffic to a few partitions, and the busiest one sets the pace for all.

Ask: whose events would be wrong if read out of order? That entity is the key.

#### [day1#offsets] An offset is a position in one partition; a reader's progress is the next offset it will read

*Offsets*

- Offsets only grow; a record keeps its offset for as long as it is kept
- Each partition has a start offset (the oldest kept) and an end offset (the next to be written)
- A reader stores "next offset to read" per partition; restarting there resumes the work

> **Off by one.** Storing the offset of the record just handled, rather than the next, repeats that record at every restart.

#### [day1#retention] Retention decides how far back a reader can go

*Retention*

- **Delete by time or size.** Old records are removed after a period or above a size; the partition's start offset moves forward.
- **Compact by key.** Only the latest record of each key is kept; a record with an empty value, a tombstone, removes the key after a delay.

A consumer that falls behind the start offset has lost data: retention is a promise to your slowest reader.

#### [day1#producer-settings] A producer's retries can repeat a record unless the broker recognises them

*The producer*

- **Acknowledgement from all in-sync replicas**: the write survives a broker's loss
- **Retries**: a timeout does not say whether the write happened, so the producer sends again
- **Idempotent producer**: the broker drops a retried batch it already has, per partition

> **Not the whole story.** The idempotent producer stops repeats from its own retries, not a second send by your application after a restart: that is Day 4's work.

#### [day1#more-partitions] Adding partitions later moves keys, and in-flight order with them

*Growth*

After the change, new records of a key may go to another partition while older ones are still being read from the old one.

- Size the partition count for the parallel readers you expect, with room
- If you must grow, drain first or accept a window of disorder

#### [day1#check-key] Which key for the merchant statement events?

*Checkpoint*

**Question:** Each merchant's statement events (opened, line added, line corrected, closed) must be read in order by parallel consumers. There are 24 merchants of similar size and six partitions.

- A. The merchant id
- B. The statement line id
- C. The merchant's zone
- D. No key, for the best balance

#### [day1#lab-1-2] Producers, partitions and consumer groups (part 1 of 3)

Lab 1.2 · 35 min

Produce the order and courier events with a key of your choice, compare three keyings for order and balance, and apply retention

[D1_2_keys_and_partitions.html](https://sdaiaacademy.github.io/dev-dat-203/labs/D1_2_keys_and_partitions.html)

- [ ] Start the lab; read the producer and the topic settings (5 min)
- [ ] Write key_for() and produce_all() (12 min)
- [ ] Compare keying by order, by zone and with no key (8 min)
- [ ] Apply retention at the end of the hour; read what is left (5 min)
- [ ] Run the check (5 min)
- [ ] ✱ Stretch: Find the busiest key and its partition: would more partitions help it?

### Session 3: Consumer groups

#### [day1#s3] Consumer groups

*Session 3*

- Explain how a group shares partitions and what a rebalance moves
- Commit offsets so that a member's crash repeats records rather than losing them
- Read lag per partition and say what it means

#### [day1#group-shares] A group shares the partitions: each partition has one reader in the group at a time

*Consumer groups*

- **Inside a group.** The work is divided: queue-like. Three members, six partitions: two partitions each.
- **Across groups.** Every group reads everything: log-like. The dispatch screen and billing are two groups.

#### [day1#committed-offsets] The group remembers, per partition, the next offset to read

*Committed offsets*

- A member commits after handling a batch, not after every record: commits cost a write
- Whatever was handled after the last commit is handled again by the next reader
- The commit interval is the size of the repeat after a crash

> **The rule of Session 1, scaled up.** Handle, then commit: at least once. The batch size sets how much "at least" can be.

#### [day1#rebalance] When a member joins or dies, the group moves its partitions to the others

*Rebalance*

1. **Before** m1: 0, 1 · m2: 2, 3 · m3: 4, 5
2. **m3 dies** its last batch was handled, not committed
3. **After** m1: 0, 1, 2 · m2: 3, 4, 5, from the committed offsets

The partitions move whole, so each key still has one reader; the uncommitted records are read again.

#### [day1#lag] Lag is how far a group is behind the end of each partition

*Lag*

- Lag = end offset minus committed offset, per partition
- Growing lag: the group handles less than arrives; steady lag: it keeps up
- Lag in records is not lag in seconds: compare the oldest unread event's time with now

#### [day1#order-under-parallel] Per-key order survives parallel consumers; global order does not

*Order*

- **Kept.** Each order's events in the order they were written, because one partition holds them and one member reads it.
- **Not kept.** The order between two orders' events; the order of events by time across partitions.

If something needs a global order, it needs one partition, and gives up parallel reading for it.

#### [day1#members-limit] A group cannot use more members than partitions

*Scaling*

- Six partitions: a seventh member waits idle, ready to take over
- A slow handler is helped by more partitions and members; a hot key is not
- Work inside one key can be parallel only if order inside the key does not matter

#### [day1#check-commit] What happens to these records?

*Checkpoint*

**Question:** A billing member commits every 50 records, after handling them. It handles records 200 to 237 of its partition, then its process is killed. Another member takes over the partition.

- A. Records 200 to 237 are lost, because the member that handled them is gone and nobody reads them again
- B. The new member starts at record 238
- C. The new member starts the partition again from offset 0
- D. The new member starts at record 200, and records 200 to 237 are handled twice

#### [day1#lab-1-3] Producers, partitions and consumer groups (part 2 of 3)

Lab 1.3 · 35 min

Three consumer processes share the orders topic; one dies with records it has not committed; the other two take over and per-key order holds

[D1_3_consumer_groups.html](https://sdaiaacademy.github.io/dev-dat-203/labs/D1_3_consumer_groups.html)

- [ ] Start the lab; read the group and offset calls (5 min)
- [ ] Write consume_member() (13 min)
- [ ] Run three members, then two after one dies (7 min)
- [ ] Read the per-key order evidence and the lag (5 min)
- [ ] Run the check (5 min)
- [ ] ✱ Stretch: Make the member commit before it processes: what does the evidence show now?

### Session 4: Event schemas and compatibility

#### [day1#s4] Event schemas and compatibility

*Session 4*

- Register a schema and read records written with an older version
- Say whether a change is backward, forward or fully compatible
- Order the upgrade of producers and consumers for a compatibility mode

#### [day1#why-schemas] Producers and consumers change at different times; the schema is their contract

*Schemas*

- A log keeps old records: today's consumer reads last month's events
- Each side deploys on its own schedule: a producer may be ahead of a consumer, or behind it
- A schema says which fields exist, their types and their defaults

#### [day1#registry] Each record carries a schema id; the registry checks each new version before it is used

*The registry*

1. **Producer** registers its schema, gets an id
2. **Record** schema id + encoded bytes
3. **Consumer** fetches the writer's schema by id, reads with its own

A new version that breaks the subject's compatibility rule is refused at registration, before any record is written with it.

#### [day1#compatibility-modes] Backward, forward, full: who can read whom

*Compatibility*

| Mode | Guarantees | Upgrade first |
| --- | --- | --- |
| BACKWARD (the registry's default) | the new schema reads data written with the previous one | consumers |
| FORWARD | the previous schema reads data written with the new one | producers |
| FULL | both | either, in any order |

The transitive variants check against every earlier version, not only the last.

#### [day1#resolution] Reading with a different schema follows three rules

*Avro resolution*

- A field the writer has and the reader does not: ignored
- A field the reader has and the writer does not: the reader's default; no default, an error
- Fields are matched by name: a rename is a removal plus an addition

> **So.** Add fields with defaults; remove only fields that had defaults; never rename in place.

#### [day1#upgrade-order] The mode tells you which side to upgrade first

*Order of deployment*

- **BACKWARD.** Deploy the consumers with the new schema, then the producers. Until then, new consumers read old records with defaults.
- **FORWARD.** Deploy the producers first: old consumers ignore the new fields they do not know.

#### [day1#merchant-rename] The merchant team wants "category" renamed to "segment"

*A worked example*

- **As proposed.** Drop `category`, add `segment` without a default: a new reader cannot read old records, and an old reader cannot read new ones. Refused under BACKWARD and FORWARD.
- **Made compatible.** Keep `category`; add `segment` with a default. Producers fill both for a while; consumers move to `segment`; a later version drops `category` once no reader needs it.

#### [day1#check-compat] Which change does the registry accept under BACKWARD?

*Checkpoint*

**Question:** The merchant event schema has fields merchant_id, zone and category. Which new version passes a BACKWARD check against it?

- A. Add opened_on, with no default
- B. Add payout_day, with the default 1
- C. Rename zone to zone_code
- D. Change zone from a string to an integer

#### [day1#lab-1-4] Producers, partitions and consumer groups (part 3 of 3)

Lab 1.4 · 35 min

Register the courier event schema, evolve it with compatible changes, see the registry refuse a breaking proposal, and read old and new records with both readers

[D1_4_schemas.html](https://sdaiaacademy.github.io/dev-dat-203/labs/D1_4_schemas.html)

- [ ] Start the lab; register v1 and read the proposal (5 min)
- [ ] Write evolve(): v2 and v3 (14 min)
- [ ] Try the proposal; read the refusal (6 min)
- [ ] Read old and new records with both readers (5 min)
- [ ] Run the check (5 min)
- [ ] ✱ Stretch: Set the subject to FULL and try your v3 again: what does it need?

#### [day1#wrap-up] What today built

*Day 1*

- A log, not a queue, for facts several systems need; at least once, with repeats to absorb
- Keys by entity for per-key order; partitions for parallel readers; retention as a promise
- Groups that share partitions and repeat what was not committed
- Schemas that change without breaking readers, checked before use

> **Tomorrow.** The payments database's changes, captured from its log without touching its code. Self-study tonight, 30 minutes: the stretch task of one of today's labs, and the practice questions on Day 1.

## Day 2: Change data capture

Capture a payments database's changes from its log: deletes, snapshots, schema changes, personal data and the outbox

#### [day2#title] Change data capture

*SDAIA Academy · Streaming and Change Data Capture*

Day 2: Capture a payments database's changes from its log: deletes, snapshots, schema changes, personal data and the outbox

AI Engineering Track · 4 teaching days + capstone day · 4 sessions · 4 labs · DEV-DAT-203

#### [day2#agenda] Change data capture

*Today*

- **Session 1 · Log-based versus query-based capture**: Polling sees the states that happen to be there when it looks; the database's log sees every change
- **Session 2 · Snapshots, deletes and schema changes**: Start from a snapshot without a gap, carry deletes as tombstones and follow a column added mid-stream
- **Session 3 · Personal data in change streams**: A change stream copies personal data as it changes: mask at capture, propagate erasure, keep the log only as long as the purpose needs
- **Session 4 · The outbox pattern**: Write the order and its event in one transaction, and let a relay publish the event

#### [day2#review-day1] Which consumer output proves per-key order?

*Review of Day 1*

**Question:** Two members of a group read a topic of merchant events keyed by merchant id. Which evidence shows that per-key order held?

- A. Every member's output is sorted by event time across all merchants, so no event is out of place
- B. Both members together handled as many records as the topic holds
- C. Each merchant's offsets appear in increasing order, whichever member read them
- D. The group's lag is zero on every partition at the end

#### [day2#recap-change-feed] You have merged a change feed into a history table; today you produce the feed

*From DEV-DAT-201*

- **Already known.** A feed of inserts, updates and deletes, merged into current-state and history tables with slowly changing dimensions.
- **New today.** Where that feed comes from: the database's own log, read without touching the application, with every intermediate state and every delete.

### Session 1: Log-based versus query-based capture

#### [day2#s1] Log-based versus query-based capture

*Session 1*

- Show what polling on a timestamp column misses
- Read a change event: operation, before, after, position and transaction
- Explain what a replication slot holds back, and what that costs

#### [day2#what-is-cdc] Change data capture turns every committed change of a table into an event

*Change data capture*

- Each insert, update and delete, in commit order, with the row before and after
- Downstream systems follow the table without querying it
- The application that owns the table is not changed

#### [day2#polling] Polling asks the table, every few seconds, what changed since last time

*Query-based capture*

```sql
-- file: poll.sql
SELECT * FROM merchant_contracts
WHERE updated_at > :last_seen
ORDER BY updated_at;
```

- Easy to write; needs only read access and an `updated_at` column
- Sees each row as it is when the query runs
- Loads the source with a query on every interval

#### [day2#polling-misses] A state that lasts less than the interval, and every delete

*What polling cannot see*

1. **Poll** contract K is draft
2. **Between polls** K becomes active, then suspended
3. **Poll** K is suspended: "active" never seen
4. **Between polls** contract J is deleted
5. **Poll** no row to return: J lives on downstream

A shorter interval misses fewer states and costs more queries; no interval sees a delete.

#### [day2#transaction-log] The database already writes every change to its log before it commits

*Log-based capture*

- The write-ahead log records each change in commit order, for crash recovery
- Logical decoding turns it into row changes a reader can use
- A replication slot is the reader's position in that log: a log sequence number

> **In the kit.** A stand-in for that log: a change journal with a position (`lsn`) and a transaction id for each change, written inside the database by its own triggers, never by the service.

#### [day2#change-event] A change event carries the operation, the row before and after, and where it came from

*Anatomy*

```json
// file: a change event
{"op": "u",
 "before": {"contract_id": "K-07"},
 "after": {"contract_id": "K-07",
           "status": "active"},
 "source": {"lsn": 5120, "xid": 88}}
```

| op | meaning |
| --- | --- |
| c | create (insert) |
| u | update |
| d | delete |
| r | read, during a snapshot |

#### [day2#slot-cost] A slot holds the database's log until the reader confirms it

*The cost*

A stopped connector makes the database keep its log: disk fills on the source, not on your side.

- Monitor the slot's lag like a consumer group's lag
- Drop slots that no reader will come back to

#### [day2#without-touching] Capture without touching the service's code

*The constraint*

- **Needs.** A database role allowed to read the log, a slot, and the tables published.
- **Does not need.** A change to the payments service, its queries or its release plan.

#### [day2#tables-in-the-stream] Changes arrive in commit order, grouped by transaction

*Order*

- Two updates in one transaction share a transaction id
- A transaction that is rolled back never appears
- Partition the change topic by primary key: each row's changes stay in order

#### [day2#check-polling] What does the poller report?

*Checkpoint*

**Question:** A poller runs every 30 seconds on updated_at. Within one interval, contract K goes from draft to active to suspended, and contract J is deleted.

- A. K active, then K suspended, and J deleted
- B. K suspended only; nothing about J
- C. K suspended, and J deleted
- D. Nothing at all, since the poller missed the interval's changes

#### [day2#lab-2-1] Capture changes from a payments database (part 1 of 3)

Lab 2.1 · 30 min

Run the payments service under load, capture it by polling and from its change journal, and count what polling never saw

[D2_1_poll_or_log.html](https://sdaiaacademy.github.io/dev-dat-203/labs/D2_1_poll_or_log.html)

- [ ] Start the lab; run the payments workload (4 min)
- [ ] Write poll() (8 min)
- [ ] Write read_log() (10 min)
- [ ] Compare both captures with the truth (5 min)
- [ ] Run the check (3 min)
- [ ] ✱ Stretch: Poll twice as often: which misses remain, and why?

### Session 2: Snapshots, deletes and schema changes

#### [day2#s2] Snapshots, deletes and schema changes

*Session 2*

- Take a snapshot and stream from its position with no gap and no overlap
- Carry deletes downstream as tombstones
- Apply a column added mid-stream in the replica

#### [day2#why-snapshot] The log does not go back forever: a new connector starts with a snapshot

*Starting late*

The database recycles its old log; the table's current rows are the only full record. Read them first, then follow the log.

#### [day2#snapshot-position] Read the log position first, then the rows, then stream from that position

*Snapshot, then stream*

1. **1 · Position** note where the log is now
2. **2 · Snapshot** read every row, page by page, while writes go on
3. **3 · Stream** every change after the noted position

> **Order matters.** Noting the position after the snapshot loses every change made while it was read.

#### [day2#overlap-harmless] Seen twice is harmless when each change is applied as "the row is now this"

*Overlap*

- A snapshot row and a later change of the same row: the later one wins
- Applying the same after image twice gives the same table
- A gap cannot be repaired; an overlap repairs itself

#### [day2#deletes-tombstones] A delete is an event too, followed by a tombstone for compacted topics

*Deletes*

- **The delete event.** `op: d`, with the before image (at least the key). Consumers remove the row.
- **The tombstone.** Same key, empty value. Compaction then drops every earlier record of that key, and later the tombstone itself.

#### [day2#schema-change] A column added mid-stream appears in the after images from that point on

*Schema changes*

- The change stream carries the new column; older events do not have it
- The consumer adds the column when it first sees it, with no value for earlier rows
- Publish the schema change itself, so that consumers can act before the first new row

#### [day2#replay-proof] Replay the topic alone into an empty table and compare checksums with the source

*The proof*

1. **Topic** offset 0 to the end
2. **Replay** upsert r, c, u; delete on d; skip tombstones
3. **Compare** checksum of the replica = checksum of the table

Equal checksums prove that the stream lost nothing, repeated nothing harmful and kept the schema change.

#### [day2#check-snapshot] What did this connector lose?

*Checkpoint*

**Question:** A connector snapshots the contracts table from position 900 to 950 while writes continue, then notes the position 950 and streams after it.

- A. Nothing: the snapshot read every row
- B. The changes after position 950, because the stream starts too late to see them
- C. Only the deletes made during the snapshot
- D. Changes made between 900 and 950 to rows whose page was already read

#### [day2#lab-2-2] Capture changes from a payments database (part 2 of 3)

Lab 2.2 · 35 min

Snapshot the payments table while it changes, stream from the position read before the snapshot, and replay into a replica whose checksum matches the source

[D2_2_snapshot_and_replay.html](https://sdaiaacademy.github.io/dev-dat-203/labs/D2_2_snapshot_and_replay.html)

- [ ] Start the lab; read the change event format (4 min)
- [ ] Write snapshot_then_stream() (13 min)
- [ ] Write replay() with deletes and the new column (10 min)
- [ ] Compare the checksums (3 min)
- [ ] Run the check (5 min)
- [ ] ✱ Stretch: Read the position after the snapshot instead of before: which changes go missing?

### Session 3: Personal data in change streams

#### [day2#s3] Personal data in change streams

*Session 3*

- Mask personal fields at capture with a keyed hash
- Propagate an erasure downstream through a compacted topic
- Set topic retention to match the stated purpose

#### [day2#copies-personal-data] A change stream copies personal data, every time it changes, to every reader

*Personal data*

- The payer's phone and e-mail travel with every update of the payment
- Each consumer may keep its own copy, for as long as it likes
- An erasure in the source does not erase the copies already made

#### [day2#responsible-use] The course's rule

*Responsible use*

> Change streams copy personal data as it changes, so participants mask personal fields at capture, propagate deletions downstream and set log retention to match the stated purpose.

#### [day2#mask-at-capture] Replace personal fields before the first write to the log

*Mask at capture*

- **Keyed hash.** An HMAC with a secret key: equal values still match, so joins work; without the key nobody can guess the value back.
- **Plain hash.** Anyone can hash every possible phone number and look the result up: a plain hash of a small space is not masking.

Masked at capture, the raw value never reaches the log, so no consumer, backup or replay can leak it.

#### [day2#drop-entirely] A field no consumer needs is dropped, not masked

*Minimise*

A card token has no use downstream of payments: masking it still copies something; dropping it copies nothing.

#### [day2#erasure] Propagate an erasure downstream with the change itself, then let compaction remove the old records

*Erasure*

1. **Source** the customer's contact set to empty
2. **Stream** an update with the empty value, key by key
3. **Compaction** older records of those keys are dropped

Until compaction runs, the old masked values are still in the log: the delay is part of what you promise.

#### [day2#retention-purpose] Keep the log as long as the stated purpose needs, and no longer

*Retention*

| Purpose | Topic settings |
| --- | --- |
| Reconcile for seven days | compact by key; delete after seven days; tombstones kept a day |
| Replay to rebuild a replica | compact by key: the latest state of each row is enough |
| Audit of every change | a separate, access-controlled store, not the shared topic |

#### [day2#before-images] A full before image copies the old values again

*Before images*

With the full row in "before", every update re-publishes the previous contact details, the erased ones included.

- In PostgreSQL the default before image holds the key only; other databases differ, so check yours
- Ask for full before images only for tables without personal fields

#### [day2#check-erasure] Which design meets the rule for a merchant contacts table?

*Checkpoint*

**Question:** Merchant contact names and phones change; finance needs to match merchants across systems for 30 days.

- A. Publish the raw values and let each consumer mask them
- B. A plain hash of the phone, kept on a compacted topic forever
- C. A keyed hash at capture, the name dropped, compacted, nothing kept past 30 days
- D. Drop the phone and the name entirely, and keep every other field of the table for a year

#### [day2#lab-2-3] Capture changes from a payments database (part 3 of 3)

Lab 2.3 · 35 min

Mask payer contacts and drop card tokens at capture, carry the erasure request downstream, and set compaction and retention so the old values leave the log

[D2_3_personal_data.html](https://sdaiaacademy.github.io/dev-dat-203/labs/D2_3_personal_data.html)

- [ ] Start the lab; create .env from the example; read the erasure request (4 min)
- [ ] Write mask() (10 min)
- [ ] Write configure_topic() (8 min)
- [ ] Run capture and compaction; read the evidence (8 min)
- [ ] Run the check (5 min)
- [ ] ✱ Stretch: Plan a rotation of the masking key: what happens to joins on the masked field?

### Session 4: The outbox pattern

#### [day2#s4] The outbox pattern

*Session 4*

- Explain the dual-write problem
- Write a row and its event in one database transaction
- Relay outbox rows at least once and say what consumers must do about repeats

#### [day2#dual-write] Writing to the database and then to the log is two writes, and a crash can split them

*When you own the service*

- **Commit, then publish.** A crash in between: the merchant is saved, nobody hears of it.
- **Publish, then commit.** A crash in between, or a rollback: everybody hears of a merchant that does not exist.

#### [day2#outbox] Write the row and its event in one database transaction; publish the event afterwards

*The outbox*

```sql
-- file: sign_up.sql
BEGIN;
INSERT INTO merchants (...) VALUES (...);
INSERT INTO outbox (id, aggregatetype,
  aggregateid, type, payload)
VALUES ('E-...', 'merchant', 'M-021',
  'merchant_signed_up', '{...}');
COMMIT;
```

- Both rows are saved, or neither
- A relay, or a change data capture connector, reads the outbox and publishes
- The event id travels with the event

#### [day2#relay] The relay publishes, then marks the row done: at least once

*Publishing*

- A crash after publishing and before marking: the row is published again
- Consumers drop repeats by the event id
- With log-based capture of the outbox table, the connector is the relay

#### [day2#outbox-hygiene] Keep the outbox small: remove a row once it is published

*Housekeeping*

An outbox that grows forever slows every insert and becomes a second copy of the data, personal fields included.

#### [day2#event-payload] An outbox event says what happened in business terms, not which columns changed

*Event design*

- **Outbox event.** `merchant_signed_up` with the fields consumers need, designed and versioned by the owning team.
- **Table change event.** The row before and after: exact, but shaped by the table, and it changes when the table does.

#### [day2#when-outbox] Outbox or capture of the table?

*Choosing*

| Situation | Choice |
| --- | --- |
| You cannot change the service | capture the table |
| You own the service and consumers want business events | outbox |
| Consumers need every column change for a replica | capture the table |

#### [day2#check-outbox] What does the outbox guarantee?

*Checkpoint*

**Question:** Merchant sign-ups use an outbox; the relay publishes each row, then deletes it, and sometimes crashes in between.

- A. No sign-up without its event, and possibly an event twice
- B. Every event exactly once, with nothing lost
- C. An event can be lost when the database commit fails after the relay has already published
- D. An event for a sign-up that was rolled back

#### [day2#lab-2-4] Addition: an outbox for order events

Lab 2.4 · 35 min

Place orders with a dual write and with an outbox, crash between the steps, and count lost and repeated events

[D2_4_outbox.html](https://sdaiaacademy.github.io/dev-dat-203/labs/D2_4_outbox.html)

- [ ] Start the lab; run the given dual write with crashes (5 min)
- [ ] Write place_order_with_outbox() (10 min)
- [ ] Write relay_once() (10 min)
- [ ] Compare the two runs (5 min)
- [ ] Run the check (5 min)
- [ ] ✱ Stretch: Make the consumer skip outbox ids it has seen, and show the repeats vanish

#### [day2#wrap-up] What today built

*Day 2*

- Capture from the database's log: every state, every delete, in commit order
- A snapshot joined to the stream at the right position, proven by a replay checksum
- Personal fields masked or dropped at capture, erasure carried downstream, retention set to purpose
- An outbox where you own the service: nothing lost, repeats recognisable

> **Tomorrow.** Time: event time against arrival time, windows, watermarks and state. The windows labs are AI-off.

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

## Capstone: Capstone: the parcel lockers, defended with a live kill

For each participant: six minutes of talk, during which the assessor kills a processor and the participant shows and explains the recovery, then four minutes of questions

#### [capstone#title] Capstone: the parcel lockers, defended with a live kill

*SDAIA Academy · Streaming and Change Data Capture*

Capstone: For each participant: six minutes of talk, during which the assessor kills a processor and the participant shows and explains the recovery, then four minutes of questions

AI Engineering Track · 4 teaching days + capstone day · 6 min talk and demo · 4 min Q&A · DEV-DAT-203

#### [capstone#agenda] How the day runs

*Capstone day*

- **Opening**: the rubric and the defence format
- **Supervised check**: assistant off, on paper: window outputs and failure effects from timelines
- **Final preparation**: finish the pipeline, run the suite, push
- **Defences**: six minutes with a live kill, then four of questions
- **Reviews and next steps**: peer review, the trainer's review, the follow-up task

#### [capstone#rubric] The rubric

*How the capstone is scored · 50% of the course*

| Item | Value |
| --- | --- |
| Correctness suite: replays, crashes at the worst moments | 30% |
| Recovery: after the assessor's kill, shown and explained | 25% |
| Decision record: C1 to C3 backed by measured numbers | 20% |
| Latency and cost: measured, with assumptions | 15% |
| Responsible handling: no recipient contact anywhere | 10% |

#### [capstone#format] Six minutes of talk with a live kill, then four minutes of questions

*The defence*

- **1 · The pipeline.** Your design for C1 to C3, and what your suite proves, from its last run.
- **2 · The kill.** The assessor kills your loader while it runs. You restart it and show, with counts, checksums and the run log, that nothing was lost or counted twice.
- **3 · The decision.** Your choice for each request and the numbers behind it.

> **Then four minutes of questions** on your code, including any line an assistant generated: what it does and why it is there.

#### [capstone#supervised-check] 40 minutes, on paper

*Supervised check · assistant off*

Predict window outputs and failure effects from event timelines.

#### [capstone#final-prep] Final preparation · 150 minutes

*Before the first defence*

Run your suite on your seed, run chaos and a restart yourself, and push: the repository as it stands at the end of this block is what is marked.

#### [capstone#running-order] Who defends when

*Running order*

| # | Participant | Seed | # | Participant | Seed |
| --- | --- | --- | --- | --- | --- |
| 1 |  |  | 9 |  |  |
| 2 |  |  | 10 |  |  |
| 3 |  |  | 11 |  |  |
| 4 |  |  | 12 |  |  |
| 5 |  |  | 13 |  |  |
| 6 |  |  | 14 |  |  |
| 7 |  |  | 15 |  |  |
| 8 |  |  | 16 |  |  |

#### [capstone#now-presenting] Talk, with the kill

*Now defending*

##### Questions

#### [capstone#peer-review] Run a classmate's pipeline on a fresh clone, and try to break it

*Peer review · 45 minutes*

- Clone the repository of the participant after you in the running order
- Follow its README unaided: start, load, kill it with chaos at a moment you choose, restart
- Run its suite; read its decision record against its measurements
- Write one strength, one question and one suggestion as an issue on their repository

#### [capstone#review] What the pipelines showed

*Trainer review*

- **Strongest patterns.** What several pipelines got right.
- **Common gaps.** What most pipelines would fix next.
- **One surprise.** Something nobody expected.

#### [capstone#follow-up] One new event type, and a pipeline that still holds

*Follow-up task · within two weeks*

- The trainer opens an issue on your repository: the lockers start sending a new event type
- You register the change compatibly, handle it in the loader and the views, and extend your suite
- You run the suite and one chaos kill again, and update the decision record if a number moved
- About an hour; the issue, the commits and `out/suite.json` are the record

#### [capstone#what-next] Keep going

*After the course*

- **Your repository stays yours:** the suite is the proof; keep it passing
- **Next Academy course:** DEV-DAT-204 Data Quality, Contracts and Observability: contracts between producer and consumer teams, and monitoring for the pipelines you now build

#### [capstone#thanks] Thank you

*SDAIA Academy*

Streaming and Change Data Capture
