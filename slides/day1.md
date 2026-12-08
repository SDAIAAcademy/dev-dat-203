---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
deck: "day1"
day: 1
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/slides/day1.html"
---

# Streaming and Change Data Capture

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
