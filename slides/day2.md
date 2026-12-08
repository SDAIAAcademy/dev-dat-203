---
course: "Streaming and Change Data Capture"
code: "DEV-DAT-203"
version: "2027.1.0"
deck: "day2"
day: 2
language: "en"
view: "trainee"
source: "https://sdaiaacademy.github.io/dev-dat-203/slides/day2.html"
---

# Streaming and Change Data Capture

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
