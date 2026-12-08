"""Write assessments/bank.json from the question list below (practice questions only), and print its statistics.

    uv run --project labs labs/_tools/make_bank.py

This script is the source of the bank: edit the questions here, then run it. Same bytes on every run.
Scenarios use other parts of the delivery company (merchants, pickups, contracts, map pings) and
never a lab's own data or answer. The statistics printed at the end are the ones the README quotes:
questions per outcome, the position of the right answer, and how often it is the longest option.
"""
from __future__ import annotations

import json
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
Q: list[dict] = []


def q(qid, lo, day, session, prompt, options, correct, explanation, why, level="apply"):
    assert len(options) == 4 and len(why) == 4
    assert why[correct] == "" and all(w for i, w in enumerate(why) if i != correct), qid
    Q.append({"id": qid, "type": "single", "prompt": prompt, "options": options, "correct": [correct],
              "explanation": explanation, "misconceptions": why, "lo": lo, "day": day, "session": session,
              "level": level, "pool": "practice", "weight": 1})


# ---------------------------------------------------------------- LO1 · Day 1, Session 1
q("d1-map-pings", ["LO1"], "day1", 1,
  "Courier map pings arrive every few seconds; a lost ping is replaced by the next one, and the map shows only the newest position. Which guarantee fits?",
  ["At most once: a lost ping costs nothing",
   "At least once, so that no ping is ever lost on the way to the map",
   "Exactly-once effect, with each ping recorded in a table of applied ids",
   "At least once with retries, because a log should never lose a record"],
  0, "A lost ping is harmless and the next one supersedes it, so the cheapest guarantee is the right one.",
  ["", "Pays for retries and repeats to protect data that has no value once a newer ping arrives",
   "Builds the most expensive guarantee for an effect nobody needs exactly",
   "Treats the shape of the stream as if it dictated the guarantee"], level="understand")

q("d1-commit-after", ["LO1"], "day1", 1,
  "A contract-status consumer handles each record and only then commits its offset. It is killed after handling a record and before committing. What happens after it restarts?",
  ["The record is lost, because the consumer that handled it is gone",
   "The record is handled again: the consumer gets at least once",
   "The record is skipped, because handling it moved the offset forward",
   "Nothing changes, because commits and handling are one atomic step"],
  1, "The committed offset still points at the record, so the restart reads and handles it again.",
  ["Confuses this order of steps with commit-first, which is the order that loses records",
   "", "Assumes handling moves the offset; only the commit does",
   "Assumes a transaction that the two separate steps do not have"])

q("d1-later-reader", ["LO1"], "day1", 1,
  "Merchant sign-up events go to the welcome-mail sender today. Next quarter a risk team will need every sign-up since January. Which shape should carry them?",
  ["A queue, because the mail sender is the only reader for now",
   "A queue, with a copy of each message written to a file for later",
   "A log kept long enough for the risk team to read from January",
   "Either shape, because both delete a message once it is read"],
  2, "A later reader needs the past, which a log keeps and a queue removes once a message is acknowledged.",
  ["Designs for today's reader only; the queue removes what the risk team will need",
   "Rebuilds a log by hand, with none of its positions or replay",
   "", "A log does not delete messages when they are read"], level="understand")

q("d1-exactly-once-claim", ["LO1"], "day1", 1,
  "A tool promises 'exactly-once' processing. The merchant statement must never charge a pickup twice. What do you still check?",
  ["Nothing: the promise covers every system the results are written to",
   "That the producer never retries a send after a timeout",
   "That the log keeps its records for at least a month",
   "That the sink recognises repeats or commits with its position"],
  3, "Exactly once is an effect at the sink; a write outside the tool's transaction can still repeat.",
  ["Assumes the guarantee reaches beyond the tool into the database it writes to",
   "Producer retries are normal; the effect must be exact in spite of them",
   "Retention decides how far back one can read, not whether a charge repeats", ""], level="analyze")

# ---------------------------------------------------------------- LO2 · Day 1, Sessions 2 to 4
q("d1-key-pings", ["LO2"], "day1", 2,
  "Each courier's location updates must be read in order by the parallel consumers of the live map. Which key do you give them?",
  ["The courier id",
   "The zone the courier is in at the time of the update",
   "A random value for each update, for the best balance",
   "The update's own id, so that every record is unique"],
  0, "The courier is the entity whose updates must stay in order, and couriers are many and similar in size.",
  ["", "A courier changes zone, so its updates would move between partitions and lose their order",
   "No order would hold between a courier's updates",
   "A unique key per record spreads records evenly and keeps no entity's order"], level="understand")

q("d1-idle-members", ["LO2"], "day1", 3,
  "A consumer group reads a topic of four partitions. The team starts six members to go faster. What happens?",
  ["All six share the work, each reading two thirds of a partition",
   "Two members get no partition and wait, ready to take over",
   "The topic is split into six partitions automatically",
   "The group refuses to start until there are exactly four members"],
  1, "A partition has one reader per group, so members beyond the partition count stay idle.",
  ["A partition cannot be split between members of one group",
   "", "Partitions are added only by changing the topic, which also moves keys",
   "Groups accept any number of members; the extra ones wait"])

q("d1-forward-order", ["LO2"], "day1", 4,
  "The merchant event subject is set to FORWARD compatibility and a new version adds a field with a default. Which side is upgraded first?",
  ["The consumers, because they must understand the new field before it arrives",
   "Both at once, in one coordinated release across every team that reads or writes the subject",
   "The producers: old consumers ignore the new field",
   "Neither: FORWARD forbids adding fields"],
  2, "FORWARD means data written with the new schema is readable with the previous one, so producers go first.",
  ["That is the order for BACKWARD, where the new schema must read old data",
   "Only needed when the change is compatible in neither direction",
   "", "Adding a field is a compatible change in both directions when it has a default"])

q("d1-no-default", ["LO2"], "day1", 4,
  "Under BACKWARD compatibility, a team registers a new version of the pickup event that adds a required field picked_up_by with no default. What does the registry do?",
  ["Accepts it, because adding a field never breaks a reader",
   "Accepts it, and fills the field with an empty string in old records",
   "Accepts it with a warning, and refuses it only under FULL compatibility",
   "Refuses it: old records have no value for the field"],
  3, "BACKWARD requires the new schema to read old data, and a field without a default has no value in old records.",
  ["Holds only for fields with defaults, or under FORWARD",
   "Avro fills missing fields only from the reader's declared default",
   "BACKWARD already fails; FULL would only add the other direction", ""])

# ---------------------------------------------------------------- LO3 · Day 2
q("d2-poll-delete", ["LO3"], "day2", 1,
  "A merchant contract is deleted in the source database. A poller on updated_at runs every 10 seconds. What does the poller's replica show afterwards?",
  ["The contract, still there: a deleted row returns nothing to the query",
   "Nothing about the contract, since the poller removes rows it no longer sees",
   "The contract marked as deleted at the next poll",
   "The contract removed, but only if it was deleted within 10 seconds"],
  0, "A query sees rows that exist; a deleted row is simply absent, so the replica keeps it.",
  ["", "A poller that only asks what changed cannot tell an absent row from an unchanged one",
   "Only a soft-delete column, which changes the application, would make it visible",
   "No interval makes a delete visible to a query on updated_at"], level="understand")

q("d2-snapshot-position", ["LO3"], "day2", 2,
  "A new connector snapshots the merchant contracts table while it is being written. Where must it note the log position?",
  ["After the snapshot, so that it never sees a change twice",
   "Before the snapshot, so changes made during it are streamed",
   "Anywhere: the snapshot and the log always agree",
   "At the start of the log, so that every change since creation is replayed"],
  1, "Changes made during the snapshot are then streamed again; an overlap of upserts is harmless and a gap is not.",
  ["Avoids an overlap that is harmless and creates a gap that loses changes",
   "", "The snapshot reads rows over time, so it can miss changes to pages already read",
   "The database has recycled its old log; that is why a snapshot is needed"])

q("d2-keyed-hash", ["LO3"], "day2", 3,
  "Finance must match merchants across systems by phone number, without the number in the change stream. What do you publish at capture?",
  ["The number itself, on a topic only finance can read",
   "A plain SHA-256 of the number, which nobody can reverse to the original value",
   "A keyed hash (HMAC), with the key kept outside the code",
   "The last four digits of the number"],
  2, "Equal numbers give equal keyed hashes, so matching works, and nobody without the key can reverse them.",
  ["The raw value still reaches the log, its backups and every replay",
   "Every possible phone number can be hashed and looked up, so a plain hash is reversible",
   "", "Four digits collide across merchants and still disclose part of the number"])

q("d2-outbox-repeat", ["LO3"], "day2", 4,
  "A relay publishes each outbox row and then deletes it. It crashes after publishing a row and before deleting it. What do consumers see?",
  ["The event lost, because the relay died",
   "An event for an order that was never saved",
   "Nothing unusual: the outbox makes delivery exactly once",
   "The same event twice, with the same outbox id"],
  3, "The row is still in the outbox after the crash, so the relay publishes it again; the id lets consumers drop the repeat.",
  ["The row stays in the outbox until it is deleted, so it is published again",
   "The order and its row were committed together, so the order exists",
   "The relay's crash window makes delivery at least once", ""])

# ---------------------------------------------------------------- LO4 · Day 3
q("d3-watermark-fires", ["LO4"], "day3", 2,
  "Ten-minute windows of pickups per merchant, a bound of 45 seconds. The largest event time seen so far is 1,230 seconds. Which windows have emitted?",
  ["Both 0 to 600 and 600 to 1,200, because 1,230 is past both ends",
   "None yet, because a window waits for its allowed lateness first",
   "Only 0 to 600: the watermark is 1,185, before 1,200",
   "Only 600 to 1,200, the window that holds the newest event"],
  2, "The watermark is 1,230 minus 45, so 1,185: 0 to 600 has passed it, 600 to 1,200 ends after it.",
  ["Compares the window's end with the largest event time instead of the watermark",
   "Lateness delays closing, not the first result",
   "", "A window emits when the watermark passes its end, not when it receives the newest event"], level="analyze")

q("d3-side-output", ["LO4"], "day3", 2,
  "A pickup event arrives after its window closed: the watermark has passed the window's end plus the allowed lateness. What does a well-built job do with it?",
  ["Sends it to the side output, for reconciliation",
   "Reopens the window and emits a corrected figure for it",
   "Drops it, since a closed window cannot change",
   "Counts it in the window that is open now"],
  0, "Past the lateness the window's state is gone; the side output keeps the event for reconciliation.",
  ["", "The window's state was dropped when it closed; reopening it is what lateness was for",
   "Dropping it silently breaks the reconciliation with the batch",
   "That puts an event in a window it does not belong to, as processing time would"], level="understand")

q("d3-checkpoint-pair", ["LO4"], "day3", 3,
  "A job keeps per-merchant counts as state. What must a checkpoint hold so that a restore neither loses nor double counts?",
  ["The state only; the log's group offsets say where to resume",
   "The state and the read positions, saved together",
   "The read positions only; the state can be rebuilt from the windows",
   "The output already written, so it can be compared after the restore"],
  1, "Restoring state with the positions it was taken at makes the replayed records apply to the state as it was then.",
  ["Group offsets move independently of the state, so a crash between them double counts or loses",
   "", "Without state the job would need to replay from the very beginning",
   "Output says what was emitted, not where to resume or what the state was"])

q("d3-as-of", ["LO4"], "day3", 4,
  "Each pickup must be tagged with the merchant's contract status at the moment of the pickup. The contracts table changes during the day. Which join?",
  ["The latest status, looked up when the job runs",
   "The status at the start of the day, for every pickup",
   "The most frequent status of the day",
   "The last status at or before the pickup"],
  3, "The question is about the status at the event's time, which only an as-of join answers.",
  ["The latest status answers what the contract is now, not what it was at the pickup",
   "Ignores changes made during the day before the pickup",
   "No pickup happened under 'the most frequent' status as such", ""], level="understand")

# ---------------------------------------------------------------- LO5 · Day 4, Sessions 1 to 3
q("d4-transaction", ["LO5"], "day4", 1,
  "A processor writes pickups per merchant to a database and commits its log offsets afterwards. It can crash between the two. What makes the counts exact?",
  ["Committing the offsets before writing the counts",
   "Counts, counted ids and positions in one transaction",
   "Committing the offsets after every single record",
   "Running two copies of the processor and keeping the larger count"],
  1, "In one transaction a batch is applied with its position or not at all, and the ids drop producer repeats.",
  ["Turns repeats into losses: a crash after the commit skips the batch",
   "", "Narrows the window of repeats without closing it",
   "Two copies double the problem; neither count is exact"])

q("d4-batch-version", ["LO5"], "day4", 3,
  "A loader appends micro-batches to a table with a writer id and a version, and the table skips a version it has seen. The version is a counter kept in memory, reset to 0 when the loader starts. What goes wrong after a crash?",
  ["Nothing: a crash cannot change a version already committed",
   "The table refuses every write until the counter is reset by hand",
   "New batches reuse seen versions and are skipped",
   "Batches are written twice, because the table ignores versions after a crash"],
  2, "A batch's identity must be the same however often it is read, and grow for new ones; a counter in memory does neither.",
  ["The committed versions are fine; the new ones are the problem",
   "The table skips old versions, it does not refuse the writer",
   "", "The table keeps skipping; that is what loses the new batches"], level="analyze")

q("d4-dead-letter", ["LO5"], "day4", 2,
  "A pickup record has a merchant id that the schema cannot read. Retrying it fails every time. What should the loader do?",
  ["Retry it until it succeeds, so nothing is lost",
   "Skip it and say nothing, so the partition keeps moving",
   "Stop the whole loader until the producer fixes the record",
   "Set it aside on a dead-letter topic with the error"],
  3, "A permanent error is set aside with what is needed to investigate it, and the partition keeps moving.",
  ["A permanent error never succeeds, and every later record of the partition waits",
   "Loses the record with no trace of why the figures are short",
   "One bad record would block the whole pipeline", ""], level="understand")

q("d4-compaction", ["LO5"], "day4", 3,
  "A streaming table of pickups has thousands of small files. After compaction into a few large files, what must still be true?",
  ["The same rows; earlier versions still read as before",
   "The latest version holds fewer rows, because repeats were merged",
   "Earlier versions can no longer be read, because their files were rewritten",
   "The streaming writer must be restarted with a new writer id"],
  0, "Compaction changes which files hold the rows, not the rows; old versions keep their files until expired.",
  ["", "Compaction must not change rows, repeats included",
   "The old files stay until snapshots are expired and unreferenced files deleted",
   "Compaction is a commit of its own; the writer's identity is unchanged"], level="understand")

# ---------------------------------------------------------------- LO6 · Day 4, Session 4
q("d4-statement-mode", ["LO6"], "day4", 4,
  "Each merchant's monthly statement is read once, after the month closes, and must be reproducible if a merchant questions it. Which mode?",
  ["Streaming, so the statement is ready the moment the month ends",
   "Batch after the month closes, from a named table version",
   "Micro-batch every 15 minutes, so the statement is always nearly ready",
   "A view kept up to date by every commit, read when the month ends"],
  1, "Nobody reads it earlier, so freshness buys nothing; a named version makes it reproducible.",
  ["Holds a core all month for a figure read once",
   "", "Pays for thousands of runs to produce one figure",
   "A live view is not tied to a version, so the statement cannot be reproduced"], level="apply")

q("d4-budget", ["LO6"], "day4", 4,
  "The merchant portal must show pickups no older than 60 seconds at the 95th percentile. A micro-batch every 60 seconds gives a freshness of 56 seconds at p95 on an even stream, and refreshing the view takes 6 seconds. Does it meet the budget?",
  ["Yes: the interval of 60 seconds is exactly equal to the budget",
   "Yes: 56 seconds is under 60",
   "No: 56 plus 6 is over 60",
   "No: micro-batches can never meet a budget under a minute"],
  2, "The budget is spent along the whole path: commit freshness plus the view refresh exceeds 60 seconds.",
  ["Ignores everything after the commit, and the arrival delays before it",
   "Counts the commit's share and forgets the view's",
   "", "A shorter interval meets it; the mode is not the problem"], level="analyze")

q("d4-hourly", ["LO6"], "day4", 4,
  "The head of operations checks the rate of cancelled pickups per zone every hour during the peak. Which mode is the cheapest that meets the need?",
  ["Streaming, with the view refreshed on every commit",
   "Batch once a night, the cheapest of all",
   "A full recomputation whenever someone opens the report",
   "Micro-batch every 15 minutes"],
  3, "An hourly reader is served by a schedule well inside an hour, at a small fraction of an always-on process.",
  ["Holds a core all day for freshness nobody reads",
   "A nightly figure is many hours old at the peak",
   "Cost and latency then depend on traffic and table size", ""], level="apply")

q("d4-approval", ["LO6"], "day4", 4,
  "The data engineer who built the pickup pipeline proposes streaming for the merchant portal. Who should approve the choice and its cost?",
  ["The owner of the merchant portal",
   "The same data engineer, who knows the pipeline best",
   "Whoever is on call that week, since they will run it at night",
   "Nobody: a measured choice needs no approval"],
  0, "Segregation of duties: the engineer proposes with the numbers, the owner of the need and the budget approves.",
  ["", "Proposing and approving one's own change removes the check",
   "On-call duty is not ownership of the need or the budget",
   "Numbers inform a decision; someone accountable still makes it"], level="understand")


def main() -> None:
    bank = {"format": "academy-bank", "version": 1, "questions": Q}
    out = ROOT / "assessments" / "bank.json"
    out.write_text(json.dumps(bank, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n")
    per_lo = Counter(lo for item in Q for lo in item["lo"])
    keys = Counter("ABCD"[item["correct"][0]] for item in Q)
    longest = sum(1 for item in Q if len(item["options"][item["correct"][0]]) == max(len(o) for o in item["options"]))
    print(f"{len(Q)} questions written to assessments/bank.json")
    print("per outcome:", dict(sorted(per_lo.items())))
    print("right answer at:", dict(sorted(keys.items())))
    print(f"right answer is the longest option (ties included): {longest} of {len(Q)}")


if __name__ == "__main__":
    main()
