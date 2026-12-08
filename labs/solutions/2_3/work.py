"""Lab 2.3 · Capture changes from a payments database (part 3 of 3). AI-tutor.

    uv run --project labs labs/kit/lab.py run 2.3

The stated purpose of the payments change stream: reconcile payments with deliveries for seven
days. You mask personal fields at capture, so that no raw contact detail or card token ever reaches
the log; set the topic's cleanup and retention to that purpose; and show that one customer's
erasure request, and every deleted payment, are gone from the log after compaction.

The masking key is read from the environment variable DD203_MASK_KEY or from a file .env in this
folder (copy .env.example to .env). It is never written in code.
"""
from __future__ import annotations

import hashlib
import hmac
import os
from pathlib import Path

from common import guard, read_json, remove, table, write_json
from eventlog import Log
from paydb import PayDB, PaymentsService

TOPIC = "payments.cdc"
PURPOSE_DAYS = 7
DAY = 86400


def mask_key() -> bytes:
    key = os.environ.get("DD203_MASK_KEY")
    if not key and Path(".env").exists():
        for line in Path(".env").read_text(encoding="utf-8").splitlines():
            if line.startswith("DD203_MASK_KEY="):
                key = line.split("=", 1)[1].strip()
    if not key:
        raise SystemExit("no masking key: copy .env.example to .env (or set DD203_MASK_KEY), then run again")
    return key.encode("utf-8")


def mask(row: dict | None, key: bytes) -> dict | None:
    """A copy of row safe to publish: payer_phone and payer_email replaced by a keyed hash
    ("h:" + the first 16 hex characters of HMAC-SHA256), None kept as None; card_token dropped."""
    if row is None:
        return None
    # BEGIN SOLUTION
    out = {k: v for k, v in row.items() if k != "card_token"}
    for col in ("payer_phone", "payer_email"):
        if out.get(col) is not None:
            out[col] = "h:" + hmac.new(key, out[col].encode("utf-8"), hashlib.sha256).hexdigest()[:16]
    return out
    # END SOLUTION


def configure_topic(log: Log) -> None:
    """Create TOPIC (3 partitions) with the cleanup and retention the purpose calls for:
    compaction by key, tombstones kept one day, nothing kept longer than PURPOSE_DAYS."""
    # BEGIN SOLUTION
    log.create_topic(TOPIC, 3, retention_s=PURPOSE_DAYS * DAY, cleanup="compact", delete_retention_s=DAY)
    # END SOLUTION


# ---------------------------------------------------------------- given: capture, erasure, compaction
# The before image carries the key only (a database's default replica identity): a full before
# image would copy the old contact details into the log again, after an erasure too.
def capture(db: PayDB, log: Log, key: bytes, after_lsn: int) -> int:
    while True:
        changes = db.read_changes(after_lsn, limit=500)
        if not changes:
            return after_lsn
        for c in changes:
            if c["op"] in ("c", "u"):
                log.produce(TOPIC, c["key"], {"op": c["op"], "before": {"payment_id": c["key"]},
                                              "after": mask(c["after"], key)}, ts=c["after"]["updated_at"])
            elif c["op"] == "d":
                log.produce(TOPIC, c["key"], {"op": "d", "before": {"payment_id": c["key"]}, "after": None},
                            ts=c["before"]["updated_at"])
                log.produce(TOPIC, c["key"], None, ts=c["before"]["updated_at"])
            after_lsn = c["lsn"]


def scan_log(root: Path, needles: list[str]) -> int:
    hits = 0
    for p in root.rglob("*.jsonl"):
        text = p.read_text(encoding="utf-8")
        hits += sum(text.count(n) for n in needles if n)
    return hits


def main() -> None:
    key = mask_key()
    remove(Path("db"))
    Path("db").mkdir()
    workload = read_json(Path("data") / "workload.json")
    db = PayDB(Path("db") / "payments.db")
    PaymentsService.load_initial(db, workload)
    raw_values = sorted({r[c] for r in workload["initial"] for c in ("payer_phone", "payer_email", "card_token") if r[c]})
    service = PaymentsService(db, workload)
    remove(Path("log"))
    log = Log(Path("log"))
    configure_topic(log)
    lsn = capture(db, log, key, 0)
    while not service.done():
        service.run(10)
        lsn = capture(db, log, key, lsn)
    erased = workload["erased_customer"]
    erased_phone = "PHONE-" + erased.replace("-", "")
    erased_token = mask({"payer_phone": erased_phone}, key)["payer_phone"]
    before = {"raw values in log": scan_log(Path("log"), raw_values),
              "erased customer's token in log": scan_log(Path("log"), [erased_token]),
              "records": len(log.read_all(TOPIC))}
    end = max(s["t"] for s in workload["steps"])
    removed = log.compact(TOPIC, now=end + 2 * DAY)   # two days later: compaction has run
    after = {"raw values in log": scan_log(Path("log"), raw_values),
             "erased customer's token in log": scan_log(Path("log"), [erased_token]),
             "records": len(log.read_all(TOPIC))}
    print(f"purpose: reconcile payments with deliveries for {PURPOSE_DAYS} days; topic config {log.config(TOPIC)}")
    print(table([[m, before[m], after[m]] for m in before], ["measure", "before compaction", "after compaction"]))
    print(f"compaction removed {removed} records")
    write_json(Path("out") / "privacy.json", {"config": log.config(TOPIC), "before": before, "after": after,
                                               "erased_customer": erased})
    db.close()


if __name__ == "__main__":
    guard(main)
