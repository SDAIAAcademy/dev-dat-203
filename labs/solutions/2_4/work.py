"""Lab 2.4 · Addition: an outbox for order events. AI-tutor.

    uv run --project labs labs/kit/lab.py run 2.4

The order service saves each new order in its database and must tell the rest of the company.
First it does a dual write (commit, then publish) and crashes now and then between the two. Then
you give it an outbox: the order row and its event row in one transaction, and a relay that
publishes the outbox and may itself crash between publishing and marking an entry done.
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from common import guard, read_jsonl, remove, table, write_json
from eventlog import Log

ORDER_TABLE = "CREATE TABLE orders (order_id TEXT PRIMARY KEY, merchant_id TEXT, zone TEXT, fee INTEGER, created_at INTEGER)"
OUTBOX_TABLE = ("CREATE TABLE outbox (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE, aggregatetype TEXT, "
                "aggregateid TEXT, type TEXT, payload TEXT)")


class Crash(Exception):
    pass


def open_db(path: Path) -> sqlite3.Connection:
    remove(path)
    conn = sqlite3.connect(str(path), isolation_level=None)
    conn.execute(ORDER_TABLE)
    conn.execute(OUTBOX_TABLE)
    return conn


def insert_order(conn, o: dict) -> None:
    conn.execute("INSERT INTO orders VALUES (?, ?, ?, ?, ?)",
                 (o["order_id"], o["merchant_id"], o["zone"], o["fee"], o["event_time"]))


# ---------------------------------------------------------------- given: the dual write
def place_order_dual_write(conn, log: Log, o: dict, crash: bool) -> None:
    conn.execute("BEGIN")
    insert_order(conn, o)
    conn.execute("COMMIT")
    if crash:
        raise Crash("died after the commit, before the publish")
    log.produce("orders.dual", o["order_id"], {"id": o["event_id"], "type": "order_created", "order": o})


# ---------------------------------------------------------------- yours: the outbox
def place_order_with_outbox(conn, o: dict) -> None:
    """In ONE transaction: insert the order, and insert its outbox row
    (id = the event id, aggregatetype "order", aggregateid = the order id, type "order_created",
    payload = the order as JSON text)."""
    # BEGIN SOLUTION
    conn.execute("BEGIN")
    insert_order(conn, o)
    conn.execute("INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload) VALUES (?, ?, ?, ?, ?)",
                 (o["event_id"], "order", o["order_id"], "order_created", json.dumps(o, sort_keys=True)))
    conn.execute("COMMIT")
    # END SOLUTION


def relay_once(conn, log: Log, crash_at: set[str]) -> int:
    """Publish every outbox row, oldest first, to the topic "outbox.event." + aggregatetype,
    keyed by aggregateid, value {"id", "type", "payload"}; then delete the row.
    If the row's id is in crash_at: remove it from crash_at and raise Crash AFTER publishing and
    BEFORE deleting (the relay dies there). Returns the number of rows published."""
    n = 0
    # BEGIN SOLUTION
    for seq, eid, agg, agg_id, typ, payload in conn.execute(
            "SELECT seq, id, aggregatetype, aggregateid, type, payload FROM outbox ORDER BY seq").fetchall():
        log.produce(f"outbox.event.{agg}", agg_id, {"id": eid, "type": typ, "payload": json.loads(payload)})
        n += 1
        if eid in crash_at:
            crash_at.discard(eid)
            raise Crash("relay died after publishing, before deleting")
        conn.execute("DELETE FROM outbox WHERE seq = ?", (seq,))
    # END SOLUTION
    return n


def main() -> None:
    orders = read_jsonl(Path("data") / "new_orders.jsonl")
    remove(Path("db"))
    Path("db").mkdir()
    remove(Path("log"))
    log = Log(Path("log"))
    log.create_topic("orders.dual", 3)
    log.create_topic("outbox.event.order", 3)

    conn = open_db(Path("db") / "dual.db")
    lost = 0
    for i, o in enumerate(orders):
        try:
            place_order_dual_write(conn, log, o, crash=(i % 25 == 24))
        except Crash:
            lost += 1          # the service restarts; the order is saved, its event is not
    dual_events = {r["value"]["id"] for r in log.read_all("orders.dual")}

    conn = open_db(Path("db") / "outbox.db")
    crash_at = {o["event_id"] for i, o in enumerate(orders) if i % 40 == 39}
    for i, o in enumerate(orders):
        place_order_with_outbox(conn, o)
        if i % 10 == 9:
            while True:
                try:
                    relay_once(conn, log, crash_at)
                    break
                except Crash:
                    continue   # the relay restarts and reads the outbox again
    while True:
        try:
            relay_once(conn, log, crash_at)
            break
        except Crash:
            continue
    published = [r["value"]["id"] for r in log.read_all("outbox.event.order")]
    left = conn.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]
    saved = conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
    rows = [["dual write", len(orders), len(dual_events), len(orders) - len(dual_events), 0],
            ["outbox and relay", saved, len(set(published)), saved - len(set(published)),
             len(published) - len(set(published))]]
    print(table(rows, ["approach", "orders saved", "distinct events published", "events missing", "published twice"]))
    print(f"outbox rows left: {left}; a consumer that keeps the event ids it has seen counts each order once")
    write_json(Path("out") / "outbox.json", {"orders": len(orders), "dual_missing": len(orders) - len(dual_events),
                                              "outbox_missing": saved - len(set(published)),
                                              "outbox_published_twice": len(published) - len(set(published)),
                                              "outbox_rows_left": left})


if __name__ == "__main__":
    guard(main)
