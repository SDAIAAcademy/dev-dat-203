"""The payments database of the same-day delivery company, and its change journal.

A teaching stand-in for a database with logical decoding. The payments service (PaymentsService)
writes plain SQL to the table `payments` and knows nothing about capture. The database layer
(PayDB) keeps a journal of every committed change: one row per changed row, in commit order, with a
log sequence number (lsn), the transaction id (xid), the operation, and the row before and after,
like a write-ahead log decoded with full before-images. It also journals each schema change and
each commit.

How the journal is kept: the database layer installs its own triggers when it opens the file, and
reinstalls them after a schema change. A real database writes its log itself, and a connector
reads it through a replication slot; what a capture process gets is the same: committed changes,
in commit order, with nothing missed between two reads. The application's code is never touched.
"""
from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path

COLUMNS = ["payment_id", "order_id", "customer_id", "method", "card_token", "payer_phone",
           "payer_email", "amount", "status", "updated_at"]
PERSONAL = ["card_token", "payer_phone", "payer_email"]

DDL = """
CREATE TABLE IF NOT EXISTS payments (
  payment_id TEXT PRIMARY KEY,
  order_id TEXT NOT NULL,
  customer_id TEXT NOT NULL,
  method TEXT NOT NULL,
  card_token TEXT,
  payer_phone TEXT,
  payer_email TEXT,
  amount INTEGER NOT NULL,
  status TEXT NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS _journal (
  lsn INTEGER PRIMARY KEY AUTOINCREMENT,
  xid INTEGER NOT NULL,
  tbl TEXT NOT NULL,
  op TEXT NOT NULL,
  pk TEXT,
  before TEXT,
  after TEXT
);
CREATE TABLE IF NOT EXISTS _ctx (xid INTEGER NOT NULL);
"""


def connect(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(path), isolation_level=None, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def columns(conn: sqlite3.Connection, table: str = "payments") -> list[str]:
    return [r["name"] for r in conn.execute(f"PRAGMA table_info({table})")]


def rows(conn: sqlite3.Connection, table: str = "payments") -> list[dict]:
    """Every row of a table as dicts, ordered by the first column."""
    cols = columns(conn, table)
    return [dict(r) for r in conn.execute(f"SELECT * FROM {table} ORDER BY {cols[0]}")]


class PayDB:
    """The database side: the file, the journal and the capture interface (the 'slot')."""

    def __init__(self, path: Path):
        self.path = Path(path)
        new = not self.path.exists()
        self.conn = connect(self.path)
        if new:
            self.conn.executescript(DDL)
            self.conn.execute("INSERT INTO _ctx VALUES (0)")
        self._install_triggers()

    def _install_triggers(self) -> None:
        cols = columns(self.conn)
        def obj(prefix: str) -> str:
            return "json_object(" + ", ".join(f"'{c}', {prefix}.{c}" for c in cols) + ")"
        stmts = [
            "DROP TRIGGER IF EXISTS _cap_ins", "DROP TRIGGER IF EXISTS _cap_upd", "DROP TRIGGER IF EXISTS _cap_del",
            f"""CREATE TRIGGER _cap_ins AFTER INSERT ON payments BEGIN
                INSERT INTO _journal (xid, tbl, op, pk, before, after)
                VALUES ((SELECT xid FROM _ctx), 'payments', 'c', NEW.payment_id, NULL, {obj('NEW')}); END""",
            f"""CREATE TRIGGER _cap_upd AFTER UPDATE ON payments BEGIN
                INSERT INTO _journal (xid, tbl, op, pk, before, after)
                VALUES ((SELECT xid FROM _ctx), 'payments', 'u', NEW.payment_id, {obj('OLD')}, {obj('NEW')}); END""",
            f"""CREATE TRIGGER _cap_del AFTER DELETE ON payments BEGIN
                INSERT INTO _journal (xid, tbl, op, pk, before, after)
                VALUES ((SELECT xid FROM _ctx), 'payments', 'd', OLD.payment_id, {obj('OLD')}, NULL); END""",
        ]
        for s in stmts:
            self.conn.execute(s)

    @contextmanager
    def transaction(self):
        """One database transaction: its changes and a commit marker reach the journal together, or not at all."""
        c = self.conn
        c.execute("BEGIN IMMEDIATE")
        try:
            xid = c.execute("SELECT xid FROM _ctx").fetchone()[0] + 1
            c.execute("UPDATE _ctx SET xid = ?", (xid,))
            yield c
            c.execute("INSERT INTO _journal (xid, tbl, op) VALUES (?, 'payments', 'commit')", (xid,))
            c.execute("COMMIT")
        except BaseException:
            c.execute("ROLLBACK")
            raise

    def alter(self, sql: str) -> None:
        """A schema change, journalled as op 'ddl' with the new column list."""
        with self.transaction() as c:
            c.execute(sql)
            xid = c.execute("SELECT xid FROM _ctx").fetchone()[0]
            c.execute("INSERT INTO _journal (xid, tbl, op, after) VALUES (?, 'payments', 'ddl', ?)",
                      (xid, json.dumps({"sql": sql, "columns": columns(c)})))
        self._install_triggers()

    # ---------------------------------------------------------------- the capture interface
    def current_lsn(self) -> int:
        """The lsn of the last journal entry (0 when empty): a position to stream from."""
        r = self.conn.execute("SELECT seq FROM sqlite_sequence WHERE name = '_journal'").fetchone()
        return r[0] if r else 0

    def read_changes(self, after_lsn: int, limit: int = 500) -> list[dict]:
        """Journal entries with lsn > after_lsn, oldest first: what a replication slot hands a connector."""
        out = []
        for r in self.conn.execute(
                "SELECT lsn, xid, tbl, op, pk, before, after FROM _journal WHERE lsn > ? ORDER BY lsn LIMIT ?",
                (after_lsn, limit)):
            out.append({"lsn": r["lsn"], "xid": r["xid"], "table": r["tbl"], "op": r["op"], "key": r["pk"],
                        "before": json.loads(r["before"]) if r["before"] else None,
                        "after": json.loads(r["after"]) if r["after"] else None})
        return out

    def snapshot_pages(self, page_size: int = 100):
        """Yield the table in pages of rows ordered by key, each page read on its own."""
        last = ""
        while True:
            page = [dict(r) for r in self.conn.execute(
                "SELECT * FROM payments WHERE payment_id > ? ORDER BY payment_id LIMIT ?", (last, page_size))]
            if not page:
                return
            yield page
            last = page[-1]["payment_id"]

    def purge_journal(self, upto_lsn: int) -> int:
        """Drop journal entries up to upto_lsn, as a database recycles old log segments that no slot holds."""
        cur = self.conn.execute("DELETE FROM _journal WHERE lsn <= ?", (upto_lsn,))
        return cur.rowcount

    def journal_size(self) -> int:
        return self.conn.execute("SELECT COUNT(*) FROM _journal").fetchone()[0]

    def close(self) -> None:
        self.conn.close()


class PaymentsService:
    """The application: it writes payments with plain SQL and never mentions capture."""

    def __init__(self, db: PayDB, workload: dict):
        self.db = db
        self.steps = workload["steps"]
        self.i = 0
        self.now = 0

    @staticmethod
    def load_initial(db: PayDB, workload: dict) -> None:
        with db.transaction() as c:
            for r in workload["initial"]:
                c.execute(f"INSERT INTO payments ({', '.join(COLUMNS)}) VALUES ({', '.join('?' * len(COLUMNS))})",
                          [r[k] for k in COLUMNS])

    def done(self) -> bool:
        return self.i >= len(self.steps)

    def tick(self) -> int:
        """Apply the next transaction of the workload. Returns the number of operations applied."""
        if self.done():
            return 0
        step = self.steps[self.i]
        self.i += 1
        self.now = step["t"]
        if step["ops"][0][0] == "ddl":
            self.db.alter(step["ops"][0][1])
            return 1
        with self.db.transaction() as c:
            for op in step["ops"]:
                if op[0] == "insert":
                    row = op[1]
                    cols = list(row)
                    c.execute(f"INSERT INTO payments ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
                              [row[k] for k in cols])
                elif op[0] == "update":
                    sets = ", ".join(f"{k} = ?" for k in op[2])
                    c.execute(f"UPDATE payments SET {sets} WHERE payment_id = ?", [*op[2].values(), op[1]])
                elif op[0] == "delete":
                    c.execute("DELETE FROM payments WHERE payment_id = ?", (op[1],))
        return len(step["ops"])

    def run(self, n: int | None = None) -> None:
        k = 0
        while not self.done() and (n is None or k < n):
            self.tick()
            k += 1
