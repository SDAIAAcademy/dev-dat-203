"""The evidence checks of each lab.

A check tests properties of your own run against your own data (the replay rebuilt from your
seed, the source table, a recomputation): it holds no expected number and prints none. It prints
one line per piece of evidence, then the lab prints PASS or NOT DONE YET.
"""
from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path

from common import read_json, read_jsonl


class Evidence:
    def __init__(self):
        self.ok = True

    def __call__(self, cond: bool, text: str) -> bool:
        print(("  ok       " if cond else "  missing  ") + text)
        self.ok = self.ok and bool(cond)
        return bool(cond)


def _seed(folder: Path) -> int:
    return read_json(folder / ".lab.json")["seed"]


# ---------------------------------------------------------------- Day 1
def check_1_1(folder: Path) -> bool:
    ev = Evidence()
    g = read_json(folder / "out" / "guarantees.json")
    if ev(g is not None, "out/guarantees.json written by a run"):
        by = {r["mode"]: r for r in g}
        amo, alo = by.get("at_most_once", {}), by.get("at_least_once", {})
        ev(amo.get("crashes", 0) > 0 and amo.get("lost", 0) > 0 and amo.get("handled_twice", 1) == 0,
           "at most once: crashes lose events and handle none twice")
        ev(alo.get("crashes", 0) > 0 and alo.get("lost", 1) == 0 and alo.get("handled_twice", 0) > 0,
           "at least once: crashes lose nothing and handle some events twice")
    choices = read_json(folder / "choices.json", [])
    shapes, guarantees = {"log", "queue"}, {"at-most-once", "at-least-once", "exactly-once-effect"}
    good = [c for c in choices if c.get("shape") in shapes and c.get("guarantee") in guarantees
            and len(c.get("why", "")) >= 20]
    ev(len(choices) == 5 and len(good) == 5,
       "choices.json: five needs, each with a shape, a guarantee and a reason of a sentence")
    return ev.ok


def check_1_2(folder: Path) -> bool:
    ev = Evidence()
    if not ev((folder / "log" / "topics" / "orders").exists(), "topic orders in the lab's log"):
        return False
    from eventlog import Log
    log = Log(folder / "log")
    events = read_jsonl(folder / "data" / "events.jsonl")
    ev(log.partitions("orders") == 6 and log.partitions("couriers") == 3, "orders has 6 partitions, couriers 3")
    recs = log.read_all("orders")
    ev(len(recs) == sum(1 for e in events if "order_id" in e), "every order event is in orders, once")
    parts = defaultdict(set)
    for r in recs:
        parts[r["value"]["order_id"]].add(r["partition"])
        if r["key"] != r["value"]["order_id"]:
            parts["__badkey"].add(r["offset"])
    ev("__badkey" not in parts and all(len(v) == 1 for v in parts.values()),
       "each order record is keyed by its order id, so each order lives in one partition")
    crecs = log.read_all("couriers")
    ev(all(r["key"] == r["value"]["courier_id"] for r in crecs) and crecs, "courier records keyed by courier id")
    ev(log.config("couriers").get("retention_s") == 1800 and any(
        log.start_offset("couriers", p) > 0 for p in range(3)), "couriers retention applied: log start moved")
    rep = read_json(folder / "out" / "partitions.json")
    ev(rep is not None and rep["reports"]["yours (key_for)"]["orders_seen_out_of_order"] == 0
       and rep["reports"]["no key"]["orders_seen_out_of_order"] > 0,
       "out/partitions.json: your keying keeps every order in order; no key does not")
    return ev.ok


def check_1_3(folder: Path) -> bool:
    ev = Evidence()
    from eventlog import Log
    log = Log(folder / "log")
    s = read_json(folder / "out" / "summary.json")
    if not ev(s is not None, "out/summary.json written by a run"):
        return False
    handled = []
    for name in ("m1-phase1", "m2-phase1", "m3-phase1", "m1-phase2", "m2-phase2"):
        handled.extend(read_jsonl(folder / "out" / f"{name}.jsonl"))
    ev(all((folder / "out" / f"{n}.jsonl").exists() for n in ("m1-phase1", "m2-phase1", "m3-phase1")),
       "three members handled records in phase 1")
    total = sum(log.end_offset("orders", p) for p in range(6))
    distinct = {(h["partition"], h["offset"]) for h in handled}
    ev(len(distinct) == total, "every record of orders handled at least once")
    per_key = defaultdict(list)
    for h in handled:
        per_key[h["key"]].append(h["offset"])
    ev(all(list(dict.fromkeys(v)) == sorted(dict.fromkeys(v)) for v in per_key.values()),
       "per key, records handled in offset order across the rebalance")
    ev(sum(log.lag("dispatch-view", "orders").values()) == 0, "the group's lag is 0 at the end")
    ev(len(handled) > len(distinct), "the records m3 handled but never committed were handled again (at least once)")
    return ev.ok


def check_1_4(folder: Path) -> bool:
    ev = Evidence()
    from registry import Registry, can_read
    reg = Registry(folder / "registry")
    vs = reg.versions("couriers-value")
    ev(len(vs) == 3, "three versions registered under couriers-value (v1, v2, v3)")
    if len(vs) == 3:
        ev(all(can_read(reg.schema(b), reg.schema(a))[0] for a, b in zip(vs, vs[1:])),
           "each version reads the data of the one before (BACKWARD)")
        v3 = {f["name"] for f in reg.schema(vs[2])["fields"]}
        ev({"zone", "zone_code", "vehicle"} <= v3, "v3 keeps zone and adds zone_code and vehicle")
    rep = read_json(folder / "out" / "schemas.json")
    if ev(rep is not None, "out/schemas.json written by a run"):
        ev(bool(rep["evolve"].get("proposal_refused_because")), "the proposal was refused, with the reason")
        ev(all(r["read"] == rep["records"] for r in rep["readers"].values()),
           "the old and the new consumer each read every record")
    return ev.ok


# ---------------------------------------------------------------- Day 2
def _source_rows(folder: Path):
    import sqlite3
    from common import checksum_rows
    conn = sqlite3.connect(str(folder / "db" / "payments.db"))
    conn.row_factory = sqlite3.Row
    rows = [dict(r) for r in conn.execute("SELECT * FROM payments")]
    deletes = conn.execute("SELECT COUNT(*) FROM _journal WHERE op = 'd'").fetchone()[0]
    conn.close()
    return rows, deletes


def check_2_1(folder: Path) -> bool:
    from common import checksum_rows, normalise
    ev = Evidence()
    rep = read_json(folder / "out" / "capture_compare.json")
    if not ev(rep is not None and (folder / "db" / "payments.db").exists(), "a run wrote out/capture_compare.json"):
        return False
    source, deletes = _source_rows(folder)
    log_rep = read_jsonl(folder / "out" / "log_replica.jsonl")
    ev(checksum_rows(normalise(log_rep, list(source[0]))) == checksum_rows(source),
       "the log-based replica equals the payments table, row for row")
    lb, qb = rep["log-based (journal)"], rep["query-based (poll)"]
    ev(lb["deletes seen"] == deletes and deletes > 0, "log-based capture saw every delete in the journal")
    ev(qb["deletes seen"] == 0 and qb["rows deleted at source still in replica"] > 0,
       "query-based capture saw no delete, and its replica keeps rows the table no longer has")
    ev(qb["authorised states seen"] < lb["authorised states seen"], "the poller missed short-lived states")
    return ev.ok


def check_2_2(folder: Path) -> bool:
    import sqlite3
    from common import checksum_rows, normalise
    ev = Evidence()
    if not ev((folder / "db" / "replica.db").exists(), "a run rebuilt db/replica.db from the topic"):
        return False
    source, _ = _source_rows(folder)
    conn = sqlite3.connect(str(folder / "db" / "replica.db"))
    conn.row_factory = sqlite3.Row
    replica = [dict(r) for r in conn.execute("SELECT * FROM payments")]
    cols = [r[1] for r in conn.execute("PRAGMA table_info(payments)")]
    conn.close()
    ev(checksum_rows(normalise(replica, list(source[0]))) == checksum_rows(source),
       "the replay of the topic reproduces the payments table (same checksum)")
    ev("channel" in cols, "the replica has the column added half way through")
    from eventlog import Log
    log = Log(folder / "log")
    recs = log.read_all("payments.cdc")
    ops = {}
    for r in recs:
        k = "tombstone" if r["value"] is None else r["value"]["op"]
        ops[k] = ops.get(k, 0) + 1
    ev(ops.get("r", 0) > 0 and ops.get("c", 0) > 0 and ops.get("u", 0) > 0, "snapshot reads, then creates and updates")
    ev(ops.get("d", 0) > 0 and ops.get("d", 0) == ops.get("tombstone", 0), "each delete is followed by a tombstone")
    ev(len(log.read_all("payments.schema")) == 1, "the schema change is published on payments.schema")
    return ev.ok


def check_2_3(folder: Path) -> bool:
    import re
    ev = Evidence()
    rep = read_json(folder / "out" / "privacy.json")
    if not ev(rep is not None, "a run wrote out/privacy.json"):
        return False
    cfg = rep["config"]
    ev(cfg.get("cleanup") == "compact" and cfg.get("retention_s") is not None
       and cfg["retention_s"] <= 7 * 86400, "the topic is compacted and keeps nothing beyond the seven-day purpose")
    text = "".join(p.read_text(encoding="utf-8") for p in (folder / "log").rglob("*.jsonl"))
    ev(not re.search(r"PHONE-K|@example\.invalid|TOK-", text), "no raw phone, e-mail or card token anywhere in the log")
    ev('"card_token"' not in text, "the card token is not published at all")
    ev(rep["before"]["erased customer's token in log"] > 0 and rep["after"]["erased customer's token in log"] == 0,
       "the erased customer's token was in the log, and after compaction it is gone")
    from eventlog import Log
    log = Log(folder / "log")
    ev(all(r["value"] is not None for r in log.read_all("payments.cdc")),
       "after compaction no deleted payment is left in the log")
    return ev.ok


def check_2_4(folder: Path) -> bool:
    ev = Evidence()
    rep = read_json(folder / "out" / "outbox.json")
    if not ev(rep is not None, "a run wrote out/outbox.json"):
        return False
    from eventlog import Log
    log = Log(folder / "log")
    orders = read_jsonl(folder / "data" / "new_orders.jsonl")
    ids = {r["value"]["id"] for r in log.read_all("outbox.event.order")}
    ev(ids == {o["event_id"] for o in orders}, "every saved order has its event on outbox.event.order")
    ev(rep["outbox_rows_left"] == 0, "the outbox is empty at the end")
    ev(rep["dual_missing"] > 0, "the dual write lost events when it crashed")
    return ev.ok


# ---------------------------------------------------------------- Day 3
def _load(folder: Path):
    """Import the lab's work.py (your code) so the check can run it on other inputs."""
    import importlib.util
    import os
    spec = importlib.util.spec_from_file_location(f"work_{folder.name.replace('.', '_')}", folder / "work.py")
    mod = importlib.util.module_from_spec(spec)
    os.chdir(folder)
    spec.loader.exec_module(mod)
    return mod


def _distinct_delivered(arrivals: list[dict]) -> int:
    return len({a["event"]["event_id"] for a in arrivals if a["event"]["type"] == "delivered"})


def check_3_1(folder: Path) -> bool:
    import random
    ev = Evidence()
    s = read_json(folder / "out" / "summary.json")
    if not ev(s is not None, "a run wrote out/summary.json"):
        return False
    w = _load(folder)
    arrivals = read_jsonl(folder / "data" / "arrivals.jsonl")
    try:
        first = w.count_by_event_time(arrivals)
    except NotImplementedError:
        ev(False, "count_by_event_time() written")
        return False
    ev(all(k[1] % 300 == 0 for k in first), "every window starts on a five-minute boundary")
    ev(sum(first.values()) == _distinct_delivered(arrivals), "each delivered event counted exactly once")
    stable = True
    for seed in (11, 23):
        sh = list(arrivals)
        random.Random(seed).shuffle(sh)
        stable = stable and w.count_by_event_time(sh) == first
    ev(stable, "the event-time result does not change when the arrival order does")
    return ev.ok


def check_3_2(folder: Path) -> bool:
    from collections import Counter
    ev = Evidence()
    runs = [read_json(p) for p in sorted((folder / "out").glob("watermarks_b*_l*.json"))]
    if not ev(bool(runs), "a run wrote out/watermarks_b<bound>_l<lateness>.json"):
        return False
    meeting = [r for r in runs if r["reconciled"] and r["missing_share"] <= 0.01]
    if not ev(bool(meeting), "one of your runs meets the tolerance (at most 1% missing, reconciled)"):
        return False
    best = min(meeting, key=lambda r: (r["lateness"], r["bound"]))
    w = _load(folder)
    arrivals = read_jsonl(folder / "data" / "arrivals.jsonl")
    try:
        op = w.stream(arrivals, best["bound"], best["lateness"])
        truth = w.batch(arrivals)
    except NotImplementedError:
        ev(False, "watermark(), on_event() and batch() written")
        return False
    total = _distinct_delivered(arrivals)
    ev(sum(truth.values()) == total, "the batch recomputation counts every delivered event once")
    side = Counter((e["zone"], w.window_start(e["event_time"])) for e in op.side.values())
    keys = set(truth) | set(op.final)
    ev(all(op.final.get(k, 0) + side.get(k, 0) == truth.get(k, 0) for k in keys),
       f"rerun with bound {best['bound']} and lateness {best['lateness']}: stream plus side output equals batch")
    ev(len(op.side) <= 0.01 * total, "and the side output is within the tolerance")
    max_seen, valid = None, True
    for a in arrivals:
        e = a["event"]
        if e["type"] != "delivered":
            continue
        if e["event_id"] in op.side and max_seen is not None:
            end = w.window_start(e["event_time"]) + 300
            valid = valid and max_seen - best["bound"] >= end + best["lateness"]
        max_seen = e["event_time"] if max_seen is None else max(max_seen, e["event_time"])
    ev(valid, "every side-output event arrived after its window had closed")
    op0 = w.stream(arrivals, best["bound"], 0)
    ev(len(op0.side) >= len(op.side), "with no allowed lateness, the side output is at least as large")
    return ev.ok


def check_3_3(folder: Path) -> bool:
    ev = Evidence()
    rep = read_json(folder / "out" / "keyed_state.json")
    if not ev(rep is not None and rep.get("equal"), "a run crashed, restored and matched the uninterrupted state"):
        return False
    w = _load(folder)
    from common import remove
    arrivals = read_jsonl(folder / "data" / "arrivals.jsonl")
    remove(folder / "state")
    clean = w.summary(w.run(arrivals, None))
    ok = True
    for crash in (731, 1999, 3333):
        remove(folder / "state")
        try:
            w.run(arrivals, crash)
        except w.Crash:
            pass
        ok = ok and w.summary(w.run(arrivals, None)) == clean
    ev(ok, "three other crash points also restore to exactly the same state")
    import json
    body = json.loads((folder / "state" / "checkpoint.json").read_text(encoding="utf-8"))
    ev("position" in body and "state" in body, "the checkpoint holds the position and the state together")
    ev(sum(r["delivered"] for r in clean) == _distinct_delivered(arrivals), "each delivery counted once in the state")
    return ev.ok


def check_3_4(folder: Path) -> bool:
    ev = Evidence()
    rep = read_json(folder / "out" / "join.json")
    if not ev(rep is not None, "a run wrote out/join.json"):
        return False
    w = _load(folder)
    hist = w.build_history(read_jsonl(folder / "data" / "payment_changes.jsonl"))
    ok_latest = all(w.status_as_of(hist, o, 10**9) == w.status_latest(hist, o) for o in list(hist)[:300])
    ok_before = all(w.status_as_of(hist, o, v[0][0] - 1) == "none" for o, v in list(hist.items())[:300])
    ok_at = all(w.status_as_of(hist, o, t) == s for o, v in list(hist.items())[:300] for t, s in v
                if sum(1 for x in v if x[0] == t) == 1)
    ev(ok_latest, "as of the end of time equals the latest status")
    ev(ok_before and ok_at, "as of a change's own time gives that change; before the first change, none")
    ev(rep["disagree"] > 0, "the two joins disagree for some deliveries")
    return ev.ok


# ---------------------------------------------------------------- Day 4
def check_4_1(folder: Path) -> bool:
    import sqlite3
    ev = Evidence()
    rep = read_json(folder / "out" / "sinks.json")
    if not ev(rep is not None and (folder / "db" / "transactional.db").exists(), "a run wrote out/sinks.json"):
        return False
    from eventlog import Log
    log = Log(folder / "log")
    sent = log.read_all("deliveries-in")
    ids = {r["value"]["event_id"] for r in sent}
    conn = sqlite3.connect(str(folder / "db" / "transactional.db"))
    counted = {r[0] for r in conn.execute("SELECT event_id FROM counted")}
    zones = dict(conn.execute("SELECT zone, delivered FROM zone_counts").fetchall())
    by_zone = dict(conn.execute("SELECT zone, COUNT(*) FROM counted GROUP BY zone").fetchall())
    offsets = dict(conn.execute("SELECT partition, next FROM offsets").fetchall())
    conn.close()
    ev(counted == ids, "your results database counted every distinct delivered event of the topic")
    ev(zones == by_zone, "per zone, your counts equal the events recorded as counted: nothing counted twice")
    ev(all(offsets.get(p) == log.end_offset("deliveries-in", p) for p in range(3)),
       "the offsets stored with the results reach the end of every partition")
    ev(rep["naive_total"] > rep["distinct"] and rep["crashes"][1] > 0,
       "the given processor counted more than there were; yours crashed too and did not")
    return ev.ok


def check_4_2(folder: Path) -> bool:
    ev = Evidence()
    runs = (folder / "out" / "runs.log").read_text(encoding="utf-8") if (folder / "out" / "runs.log").exists() else ""
    ev("chaos: process killed" in runs, "out/runs.log shows a loader killed by chaos")
    ev("chaos: process killed" in runs and "start:" in runs.split("chaos: process killed", 1)[1], "and a restart after it")
    ev("redeliver:" in runs, "and a run after the producer re-sent records")
    if not (folder / "tables" / "deliveries").exists():
        ev(False, "the table tables/deliveries exists")
        return False
    from common import checksum_rows
    from eventlog import Log
    from tablefmt import Table
    log = Log(folder / "log")
    t = Table(folder / "tables" / "deliveries")
    rows = t.read()
    fields = ("event_id", "order_id", "courier_id", "zone", "event_time")
    source = {}
    for r in log.read_all("deliveries-in"):
        v = r["value"]
        if isinstance(v.get("event_time"), int):
            source[v["event_id"]] = {k: v[k] for k in fields}
    ev(len(rows) == len({r["event_id"] for r in rows}), "no event twice in the table")
    ev(len(rows) == len(source) and checksum_rows(rows) == checksum_rows(source.values()),
       "the table holds every valid delivered event of the topic: same count, same checksum")
    ev(len(log.read_all("deliveries-dlq")) >= 1 and all(
        "error" in r["value"] for r in log.read_all("deliveries-dlq")), "the malformed record is on the dead-letter topic")
    ev(sum(log.lag("table-loader", "deliveries-in").values()) == 0, "the loader's lag is 0")
    return ev.ok


def check_4_3(folder: Path) -> bool:
    ev = Evidence()
    rep = read_json(folder / "out" / "commit_interval.json")
    if not ev(rep is not None, "a run wrote out/commit_interval.json"):
        return False
    arrivals = read_jsonl(folder / "data" / "arrivals.jsonl")
    distinct = _distinct_delivered(arrivals)
    res = sorted(rep["intervals"], key=lambda r: r["interval_s"])
    ev(all(r["rows"] == distinct for r in res), "each table holds every delivered event once")
    ev(all(a["commits"] > b["commits"] and a["freshness_p95_s"] <= b["freshness_p95_s"] for a, b in zip(res, res[1:])),
       "longer intervals: fewer commits, staler data")
    from tablefmt import Table
    t = Table(folder / "tables" / "deliveries_5s")
    c = rep["compaction"]
    ev(c["files_after"] < c["files_before"] and len(t.files()) == c["files_after"], "compaction reduced the files")
    ev(c["same_rows"] and c["old_version_reads"], "same rows after compaction; the older version still reads")
    ev(len(t.read()) == distinct, "the compacted table still holds every event once")
    return ev.ok


def check_4_4(folder: Path) -> bool:
    import re
    import sqlite3
    ev = Evidence()
    rep = read_json(folder / "out" / "serving.json")
    if not ev(rep is not None, "a run wrote out/serving.json"):
        return False
    ev(rep["commits"] > 0 and rep["mismatches"] == 0, "the view equalled the full SQL after every commit")
    from tablefmt import Table
    t = Table(folder / "tables" / "deliveries")
    want = {}
    for r in t.read():
        d, l = want.get(r["zone"], (0, 0))
        want[r["zone"]] = (d + 1, l + (1 if r["late"] else 0))
    conn = sqlite3.connect(str(folder / "serving.db"))
    live = {z: (d, l) for z, d, l in conn.execute("SELECT zone, delivered, late FROM zone_live")}
    conn.close()
    ev(live == want, "serving.db's view matches the table")
    text = (folder / "decision.md").read_text(encoding="utf-8") if (folder / "decision.md").exists() else ""
    sections = re.split(r"^## ", text, flags=re.M)[1:]
    good = 0
    for s in sections:
        choice = re.search(r"Choice:\s*(\S.*)", s)
        evidence = re.search(r"Evidence:\s*(\S.*)", s)
        if choice and re.search(r"stream|micro|batch", choice.group(1), re.I) and evidence and re.search(r"\d", evidence.group(1)):
            good += 1
    ev(len(sections) == 3 and good == 3, "decision.md: a choice and a measured number for each of the three requests")
    return ev.ok


# ---------------------------------------------------------------- capstone
def check_capstone(folder: Path) -> bool:
    """The capstone's evidence is in place. This check does not mark the capstone and holds no
    expected result: it says whether the suite ran and passed, a kill and a restart happened, the
    measurements and the decision record exist, and no recipient contact reached your outputs."""
    import re
    ev = Evidence()
    suite = read_json(folder / "out" / "suite.json")
    ev(isinstance(suite, list) and len(suite) >= 5, "out/suite.json: your correctness suite ran, at least five tests")
    ev(isinstance(suite, list) and suite and all(t.get("passed") is True for t in suite), "every test of the suite passed")
    runs = (folder / "out" / "runs.log").read_text(encoding="utf-8") if (folder / "out" / "runs.log").exists() else ""
    ev("chaos: process killed" in runs and runs.split("chaos: process killed")[-1].count("start:") >= 1,
       "out/runs.log: a loader killed by chaos, and a restart after it")
    m = read_json(folder / "out" / "measures.json")
    ev(m is not None and "freshness_p95_s" in m and "cost_core_hours_per_day" in m, "out/measures.json: freshness and cost")
    leaks = []
    for sub in ("tables", "out"):
        for f in (folder / sub).rglob("*") if (folder / sub).exists() else []:
            if f.is_file() and re.search(rb"PHONE-K|recipient_phone", f.read_bytes()):
                leaks.append(f.relative_to(folder).as_posix())
    if (folder / "serving.db").exists() and b"PHONE-K" in (folder / "serving.db").read_bytes():
        leaks.append("serving.db")
    ev((folder / "tables").exists() and not leaks, "no recipient contact in tables/, out/ or serving.db"
       + (f" (found in {', '.join(leaks[:3])})" if leaks else ""))
    text = (folder / "decision.md").read_text(encoding="utf-8") if (folder / "decision.md").exists() else ""
    sections = re.split(r"^## ", text, flags=re.M)[1:]
    good = sum(1 for s in sections if re.search(r"Choice:\s*\S*.*(stream|micro|batch)", s, re.I)
               and re.search(r"Evidence:\s*\S.*\d", s))
    ev(len(sections) == 3 and good == 3, "decision.md: a choice and a measured number for each of C1, C2 and C3")
    return ev.ok


CHECKS = {"1.1": check_1_1, "1.2": check_1_2, "1.3": check_1_3, "1.4": check_1_4,
          "2.1": check_2_1, "2.2": check_2_2, "2.3": check_2_3, "2.4": check_2_4,
          "3.1": check_3_1, "3.2": check_3_2, "3.3": check_3_3, "3.4": check_3_4,
          "4.1": check_4_1, "4.2": check_4_2, "4.3": check_4_3, "4.4": check_4_4,
          "capstone": check_capstone}
