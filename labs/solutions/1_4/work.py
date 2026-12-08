"""Lab 1.4 · Producers, partitions and consumer groups (part 3 of 3). AI-tutor.

    uv run --project labs labs/kit/lab.py run 1.4

Courier events get a schema. Version 1 is registered by the kit's run below; you write version 2
(adds the vehicle) and version 3 (the fleet team's proposal, made compatible), register them under
the BACKWARD rule, publish half the events with v1 and half with v2, and read everything with an
old consumer (v1) and a new one (v3). Encoding and schema resolution are Avro's, through fastavro.
"""
from __future__ import annotations

import json
from collections import Counter
from pathlib import Path

from common import read_jsonl, remove, table, write_json, guard
from eventlog import Log
from registry import Incompatible, Registry

SUBJECT = "couriers-value"
VEHICLES = ["bike", "car", "van"]


def schema(name: str) -> dict:
    return json.loads((Path("schemas") / f"courier_event.{name}.avsc").read_text(encoding="utf-8"))


def evolve(reg: Registry) -> dict:
    """Register v2, try the proposal (the registry must refuse it), then register v3.

    Returns {"v2": id, "proposal_refused_because": reason, "v3": id}.
    """
    # BEGIN SOLUTION
    result = {"v2": reg.register(SUBJECT, schema("v2"))}
    try:
        reg.register(SUBJECT, schema("proposal"))
        result["proposal_refused_because"] = None
    except Incompatible as exc:
        result["proposal_refused_because"] = str(exc)
    result["v3"] = reg.register(SUBJECT, schema("v3"))
    return result
    # END SOLUTION


def main() -> None:
    events = [e for e in read_jsonl(Path("data") / "events.jsonl")
              if e["type"] in ("shift_started", "zone_changed", "shift_ended")]
    remove(Path("registry"))
    remove(Path("log"))
    reg = Registry(Path("registry"))
    reg.set_mode(SUBJECT, "BACKWARD")
    v1 = reg.register(SUBJECT, schema("v1"))
    log = Log(Path("log"))
    log.create_topic("couriers", 3)
    half = len(events) // 2
    for e in events[:half]:
        rec = {k: e[k] for k in ("event_id", "type", "courier_id", "zone", "event_time")}
        log.produce("couriers", e["courier_id"], reg.serialize(SUBJECT, rec, v1), ts=e["event_time"])
    result = evolve(reg)
    print("registered:", {"v1": v1, "v2": result["v2"], "v3": result["v3"]})
    print("proposal refused:", result["proposal_refused_because"])
    for e in events[half:]:
        rec = {k: e[k] for k in ("event_id", "type", "courier_id", "zone", "event_time")}
        rec["vehicle"] = VEHICLES[int(e["courier_id"][-1]) % 3]
        log.produce("couriers", e["courier_id"], reg.serialize(SUBJECT, rec, result["v2"]), ts=e["event_time"])
    readers = {"old consumer (v1)": schema("v1"), "new consumer (v3)": schema("v3")}
    rows, report = [], {}
    for name, reader in readers.items():
        ok, vehicles, ids = 0, Counter(), Counter()
        for r in log.read_all("couriers"):
            value = reg.deserialize(r["value"], reader)
            ok += 1
            vehicles[value.get("vehicle", "(no field)")] += 1
            ids[r["value"]["schema_id"]] += 1
        rows.append([name, ok, dict(ids), dict(vehicles)])
        report[name] = {"read": ok, "by_writer_schema_id": dict(ids), "vehicle": dict(vehicles)}
    print(table(rows, ["reader", "records read", "written with schema id", "vehicle values seen"]))
    write_json(Path("out") / "schemas.json", {"versions": reg.versions(SUBJECT), "evolve": result,
                                               "records": len(events), "readers": report})


if __name__ == "__main__":
    guard(main)
