"""A schema registry on disk with compatibility checks, and Avro encoding through fastavro.

The registry is the course's stand-in for a registry service: subjects with numbered versions, a
compatibility mode per subject (BACKWARD, FORWARD, FULL, NONE, and the _TRANSITIVE forms), and a
global schema id that travels with each record. The Avro encoding and the schema resolution are
real: fastavro writes the bytes and resolves a writer's schema against a reader's schema as the
Avro specification describes. The compatibility check is done by trial: sample records are
written with one schema and read with the other, in the direction the mode asks for. A real
registry checks the schemas themselves; the verdicts agree on the changes the labs make.
"""
from __future__ import annotations

import base64
import io
import json
from pathlib import Path

from fastavro import parse_schema, schemaless_reader, schemaless_writer

from common import read_json, write_json

MODES = {"BACKWARD", "FORWARD", "FULL", "NONE", "BACKWARD_TRANSITIVE", "FORWARD_TRANSITIVE", "FULL_TRANSITIVE"}


class Incompatible(Exception):
    pass


def _samples(schema, names=None) -> list:
    """A few values valid under an Avro schema, covering each branch of each union."""
    names = names if names is not None else {}
    if isinstance(schema, str):
        prim = {"null": [None], "boolean": [True, False], "int": [0, 7], "long": [0, 1234],
                "float": [0.5], "double": [2.5], "bytes": [b"x"], "string": ["", "Z03"]}
        if schema in prim:
            return prim[schema]
        return _samples(names[schema], names)
    if isinstance(schema, list):
        out = []
        for branch in schema:
            out.extend(_samples(branch, names)[:1])
        return out
    t = schema["type"]
    if t == "record":
        names[schema["name"]] = schema
        per_field = [(f["name"], _samples(f["type"], names)) for f in schema["fields"]]
        width = max(len(v) for _, v in per_field) if per_field else 1
        return [{n: v[i % len(v)] for n, v in per_field} for i in range(width)]
    if t == "enum":
        names[schema["name"]] = schema
        return list(schema["symbols"])
    if t == "array":
        return [[], _samples(schema["items"], names)[:1]]
    if t == "map":
        return [{}, {"k": _samples(schema["values"], names)[0]}]
    if t == "fixed":
        return [b"\0" * schema["size"]]
    return _samples(t, names)


def encode(schema: dict, record: dict) -> bytes:
    buf = io.BytesIO()
    schemaless_writer(buf, parse_schema(schema), record)
    return buf.getvalue()


def decode(writer: dict, reader: dict, data: bytes) -> dict:
    return schemaless_reader(io.BytesIO(data), parse_schema(writer), parse_schema(reader))


def can_read(reader: dict, writer: dict) -> tuple[bool, str]:
    """Can a consumer holding `reader` read every sample record written with `writer`?"""
    try:
        parse_schema(reader)
        parse_schema(writer)
    except Exception as exc:  # a schema that does not parse is incompatible with everything
        return False, f"schema does not parse: {exc}"
    for rec in _samples(json.loads(json.dumps(writer))):
        try:
            decode(writer, reader, encode(writer, rec))
        except Exception as exc:
            return False, f"{type(exc).__name__}: {exc}"
    return True, "ok"


class Registry:
    def __init__(self, root: Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _state(self) -> dict:
        return read_json(self.root / "registry.json", {"next_id": 1, "schemas": {}, "subjects": {}})

    def _save(self, st: dict) -> None:
        write_json(self.root / "registry.json", st)

    def set_mode(self, subject: str, mode: str) -> None:
        if mode not in MODES:
            raise ValueError(f"mode must be one of {sorted(MODES)}")
        st = self._state()
        st["subjects"].setdefault(subject, {"mode": "BACKWARD", "versions": []})["mode"] = mode
        self._save(st)

    def mode(self, subject: str) -> str:
        return self._state()["subjects"].get(subject, {}).get("mode", "BACKWARD")

    def versions(self, subject: str) -> list[int]:
        return self._state()["subjects"].get(subject, {}).get("versions", [])

    def schema(self, schema_id: int) -> dict:
        return json.loads(self._state()["schemas"][str(schema_id)])

    def latest(self, subject: str) -> tuple[int, dict]:
        vs = self.versions(subject)
        if not vs:
            raise KeyError(f"no schema registered under {subject}")
        return vs[-1], self.schema(vs[-1])

    def check(self, subject: str, schema: dict) -> list[str]:
        """The reasons this schema may not be registered under subject (empty when it may)."""
        mode = self.mode(subject)
        ids = self.versions(subject)
        if mode == "NONE" or not ids:
            return []
        against = ids if mode.endswith("_TRANSITIVE") else ids[-1:]
        problems = []
        for sid in against:
            old = self.schema(sid)
            if mode.startswith(("BACKWARD", "FULL")):
                ok, why = can_read(reader=schema, writer=old)
                if not ok:
                    problems.append(f"new schema cannot read data written with id {sid}: {why}")
            if mode.startswith(("FORWARD", "FULL")):
                ok, why = can_read(reader=old, writer=schema)
                if not ok:
                    problems.append(f"schema id {sid} cannot read data written with the new schema: {why}")
        return problems

    def register(self, subject: str, schema: dict) -> int:
        """Register a schema version; returns its id. Raises Incompatible with the reasons."""
        parse_schema(schema)
        canon = json.dumps(schema, sort_keys=True)
        st = self._state()
        for sid, text in st["schemas"].items():
            if text == canon and int(sid) in st["subjects"].get(subject, {}).get("versions", []):
                return int(sid)
        problems = self.check(subject, schema)
        if problems:
            raise Incompatible("; ".join(problems))
        st = self._state()
        sid = st["next_id"]
        st["next_id"] = sid + 1
        st["schemas"][str(sid)] = canon
        st["subjects"].setdefault(subject, {"mode": "BACKWARD", "versions": []})["versions"].append(sid)
        self._save(st)
        return sid

    # the wire format: the schema id travels with the bytes, as text so the log stays JSON
    def serialize(self, subject: str, record: dict, schema_id: int | None = None) -> dict:
        sid = schema_id if schema_id is not None else self.latest(subject)[0]
        return {"schema_id": sid, "avro": base64.b64encode(encode(self.schema(sid), record)).decode("ascii")}

    def deserialize(self, payload: dict, reader: dict | None = None) -> dict:
        writer = self.schema(payload["schema_id"])
        return decode(writer, reader or writer, base64.b64decode(payload["avro"]))
