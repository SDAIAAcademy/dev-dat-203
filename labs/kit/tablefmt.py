"""A small table format with a commit log: the course's teaching stand-in for Delta Lake or Iceberg.

The table is a folder:
- data/part-*.jsonl hold the rows (a real format uses Parquet files);
- _log/00000001.json, 00000002.json ... are the commits. A commit lists the data files it adds
  and removes; the table at version n is every file added and not removed by commits 1 to n.
  A commit file is created only if its number is free, so two writers cannot both commit version n.
- A commit may carry a transaction marker {"app_id", "version"}: append() skips a write whose
  marker is not newer than the last one committed for that app_id. This is what makes a replayed
  micro-batch harmless, as Delta Lake's txnAppId and txnVersion do.

A reader sees only committed versions. A data file written by a writer that died before its
commit is in no version: it is an orphan, ignored by readers, removed by vacuum().
"""
from __future__ import annotations

import json
import os
from pathlib import Path


class CommitConflict(Exception):
    pass


class Table:
    def __init__(self, root: Path):
        self.root = Path(root)
        (self.root / "data").mkdir(parents=True, exist_ok=True)
        (self.root / "_log").mkdir(parents=True, exist_ok=True)

    # ------------------------------------------------------------ the log
    def version(self) -> int:
        vs = [int(p.stem) for p in (self.root / "_log").glob("*.json")]
        return max(vs) if vs else 0

    def commits(self) -> list[dict]:
        out = []
        for p in sorted((self.root / "_log").glob("*.json")):
            out.append(json.loads(p.read_text(encoding="utf-8")))
        return out

    def _commit(self, actions: dict, txn: dict | None, op: str) -> int:
        v = self.version() + 1
        body = {"version": v, "op": op, **actions}
        if txn:
            body["txn"] = txn
        path = self.root / "_log" / f"{v:08d}.json"
        tmp = self.root / "_log" / f".{v:08d}.{os.urandom(4).hex()}.tmp"
        with open(tmp, "w", encoding="utf-8", newline="\n") as f:
            f.write(json.dumps(body, sort_keys=True, indent=1) + "\n")
        try:
            os.link(tmp, path)  # appears whole or not at all, and never over another writer's commit
        except FileExistsError as exc:
            raise CommitConflict(f"version {v} was committed by another writer") from exc
        finally:
            tmp.unlink()
        return v

    def txn_version(self, app_id: str) -> int | None:
        last = None
        for c in self.commits():
            t = c.get("txn")
            if t and t["app_id"] == app_id:
                last = t["version"]
        return last

    def files(self, version: int | None = None) -> list[str]:
        live: dict[str, bool] = {}
        for c in self.commits():
            if version is not None and c["version"] > version:
                break
            for f in c.get("add", []):
                live[f["path"]] = True
            for f in c.get("remove", []):
                live.pop(f, None)
        return sorted(live)

    # ------------------------------------------------------------ writing
    def _write_file(self, rows: list[dict]) -> dict:
        name = f"data/part-{self.version() + 1:05d}-{os.urandom(4).hex()}.jsonl"
        with open(self.root / name, "w", encoding="utf-8", newline="\n") as f:
            for r in rows:
                f.write(json.dumps(r, sort_keys=True) + "\n")
        return {"path": name, "rows": len(rows)}

    def append(self, rows: list[dict], app_id: str | None = None, txn_version: int | None = None,
               before_commit=None) -> int | None:
        """Append rows as one commit. With app_id and txn_version, a write already committed is skipped.

        Returns the new table version, or None when the write was skipped as a duplicate.
        before_commit, if given, is called after the data file is written and before the commit
        (the labs use it to crash at the worst moment).
        """
        if app_id is not None:
            last = self.txn_version(app_id)
            if last is not None and txn_version <= last:
                return None
        added = self._write_file(rows) if rows else None
        if before_commit:
            before_commit()
        txn = {"app_id": app_id, "version": txn_version} if app_id is not None else None
        return self._commit({"add": [added] if added else []}, txn, "append")

    def compact(self, target_rows: int = 2000) -> tuple[int, int]:
        """Rewrite the live files smaller than target_rows into files of about target_rows.

        Returns (files before, files after). The rows do not change, only their files.
        """
        live = self.files()
        small = [p for p in live if self._count(p) < target_rows]
        if len(small) < 2:
            return len(live), len(live)
        rows, adds = [], []
        for p in small:
            rows.extend(self._read_file(p))
        for i in range(0, len(rows), target_rows):
            adds.append(self._write_file(rows[i:i + target_rows]))
        self._commit({"add": adds, "remove": small}, None, "compact")
        return len(live), len(self.files())

    def vacuum(self) -> int:
        """Delete data files in no version at all (orphans of writers that died before committing).

        A real format also deletes files only older versions use, after a retention period; this
        kit keeps every version readable.
        """
        referenced = set()
        for c in self.commits():
            for f in c.get("add", []):
                referenced.add(f["path"])
        n = 0
        for p in (self.root / "data").glob("*.jsonl"):
            if f"data/{p.name}" not in referenced:
                p.unlink()
                n += 1
        return n

    # ------------------------------------------------------------ reading
    def _read_file(self, rel: str) -> list[dict]:
        out = []
        with open(self.root / rel, encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    out.append(json.loads(line))
        return out

    def _count(self, rel: str) -> int:
        with open(self.root / rel, encoding="utf-8") as f:
            return sum(1 for line in f if line.strip())

    def read(self, version: int | None = None) -> list[dict]:
        out = []
        for p in self.files(version):
            out.extend(self._read_file(p))
        return out

    def new_files(self, after_version: int, upto_version: int | None = None) -> list[str]:
        """Files added by appends after a version (up to another, if given): what an incremental
        reader still has to read."""
        out = []
        for c in self.commits():
            if upto_version is not None and c["version"] > upto_version:
                break
            if c["version"] > after_version and c["op"] == "append":
                out.extend(f["path"] for f in c.get("add", []))
        return out

    def read_files(self, paths: list[str]) -> list[dict]:
        out = []
        for p in paths:
            out.extend(self._read_file(p))
        return out
