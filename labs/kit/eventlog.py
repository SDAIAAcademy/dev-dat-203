"""A partitioned, append-only log on disk: the course's teaching stand-in for a Kafka-style broker.

It keeps the mechanisms the labs need and nothing else:
- a topic has N partitions; a record with a key goes to partition hash(key) mod N, so one key
  always lands in one partition (a broker of the Kafka family uses murmur2 for this; the kit uses
  CRC-32, which is enough to show the idea);
- a record without a key goes round-robin;
- each partition is one file of JSON lines; a record's offset is its position in the partition
  and never changes, even after retention removes older records (the log start offset moves);
- consumer groups commit the next offset to read, per partition, in their own small files;
- retention by age ("delete") and compaction by key ("compact") with tombstones (value null).

Writes survive a killed process (the operating system holds what was written), not a power cut:
the kit does not force every write to disk, to keep the labs fast.

What it does not do: replication, network clients, transactions across partitions. The slides
say which real setting each kit setting stands for.
"""
from __future__ import annotations

import json
import os
import zlib
from pathlib import Path

from common import read_json, write_json


class Log:
    def __init__(self, root: Path):
        self.root = Path(root)
        (self.root / "topics").mkdir(parents=True, exist_ok=True)
        (self.root / "groups").mkdir(parents=True, exist_ok=True)
        self._rr: dict[str, int] = {}

    # ------------------------------------------------------------ topics
    def create_topic(self, name: str, partitions: int, retention_s: int | None = None,
                     cleanup: str = "delete", delete_retention_s: int = 3600) -> None:
        d = self.root / "topics" / name
        d.mkdir(parents=True, exist_ok=True)
        cfg = {"partitions": partitions, "retention_s": retention_s, "cleanup": cleanup,
               "delete_retention_s": delete_retention_s}
        old = read_json(d / "config.json")
        if old and old["partitions"] != partitions:
            raise ValueError(f"topic {name} exists with {old['partitions']} partitions")
        write_json(d / "config.json", cfg)
        for p in range(partitions):
            (d / f"p{p}.jsonl").touch()

    def topics(self) -> list[str]:
        return sorted(p.name for p in (self.root / "topics").iterdir() if p.is_dir())

    def config(self, topic: str) -> dict:
        cfg = read_json(self.root / "topics" / topic / "config.json")
        if cfg is None:
            raise KeyError(f"no topic {topic}")
        return cfg

    def set_config(self, topic: str, **changes) -> None:
        cfg = self.config(topic)
        cfg.update(changes)
        write_json(self.root / "topics" / topic / "config.json", cfg)

    def partitions(self, topic: str) -> int:
        return self.config(topic)["partitions"]

    def _pfile(self, topic: str, p: int) -> Path:
        return self.root / "topics" / topic / f"p{p}.jsonl"

    # ------------------------------------------------------------ producing
    @staticmethod
    def partition_for(key: str | None, n: int) -> int | None:
        if key is None:
            return None
        return zlib.crc32(key.encode("utf-8")) % n

    def end_offset(self, topic: str, p: int) -> int:
        """The offset the next record of this partition will get."""
        meta = read_json(self.root / "topics" / topic / f"p{p}.meta.json", {"next": 0, "start": 0})
        return meta["next"]

    def start_offset(self, topic: str, p: int) -> int:
        meta = read_json(self.root / "topics" / topic / f"p{p}.meta.json", {"next": 0, "start": 0})
        return meta["start"]

    def produce(self, topic: str, key: str | None, value, ts: int | None = None,
                headers: dict | None = None, partition: int | None = None) -> tuple[int, int]:
        """Append one record; returns (partition, offset). value None is a tombstone."""
        n = self.partitions(topic)
        p = partition if partition is not None else self.partition_for(key, n)
        if p is None:
            p = self._rr.get(topic, 0) % n
            self._rr[topic] = p + 1
        metaf = self.root / "topics" / topic / f"p{p}.meta.json"
        meta = read_json(metaf, {"next": 0, "start": 0})
        off = meta["next"]
        rec = {"offset": off, "key": key, "value": value, "ts": ts}
        if headers:
            rec["headers"] = headers
        with open(self._pfile(topic, p), "a", encoding="utf-8", newline="\n") as f:
            f.write(json.dumps(rec, sort_keys=True) + "\n")
        meta["next"] = off + 1
        write_json(metaf, meta)
        return p, off

    def produce_many(self, topic: str, records: list[tuple]) -> list[tuple[int, int]]:
        """Append many (key, value, ts) records at once; same partitioning as produce()."""
        n = self.partitions(topic)
        by_p: dict[int, list] = {}
        out = []
        for key, value, ts in records:
            p = self.partition_for(key, n)
            if p is None:
                p = self._rr.get(topic, 0) % n
                self._rr[topic] = p + 1
            by_p.setdefault(p, []).append((key, value, ts))
            out.append(p)
        offsets = {}
        for p, recs in by_p.items():
            metaf = self.root / "topics" / topic / f"p{p}.meta.json"
            meta = read_json(metaf, {"next": 0, "start": 0})
            with open(self._pfile(topic, p), "a", encoding="utf-8", newline="\n") as f:
                for key, value, ts in recs:
                    f.write(json.dumps({"offset": meta["next"], "key": key, "value": value, "ts": ts},
                                       sort_keys=True) + "\n")
                    offsets.setdefault(p, []).append(meta["next"])
                    meta["next"] += 1
            write_json(metaf, meta)
        res, idx = [], {p: 0 for p in offsets}
        for p in out:
            res.append((p, offsets[p][idx[p]]))
            idx[p] += 1
        return res

    # ------------------------------------------------------------ consuming
    def read(self, topic: str, p: int, offset: int, max_records: int = 1000) -> list[dict]:
        """Records of partition p from offset on (at most max_records), oldest first."""
        out = []
        with open(self._pfile(topic, p), encoding="utf-8") as f:
            for line in f:
                if not line.strip():
                    continue
                rec = json.loads(line)
                if rec["offset"] >= offset:
                    out.append(rec)
                    if len(out) >= max_records:
                        break
        return out

    def read_all(self, topic: str) -> list[dict]:
        out = []
        for p in range(self.partitions(topic)):
            for rec in self.read(topic, p, 0, 10**9):
                rec["partition"] = p
                out.append(rec)
        return out

    # ------------------------------------------------------------ consumer groups
    def _gfile(self, group: str, topic: str, p: int) -> Path:
        return self.root / "groups" / group / f"{topic}-{p}.json"

    def commit(self, group: str, topic: str, p: int, next_offset: int) -> None:
        write_json(self._gfile(group, topic, p), {"next": next_offset})

    def committed(self, group: str, topic: str, p: int) -> int | None:
        c = read_json(self._gfile(group, topic, p))
        return None if c is None else c["next"]

    def lag(self, group: str, topic: str) -> dict[int, int]:
        out = {}
        for p in range(self.partitions(topic)):
            c = self.committed(group, topic, p)
            out[p] = self.end_offset(topic, p) - (c if c is not None else self.start_offset(topic, p))
        return out

    @staticmethod
    def assign(members: list[str], partitions: int) -> dict[str, list[int]]:
        """Range assignment: members sorted, partitions split into contiguous runs."""
        members = sorted(members)
        out = {m: [] for m in members}
        if not members:
            return out
        per, extra = divmod(partitions, len(members))
        p = 0
        for i, m in enumerate(members):
            take = per + (1 if i < extra else 0)
            out[m] = list(range(p, p + take))
            p += take
        return out

    # ------------------------------------------------------------ retention and compaction
    def _rewrite(self, topic: str, p: int, keep: list[dict]) -> None:
        path = self._pfile(topic, p)
        tmp = path.with_name(path.name + ".part")
        with open(tmp, "w", encoding="utf-8", newline="\n") as f:
            for rec in keep:
                f.write(json.dumps(rec, sort_keys=True) + "\n")
        os.replace(tmp, path)
        metaf = self.root / "topics" / topic / f"p{p}.meta.json"
        meta = read_json(metaf, {"next": 0, "start": 0})
        meta["start"] = keep[0]["offset"] if keep else meta["next"]
        write_json(metaf, meta)

    def apply_retention(self, topic: str, now: int) -> int:
        """Delete records older than retention_s (by ts). Returns how many were removed."""
        cfg = self.config(topic)
        if cfg.get("retention_s") is None:
            return 0
        removed = 0
        for p in range(cfg["partitions"]):
            recs = self.read(topic, p, 0, 10**9)
            keep = [r for r in recs if r["ts"] is None or r["ts"] >= now - cfg["retention_s"]]
            removed += len(recs) - len(keep)
            self._rewrite(topic, p, keep)
        return removed

    def compact(self, topic: str, now: int) -> int:
        """Keep the latest record of each key; drop a tombstone once it is older than delete_retention_s.

        Offsets are kept: a compacted partition has gaps. Returns how many records were removed.
        """
        cfg = self.config(topic)
        removed = 0
        for p in range(cfg["partitions"]):
            recs = self.read(topic, p, 0, 10**9)
            latest = {}
            for r in recs:
                latest[r["key"]] = r["offset"]
            keep = []
            for r in recs:
                if r["key"] is not None and latest[r["key"]] != r["offset"]:
                    continue
                if r["value"] is None and r["ts"] is not None and r["ts"] < now - cfg["delete_retention_s"]:
                    continue
                keep.append(r)
            removed += len(recs) - len(keep)
            self._rewrite(topic, p, keep)
        return removed
