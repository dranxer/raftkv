"""
The replicated log.

Indices are **1-based** (index 0 means "empty / before the first entry"), matching the
Raft paper. The log is *snapshot-aware*: once a prefix has been captured in a snapshot it is
discarded, so `snapshot_index` is the last index the snapshot covers and `entries` only holds
indices strictly greater than that. All index math goes through this class so the node never
touches raw list offsets.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import List, Optional


@dataclass
class Entry:
    term: int
    command: object  # an opaque state-machine command (e.g. {"op":"set","key":"x","val":1})

    def as_dict(self):
        return {"term": self.term, "command": self.command}

    @staticmethod
    def from_dict(d):
        return Entry(d["term"], d["command"])


class RaftLog:
    def __init__(self):
        self.entries: List[Entry] = []
        self.snapshot_index: int = 0
        self.snapshot_term: int = 0

    # ---------- boundaries ----------
    def last_index(self) -> int:
        return self.snapshot_index + len(self.entries)

    def last_term(self) -> int:
        if self.entries:
            return self.entries[-1].term
        return self.snapshot_term

    def term_at(self, index: int) -> int:
        if index == 0:
            return 0
        if index == self.snapshot_index:
            return self.snapshot_term
        if index < self.snapshot_index:
            raise IndexError(f"index {index} is compacted (snapshot at {self.snapshot_index})")
        pos = index - self.snapshot_index - 1
        if pos >= len(self.entries):
            raise IndexError(f"index {index} beyond last {self.last_index()}")
        return self.entries[pos].term

    def has_index(self, index: int) -> bool:
        return self.snapshot_index <= index <= self.last_index()

    def entry_at(self, index: int) -> Entry:
        return self.entries[index - self.snapshot_index - 1]

    def slice_from(self, index: int) -> List[Entry]:
        """All entries with index >= `index` (index must be > snapshot_index)."""
        start = max(index, self.snapshot_index + 1)
        return self.entries[start - self.snapshot_index - 1:]

    # ---------- mutation ----------
    def append(self, entry: Entry) -> int:
        self.entries.append(entry)
        return self.last_index()

    def append_from_leader(self, prev_index: int, new_entries: List[Entry]):
        """
        AppendEntries body: reconcile our log with the leader's, starting after
        prev_index. Existing entries that conflict (same index, different term) are
        truncated; matching entries are kept (idempotent retries don't corrupt the log).
        """
        idx = prev_index
        for e in new_entries:
            idx += 1
            if idx <= self.snapshot_index:
                continue  # already covered by snapshot
            if idx <= self.last_index():
                if self.term_at(idx) == e.term:
                    continue  # already have this entry
                # conflict: delete this and everything after it
                del self.entries[idx - self.snapshot_index - 1:]
            self.entries.append(e)

    # ---------- snapshots ----------
    def compact(self, upto_index: int, upto_term: int):
        """Discard the prefix up to and including upto_index (log compaction)."""
        if upto_index <= self.snapshot_index:
            return
        keep = self.slice_from(upto_index + 1) if upto_index < self.last_index() else []
        self.snapshot_index = upto_index
        self.snapshot_term = upto_term
        self.entries = keep

    def reset_to_snapshot(self, snapshot_index: int, snapshot_term: int):
        """Adopt a snapshot from the leader (InstallSnapshot): drop the whole log."""
        self.snapshot_index = snapshot_index
        self.snapshot_term = snapshot_term
        self.entries = []

    # ---------- persistence ----------
    def to_dict(self):
        return {
            "snapshot_index": self.snapshot_index,
            "snapshot_term": self.snapshot_term,
            "entries": [e.as_dict() for e in self.entries],
        }

    def load(self, d):
        self.snapshot_index = d.get("snapshot_index", 0)
        self.snapshot_term = d.get("snapshot_term", 0)
        self.entries = [Entry.from_dict(x) for x in d.get("entries", [])]
