"""
Persistent state.

Raft's safety proof requires that `currentTerm`, `votedFor`, and the log survive crashes and
are written to stable storage *before* the node responds to an RPC. This class provides that;
tests use the in-memory variant (fast, and crash/restart is modelled by constructing a fresh
node from the same Storage object), while `FileStorage` writes JSON to disk with fsync.
"""
from __future__ import annotations

import json
import os


class Storage:
    """In-memory persistent state (survives a node object being recreated)."""

    def __init__(self):
        self.current_term = 0
        self.voted_for = None
        self.log_state = {"snapshot_index": 0, "snapshot_term": 0, "entries": []}
        self.snapshot = None  # serialized state-machine snapshot bytes/obj

    def save(self, current_term, voted_for, log_state, snapshot=None):
        self.current_term = current_term
        self.voted_for = voted_for
        self.log_state = log_state
        if snapshot is not None:
            self.snapshot = snapshot

    def load(self):
        return self.current_term, self.voted_for, self.log_state, self.snapshot


class FileStorage(Storage):
    """Durable variant: atomic JSON write + fsync."""

    def __init__(self, path: str):
        super().__init__()
        self.path = path
        if os.path.exists(path):
            with open(path) as f:
                d = json.load(f)
            self.current_term = d["current_term"]
            self.voted_for = d["voted_for"]
            self.log_state = d["log_state"]
            self.snapshot = d.get("snapshot")

    def save(self, current_term, voted_for, log_state, snapshot=None):
        super().save(current_term, voted_for, log_state, snapshot)
        tmp = self.path + ".tmp"
        with open(tmp, "w") as f:
            json.dump({
                "current_term": self.current_term,
                "voted_for": self.voted_for,
                "log_state": self.log_state,
                "snapshot": self.snapshot,
            }, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)  # atomic
