"""The replicated state machine: a key-value store.

Raft's job is to agree on an ordered log of commands; the state machine just applies them.
Because every node applies the *same* committed commands in the *same* order, every node's
KV store ends up identical — that's the whole point of consensus.
"""
from __future__ import annotations


class KVStore:
    def __init__(self):
        self.data = {}

    def apply(self, command: dict):
        op = command.get("op")
        if op == "set":
            self.data[command["key"]] = command["val"]
            return command["val"]
        if op == "delete":
            return self.data.pop(command["key"], None)
        if op == "get":  # linearizable read committed through the log
            return self.data.get(command["key"])
        raise ValueError(f"unknown op {op!r}")

    def snapshot(self) -> dict:
        return dict(self.data)

    def restore(self, snap: dict):
        self.data = dict(snap or {})
