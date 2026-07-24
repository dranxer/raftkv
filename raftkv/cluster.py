"""
A deterministic simulation harness.

Instead of real sockets and wall-clock timers, the cluster advances a **logical clock** one
tick at a time and moves messages through an in-memory network that can drop packets, add
latency, and **partition** the nodes into isolated groups. Everything is driven by a seeded
RNG, so any bug — a split-brain, a lost commit — reproduces exactly. This is how you *prove*
Raft behaves under faults, rather than hoping.
"""
from __future__ import annotations

import random
from typing import Dict, List, Optional

from .kv import KVStore
from .node import LEADER, RaftNode
from .storage import Storage


class Cluster:
    def __init__(self, n: int, seed: int = 0, election_timeout=(10, 20),
                 heartbeat_interval=3, msg_latency=(1, 2), snapshot_threshold=0):
        self.rng = random.Random(seed)
        self.ids = list(range(n))
        self.msg_latency = msg_latency
        self.storages: Dict[int, Storage] = {i: Storage() for i in self.ids}
        self.kvs: Dict[int, KVStore] = {i: KVStore() for i in self.ids}
        self.nodes: Dict[int, RaftNode] = {}
        for i in self.ids:
            peers = [j for j in self.ids if j != i]
            self.nodes[i] = RaftNode(
                i, peers, self.storages[i], self.kvs[i],
                random.Random(self.rng.random()),
                election_timeout=election_timeout,
                heartbeat_interval=heartbeat_interval,
                snapshot_threshold=snapshot_threshold,
            )
        self.now = 0
        self.inflight: List[tuple] = []      # (deliver_at, msg)
        self.crashed = set()                 # nodes that are "powered off"
        self.partitions: List[set] = []      # list of groups; [] == fully connected

    # ---------------- connectivity ----------------
    def _connected(self, a, b) -> bool:
        if not self.partitions:
            return True
        for group in self.partitions:
            if a in group and b in group:
                return True
        return False

    def partition(self, *groups: List[int]):
        """Split the cluster into isolated groups, e.g. partition([0,1],[2,3,4])."""
        self.partitions = [set(g) for g in groups]

    def heal(self):
        self.partitions = []

    def crash(self, node_id):
        """Power a node off (it stops ticking; its persistent state survives)."""
        self.crashed.add(node_id)

    def restart(self, node_id):
        """Power a node back on — it reconstructs itself purely from persistent storage."""
        self.crashed.discard(node_id)
        peers = [j for j in self.ids if j != node_id]
        self.nodes[node_id] = RaftNode(
            node_id, peers, self.storages[node_id], self.kvs[node_id],
            random.Random(self.rng.random()),
            election_timeout=self.nodes[node_id].election_timeout,
            heartbeat_interval=self.nodes[node_id].heartbeat_interval,
            snapshot_threshold=self.nodes[node_id].snapshot_threshold,
        )

    # ---------------- delivery ----------------
    def _send(self, messages):
        for m in messages:
            lo, hi = self.msg_latency
            self.inflight.append((self.now + self.rng.randint(lo, hi), m))

    def step(self, ticks: int = 1):
        for _ in range(ticks):
            self.now += 1
            # 1) deliver everything due, respecting crashes + partitions
            due = [m for (t, m) in self.inflight if t <= self.now]
            self.inflight = [(t, m) for (t, m) in self.inflight if t > self.now]
            for m in due:
                src, dst = m["from"], m["to"]
                if dst in self.crashed or not self._connected(src, dst):
                    continue  # dropped
                self._send(self.nodes[dst].handle(m))
            # 2) tick every live node
            for i in self.ids:
                if i not in self.crashed:
                    self._send(self.nodes[i].tick(self.now))

    def run_until(self, predicate, max_ticks=2000):
        for _ in range(max_ticks):
            self.step()
            if predicate():
                return True
        return False

    # ---------------- inspection ----------------
    def leaders(self, term: Optional[int] = None) -> List[int]:
        out = []
        for i in self.ids:
            if i in self.crashed:
                continue
            node = self.nodes[i]
            if node.role == LEADER and (term is None or node.current_term == term):
                out.append(i)
        return out

    def leader(self) -> Optional[int]:
        ls = self.leaders()
        return ls[0] if len(ls) == 1 else (ls[0] if ls else None)

    def submit(self, command) -> tuple:
        """Send a command to the current leader (if any)."""
        lead = None
        for i in self.ids:
            if i not in self.crashed and self.nodes[i].role == LEADER:
                lead = i
                break
        if lead is None:
            return False, None
        return self.nodes[lead].client_submit(command)

    def wait_for_leader(self, max_ticks=2000) -> Optional[int]:
        if self.run_until(lambda: len(self.leaders()) >= 1, max_ticks):
            return self.leader()
        return None
