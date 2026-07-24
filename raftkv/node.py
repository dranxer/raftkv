"""
A single Raft node — the consensus algorithm (Ongaro & Ousterhout, Figure 2).

The node is deliberately **I/O-free**: `tick()` and `handle(msg)` return a list of outgoing
messages instead of touching a socket. That makes the whole thing a pure state machine you
can drive deterministically under a simulated, fault-injecting network — which is exactly how
the tests prove election safety and no split-brain.

Guarantees implemented:
  * Election Safety — at most one leader per term (majority vote + one-vote-per-term).
  * Log Matching — AppendEntries consistency check (prevLogIndex/prevLogTerm).
  * Leader Completeness — the "up-to-date log" restriction on granting votes.
  * State-Machine Safety — a leader only advances commitIndex for an entry from its *own*
    term; earlier-term entries commit only indirectly.
Durability: currentTerm, votedFor and the log are persisted before replying to any RPC.
"""
from __future__ import annotations

from typing import Dict, List, Optional

from .kv import KVStore
from .log import Entry, RaftLog
from .storage import Storage

FOLLOWER, CANDIDATE, LEADER = "follower", "candidate", "leader"


def _msg(type_, term, frm, to, **kw):
    d = {"type": type_, "term": term, "from": frm, "to": to}
    d.update(kw)
    return d


class RaftNode:
    def __init__(self, node_id, peers: List, storage: Storage, kv: KVStore,
                 rng, election_timeout=(10, 20), heartbeat_interval=3,
                 snapshot_threshold=0):
        self.id = node_id
        self.peers = list(peers)
        self.all_ids = self.peers + [node_id]
        self.storage = storage
        self.kv = kv
        self.rng = rng
        self.election_timeout = election_timeout
        self.heartbeat_interval = heartbeat_interval
        self.snapshot_threshold = snapshot_threshold  # 0 == snapshots disabled

        # --- persistent (restored below) ---
        self.current_term = 0
        self.voted_for = None
        self.log = RaftLog()

        # --- volatile ---
        self.role = FOLLOWER
        self.commit_index = 0
        self.last_applied = 0
        self.leader_id = None
        self.votes = set()

        # --- leader volatile ---
        self.next_index: Dict = {}
        self.match_index: Dict = {}

        self.now = 0
        self.election_deadline = 0
        self.next_heartbeat = 0

        self._restore()
        self.reset_election_timer()

    # ------------------------------------------------------------------ #
    # persistence
    # ------------------------------------------------------------------ #
    def _restore(self):
        term, voted_for, log_state, snap = self.storage.load()
        self.current_term = term
        self.voted_for = voted_for
        self.log.load(log_state)
        if snap is not None:
            self.kv.restore(snap)
            self.last_applied = self.log.snapshot_index
            self.commit_index = self.log.snapshot_index

    def _persist(self, snapshot=None):
        self.storage.save(self.current_term, self.voted_for, self.log.to_dict(), snapshot)

    # ------------------------------------------------------------------ #
    # helpers
    # ------------------------------------------------------------------ #
    def _majority(self) -> int:
        return len(self.all_ids) // 2 + 1

    def reset_election_timer(self):
        lo, hi = self.election_timeout
        self.election_deadline = self.now + self.rng.randint(lo, hi)

    def _log_up_to_date(self, last_index, last_term) -> bool:
        """Raft §5.4.1: a candidate's log is at least as up to date as ours iff its last
        term is higher, or same term and its log is at least as long."""
        my_term, my_index = self.log.last_term(), self.log.last_index()
        return (last_term, last_index) >= (my_term, my_index)

    def is_leader(self) -> bool:
        return self.role == LEADER

    # ------------------------------------------------------------------ #
    # role transitions
    # ------------------------------------------------------------------ #
    def _become_follower(self, term):
        self.role = FOLLOWER
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self._persist()

    def _become_candidate(self) -> List[dict]:
        self.role = CANDIDATE
        self.current_term += 1
        self.voted_for = self.id
        self.votes = {self.id}
        self.leader_id = None
        self._persist()
        self.reset_election_timer()
        out = []
        for p in self.peers:
            out.append(_msg("RequestVote", self.current_term, self.id, p,
                            lastLogIndex=self.log.last_index(),
                            lastLogTerm=self.log.last_term()))
        # single-node cluster elects itself immediately
        if len(self.all_ids) == 1:
            return self._become_leader()
        return out

    def _become_leader(self) -> List[dict]:
        self.role = LEADER
        self.leader_id = self.id
        last = self.log.last_index()
        self.next_index = {p: last + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self.match_index[self.id] = last
        self.next_heartbeat = self.now  # send heartbeats right away
        return self._broadcast_append()

    # ------------------------------------------------------------------ #
    # clock
    # ------------------------------------------------------------------ #
    def tick(self, now: int) -> List[dict]:
        self.now = now
        if self.role in (FOLLOWER, CANDIDATE) and now >= self.election_deadline:
            return self._become_candidate()
        if self.role == LEADER and now >= self.next_heartbeat:
            self.next_heartbeat = now + self.heartbeat_interval
            return self._broadcast_append()
        return []

    # ------------------------------------------------------------------ #
    # client interface
    # ------------------------------------------------------------------ #
    def client_submit(self, command) -> tuple:
        """Append a command if we're the leader. Returns (accepted, index_or_leaderhint)."""
        if self.role != LEADER:
            return False, self.leader_id
        index = self.log.append(Entry(self.current_term, command))
        self.match_index[self.id] = index
        self._persist()
        return True, index

    # ------------------------------------------------------------------ #
    # message dispatch
    # ------------------------------------------------------------------ #
    def handle(self, msg: dict) -> List[dict]:
        # Any RPC/response with a newer term makes us a follower first (§5.1).
        if msg["term"] > self.current_term:
            self._become_follower(msg["term"])
        fn = {
            "RequestVote": self._on_request_vote,
            "RequestVoteResp": self._on_request_vote_resp,
            "AppendEntries": self._on_append_entries,
            "AppendEntriesResp": self._on_append_entries_resp,
            "InstallSnapshot": self._on_install_snapshot,
            "InstallSnapshotResp": self._on_install_snapshot_resp,
        }[msg["type"]]
        return fn(msg)

    # ---- RequestVote ----
    def _on_request_vote(self, m) -> List[dict]:
        grant = False
        if m["term"] == self.current_term and self.voted_for in (None, m["from"]) \
                and self._log_up_to_date(m["lastLogIndex"], m["lastLogTerm"]):
            grant = True
            self.voted_for = m["from"]
            self._persist()
            self.reset_election_timer()  # we recognised a viable candidate
        return [_msg("RequestVoteResp", self.current_term, self.id, m["from"],
                     voteGranted=grant)]

    def _on_request_vote_resp(self, m) -> List[dict]:
        if self.role != CANDIDATE or m["term"] != self.current_term:
            return []
        if m["voteGranted"]:
            self.votes.add(m["from"])
            if len(self.votes) >= self._majority():
                return self._become_leader()
        return []

    # ---- AppendEntries ----
    def _broadcast_append(self) -> List[dict]:
        return [self._append_for(p) for p in self.peers]

    def _append_for(self, peer) -> dict:
        ni = self.next_index[peer]
        prev = ni - 1
        # follower is behind our snapshot -> ship the snapshot instead
        if prev < self.log.snapshot_index:
            return _msg("InstallSnapshot", self.current_term, self.id, peer,
                        snapshotIndex=self.log.snapshot_index,
                        snapshotTerm=self.log.snapshot_term,
                        data=self.kv.snapshot())
        entries = [e.as_dict() for e in self.log.slice_from(ni)]
        return _msg("AppendEntries", self.current_term, self.id, peer,
                    prevLogIndex=prev, prevLogTerm=self.log.term_at(prev),
                    entries=entries, leaderCommit=self.commit_index)

    def _on_append_entries(self, m) -> List[dict]:
        if m["term"] < self.current_term:
            return [_msg("AppendEntriesResp", self.current_term, self.id, m["from"],
                         success=False, matchIndex=0)]
        # valid leader for our term
        self.role = FOLLOWER
        self.leader_id = m["from"]
        self.reset_election_timer()

        prev = m["prevLogIndex"]
        # consistency check (Log Matching Property)
        if prev > 0 and (not self.log.has_index(prev) or
                         self.log.term_at(prev) != m["prevLogTerm"]):
            return [_msg("AppendEntriesResp", self.current_term, self.id, m["from"],
                         success=False, matchIndex=self.log.last_index())]

        entries = [Entry.from_dict(e) for e in m["entries"]]
        self.log.append_from_leader(prev, entries)
        match = prev + len(entries)

        if m["leaderCommit"] > self.commit_index:
            self.commit_index = min(m["leaderCommit"], self.log.last_index())
            self._apply_committed()
        self._persist()
        return [_msg("AppendEntriesResp", self.current_term, self.id, m["from"],
                     success=True, matchIndex=match)]

    def _on_append_entries_resp(self, m) -> List[dict]:
        if self.role != LEADER or m["term"] != self.current_term:
            return []
        peer = m["from"]
        if m["success"]:
            self.match_index[peer] = max(self.match_index[peer], m["matchIndex"])
            self.next_index[peer] = self.match_index[peer] + 1
            self._advance_commit()
        else:
            # roll back and retry (matchIndex hint bounds the backup)
            self.next_index[peer] = max(1, min(self.next_index[peer] - 1,
                                               m["matchIndex"] + 1))
            return [self._append_for(peer)]
        return []

    # ---- InstallSnapshot ----
    def _on_install_snapshot(self, m) -> List[dict]:
        if m["term"] < self.current_term:
            return [_msg("InstallSnapshotResp", self.current_term, self.id, m["from"],
                         matchIndex=0)]
        self.role = FOLLOWER
        self.leader_id = m["from"]
        self.reset_election_timer()
        self.log.reset_to_snapshot(m["snapshotIndex"], m["snapshotTerm"])
        self.kv.restore(m["data"])
        self.commit_index = m["snapshotIndex"]
        self.last_applied = m["snapshotIndex"]
        self._persist(snapshot=self.kv.snapshot())
        return [_msg("InstallSnapshotResp", self.current_term, self.id, m["from"],
                     matchIndex=m["snapshotIndex"])]

    def _on_install_snapshot_resp(self, m) -> List[dict]:
        if self.role != LEADER or m["term"] != self.current_term:
            return []
        peer = m["from"]
        self.match_index[peer] = max(self.match_index[peer], m["matchIndex"])
        self.next_index[peer] = self.match_index[peer] + 1
        return []

    # ------------------------------------------------------------------ #
    # commit & apply
    # ------------------------------------------------------------------ #
    def _advance_commit(self):
        # Find the highest N replicated on a majority, restricted to the current term.
        for n in range(self.log.last_index(), self.commit_index, -1):
            if self.log.term_at(n) != self.current_term:
                continue  # §5.4.2 — never commit a prior term's entry directly
            count = sum(1 for pid in self.all_ids if self.match_index.get(pid, 0) >= n)
            if count >= self._majority():
                self.commit_index = n
                self._apply_committed()
                break

    def _apply_committed(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log.entry_at(self.last_applied)
            self.kv.apply(entry.command)
        self._maybe_snapshot()

    def _maybe_snapshot(self):
        if self.snapshot_threshold <= 0:
            return
        if self.last_applied - self.log.snapshot_index >= self.snapshot_threshold:
            term = self.log.term_at(self.last_applied)
            self.log.compact(self.last_applied, term)
            self._persist(snapshot=self.kv.snapshot())
