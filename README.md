# raftkv — Raft consensus from scratch ⚖️

![Python](https://img.shields.io/badge/Python-3.9+-3776AB?logo=python&logoColor=white)
[![CI](https://github.com/dranxer/raftkv/actions/workflows/ci.yml/badge.svg)](https://github.com/dranxer/raftkv/actions/workflows/ci.yml)
![Coverage](https://img.shields.io/badge/coverage-92%25-brightgreen)
![Dependencies](https://img.shields.io/badge/runtime%20deps-0-success)
![License](https://img.shields.io/badge/License-MIT-green)

A from-scratch implementation of the **Raft consensus algorithm** and a **replicated,
fault-tolerant key-value store** built on top of it — in pure Python, zero runtime
dependencies. It does leader election, log replication, persistence, log compaction via
**snapshots**, and it's tested under a **deterministic fault-injecting network** that kills
leaders and partitions the cluster to prove there's never a split-brain.

> Most candidates can *describe* Raft. Very few have built one. This one passes a chaos suite
> that asserts election safety across 15 random seeds and that a minority partition can never
> commit. See [Interview talking points](#interview-talking-points).


<p align="center"><img src="docs/architecture.svg" alt="raftkv architecture" width="100%"></p>

## See it work

```bash
python scripts/demo.py
```

```
3) Automatic re-election — a new leader takes over
  node  role       term  commit  log
  4     leader     2     6       6      ← node 1 (old leader) was killed

>> network partition: [4, 0] | [1, 2, 3]
4) Split brain avoided — majority elects a leader, minority cannot
  1     follower   3     10      10   P1
  2     leader     3     10      10   P1     ← majority side commits
  4     leader     2     10      10   P0     ← deposed leader, stuck, CANNOT commit
   majority-side committed 'z'? True  (only the majority can commit)

5) Converged — one leader, identical logs everywhere
   all live nodes identical: True
```

## Why it's built as a simulation

The `RaftNode` is **I/O-free**: `tick()` and `handle(msg)` return outgoing messages instead
of touching a socket. A `Cluster` harness drives a **logical clock** and moves those messages
through an in-memory network that can drop, delay, and **partition**. Everything runs off a
seeded RNG, so any anomaly reproduces exactly. That's what makes it possible to *prove*
safety under faults instead of hoping — and it's the same technique used by serious Raft test
suites (and by Jepsen-style testing).

## Safety properties implemented

| Property | How | Test |
|----------|-----|------|
| **Election Safety** — ≤1 leader per term | majority vote + one vote per term | `test_at_most_one_leader_per_term` (15 seeds) |
| **Log Matching** | AppendEntries prevLogIndex/prevLogTerm check | `test_replicates_committed_commands_to_all` |
| **Leader Completeness** | "up-to-date log" vote restriction (§5.4.1) | `test_minority_partition_cannot_commit` |
| **State-Machine Safety** | commit only current-term entries (§5.4.2) | `test_leader_failover_preserves_committed_data` |
| **Durability** | term/vote/log fsynced before replying | `test_state_survives_crash_and_restart` |
| **Log compaction** | snapshot + InstallSnapshot RPC | `test_snapshot_and_catch_up_via_install_snapshot` |

## Layout

```
raftkv/
  node.py      # the algorithm: elections, replication, commit rules, snapshots (Figure 2)
  log.py       # snapshot-aware replicated log with the consistency/conflict rules
  storage.py   # persistent state (term, votedFor, log) — in-memory + fsync'd file variant
  kv.py        # the replicated state machine (a key-value store)
  cluster.py   # deterministic simulation: logical clock, network, partitions, crashes
tests/         # 7 chaos tests (run with pytest)
scripts/demo.py# the narrated terminal demo above
```

## Run the tests

```bash
pip install -r requirements-dev.txt
python -m pytest -q      # 7 passing
```

## Interview talking points

- **“Walk me through a leader election.”** A follower that hears no heartbeat before a
  randomized timeout becomes a candidate, bumps the term, votes for itself, and asks for
  votes; a node grants at most one vote per term and only to a candidate whose log is at
  least as up to date as its own; a majority wins (`node.py: _become_candidate`,
  `_on_request_vote`). Randomized timeouts are why elections converge instead of dueling.
- **“How does Raft stay consistent — why can’t two leaders both commit?”** A leader needs a
  majority to commit, and two majorities always intersect, so two leaders in the same term
  can’t both exist; a partitioned old leader simply never reaches a majority and stalls
  (`test_minority_partition_cannot_commit`).
- **“What’s the log-matching property?”** AppendEntries carries the index+term of the entry
  *before* the new ones; a follower rejects if it doesn’t match, and the leader backs up until
  the logs align — guaranteeing identical prefixes (`node.py: _on_append_entries`).
- **“Why only commit current-term entries directly?”** Committing a previous term’s entry by
  majority alone is unsafe (the Figure-8 scenario); we only advance commitIndex to an entry
  from the leader’s own term, which drags the earlier ones along (`node.py: _advance_commit`).
- **“How do you stop the log growing forever?”** Snapshots: compact the applied prefix into a
  state-machine snapshot, discard those log entries, and ship the snapshot to a follower
  that’s fallen too far behind via InstallSnapshot (`node.py: _maybe_snapshot`, `_append_for`).
- **“How is it durable?”** currentTerm, votedFor and the log are fsynced *before* responding,
  so a crashed-and-restarted node never violates its past votes (`storage.py: FileStorage`).

## Scope (deliberate)

Single-server membership changes and a real network transport are natural extensions; the core
(election, replication, persistence, snapshots) is complete and chaos-tested. Reads in the demo
are linearizable by going through the log; lease-based fast reads would be a nice add.

## What I learned

The subtle one is **why Raft only commits entries from the leader's *current* term** (§5.4.2 —
the Figure-8 scenario). A leader that blindly committed a previous term's entry just because a
majority stored it could later have that entry overwritten, violating State-Machine Safety. So
`_advance_commit` only advances the commit index to an entry from the leader's own term, which
drags the earlier ones along safely. Building the deterministic partition harness also drove
home *why* two majorities can't both commit: they always intersect, so a partitioned old leader
simply never reaches quorum and stalls — visible live in the demo.

## License

MIT — see [LICENSE](LICENSE).
