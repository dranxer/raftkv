"""
Chaos tests. Each proves a Raft safety or liveness property under faults.
The simulation is seeded, so failures are perfectly reproducible.
"""
from raftkv.cluster import Cluster


def _committed_kv(cluster, node_id):
    return cluster.kvs[node_id].data


def _advance(cluster, ticks=60):
    cluster.step(ticks)


# ---------------------------------------------------------------- elections
def test_elects_single_leader():
    c = Cluster(5, seed=1)
    assert c.wait_for_leader() is not None
    assert len(c.leaders()) == 1, "there must be exactly one leader"


def test_at_most_one_leader_per_term():
    """Run a chaotic cluster and assert no term ever has two leaders."""
    for seed in range(15):
        c = Cluster(5, seed=seed)
        seen_terms = {}
        for _ in range(300):
            c.step()
            for lid in c.leaders():
                term = c.nodes[lid].current_term
                if term in seen_terms and seen_terms[term] != lid:
                    raise AssertionError(
                        f"split-brain: leaders {seen_terms[term]} and {lid} in term {term}")
                seen_terms[term] = lid


# ---------------------------------------------------------------- replication
def test_replicates_committed_commands_to_all():
    c = Cluster(5, seed=2)
    c.wait_for_leader()
    for i in range(20):
        ok, _ = c.submit({"op": "set", "key": f"k{i}", "val": i})
        assert ok
        c.step(8)
    c.step(80)  # let replication + commit settle
    ref = _committed_kv(c, c.leader())
    assert len(ref) == 20
    for i in c.ids:
        assert _committed_kv(c, i) == ref, f"node {i} diverged from the leader"


# ---------------------------------------------------------------- failover
def test_leader_failover_preserves_committed_data():
    c = Cluster(5, seed=3)
    old = c.wait_for_leader()
    for i in range(10):
        c.submit({"op": "set", "key": f"k{i}", "val": i}); c.step(8)
    c.step(60)

    c.crash(old)                       # kill the leader
    new = c.wait_for_leader()
    assert new is not None and new != old, "a new leader must take over"

    for i in range(10, 20):
        ok, _ = c.submit({"op": "set", "key": f"k{i}", "val": i}); c.step(8)
    c.step(80)
    # every live node agrees, and no committed data was lost
    live = [i for i in c.ids if i not in c.crashed]
    ref = _committed_kv(c, new)
    assert ref["k5"] == 5 and ref["k15"] == 15
    for i in live:
        assert _committed_kv(c, i) == ref


# ---------------------------------------------------------------- partitions
def test_minority_partition_cannot_commit():
    c = Cluster(5, seed=4)
    leader = c.wait_for_leader()
    for i in range(5):
        c.submit({"op": "set", "key": f"k{i}", "val": i}); c.step(8)
    c.step(60)

    # isolate the leader with one follower (minority of 2) vs majority of 3
    others = [i for i in c.ids if i != leader]
    minority = [leader, others[0]]
    majority = others[1:]
    c.partition(minority, majority)
    c.step(40)

    # the majority side elects a new leader and can make progress
    maj_leader = None
    for _ in range(200):
        c.step()
        ls = [l for l in c.leaders() if l in majority]
        if ls:
            maj_leader = ls[0]; break
    assert maj_leader is not None, "majority must elect a leader"

    # a write submitted to the OLD (minority) leader must NOT commit
    old_leader_node = c.nodes[leader]
    if old_leader_node.role == "leader":
        old_leader_node.client_submit({"op": "set", "key": "ghost", "val": 1})
    c.step(60)
    assert "ghost" not in _committed_kv(c, maj_leader), "minority write leaked into commit!"

    # majority write commits
    c.nodes[maj_leader].client_submit({"op": "set", "key": "good", "val": 1})
    c.step(60)
    assert _committed_kv(c, maj_leader).get("good") == 1

    # heal: everyone converges, the stale minority write is gone
    c.heal()
    c.step(200)
    ref = _committed_kv(c, c.leader())
    for i in c.ids:
        assert _committed_kv(c, i) == ref
    assert "ghost" not in ref


# ---------------------------------------------------------------- persistence
def test_state_survives_crash_and_restart():
    c = Cluster(3, seed=7)
    c.wait_for_leader()
    for i in range(8):
        c.submit({"op": "set", "key": f"k{i}", "val": i}); c.step(8)
    c.step(60)
    victim = [i for i in c.ids if i != c.leader()][0]

    c.crash(victim)
    c.step(30)
    c.restart(victim)                  # rebuilds purely from persistent storage
    c.step(120)
    ref = _committed_kv(c, c.leader())
    assert _committed_kv(c, victim) == ref
    assert ref["k3"] == 3


# ---------------------------------------------------------------- snapshots
def test_snapshot_and_catch_up_via_install_snapshot():
    c = Cluster(3, seed=9, snapshot_threshold=10)
    c.wait_for_leader()
    victim = [i for i in c.ids if i != c.leader()][0]
    c.crash(victim)                    # this node will fall far behind

    for i in range(40):                # enough to trigger several snapshots
        c.submit({"op": "set", "key": f"k{i}", "val": i}); c.step(6)
    c.step(60)

    leader = c.leader()
    assert c.nodes[leader].log.snapshot_index > 0, "leader should have compacted its log"

    c.restart(victim)                  # must catch up via InstallSnapshot, not full log
    c.step(300)
    ref = _committed_kv(c, leader)
    assert _committed_kv(c, victim) == ref
    assert len(ref) == 40
