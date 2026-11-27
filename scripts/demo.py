"""
A narrated Raft demo you can run in a terminal:

    python scripts/demo.py

It elects a leader, replicates writes, kills the leader to force a re-election, then
partitions the network to show the minority side stall while the majority keeps committing —
and finally heals the split and watches every node converge.
"""
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))  # run from repo root: python scripts/<name>.py
import sys

from raftkv.cluster import Cluster

BOLD, DIM, GRN, YEL, RED, RST = "\033[1m", "\033[2m", "\033[32m", "\033[33m", "\033[31m", "\033[0m"


def board(c, title, groups=None):
    print(f"\n{BOLD}{title}{RST}")
    print(f"  {'node':<6}{'role':<11}{'term':<6}{'commit':<8}{'log':<5}{'group'}")
    for i in c.ids:
        n = c.nodes[i]
        if i in c.crashed:
            print(f"  {DIM}{i:<6}{'(down)':<11}{'-':<6}{'-':<8}{'-':<5}{RST}")
            continue
        role = n.role
        color = GRN if role == "leader" else (YEL if role == "candidate" else "")
        g = ""
        if groups:
            for gi, grp in enumerate(groups):
                if i in grp:
                    g = f"P{gi}"
        print(f"  {i:<6}{color}{role:<11}{RST}{n.current_term:<6}"
              f"{n.commit_index:<8}{n.log.last_index():<5}{g}")


def main():
    c = Cluster(5, seed=42)

    print(f"{BOLD}=== 5-node Raft cluster ==={RST}")
    c.wait_for_leader()
    board(c, "1) Leader elected")

    for i in range(6):
        c.submit({"op": "set", "key": f"k{i}", "val": i}); c.step(8)
    c.step(50)
    board(c, "2) Replicated 6 writes — commit index advances on every node")
    print(f"   leader KV: {c.kvs[c.leader()].data}")

    old = c.leader()
    c.crash(old)
    print(f"\n{RED}>> crashing leader (node {old}){RST}")
    c.wait_for_leader()
    board(c, "3) Automatic re-election — a new leader takes over")

    for i in range(6, 10):
        c.submit({"op": "set", "key": f"k{i}", "val": i}); c.step(8)
    c.step(50)

    # bring the crashed node back so all 5 are live -> a 2|3 split has a real majority
    c.restart(old)
    print(f"\n{GRN}>> restarting node {old} (rejoins and catches up from the log){RST}")
    c.step(80)

    lead = c.leader()
    others = [i for i in c.ids if i != lead and i not in c.crashed]
    minority = [lead, others[0]]
    majority = others[1:]
    groups = [minority, majority]
    c.partition(minority, majority)
    print(f"\n{RED}>> network partition: {minority} | {majority}{RST}")
    c.step(120)
    board(c, "4) Split brain avoided — majority elects a leader, minority cannot", groups)

    # try to write on both sides
    for i in c.ids:
        if i not in c.crashed and c.nodes[i].role == "leader":
            c.nodes[i].client_submit({"op": "set", "key": "z", "val": i})
    c.step(60)
    maj_leader = next(i for i in majority if c.nodes[i].role == "leader")
    print(f"   majority-side committed 'z'? {'z' in c.kvs[maj_leader].data}  "
          f"(only the majority can commit)")

    c.heal()
    print(f"\n{GRN}>> healing partition{RST}")
    c.step(250)
    board(c, "5) Converged — one leader, identical logs everywhere")
    ref = c.kvs[c.leader()].data
    ok = all(c.kvs[i].data == ref for i in c.ids if i not in c.crashed)
    print(f"   all live nodes identical: {GRN if ok else RED}{ok}{RST}")


if __name__ == "__main__":
    main()
