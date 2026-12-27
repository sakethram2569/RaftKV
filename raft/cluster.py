"""A simulated Raft cluster with safety checks after every step.

The checks are Raft's safety properties from the paper (Figure 3). If any
step of any simulation breaks one, an AssertionError is raised with the
simulated time, so the seed reproduces it exactly.
"""
import random

from raft.node import LEADER, RaftNode
from raft.sim import Simulation


class SafetyViolation(AssertionError):
    pass


class RaftCluster(Simulation):
    def __init__(self, n=3, seed=0, check=True, node_args=None, **net_args):
        super().__init__(seed=seed, **net_args)
        self.seed = seed
        self.ids = list(range(n))
        self.node_args = node_args or {}
        self.check = check
        self.restarts = {i: 0 for i in self.ids}
        self.leader_of_term = {}  # term -> the one server that led it
        for i in self.ids:
            self.add(self._new_node(i))

    def _new_node(self, i):
        # Each server gets its own random stream, derived from the seed, so
        # runs are reproducible and restarts get fresh timeouts.
        rng = random.Random(f"{self.seed}-{i}-{self.restarts[i]}")
        return RaftNode(i, self.ids, rng=rng, **self.node_args)

    def resume(self, i):
        """Bring a stopped server back with its memory intact, as if it had
        been frozen or cut off. Real restarts, which lose memory, need state
        saved to disk and come in a later phase."""
        self.up.add(i)

    # ------------------------------------------------------------- queries
    def leaders(self):
        return [self.nodes[i] for i in sorted(self.up) if self.nodes[i].state == LEADER]

    def leader(self):
        """The leader with the highest term among running servers, or None."""
        ls = self.leaders()
        return max(ls, key=lambda n: n.current_term) if ls else None

    def wait_for_leader(self, timeout_ms=3000):
        self.run_until(lambda: self.leader() is not None, timeout_ms)
        return self.leader()

    # -------------------------------------------------------------- checks
    def step(self):
        super().step()
        if self.check:
            self.check_safety()

    def check_safety(self):
        # Election safety: at most one leader can be elected in a given term.
        for node in self.leaders():
            prev = self.leader_of_term.setdefault(node.current_term, node.id)
            if prev != node.id:
                raise SafetyViolation(
                    f"t={self.now}: two leaders in term {node.current_term}: {prev} and {node.id}")
