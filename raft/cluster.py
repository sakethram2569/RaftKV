"""A simulated Raft cluster with safety checks after every step.

The checks are Raft's safety properties from the paper (Figure 3). If any
step of any simulation breaks one, an AssertionError is raised with the
simulated time, so the seed reproduces it exactly.
"""
import random

from raft.node import LEADER, RaftNode
from raft.sim import Simulation
from raft.storage import MemoryStorage


class SafetyViolation(AssertionError):
    pass


class RaftCluster(Simulation):
    def __init__(self, n=3, seed=0, check=True, node_args=None, node_class=RaftNode,
                 persist=True, storage_factory=None, **net_args):
        super().__init__(seed=seed, **net_args)
        self.seed = seed
        self.ids = list(range(n))
        self.node_args = node_args or {}
        self.node_class = node_class
        # persist=False gives every restarted server a blank disk: used only
        # to show that Raft is unsafe without durable state.
        self.persist = persist
        self.storage_factory = storage_factory or (lambda i: MemoryStorage())
        self.storages = {i: self.storage_factory(i) for i in self.ids}
        self.check = check
        self.restarts = {i: 0 for i in self.ids}
        self.leader_of_term = {}  # term -> the one server that led it
        self.committed = {}       # index -> (term, command) first applied there
        self.applied = {i: [] for i in self.ids}  # what each server applied
        self._known_leaders = set()  # (id, term) pairs already checked
        for i in self.ids:
            self.add(self._new_node(i))

    def _new_node(self, i):
        # Each server gets its own random stream, derived from the seed, so
        # runs are reproducible and restarts get fresh timeouts.
        rng = random.Random(f"{self.seed}-{i}-{self.restarts[i]}")
        if not self.persist:
            self.storages[i] = MemoryStorage()
        node = self.node_class(i, self.ids, rng=rng, storage=self.storages[i], **self.node_args)
        self.applied[i] = []
        inner = node.apply_fn  # e.g. the key-value store's apply
        node.apply_fn = lambda index, cmd, node=node: self._on_apply(node, index, cmd, inner)
        return node

    def _on_apply(self, node, index, command, inner=None):
        entry = node.log[index - 1]
        # State machine safety: no two servers ever apply different commands
        # at the same log index.
        first = self.committed.setdefault(index, entry)
        if first != entry and self.check:
            raise SafetyViolation(
                f"t={self.now}: server {node.id} applied {entry} at index {index}, "
                f"but {first} was applied there before")
        self.applied[node.id].append((index, command))
        if inner:
            inner(index, command)

    def restart_node(self, i):
        """A real crash and restart: the server object and everything in its
        memory are gone. Only what it wrote to storage comes back."""
        self.up.discard(i)
        self.restarts[i] += 1
        self.restart(self._new_node(i))

    def resume(self, i):
        """Bring a stopped server back with its memory intact, as if it had
        been frozen or cut off. Real restarts, which lose memory, need state
        saved to disk and come in a later phase."""
        self.up.add(i)

    # ------------------------------------------------------------- queries
    def leaders(self):
        return [self.nodes[i] for i in sorted(self.up)
                if i in self.ids and self.nodes[i].state == LEADER]

    def leader(self):
        """The leader with the highest term among running servers, or None."""
        ls = self.leaders()
        return max(ls, key=lambda n: n.current_term) if ls else None

    def wait_for_leader(self, timeout_ms=3000):
        self.run_until(lambda: self.leader() is not None, timeout_ms)
        return self.leader()

    def propose(self, command, timeout_ms=3000):
        """Submit through whoever is leader. Returns the log index, or None."""
        if not self.wait_for_leader(timeout_ms):
            return None
        return self.leader().propose(command)

    def wait_committed(self, index, timeout_ms=3000, everywhere=True):
        """Run until the entry is applied on every running server (or just
        on the leader with everywhere=False)."""
        def done():
            nodes = [self.nodes[i] for i in self.up if i in self.ids] if everywhere else [self.leader()]
            return all(n is not None and n.last_applied >= index for n in nodes)
        return self.run_until(done, timeout_ms)

    def converged(self):
        """All running servers have the same log and have applied all of it."""
        nodes = [self.nodes[i] for i in self.up if i in self.ids]
        return (all(n.log == nodes[0].log for n in nodes)  # entries hold dicts: compare, don't hash
                and all(n.last_applied == len(n.log) for n in nodes))

    # -------------------------------------------------------------- checks
    def step(self):
        super().step()
        if self.check:
            self.check_safety()

    def check_safety(self):
        for node in self.leaders():
            # Election safety: at most one leader can be elected in a given term.
            prev = self.leader_of_term.setdefault(node.current_term, node.id)
            if prev != node.id:
                raise SafetyViolation(
                    f"t={self.now}: two leaders in term {node.current_term}: {prev} and {node.id}")
            # Leader completeness: a new leader's log holds every committed
            # entry. Checked once, when we first see each leader.
            if (node.id, node.current_term) not in self._known_leaders:
                self._known_leaders.add((node.id, node.current_term))
                for index, entry in self.committed.items():
                    if index > len(node.log) or node.log[index - 1] != entry:
                        raise SafetyViolation(
                            f"t={self.now}: leader {node.id} (term {node.current_term}) "
                            f"is missing committed entry {index} {entry}")

    def check_log_matching(self):
        """Log matching: if two logs hold an entry with the same index and
        term, the logs are identical up to that index. O(n^2 * log length),
        so tests call it at the end rather than every step."""
        nodes = [self.nodes[i] for i in self.up if i in self.ids]
        for a in nodes:
            for b in nodes:
                for i in range(min(len(a.log), len(b.log)), 0, -1):
                    if a.log[i - 1][0] == b.log[i - 1][0]:
                        if a.log[:i] != b.log[:i]:
                            raise SafetyViolation(f"logs of {a.id} and {b.id} differ before index {i}")
                        break
