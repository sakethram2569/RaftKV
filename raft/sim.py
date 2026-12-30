"""Deterministic simulation of a cluster: a fake clock and a fake network.

Nothing here uses threads, sockets or the real clock. Time advances in
steps of 1 ms, and all randomness comes from one seeded random generator,
so every run can be replayed exactly from its seed. That turns rare timing
bugs (the kind distributed systems are full of) into reproducible test
failures.

The network can:
  - delay each message by a random amount, which also reorders messages
  - drop a fraction of messages
  - split servers into groups that cannot talk to each other (partition)
Servers can be crashed and restarted.

Any object with `id`, `tick(ms)`, `receive(msg)` and an `outbox` list can
take part, so the network can be tested with a trivial echo server before
Raft exists.
"""
import heapq
import random


class Network:
    def __init__(self, rng, min_delay=1, max_delay=10, drop_rate=0.0):
        self.rng = rng
        self.min_delay = min_delay
        self.max_delay = max_delay
        self.drop_rate = drop_rate
        self.groups = None   # None = fully connected, else list of sets of ids
        self._queue = []     # heap of (deliver_at, seq, message)
        self._seq = 0        # tie-breaker so equal times keep send order
        self.sent = self.dropped = self.delivered = 0

    def partition(self, *groups):
        """Only servers in the same group can talk, e.g. partition({0,1}, {2,3,4})."""
        self.groups = [set(g) for g in groups]

    def heal(self):
        self.groups = None

    def connected(self, a, b):
        if self.groups is None:
            return True
        listed = set().union(*self.groups)
        if a not in listed or b not in listed:
            return True  # ids not in any group (e.g. clients) reach everyone
        return any(a in g and b in g for g in self.groups)

    def send(self, msg, now):
        self.sent += 1
        if self.rng.random() < self.drop_rate:
            self.dropped += 1
            return
        delay = self.rng.randint(self.min_delay, self.max_delay)
        heapq.heappush(self._queue, (now + delay, self._seq, msg))
        self._seq += 1

    def due(self, now):
        """Pop every message whose delivery time has come. A partition that
        started while a message was in flight still blocks it."""
        out = []
        while self._queue and self._queue[0][0] <= now:
            _, _, msg = heapq.heappop(self._queue)
            if self.connected(msg.src, msg.dst):
                out.append(msg)
            else:
                self.dropped += 1
        return out

    def in_flight(self):
        return len(self._queue)


class Simulation:
    def __init__(self, seed=0, **net_args):
        self.rng = random.Random(seed)
        self.net = Network(self.rng, **net_args)
        self.nodes = {}   # id -> node object
        self.up = set()   # ids of servers currently running
        self.now = 0      # simulated milliseconds

    def add(self, node):
        self.nodes[node.id] = node
        self.up.add(node.id)

    def crash(self, node_id):
        """Stop a server. Messages to it are lost while it is down."""
        self.up.discard(node_id)

    def restart(self, node):
        """Bring a server back, as a fresh object (it lost its memory)."""
        self.nodes[node.id] = node
        self.up.add(node.id)

    def step(self):
        """Advance the clock by 1 ms: deliver due messages, tick every running
        server, then put whatever they sent onto the network."""
        self.now += 1
        for msg in self.net.due(self.now):
            if msg.dst in self.up:
                self.net.delivered += 1
                self.nodes[msg.dst].receive(msg)
            else:
                self.net.dropped += 1
        for node_id in sorted(self.up):
            self.nodes[node_id].tick(1)
        for node_id in sorted(self.up):
            node = self.nodes[node_id]
            for msg in node.outbox:
                self.net.send(msg, self.now)
            node.outbox.clear()

    def run(self, ms):
        for _ in range(ms):
            self.step()

    def run_until(self, predicate, timeout_ms):
        """Step until predicate() is true. Returns True if it happened in time."""
        for _ in range(timeout_ms):
            if predicate():
                return True
            self.step()
        return predicate()
