"""Tests for the simulated network, using a tiny echo server."""
from dataclasses import dataclass

from raft.messages import Message
from raft.sim import Simulation


@dataclass
class Ping(Message):
    n: int


class EchoNode:
    """Replies to every Ping with Ping(n + 1) until n reaches a limit."""

    def __init__(self, node_id, limit=10):
        self.id = node_id
        self.outbox = []
        self.received = []
        self.limit = limit

    def tick(self, ms):
        pass

    def receive(self, msg):
        self.received.append(msg.n)
        if msg.n < self.limit:
            self.outbox.append(Ping(src=self.id, dst=msg.src, term=0, n=msg.n + 1))


def two_nodes(seed=0, **net):
    sim = Simulation(seed=seed, **net)
    a, b = EchoNode(0), EchoNode(1)
    sim.add(a)
    sim.add(b)
    return sim, a, b


def test_messages_bounce_back_and_forth():
    sim, a, b = two_nodes()
    a.outbox.append(Ping(src=0, dst=1, term=0, n=0))
    sim.run(500)
    assert b.received == [0, 2, 4, 6, 8, 10]
    assert a.received == [1, 3, 5, 7, 9]


def test_delay_is_within_bounds():
    sim, a, b = two_nodes(min_delay=5, max_delay=5)
    a.outbox.append(Ping(src=0, dst=1, term=0, n=10))
    sim.step()                  # sent at t=1, arrives at t=6
    sim.run(4)
    assert b.received == []
    sim.step()
    assert b.received == [10]


def test_random_delays_reorder_messages():
    sim, a, b = two_nodes(seed=3, min_delay=1, max_delay=50)
    for n in range(100):
        a.outbox.append(Ping(src=0, dst=1, term=0, n=10 + n))
    sim.run(100)
    assert sorted(b.received) == list(range(10, 110))  # all arrive...
    assert b.received != sorted(b.received)            # ...but out of order


def test_drop_rate():
    sim, a, b = two_nodes(seed=1, drop_rate=0.3)
    for n in range(2000):
        a.outbox.append(Ping(src=0, dst=1, term=0, n=10_000))
    sim.run(20)
    assert 1200 < len(b.received) < 1600  # about 70% delivered


def test_partition_blocks_and_heal_restores():
    sim, a, b = two_nodes()
    sim.net.partition({0}, {1})
    a.outbox.append(Ping(src=0, dst=1, term=0, n=10))
    sim.run(50)
    assert b.received == []
    sim.net.heal()
    a.outbox.append(Ping(src=0, dst=1, term=0, n=10))
    sim.run(50)
    assert b.received == [10]


def test_partition_drops_messages_already_in_flight():
    sim, a, b = two_nodes(min_delay=10, max_delay=10)
    a.outbox.append(Ping(src=0, dst=1, term=0, n=10))
    sim.step()
    sim.net.partition({0}, {1})  # cut while the message is travelling
    sim.run(20)
    assert b.received == []


def test_crashed_node_receives_nothing():
    sim, a, b = two_nodes()
    sim.crash(1)
    a.outbox.append(Ping(src=0, dst=1, term=0, n=10))
    sim.run(50)
    assert b.received == []


def test_same_seed_same_run():
    def trace(seed):
        sim, a, b = two_nodes(seed=seed, min_delay=1, max_delay=30, drop_rate=0.2)
        for n in range(50):
            a.outbox.append(Ping(src=0, dst=1, term=0, n=10 + n))
        sim.run(100)
        return b.received

    assert trace(7) == trace(7)
    assert trace(7) != trace(8)
