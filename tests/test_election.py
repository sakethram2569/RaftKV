import pytest

from raft.cluster import RaftCluster
from raft.messages import RequestVote
from raft.node import CANDIDATE, FOLLOWER, LEADER, RaftNode


@pytest.mark.parametrize("n", [1, 3, 5])
def test_elects_exactly_one_leader(n):
    c = RaftCluster(n=n, seed=1)
    leader = c.wait_for_leader()
    assert leader is not None
    c.run(500)
    assert len(c.leaders()) == 1


def test_everyone_agrees_on_leader_and_term():
    c = RaftCluster(n=5, seed=2)
    leader = c.wait_for_leader()
    c.run(300)
    assert {n.leader_id for n in c.nodes.values()} == {leader.id}
    assert {n.current_term for n in c.nodes.values()} == {leader.current_term}


def test_heartbeats_keep_the_leader_in_place():
    c = RaftCluster(n=3, seed=3)
    leader = c.wait_for_leader()
    term = leader.current_term
    c.run(5000)  # 5 simulated seconds with no failures
    assert c.leader() is leader
    assert leader.current_term == term


def test_new_leader_after_leader_crash():
    c = RaftCluster(n=3, seed=4)
    old = c.wait_for_leader()
    c.crash(old.id)
    new = c.wait_for_leader()
    assert new is not None and new.id != old.id
    assert new.current_term > old.current_term


def test_minority_cannot_elect_a_leader():
    c = RaftCluster(n=5, seed=5)
    c.wait_for_leader()
    c.net.partition({0, 1}, {2, 3, 4})
    c.run(3000)
    # The 2-server side keeps holding elections but can never get 3 votes.
    minority_leaders = [n for n in c.leaders() if n.id in (0, 1) and
                        n.current_term == max(m.current_term for m in c.nodes.values())]
    assert minority_leaders == []
    assert any(n.id in (2, 3, 4) for n in c.leaders())


def test_old_leader_steps_down_after_partition_heals():
    c = RaftCluster(n=5, seed=6)
    old = c.wait_for_leader()
    others = [i for i in c.ids if i != old.id]
    c.net.partition({old.id, others[0]}, set(others[1:]))
    c.run(2000)
    new = c.leader()
    assert new.id != old.id and new.current_term > old.current_term
    c.net.heal()
    c.run(1000)
    assert len(c.leaders()) == 1
    assert old.state == FOLLOWER and old.current_term == c.leader().current_term


def test_vote_is_given_once_per_term():
    node = RaftNode(0, [0, 1, 2])
    node.receive(RequestVote(src=1, dst=0, term=1, last_log_index=0, last_log_term=0))
    node.receive(RequestVote(src=2, dst=0, term=1, last_log_index=0, last_log_term=0))
    replies = [m.granted for m in node.outbox]
    assert replies == [True, False]
    assert node.voted_for == 1


def test_no_vote_for_candidate_with_older_log():
    node = RaftNode(0, [0, 1])
    node.log = [(1, "x"), (2, "y")]
    node.current_term = 2
    # Candidate is in a newer term but its log ends in term 1.
    node.receive(RequestVote(src=1, dst=0, term=3, last_log_index=5, last_log_term=1))
    assert node.outbox[-1].granted is False
    # Same last term but shorter log: also refused.
    node.receive(RequestVote(src=1, dst=0, term=4, last_log_index=1, last_log_term=2))
    assert node.outbox[-1].granted is False


def test_equal_timeouts_cause_split_votes():
    """Why the timeout must be random: with identical timeouts every server
    becomes a candidate at the same moment, votes for itself, and elections
    keep failing. Randomised timeouts settle quickly."""
    fixed = RaftCluster(n=5, seed=7, node_args={"election_timeout": (150, 150)},
                        min_delay=5, max_delay=5)
    fixed.run(2000)
    rand = RaftCluster(n=5, seed=7, min_delay=5, max_delay=5)
    rand.run(2000)
    assert fixed.leader() is None
    assert max(n.current_term for n in fixed.nodes.values()) > 5
    assert rand.leader() is not None


def test_election_safety_under_random_failures():
    """200 random runs with message loss, delays and servers stopping and
    resuming: never two leaders in one term (the cluster checks this after
    every step)."""
    for seed in range(200):
        c = RaftCluster(n=5, seed=seed, drop_rate=0.1, max_delay=30)
        for _ in range(10):
            c.run(c.rng.randint(50, 400))
            victim = c.rng.choice(c.ids)
            if victim in c.up and len(c.up) > 3:
                c.crash(victim)
            elif victim not in c.up:
                c.resume(victim)
        c.run(500)
        assert c.now > 0


def test_candidate_becomes_follower_when_leader_appears():
    c = RaftCluster(n=3, seed=8)
    leader = c.wait_for_leader()
    c.run(200)
    assert all(n.state in (FOLLOWER, LEADER) for n in c.nodes.values())
    assert CANDIDATE not in {n.state for n in c.nodes.values()}
    assert leader.state == LEADER
