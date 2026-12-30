from raft.cluster import RaftCluster
from raft.messages import AppendEntries
from raft.node import RaftNode


def commands(c, node_id):
    return [cmd for _, cmd in c.applied[node_id]]


def test_command_is_replicated_and_applied_everywhere():
    c = RaftCluster(n=3, seed=1)
    index = c.propose("x=1")
    assert c.wait_committed(index)
    for i in c.ids:
        assert commands(c, i) == ["x=1"]


def test_many_commands_apply_in_the_same_order():
    c = RaftCluster(n=5, seed=2, max_delay=20)
    last = None
    for k in range(200):
        last = c.propose(f"cmd{k}")
        c.run(c.rng.randint(0, 3))
    assert c.wait_committed(last, timeout_ms=5000)
    expected = [f"cmd{k}" for k in range(200)]
    for i in c.ids:
        assert commands(c, i) == expected


def test_follower_rejects_proposals():
    c = RaftCluster(n=3, seed=3)
    leader = c.wait_for_leader()
    follower = next(n for n in c.nodes.values() if n is not leader)
    assert follower.propose("x") is None
    c.run(100)
    assert follower.leader_id == leader.id  # so a client knows where to go


def test_lagging_follower_catches_up():
    c = RaftCluster(n=3, seed=4)
    leader = c.wait_for_leader()
    lagger = next(i for i in c.ids if i != leader.id)
    c.net.partition({lagger}, set(c.ids) - {lagger})
    for k in range(100):
        last = c.propose(f"cmd{k}")
    assert c.wait_committed(last, everywhere=False)  # majority still works
    assert len(c.nodes[lagger].log) < 10
    c.net.heal()
    assert c.run_until(c.converged, 3000)
    assert commands(c, lagger)[-1] == "cmd99"


def test_uncommitted_entries_of_old_leader_are_overwritten():
    c = RaftCluster(n=5, seed=5)
    old = c.wait_for_leader()
    c.wait_committed(c.propose("committed-before"))
    rest = set(c.ids) - {old.id}
    c.net.partition({old.id}, rest)
    # The isolated leader accepts writes it can never commit.
    for k in range(5):
        old.propose(f"lost{k}")
    c.run(1000)
    new = c.leader()
    assert new.id != old.id
    c.wait_committed(c.propose("after-split"), everywhere=False)
    c.net.heal()
    assert c.run_until(c.converged, 3000)
    for i in c.ids:
        applied = commands(c, i)
        assert applied == ["committed-before", "after-split"]
        assert not any(isinstance(cmd, str) and cmd.startswith("lost") for _, cmd in c.nodes[i].log)
    c.check_log_matching()


def test_minority_side_never_commits():
    c = RaftCluster(n=5, seed=6)
    leader = c.wait_for_leader()
    others = [i for i in c.ids if i != leader.id]
    c.net.partition({leader.id, others[0]}, set(others[1:]))
    index = leader.propose("never")
    c.run(1000)
    assert leader.commit_index < index


def test_duplicate_old_message_does_not_truncate_log():
    node = RaftNode(1, [0, 1, 2])
    full = AppendEntries(src=0, dst=1, term=1, prev_index=0, prev_term=0,
                         entries=[(1, "a"), (1, "b"), (1, "c")], leader_commit=0)
    stale = AppendEntries(src=0, dst=1, term=1, prev_index=0, prev_term=0,
                          entries=[(1, "a")], leader_commit=0)
    node.receive(full)
    node.receive(stale)  # delayed copy of an earlier, shorter message
    assert node.log == [(1, "a"), (1, "b"), (1, "c")]


def test_conflicting_suffix_is_replaced():
    node = RaftNode(1, [0, 1, 2])
    node.log = [(1, "a"), (2, "x"), (2, "y")]
    node.current_term = 3
    node.receive(AppendEntries(src=0, dst=1, term=3, prev_index=1, prev_term=1,
                               entries=[(3, "b")], leader_commit=0))
    assert node.log == [(1, "a"), (3, "b")]


def test_conflict_hint_skips_whole_term():
    node = RaftNode(1, [0, 1, 2])
    node.log = [(1, "a"), (2, "x"), (2, "y"), (2, "z")]
    node.current_term = 3
    node.receive(AppendEntries(src=0, dst=1, term=3, prev_index=4, prev_term=3,
                               entries=[], leader_commit=0))
    reply = node.outbox[-1]
    assert not reply.success
    assert reply.conflict_index == 2  # first entry of the conflicting term 2


def test_leader_does_not_count_replicas_of_old_term_entries():
    """Raft paper Figure 8: an entry from an earlier term stored on a
    majority is NOT committed by a new leader until an entry from the new
    leader's own term reaches a majority too."""
    leader = RaftNode(0, [0, 1, 2])
    leader.current_term = 3
    leader.log = [(1, "old")]
    leader.state = "leader"
    leader.next_index = {1: 2, 2: 2}
    leader.match_index = {1: 1, 2: 1}  # "old" is on all three servers
    leader._advance_commit()
    assert leader.commit_index == 0
    leader.log.append((3, None))       # the new leader's no-op
    leader.match_index[1] = 2          # reaches a majority
    leader._advance_commit()
    assert leader.commit_index == 2    # commits "old" along with it


def test_replication_safety_under_random_failures():
    """150 random runs: message loss, delays, partitions, servers stopping
    and resuming, with commands proposed throughout. The cluster checks election
    safety, state machine safety and leader completeness after every step.
    At the end the network heals and everything must converge."""
    for seed in range(150):
        c = RaftCluster(n=5, seed=seed, drop_rate=0.05, max_delay=25)
        k = 0
        for _ in range(12):
            for _ in range(c.rng.randint(0, 5)):
                if c.leader():
                    c.leader().propose(f"s{seed}-{k}")
                    k += 1
            c.run(c.rng.randint(20, 300))
            action = c.rng.random()
            if action < 0.3:
                c.net.partition(*_random_split(c))
            elif action < 0.5:
                c.net.heal()
            elif action < 0.7 and len(c.up) > 3:
                c.crash(c.rng.choice(sorted(c.up)))
            else:
                for i in set(c.ids) - c.up:
                    c.resume(i)
        c.net.heal()
        for i in set(c.ids) - c.up:
            c.resume(i)
        c.net.drop_rate = 0
        c.wait_for_leader()
        c.wait_committed(c.propose("final"), timeout_ms=5000)
        assert c.run_until(c.converged, 5000), f"seed {seed} did not converge"
        c.check_log_matching()


def _random_split(c):
    ids = list(c.ids)
    c.rng.shuffle(ids)
    cut = c.rng.randint(1, len(ids) - 1)
    return set(ids[:cut]), set(ids[cut:])
