import os

from raft.cluster import RaftCluster, SafetyViolation
from raft.kv import KVServer
from raft.messages import RequestVote
from raft.node import RaftNode
from raft.storage import FileStorage, MemoryStorage

from test_kv import add_client


# ------------------------------------------------------------ FileStorage
def test_file_storage_round_trip(tmp_path):
    st = FileStorage(tmp_path)
    st.save_meta(3, 1)
    st.append([(1, "a"), (2, {"op": "put", "key": "x"})])
    st.append([(3, None)])
    term, vote, log = FileStorage(tmp_path).load()  # a fresh process reading the files
    assert (term, vote) == (3, 1)
    assert log == [(1, "a"), (2, {"op": "put", "key": "x"}), (3, None)]
    assert not os.path.exists(tmp_path / "meta.json.tmp")


def test_file_storage_truncate(tmp_path):
    st = FileStorage(tmp_path)
    st.append([(1, "a"), (1, "b"), (1, "c")])
    st.truncate(1)
    st.append([(2, "z")])
    assert FileStorage(tmp_path).load()[2] == [(1, "a"), (2, "z")]


def test_torn_final_write_is_dropped(tmp_path):
    st = FileStorage(tmp_path)
    st.append([(1, "a"), (1, "b")])
    with open(tmp_path / "log.jsonl", "a") as f:
        f.write('[1, "c')  # crash halfway through writing an entry
    st2 = FileStorage(tmp_path)
    assert st2.load()[2] == [(1, "a"), (1, "b")]
    st2.append([(2, "d")])  # later appends are not glued to the garbage
    assert FileStorage(tmp_path).load()[2] == [(1, "a"), (1, "b"), (2, "d")]


# ------------------------------------------------------------- node level
def test_restarted_node_remembers_term_vote_and_log():
    st = MemoryStorage()
    node = RaftNode(0, [0, 1, 2], storage=st)
    node.receive(RequestVote(src=1, dst=0, term=5, last_log_index=0, last_log_term=0))
    node._append_entries([(5, "x")])
    again = RaftNode(0, [0, 1, 2], storage=st)  # the restarted server
    assert (again.current_term, again.voted_for, again.log) == (5, 1, [(5, "x")])


def test_restarted_node_does_not_vote_twice_in_a_term():
    st = MemoryStorage()
    node = RaftNode(0, [0, 1, 2], storage=st)
    node.receive(RequestVote(src=1, dst=0, term=1, last_log_index=0, last_log_term=0))
    assert node.outbox[-1].granted
    again = RaftNode(0, [0, 1, 2], storage=st)
    again.receive(RequestVote(src=2, dst=0, term=1, last_log_index=0, last_log_term=0))
    assert not again.outbox[-1].granted


# ---------------------------------------------------------- cluster level
def test_data_survives_restarting_every_server():
    c = RaftCluster(n=3, seed=1, node_class=KVServer)
    client = add_client(c, 0, [("put", f"k{j}", str(j)) for j in range(20)])
    assert c.run_until(lambda: client.done, 5000)
    for i in c.ids:
        c.restart_node(i)  # whole cluster loses power
    c.wait_for_leader()
    reader = add_client(c, 1, [("get", "k7", None), ("get", "k19", None)])
    assert c.run_until(lambda: reader.done, 5000)
    assert reader.results == ["7", "19"]
    c.run(300)
    for i in c.ids:  # every server rebuilt the store by replaying its log
        assert len(c.nodes[i].kv.data) == 20


def chaos_with_restarts(seed, persist, storage_factory=None, rounds=12):
    """Like the replication chaos test, but crashed servers come back as new
    objects that only keep what was in storage."""
    c = RaftCluster(n=5, seed=seed, drop_rate=0.05, max_delay=25,
                    persist=persist, storage_factory=storage_factory)
    k = 0
    for _ in range(rounds):
        for _ in range(c.rng.randint(0, 5)):
            if c.leader():
                c.leader().propose(f"s{seed}-{k}")
                k += 1
        c.run(c.rng.randint(20, 300))
        action = c.rng.random()
        if action < 0.25:
            ids = list(c.ids)
            c.rng.shuffle(ids)
            cut = c.rng.randint(1, 4)
            c.net.partition(set(ids[:cut]), set(ids[cut:]))
        elif action < 0.45:
            c.net.heal()
        elif action < 0.75:
            c.restart_node(c.rng.choice(c.ids))  # crash and restart at once
        else:
            down = c.rng.choice(sorted(c.up))
            if len(c.up) > 3:
                c.crash(down)
            for i in set(c.ids) - c.up - {down}:
                c.restart_node(i)
    c.net.heal()
    c.net.drop_rate = 0
    for i in set(c.ids) - c.up:
        c.restart_node(i)
    c.wait_for_leader()
    c.wait_committed(c.propose("final"), timeout_ms=5000)
    assert c.run_until(c.converged, 5000), f"seed {seed} did not converge"
    c.check_log_matching()


def test_without_persistence_raft_is_unsafe():
    """Servers that forget their term, vote and log after a restart break
    Raft's guarantees: the safety checker catches a violation within a few
    dozen random runs (it finds one at seed 0)."""
    violations = []
    for seed in range(50):
        try:
            chaos_with_restarts(seed, persist=False)
        except SafetyViolation as e:
            violations.append((seed, str(e)))
    assert violations, "expected forgetful servers to break safety"


def test_with_persistence_restarts_are_safe():
    for seed in range(150):
        chaos_with_restarts(seed, persist=True)


def test_chaos_with_real_files(tmp_path):
    """A few runs with every server writing real files (no fsync, to keep
    the test fast), so FileStorage is exercised under the same chaos."""
    for seed in range(5):
        root = tmp_path / f"run{seed}"
        chaos_with_restarts(seed, persist=True,
                            storage_factory=lambda i, root=root: FileStorage(root / f"node{i}", sync=False))
