from raft.cluster import RaftCluster
from raft.kv import KVClient, KVServer, KVStore

CLIENT_BASE = 100  # client ids, kept apart from server ids


def kv_cluster(n=3, seed=0, dedup=True, **net):
    return RaftCluster(n=n, seed=seed, node_class=KVServer,
                       node_args={"dedup": dedup}, **net)


def add_client(c, k, ops, **kw):
    client = KVClient(CLIENT_BASE + k, c.ids, ops, rng=c.rng, **kw)
    c.add(client)
    return client


def test_store_operations():
    s = KVStore()
    cmd = lambda seq, op, key, value=None: {"client": 1, "seq": seq, "op": op, "key": key, "value": value}
    assert s.apply(cmd(1, "get", "x")) is None
    assert s.apply(cmd(2, "put", "x", "a")) == "OK"
    assert s.apply(cmd(3, "append", "x", "b")) == "OK"
    assert s.apply(cmd(4, "get", "x")) == "ab"
    assert s.apply(cmd(5, "delete", "x")) == "OK"
    assert s.apply(cmd(6, "delete", "x")) == "NOT_FOUND"


def test_store_ignores_retried_request():
    s = KVStore()
    req = {"client": 7, "seq": 1, "op": "append", "key": "x", "value": "a"}
    assert s.apply(req) == "OK"
    assert s.apply(dict(req)) == "OK"  # the same request again
    assert s.data["x"] == "a"          # applied once


def test_client_finds_leader_and_gets_answers():
    c = kv_cluster(seed=1)
    client = add_client(c, 0, [("put", "x", "1"), ("get", "x", None), ("append", "x", "2"),
                               ("get", "x", None), ("delete", "x", None), ("get", "x", None)])
    assert c.run_until(lambda: client.done, 5000)
    assert client.results == ["OK", "1", "OK", "12", "OK", None]


def test_every_server_ends_with_the_same_data():
    c = kv_cluster(n=5, seed=2, max_delay=20)
    clients = [add_client(c, k, [("put", f"k{k}-{j}", str(j)) for j in range(20)]) for k in range(4)]
    assert c.run_until(lambda: all(cl.done for cl in clients), 20000)
    c.run(500)
    stores = [c.nodes[i].kv.data for i in c.ids]
    assert all(s == stores[0] for s in stores) and len(stores[0]) == 80


def test_requests_survive_leader_crash():
    c = kv_cluster(n=5, seed=3)
    client = add_client(c, 0, [("append", "log", str(j)) for j in range(30)])
    c.run_until(lambda: len(client.results) >= 10, 5000)
    c.crash(c.leader().id)
    assert c.run_until(lambda: client.done, 10000)
    c.run(500)
    assert c.leader().kv.data["log"] == "".join(str(j) for j in range(30))


def appended_values(value):
    return [v for v in value.split(";") if v]


def run_append_workload(seed, dedup):
    """Clients append unique tokens to one key while messages are lost and
    servers stop and resume. Returns (final value, the clients)."""
    c = kv_cluster(n=5, seed=seed, dedup=dedup, drop_rate=0.15, max_delay=30)
    clients = [add_client(c, k, [("append", "log", f"{k}.{j};") for j in range(15)], retry_ms=120)
               for k in range(3)]
    for _ in range(15):
        c.run(c.rng.randint(50, 300))
        down = set(c.ids) - c.up
        if down and c.rng.random() < 0.6:
            c.resume(c.rng.choice(sorted(down)))
        elif len(c.up - set(range(CLIENT_BASE, CLIENT_BASE + 10))) > 3:
            c.crash(c.rng.choice(c.ids))
    for i in set(c.ids) - c.up:
        c.resume(i)
    c.net.drop_rate = 0
    assert c.run_until(lambda: all(cl.done for cl in clients), 30000), f"seed {seed} stuck"
    c.run(500)
    return c.leader().kv.data.get("log", ""), clients


def test_exactly_once_under_message_loss():
    """Every acknowledged append appears exactly once, and each client's
    appends appear in the order it made them, despite many retries."""
    total_retries = 0
    for seed in range(40):
        value, clients = run_append_workload(seed, dedup=True)
        tokens = appended_values(value)
        assert len(tokens) == len(set(tokens)) == 45, f"seed {seed}: {len(tokens)} tokens"
        for k in range(3):
            mine = [t for t in tokens if t.startswith(f"{k}.")]
            assert mine == [f"{k}.{j}" for j in range(15)]
        total_retries += sum(cl.retries for cl in clients)
    assert total_retries > 100  # the scenario really did force retries


def test_without_dedup_retries_cause_duplicates():
    """The same workload with deduplication switched off: some appends land
    twice. This is why the session table exists."""
    duplicated_runs = 0
    for seed in range(40):
        value, _ = run_append_workload(seed, dedup=False)
        tokens = appended_values(value)
        if len(tokens) != len(set(tokens)):
            duplicated_runs += 1
    assert duplicated_runs > 0


def test_single_client_reads_its_own_writes():
    """One client doing random puts, deletes and gets through failures. Since
    it waits for each answer, every get must match a simple dict model:
    reads are linearizable."""
    for seed in range(30):
        c = kv_cluster(n=3, seed=seed, drop_rate=0.1, max_delay=20)
        rng = c.rng
        ops = []
        for _ in range(40):
            key = rng.choice("abc")
            r = rng.random()
            ops.append(("put", key, str(rng.randint(0, 99))) if r < 0.4 else
                       ("delete", key, None) if r < 0.55 else ("get", key, None))
        client = add_client(c, 0, ops, retry_ms=100)
        for _ in range(8):
            c.run(rng.randint(100, 300))
            if len(c.up) == 4 and rng.random() < 0.5:  # 3 servers + client all up
                c.crash(rng.choice(c.ids))
            else:
                for i in set(c.ids) - c.up:
                    c.resume(i)
        for i in set(c.ids) - c.up:
            c.resume(i)
        c.net.drop_rate = 0
        assert c.run_until(lambda: client.done, 20000), f"seed {seed} stuck"
        model = {}
        for (op, key, value), result in zip(ops, client.results):
            if op == "put":
                model[key] = value
            elif op == "delete":
                assert result == ("OK" if model.pop(key, None) is not None else "NOT_FOUND")
            else:
                assert result == model.get(key), f"seed {seed}: get {key}"
