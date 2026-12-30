"""Randomised fault-injection scenarios and measurements on the simulator.

run_scenario(seed)       - one chaos run: clients write while the network
                           drops, delays and partitions messages and servers
                           crash, restart and resume. Raft's safety
                           properties are checked after every simulated
                           millisecond, and exactly-once delivery and
                           convergence are checked at the end.
measure_failover(...)    - how long the cluster is without a leader after
                           the leader crashes, for a given election timeout
"""
import statistics

from raft.cluster import RaftCluster
from raft.kv import KVClient, KVServer

CLIENT_BASE = 100


def run_scenario(seed, n=5, n_clients=3, ops_per_client=20, rounds=20, drop_rate=0.1, max_delay=30):
    c = RaftCluster(n=n, seed=seed, node_class=KVServer, drop_rate=drop_rate, max_delay=max_delay)
    clients = []
    for k in range(n_clients):
        ops = [("append", "log", f"{k}.{j};") for j in range(ops_per_client)]
        cl = KVClient(CLIENT_BASE + k, c.ids, ops, retry_ms=150, rng=c.rng)
        c.add(cl)
        clients.append(cl)
    faults = {"partition": 0, "heal": 0, "crash": 0, "restart": 0, "resume": 0}

    for _ in range(rounds):
        c.run(c.rng.randint(50, 400))
        servers_up = [i for i in c.ids if i in c.up]
        r = c.rng.random()
        if r < 0.2:
            ids = list(c.ids)
            c.rng.shuffle(ids)
            cut = c.rng.randint(1, n - 1)
            c.net.partition(set(ids[:cut]), set(ids[cut:]))
            faults["partition"] += 1
        elif r < 0.35:
            c.net.heal()
            faults["heal"] += 1
        elif r < 0.6 and len(servers_up) > n // 2 + 1:
            c.crash(c.rng.choice(servers_up))  # stays down for a while
            faults["crash"] += 1
        elif r < 0.85:
            c.restart_node(c.rng.choice(c.ids))  # loses memory, keeps disk
            faults["restart"] += 1
        else:
            for i in set(c.ids) - c.up:
                c.resume(i)
                faults["resume"] += 1

    # Let the system recover, then everything must have completed.
    c.net.heal()
    c.net.drop_rate = 0
    for i in set(c.ids) - c.up:
        c.restart_node(i)
    if not c.run_until(lambda: all(cl.done for cl in clients), 60_000):
        raise AssertionError(f"seed {seed}: clients did not finish (liveness)")
    if not c.run_until(c.converged, 10_000):
        raise AssertionError(f"seed {seed}: servers did not converge")
    c.check_log_matching()

    # Exactly-once: each acknowledged append is in the value exactly once,
    # and each client's appends are in its own order.
    # (Read any server: all must be identical, which is checked below.
    # There may be no leader at this instant, in the middle of an election.)
    tokens = [t for t in c.nodes[c.ids[0]].kv.data.get("log", "").split(";") if t]
    expected = n_clients * ops_per_client
    if len(tokens) != expected or len(set(tokens)) != expected:
        raise AssertionError(f"seed {seed}: {len(tokens)} appends, expected {expected} unique")
    for k in range(n_clients):
        mine = [t for t in tokens if t.startswith(f"{k}.")]
        if mine != [f"{k}.{j}" for j in range(ops_per_client)]:
            raise AssertionError(f"seed {seed}: client {k}'s appends out of order")
    stores = {repr(sorted(c.nodes[i].kv.data.items())) for i in c.ids}
    if len(stores) != 1:
        raise AssertionError(f"seed {seed}: servers hold different data")

    return {
        "sim_ms": c.now,
        "terms": max(nd.current_term for nd in c.nodes.values() if hasattr(nd, "current_term")),
        "entries": len(c.committed),
        "retries": sum(cl.retries for cl in clients),
        "messages": c.net.sent,
        "dropped": c.net.dropped,
        **faults,
    }


def measure_failover(election_timeout, seeds, n=5, max_delay=10):
    """Crash the leader of a healthy cluster and time how long until a new
    leader exists. Also counts split votes: elections that needed more than
    one term because no candidate won a majority."""
    times, extra_terms = [], []
    for seed in seeds:
        c = RaftCluster(n=n, seed=seed, check=False, max_delay=max_delay,
                        node_args={"election_timeout": election_timeout})
        if not c.wait_for_leader(10_000):
            times.append(None)
            continue
        c.run(300)  # settle
        old = c.leader()
        c.crash(old.id)
        start = c.now
        ok = c.run_until(lambda: c.leader() is not None and c.leader().current_term > old.current_term,
                         10_000)
        if not ok:
            times.append(None)
            continue
        times.append(c.now - start)
        extra_terms.append(c.leader().current_term - old.current_term - 1)
    done = sorted(t for t in times if t is not None)
    return {
        "timeout": f"{election_timeout[0]}-{election_timeout[1]} ms",
        "runs": len(seeds),
        "no_leader_in_10s": sum(t is None for t in times),
        "median_ms": statistics.median(done) if done else None,
        "p99_ms": done[int(0.99 * (len(done) - 1))] if done else None,
        "split_vote_rate": sum(e > 0 for e in extra_terms) / len(extra_terms) if extra_terms else None,
    }
