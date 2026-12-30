"""Smaller versions of scripts/chaos.py and scripts/bench_failover.py that run in CI."""
from raft.chaos import measure_failover, run_scenario


def test_chaos_scenarios_pass():
    """100 random runs with message loss, partitions, crashes and restarts:
    every safety check, exactly-once and convergence must hold."""
    faults = 0
    for seed in range(100):
        stats = run_scenario(seed)
        faults += stats["partition"] + stats["crash"] + stats["restart"]
        assert stats["entries"] >= 60  # every client's appends were committed
    assert faults > 300


def test_randomised_timeouts_reduce_split_votes():
    narrow = measure_failover((150, 160), range(150))
    paper = measure_failover((150, 300), range(150))
    fixed = measure_failover((150, 150), range(20))
    assert fixed["no_leader_in_10s"] == 20          # identical timeouts never converge
    assert paper["split_vote_rate"] < narrow["split_vote_rate"] / 3
    assert paper["median_ms"] < narrow["median_ms"]
    assert paper["no_leader_in_10s"] == 0
