"""How long is the cluster without a leader after the leader crashes?

    python scripts/bench_failover.py [runs per setting]

Compares election timeout ranges in the simulator (5 servers, 1-10 ms
network delay). A narrow range makes servers time out together and split
the vote. A wide range avoids that but makes everyone wait longer.
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from raft.chaos import measure_failover  # noqa: E402

SETTINGS = [(150, 150), (150, 160), (150, 200), (150, 300), (150, 450)]


def main():
    runs = int(sys.argv[1]) if len(sys.argv) > 1 else 1000
    print(f"{'election timeout':<18}{'median':>10}{'p99':>10}{'split votes':>14}")
    for setting in SETTINGS:
        r = measure_failover(setting, range(runs))
        if r["median_ms"] is None:
            print(f"{r['timeout']:<18}{'never elects a leader':>34}")
            continue
        print(f"{r['timeout']:<18}{r['median_ms']:>8.0f}ms{r['p99_ms']:>8.0f}ms{r['split_vote_rate']:>13.1%}")


if __name__ == "__main__":
    main()
