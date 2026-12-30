"""Run many random fault-injection scenarios and report the totals.

    python scripts/chaos.py 2000          # number of runs (default 1000)

Each run: 5 servers, 3 clients appending, 10% message loss, random delays,
partitions, crashes, restarts from disk. Safety is checked after every
simulated millisecond. Any failure prints its seed, so it can be replayed
with run_scenario(seed).
"""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from raft.chaos import run_scenario  # noqa: E402


def main():
    runs = int(sys.argv[1]) if len(sys.argv) > 1 else 1000
    totals, failures = {}, []
    start = time.time()
    for seed in range(runs):
        try:
            stats = run_scenario(seed)
        except AssertionError as e:
            failures.append((seed, str(e)))
            continue
        for k, v in stats.items():
            totals[k] = totals.get(k, 0) + v
        if (seed + 1) % 500 == 0:
            print(f"  {seed + 1} runs...", flush=True)
    elapsed = time.time() - start
    print(f"\n{runs} runs in {elapsed:.0f} s, failures: {len(failures)}")
    print(f"simulated time:      {totals.get('sim_ms', 0) / 3_600_000:.1f} hours")
    print(f"elections (terms):   {totals.get('terms', 0):,}")
    print(f"committed entries:   {totals.get('entries', 0):,}")
    print(f"messages sent:       {totals.get('messages', 0):,} ({totals.get('dropped', 0):,} lost)")
    print(f"client retries:      {totals.get('retries', 0):,}")
    print("faults injected:     " + ", ".join(
        f"{totals.get(k, 0):,} {k}{'es' if k == 'crash' else 's'}" for k in ("partition", "crash", "restart", "resume")))
    for seed, err in failures[:10]:
        print(f"FAILED seed {seed}: {err}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
