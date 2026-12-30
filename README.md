# RaftKV

A fault-tolerant key-value store built on the Raft consensus algorithm, in Python. It's tested with deterministic simulation: 10,000 randomized fault-injection runs with zero safety violations.

Several servers keep identical copies of the data. They elect a leader, the leader replicates every write to the others, and a write counts as committed once a majority has stored it. A cluster of 5 keeps working with any 2 servers down.

## Results

**Chaos testing.** `python scripts/chaos.py 10000`: 5 servers, 3 clients, 10% message loss, random delays, random partitions, crashes, and restarts that keep only what was on disk. Safety is checked after every simulated millisecond.

| | |
|---|---|
| Runs | 10,000, **0 failures** |
| Simulated time | 13.6 hours |
| Elections (total terms) | 127,017 |
| Committed log entries | 682,424 |
| Messages | 15.4 million (3.1 million deliberately lost) |
| Faults injected | 39,858 partitions, 40,377 crashes, 60,040 restarts, 21,073 resumes |
| Client retries | 902,171, none applied twice |

**Failover time vs election timeout.** `python scripts/bench_failover.py 1000`: crash the leader of a healthy 5-server cluster, then measure the time until a new leader exists.

| Election timeout | Median | p99 | Split votes |
|---|---|---|---|
| 150 ms, fixed | never elects a leader | | |
| 150-160 ms | 310 ms | 1,241 ms | 50.6% |
| 150-200 ms | 174 ms | 492 ms | 12.5% |
| **150-300 ms** (the paper's choice) | **189 ms** | **428 ms** | **3.9%** |
| 150-450 ms | 212 ms | 495 ms | 2.4% |

If timeouts are too similar, servers become candidates together and split the vote. If they're too spread out, a crash leaves the cluster waiting longer.

**Exactly-once requests.** The same chaos workload with the store's duplicate detection switched off ended with duplicated appends in 40 of 40 runs (246 extra). With it on: 0 duplicates across 2,566 retries.

**Why Raft needs persistence.** Restarting servers with a blank disk led to a leader that was missing a committed entry in 15 of 150 runs. The safety checker caught every one. With persistence: 0 of 150.

**Real processes.** `python scripts/demo.py` starts 3 servers on localhost, kills the leader and restarts it. In 5 runs on a Windows laptop, a new leader took over in a median of 1,765 ms (range 622 to 2,357 ms), measured from the client. In a full run, no data was lost and the restarted server caught up from its files.

## Design

```
         client (retries, follows leader hint)
              │ ClientRequest {client, seq, op}
              ▼
   ┌─────────────────────┐   AppendEntries / RequestVote   ┌──────────────┐
   │ KVServer (leader)   │ ───────────────────────────────►│ KVServer     │
   │  RaftNode  ── log ──┼──► commit on majority ──► apply │ (followers)  │
   │  KVStore + sessions │ ◄───────────────────────────────│              │
   └─────────────────────┘          replies                └──────────────┘
              │                                                   │
          storage: term, vote, log (fsync'd before any reply)  storage
```

The Raft logic (`raft/node.py`) is a **deterministic state machine**. It has no threads, no sockets and no clock. It's driven by `tick(ms)` and `receive(msg)`, and it puts outgoing messages in an outbox. That one design choice lets the same code run in two places:
- **Simulator** (`raft/sim.py`, `raft/cluster.py`): fake clock in 1 ms steps, fake network with random delays, reordering, loss and partitions, crashes and restarts. One seed controls all randomness, so any failure replays exactly.
- **Real servers** (`raft/server.py`): asyncio TCP, newline-delimited JSON, real time.

## How it works

**Leader election.** Every server starts as a follower. If it hears nothing from a leader within its random election timeout, it becomes a candidate: it starts a new term, votes for itself and asks for votes. A server votes once per term, and only for a candidate whose log is at least as up to date as its own (the election restriction). A majority makes a leader, which sends heartbeats every 50 ms. Any server that sees a higher term steps down.

**Log replication.** The leader appends each command to its log and sends it in `AppendEntries` with the index and term of the preceding entry. A follower accepts only if it holds that exact entry, so all logs stay copies of the leader's. On a mismatch, the follower returns the first index of the conflicting term, and the leader skips back a whole term at a time. An entry commits once it is on a majority. A leader only counts replicas for entries from its own term (paper section 5.4.2). So a new leader commits a no-op first, which also commits everything before it.

**Key-value store.** `get`, `put`, `append` and `delete` go through the log, so reads are linearizable. Each client numbers its requests. The store remembers each client's last request number and result, so a retried request returns the saved result instead of running twice.

**Persistence.** Term, vote and log are written to storage before any reply leaves the server. `meta.json` is replaced atomically (temp file, `fsync`, `os.replace`), and `log.jsonl` is append-only, so a torn final line from a crash is dropped on load. Everything else is rebuilt after a restart by replaying the log.

## Testing

54 pytest tests, run by GitHub Actions on every push, plus a short chaos run in CI.

Safety properties checked by the simulated cluster after every step (Raft paper, Figure 3):
- **Election safety:** at most one leader per term
- **State machine safety:** no two servers apply different commands at one index
- **Leader completeness:** every new leader holds every committed entry
- **Log matching:** checked at the end of runs

The tests cover:
- the network simulator
- elections, including split votes with equal timeouts, minority partitions and stale leaders stepping down
- replication, including catch-up, overwriting an isolated leader's uncommitted entries, duplicate messages and the Figure 8 commit rule
- the key-value store: exactly-once under loss, and linearizable reads checked against a model
- persistence: file format, torn writes, and restarts with and without a disk
- real TCP servers, with the leader crashing and coming back
- the chaos and failover experiments at smaller scale

## Run it

```bash
pip install -r requirements-dev.txt
python -m pytest -q
python scripts/demo.py               # live failover demo with 3 real processes
python scripts/chaos.py 1000         # random fault-injection runs
python scripts/bench_failover.py     # failover time vs election timeout
```

A cluster by hand, in three terminals:

```bash
python -m raft.server --id 0 --cluster 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002
python -m raft.server --id 1 --cluster 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002
python -m raft.server --id 2 --cluster 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002
```

Then from a fourth:

```bash
python -m raft.client --cluster 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 put city Kharagpur
python -m raft.client --cluster 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 get city
python -m raft.client --cluster 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 status
```

Stop the leader with Ctrl+C and run `status` again. Real servers use a 300-600 ms election timeout and a 100 ms heartbeat, because real timers and Python pauses are coarser than the simulator. Data lives in `data/node<id>/`.

## Limitations and next steps

- **No log compaction:** the log grows forever, and a restart replays all of it. Snapshots plus `InstallSnapshot` would fix both.
- **Fixed membership:** adding or removing servers needs joint consensus or single-server changes.
- **Reads go through the log:** this is simple and linearizable, but costs a replication round. ReadIndex or leader leases would make reads cheaper.
- **No pre-vote:** a server rejoining after a partition bumps the term and disrupts a healthy leader.
- **Python and JSON:** fine for showing correctness, slow for throughput.

## Layout

```
raft/messages.py    RequestVote, AppendEntries, client messages
raft/node.py        one Raft server as a deterministic state machine
raft/storage.py     durable state: in-memory (simulator) and files
raft/kv.py          key-value store, server and retrying client
raft/sim.py         simulated clock and network
raft/cluster.py     simulated cluster with safety checks after every step
raft/chaos.py       fault-injection scenarios and failover measurement
raft/wire.py        JSON encoding for TCP
raft/server.py      real asyncio TCP server
raft/client.py      client library and command line
scripts/            demo, chaos campaign, failover benchmark
tests/              54 pytest tests
```

## References

- Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus Algorithm*, USENIX ATC 2014
- Diego Ongaro, *Consensus: Bridging Theory and Practice* (PhD dissertation, 2014), section 6.3 on client sessions
