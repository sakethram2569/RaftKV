# RaftKV

A fault-tolerant key-value store built on the Raft consensus algorithm, in Python.

Several servers keep identical copies of the data. They elect a leader, the leader replicates every write to the others, and a write counts as committed once a majority has stored it. The cluster keeps working as long as a majority of servers is up, so a 5-server cluster survives any 2 crashing.

## How it is tested

The Raft logic is a deterministic state machine: it never reads the real clock or uses threads. A simulator drives it with a fake clock (1 ms steps) and a fake network that can delay, reorder and drop messages, partition the cluster and crash servers. All randomness comes from one seed, so any failure can be replayed exactly.

## Roadmap

- [x] Message types and simulated network (delays, drops, partitions, crashes)
- [ ] Leader election
- [ ] Log replication
- [ ] Key-value store with exactly-once client requests
- [ ] Persistence and crash recovery
- [ ] Real servers over TCP, command-line client and live demo
- [ ] Chaos testing and failover benchmarks

## Run the tests

```bash
pip install -r requirements-dev.txt
python -m pytest -q
```

## Layout

```
raft/messages.py   RequestVote, AppendEntries and their replies
raft/sim.py        simulated clock, network and cluster
tests/             pytest tests
```
