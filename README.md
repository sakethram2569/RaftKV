# RaftKV

A fault-tolerant key-value store built on the Raft consensus algorithm, in Python.

Several servers keep identical copies of the data. They elect a leader, the leader replicates every write to the others, and a write counts as committed once a majority has stored it. The cluster keeps working as long as a majority of servers is up, so a 5-server cluster survives any 2 crashing.

## Leader election

Every server starts as a follower. If it hears nothing from a leader before its **election timeout** (random, 150-300 ms), it becomes a candidate: it starts a new term, votes for itself and asks the others for votes. A server gives at most one vote per term, and only to a candidate whose log is at least as up to date as its own. A candidate with votes from a majority becomes leader and sends heartbeats every 50 ms to stop new elections. Any server that sees a higher term steps down to follower.

The randomness matters: `test_equal_timeouts_cause_split_votes` shows that with identical timeouts every server stands at once, the vote splits, and no leader is ever elected.

## How it is tested

The Raft logic is a deterministic state machine: it never reads the real clock or uses threads. A simulator drives it with a fake clock (1 ms steps) and a fake network that can delay, reorder and drop messages, partition the cluster and crash servers. All randomness comes from one seed, so any failure can be replayed exactly.

After every simulated millisecond the cluster checks Raft's safety properties. So far: **election safety**, at most one leader per term.

## Roadmap

- [x] Message types and simulated network (delays, drops, partitions, crashes)
- [x] Leader election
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
raft/node.py       one Raft server as a deterministic state machine
raft/cluster.py    simulated Raft cluster with safety checks after every step
tests/             pytest tests
```
