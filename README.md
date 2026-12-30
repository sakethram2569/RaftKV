# RaftKV

A fault-tolerant key-value store built on the Raft consensus algorithm, in Python.

Several servers keep identical copies of the data. They elect a leader, the leader replicates every write to the others, and a write counts as committed once a majority has stored it. The cluster keeps working as long as a majority of servers is up, so a 5-server cluster survives any 2 crashing.

## Leader election

Every server starts as a follower. If it hears nothing from a leader before its **election timeout** (random, 150-300 ms), it becomes a candidate: it starts a new term, votes for itself and asks the others for votes. A server gives at most one vote per term, and only to a candidate whose log is at least as up to date as its own. A candidate with votes from a majority becomes leader and sends heartbeats every 50 ms to stop new elections. Any server that sees a higher term steps down to follower.

The randomness matters: `test_equal_timeouts_cause_split_votes` shows that with identical timeouts every server stands at once, the vote splits, and no leader is ever elected.

## Log replication

A client command goes to the leader, which appends it to its log and sends it to every follower in `AppendEntries`. Each message also carries the index and term of the entry just before the new ones. A follower accepts only if it holds that exact entry, which keeps every log a copy of the leader's (the **log matching** property). If the check fails, the follower replies with a hint: the first index of the conflicting term. The leader backs up a whole term at a time instead of one entry per round trip.

An entry is **committed** once it is stored on a majority, and then every server applies it to its state machine in log order. One subtle rule (paper section 5.4.2, Figure 8): a leader only counts replicas for entries from its own term. An older entry can sit on a majority and still be overwritten later. So a new leader first commits a no-op in its own term, which commits everything before it. `test_leader_does_not_count_replicas_of_old_term_entries` covers this case.

## Key-value store and exactly-once requests

`raft/kv.py` puts a key-value store (`get`, `put`, `append`, `delete`) on top of the replicated log. A client sends a request to any server. Followers reply with the leader's id, and the leader proposes the request and replies once it is applied. Reads also go through the log, so they are linearizable: a read sees every write that finished before it started.

**Why retries need deduplication.** If a reply is lost, the client cannot tell whether its request ran, so it sends it again. Every client numbers its requests, and the store keeps each client's last request number and result. A repeat returns the saved result instead of running twice.

| Same workload (3 clients appending, 15% message loss, servers stopping) | Runs with duplicated appends |
|---|---|
| Deduplication off | 40 of 40 (246 extra appends) |
| Deduplication on | 0 of 40, despite 2,566 client retries |

## How it is tested

The Raft logic is a deterministic state machine: it never reads the real clock or uses threads. A simulator drives it with a fake clock (1 ms steps) and a fake network that can delay, reorder and drop messages, partition the cluster and crash servers. All randomness comes from one seed, so any failure can be replayed exactly.

After every simulated millisecond the cluster checks Raft's safety properties. - **Election safety:** at most one leader per term
- **State machine safety:** no two servers apply different commands at the same log index
- **Leader completeness:** every new leader's log contains every committed entry
- **Log matching** (checked at the end of each test): logs that agree on an entry's term agree on everything before it

`test_replication_safety_under_random_failures` runs 150 random scenarios with 5% message loss, random delays, random partitions and servers stopping and resuming, with commands submitted throughout. At the end the network heals and every server must converge to the same log.

## Roadmap

- [x] Message types and simulated network (delays, drops, partitions, crashes)
- [x] Leader election
- [x] Log replication
- [x] Key-value store with exactly-once client requests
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
raft/kv.py         key-value store, server and retrying client
tests/             pytest tests
```
