"""A key-value store replicated with Raft.

KVStore   - the state machine: a dict, plus a table of each client's last
            request so retried requests are not applied twice
KVServer  - a Raft server that accepts client requests, proposes them to
            the log and replies once they are applied
KVClient  - retries until it gets an answer, finding the leader by itself

Why exactly-once needs the session table: a client sends "append x" and the
reply is lost. It cannot know whether the append happened, so it sends it
again. Without deduplication the value would be appended twice. Each client
numbers its requests (seq), and the store remembers the last seq and result
per client. A repeat of that seq returns the saved result without running
again (Raft dissertation, section 6.3).

Reads also go through the log. That makes them linearizable: a read sees
every write that completed before it started. It costs one round of
replication. The ReadIndex optimisation would avoid writing reads to the
log, and is listed as a next step.
"""
from raft.messages import ClientReply, ClientRequest
from raft.node import LEADER, RaftNode


class KVStore:
    def __init__(self, dedup=True):
        self.data = {}
        self.sessions = {}  # client id -> (last seq applied, its result)
        self.dedup = dedup  # switchable only to demonstrate why it is needed

    def apply(self, command):
        client, seq = command["client"], command["seq"]
        if self.dedup and client in self.sessions:
            last_seq, last_result = self.sessions[client]
            if seq <= last_seq:
                return last_result  # a retry: do not run it again
        result = self._execute(command)
        self.sessions[client] = (seq, result)
        return result

    def _execute(self, c):
        op, key = c["op"], c["key"]
        if op == "get":
            return self.data.get(key)
        if op == "put":
            self.data[key] = c["value"]
            return "OK"
        if op == "append":
            self.data[key] = self.data.get(key, "") + c["value"]
            return "OK"
        if op == "delete":
            return "OK" if self.data.pop(key, None) is not None else "NOT_FOUND"
        raise ValueError(f"unknown op {op}")


class KVServer(RaftNode):
    def __init__(self, *args, dedup=True, **kwargs):
        super().__init__(*args, **kwargs)
        self.kv = KVStore(dedup=dedup)
        self.apply_fn = self._apply
        self.pending = {}  # log index -> the client request waiting on it

    def receive(self, msg):
        if isinstance(msg, ClientRequest):
            self._on_client_request(msg)
        else:
            super().receive(msg)

    def _on_client_request(self, msg):
        c = msg.command
        if self.state != LEADER:
            self._send(ClientReply(src=self.id, dst=msg.src, term=0, seq=c["seq"],
                                   ok=False, leader_hint=self.leader_id))
            return
        index = self.propose(c)
        self.pending[index] = msg

    def _apply(self, index, command):
        result = self.kv.apply(command)
        waiting = self.pending.pop(index, None)
        if waiting is None:
            return
        same = (waiting.command["client"], waiting.command["seq"]) == (command["client"], command["seq"])
        # If leadership changed, a different command may have been committed
        # at the index we promised. Tell the client to retry: deduplication
        # makes the retry safe even if its command did commit somewhere.
        self._send(ClientReply(src=self.id, dst=waiting.src, term=0, seq=waiting.command["seq"],
                               ok=same, result=result if same else None, leader_hint=self.leader_id))


class KVClient:
    """Runs a list of operations one at a time, retrying each until done."""

    def __init__(self, client_id, servers, ops, retry_ms=200, rng=None):
        self.id = client_id
        self.servers = servers
        self.ops = list(ops)        # [(op, key, value), ...]
        self.results = []           # one per completed op
        self.retry_ms = retry_ms
        self.outbox = []
        self.clock = 0
        self.seq = 0
        self.target = servers[0] if rng is None else rng.choice(servers)
        self.retries = 0
        self.history = []           # (start, end, op, key, value, result)
        self._start_next()

    @property
    def done(self):
        return not self.ops and self.current is None

    def _start_next(self):
        if not self.ops:
            self.current = None
            return
        op, key, value = self.ops.pop(0)
        self.seq += 1
        self.current = {"client": self.id, "seq": self.seq, "op": op, "key": key, "value": value}
        self.started = self.clock
        self._send_current()

    def _send_current(self):
        self.outbox.append(ClientRequest(src=self.id, dst=self.target, term=0, command=self.current))
        self.deadline = self.clock + self.retry_ms
        self.redirected = False

    def _next_server(self):
        i = self.servers.index(self.target)
        self.target = self.servers[(i + 1) % len(self.servers)]

    def tick(self, ms):
        self.clock += ms
        if self.current is not None and self.clock >= self.deadline:
            if not self.redirected:
                self.retries += 1  # no answer: server down or message lost
                self._next_server()
            self._send_current()   # SAME seq, so a duplicate is harmless

    def receive(self, msg):
        if self.current is None or msg.seq != self.current["seq"]:
            return  # a late reply to an older attempt
        if msg.ok:
            c = self.current
            self.results.append(msg.result)
            self.history.append((self.started, self.clock, c["op"], c["key"], c["value"], msg.result))
            self._start_next()
        else:
            self.retries += 1
            if msg.leader_hint is not None and msg.leader_hint != self.target:
                self.target = msg.leader_hint
            else:
                self._next_server()
            self.redirected = True
            self.deadline = self.clock + 20  # retry soon, after a short pause
