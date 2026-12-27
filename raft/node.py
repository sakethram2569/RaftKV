"""One Raft server, written as a deterministic state machine.

The node never reads the real clock and never does I/O. It is driven from
outside by two calls:
  tick(ms)      - time has passed
  receive(msg)  - a message arrived
and it reacts by appending messages to self.outbox. The simulator (sim.py)
or a real network server delivers them. Keeping the logic pure like this is
what makes it testable under thousands of random failure scenarios.

This file follows the Raft paper (Ongaro and Ousterhout, 2014), Figure 2.
"""
import random

from raft.messages import AppendEntries, AppendReply, RequestVote, VoteReply

FOLLOWER, CANDIDATE, LEADER = "follower", "candidate", "leader"


class RaftNode:
    def __init__(self, node_id, peers, rng=None, election_timeout=(150, 300), heartbeat_ms=50):
        self.id = node_id
        self.peers = [p for p in peers if p != node_id]  # the other servers
        self.rng = rng or random.Random(node_id)
        self.election_timeout = election_timeout
        self.heartbeat_ms = heartbeat_ms

        # State the paper says must survive a crash (persisted in a later phase).
        self.current_term = 0
        self.voted_for = None
        self.log = []  # list of (term, command); log index 1 is self.log[0]

        # Volatile state.
        self.state = FOLLOWER
        self.leader_id = None
        self.votes = set()
        self.outbox = []
        self.clock = 0
        self._reset_election_timer()

    # ------------------------------------------------------------- helpers
    @property
    def cluster_size(self):
        return len(self.peers) + 1

    def _majority(self):
        return self.cluster_size // 2 + 1

    def _last_log_index(self):
        return len(self.log)

    def _last_log_term(self):
        return self.log[-1][0] if self.log else 0

    def _reset_election_timer(self):
        # A RANDOM timeout is the whole trick that makes elections converge:
        # one server usually times out first, asks for votes and wins before
        # anyone else even becomes a candidate. Equal timeouts would make
        # everyone stand at once and split the vote forever.
        lo, hi = self.election_timeout
        self.election_deadline = self.clock + self.rng.randint(lo, hi)

    def _send(self, msg):
        self.outbox.append(msg)

    # ----------------------------------------------------------- the clock
    def tick(self, ms):
        self.clock += ms
        if self.state == LEADER:
            if self.clock >= self.next_heartbeat:
                self._broadcast_append()
        elif self.clock >= self.election_deadline:
            self._start_election()

    # ------------------------------------------------------------ elections
    def _start_election(self):
        self.current_term += 1
        self.state = CANDIDATE
        self.voted_for = self.id
        self.votes = {self.id}
        self.leader_id = None
        self._reset_election_timer()  # if this election splits, try again later
        for p in self.peers:
            self._send(RequestVote(src=self.id, dst=p, term=self.current_term,
                                   last_log_index=self._last_log_index(),
                                   last_log_term=self._last_log_term()))
        if len(self.votes) >= self._majority():  # a 1-server cluster
            self._become_leader()

    def _become_leader(self):
        self.state = LEADER
        self.leader_id = self.id
        self._broadcast_append()  # announce leadership right away

    def _step_down(self, term):
        """Seen a higher term: we are out of date, become a follower."""
        self.current_term = term
        self.voted_for = None
        self.state = FOLLOWER
        self.votes = set()

    def _candidate_log_ok(self, msg):
        """Election restriction: only vote for a candidate whose log is at
        least as up to date as ours, so a leader always has every committed
        entry. Compare last terms first, then lengths."""
        mine = (self._last_log_term(), self._last_log_index())
        theirs = (msg.last_log_term, msg.last_log_index)
        return theirs >= mine

    def _on_request_vote(self, msg):
        granted = (
            msg.term == self.current_term
            and self.voted_for in (None, msg.src)  # one vote per term
            and self._candidate_log_ok(msg)
        )
        if granted:
            self.voted_for = msg.src
            self._reset_election_timer()  # don't compete with a viable candidate
        self._send(VoteReply(src=self.id, dst=msg.src, term=self.current_term, granted=granted))

    def _on_vote_reply(self, msg):
        if self.state != CANDIDATE or msg.term != self.current_term or not msg.granted:
            return
        self.votes.add(msg.src)
        if len(self.votes) >= self._majority():
            self._become_leader()

    # ---------------------------------------------------- heartbeats / log
    def _broadcast_append(self):
        self.next_heartbeat = self.clock + self.heartbeat_ms
        for p in self.peers:
            self._send(AppendEntries(src=self.id, dst=p, term=self.current_term,
                                     prev_index=0, prev_term=0, entries=[], leader_commit=0))

    def _on_append_entries(self, msg):
        if msg.term < self.current_term:  # a stale leader: tell it the new term
            self._send(AppendReply(src=self.id, dst=msg.src, term=self.current_term,
                                   success=False, match_index=0, conflict_index=0))
            return
        # A valid leader exists for this term. A candidate gives up.
        self.state = FOLLOWER
        self.leader_id = msg.src
        self._reset_election_timer()
        self._send(AppendReply(src=self.id, dst=msg.src, term=self.current_term,
                               success=True, match_index=0, conflict_index=0))

    def _on_append_reply(self, msg):
        pass  # used for replication in the next phase

    # ------------------------------------------------------------ dispatch
    def receive(self, msg):
        if msg.term > self.current_term:
            self._step_down(msg.term)
        if isinstance(msg, RequestVote):
            self._on_request_vote(msg)
        elif isinstance(msg, VoteReply):
            self._on_vote_reply(msg)
        elif isinstance(msg, AppendEntries):
            self._on_append_entries(msg)
        elif isinstance(msg, AppendReply):
            self._on_append_reply(msg)
