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
from raft.storage import MemoryStorage

FOLLOWER, CANDIDATE, LEADER = "follower", "candidate", "leader"


class RaftNode:
    MAX_BATCH = 64  # most entries sent in one AppendEntries

    def __init__(self, node_id, peers, rng=None, election_timeout=(150, 300), heartbeat_ms=50,
                 apply_fn=None, storage=None):
        self.id = node_id
        self.peers = [p for p in peers if p != node_id]  # the other servers
        self.rng = rng or random.Random(node_id)
        self.election_timeout = election_timeout
        self.heartbeat_ms = heartbeat_ms

        # State that must survive a crash. It is loaded from storage, and
        # every change is written there before any message goes out.
        self.storage = storage if storage is not None else MemoryStorage()
        self.current_term, self.voted_for, self.log = self.storage.load()
        # self.log is a list of (term, command); log index 1 is self.log[0]

        # Volatile state.
        self.commit_index = 0   # highest entry known to be on a majority
        self.last_applied = 0   # highest entry handed to the state machine
        self.apply_fn = apply_fn  # called as apply_fn(index, command)
        self.next_index = {}    # leader only: next entry to send to each peer
        self.match_index = {}   # leader only: highest entry known on each peer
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

    # ----------------------------------------------------- durable updates
    # The only places persistent state changes. Each writes to storage
    # first, so by the time a reply leaves the outbox, the state behind it
    # is already safe on disk.
    def _set_term_vote(self, term, voted_for):
        self.storage.save_meta(term, voted_for)
        self.current_term, self.voted_for = term, voted_for

    def _append_entries(self, entries):
        self.storage.append(entries)
        self.log.extend(entries)

    def _truncate_log(self, keep):
        self.storage.truncate(keep)
        del self.log[keep:]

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
        self._set_term_vote(self.current_term + 1, self.id)
        self.state = CANDIDATE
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
        self.next_index = {p: self._last_log_index() + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        # A new leader cannot commit entries from earlier terms just by
        # counting replicas (see _advance_commit). Appending a no-op in its
        # own term and committing that commits everything before it too.
        self._append_entries([(self.current_term, None)])
        self._broadcast_append()  # announce leadership right away

    def _step_down(self, term):
        """Seen a higher term: we are out of date, become a follower."""
        self._set_term_vote(term, None)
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
            self._set_term_vote(self.current_term, msg.src)
            self._reset_election_timer()  # don't compete with a viable candidate
        self._send(VoteReply(src=self.id, dst=msg.src, term=self.current_term, granted=granted))

    def _on_vote_reply(self, msg):
        if self.state != CANDIDATE or msg.term != self.current_term or not msg.granted:
            return
        self.votes.add(msg.src)
        if len(self.votes) >= self._majority():
            self._become_leader()

    # ---------------------------------------------------------- client API
    def propose(self, command):
        """Append a command to the log if we are leader. Returns its log
        index, or None if not leader (the caller should try self.leader_id).
        The command is only safe once committed, i.e. once commit_index
        reaches the returned index."""
        if self.state != LEADER:
            return None
        self._append_entries([(self.current_term, command)])
        self._broadcast_append()  # replicate now instead of waiting for a heartbeat
        return self._last_log_index()

    # ---------------------------------------------------- log replication
    def _send_append(self, peer):
        prev = self.next_index[peer] - 1
        prev_term = self.log[prev - 1][0] if prev > 0 else 0
        entries = self.log[prev: prev + self.MAX_BATCH]
        self._send(AppendEntries(src=self.id, dst=peer, term=self.current_term,
                                 prev_index=prev, prev_term=prev_term,
                                 entries=list(entries), leader_commit=self.commit_index))

    def _broadcast_append(self):
        self.next_heartbeat = self.clock + self.heartbeat_ms
        for p in self.peers:
            self._send_append(p)  # carries new entries, or is an empty heartbeat

    def _reply_append(self, to, success, match_index=0, conflict_index=0):
        self._send(AppendReply(src=self.id, dst=to, term=self.current_term, success=success,
                               match_index=match_index, conflict_index=conflict_index))

    def _on_append_entries(self, msg):
        if msg.term < self.current_term:  # a stale leader: tell it the new term
            self._reply_append(msg.src, False)
            return
        # A valid leader exists for this term. A candidate gives up.
        self.state = FOLLOWER
        self.leader_id = msg.src
        self._reset_election_timer()

        # Consistency check: we must already hold the entry just before the
        # new ones, with the same term. Otherwise tell the leader where to
        # back up to, skipping a whole conflicting term at once instead of
        # one entry per round trip.
        if msg.prev_index > len(self.log):
            self._reply_append(msg.src, False, conflict_index=len(self.log) + 1)
            return
        if msg.prev_index > 0 and self.log[msg.prev_index - 1][0] != msg.prev_term:
            bad_term = self.log[msg.prev_index - 1][0]
            first = msg.prev_index
            while first > 1 and self.log[first - 2][0] == bad_term:
                first -= 1
            self._reply_append(msg.src, False, conflict_index=first)
            return

        # Append, deleting our entries only where they actually conflict. A
        # delayed duplicate message must never cut off entries we already
        # accepted from a later message.
        new = []
        for offset, entry in enumerate(msg.entries):
            index = msg.prev_index + 1 + offset
            if index <= len(self.log):
                if self.log[index - 1][0] == entry[0]:
                    continue  # already have it
                self._truncate_log(index - 1)  # conflict: drop it and everything after
            new = [tuple(e) for e in msg.entries[offset:]]
            break
        if new:
            self._append_entries(new)

        last_new = msg.prev_index + len(msg.entries)
        if msg.leader_commit > self.commit_index:
            self.commit_index = min(msg.leader_commit, last_new)
            self._apply_committed()
        self._reply_append(msg.src, True, match_index=last_new)

    def _on_append_reply(self, msg):
        if self.state != LEADER or msg.term != self.current_term:
            return  # a reply to an old term's message
        p = msg.src
        if msg.success:
            # max(): replies can arrive out of order, never move backwards
            self.match_index[p] = max(self.match_index[p], msg.match_index)
            self.next_index[p] = self.match_index[p] + 1
            self._advance_commit()
            if self.next_index[p] <= self._last_log_index():
                self._send_append(p)  # more to send: keep the pipeline going
        else:
            self.next_index[p] = max(1, min(self.next_index[p] - 1, msg.conflict_index))
            self._send_append(p)  # retry from further back

    def _advance_commit(self):
        """Commit the highest entry stored on a majority, but ONLY if it is
        from the current term (Raft paper, section 5.4.2, Figure 8). An entry
        from an older term can be on a majority and still be overwritten by
        a future leader, so counting replicas is not enough for those. Once a
        current-term entry commits, all earlier entries commit with it."""
        for n in range(self._last_log_index(), self.commit_index, -1):
            if self.log[n - 1][0] != self.current_term:
                break  # older terms are never counted directly
            replicas = 1 + sum(1 for p in self.peers if self.match_index[p] >= n)
            if replicas >= self._majority():
                self.commit_index = n
                self._apply_committed()
                break

    def _apply_committed(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            command = self.log[self.last_applied - 1][1]
            if command is not None and self.apply_fn:  # skip leader no-ops
                self.apply_fn(self.last_applied, command)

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
