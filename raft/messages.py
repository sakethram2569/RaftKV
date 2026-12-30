"""Messages exchanged between Raft servers.

Raft needs only two RPCs, each with a reply:
  RequestVote   - a candidate asks for a vote in an election
  AppendEntries - the leader sends log entries (or an empty heartbeat)

Every message carries the sender's term. Terms are Raft's logical clock:
whenever a server sees a higher term than its own, it knows it is out of
date and steps down to follower.
"""
from dataclasses import dataclass


@dataclass
class Message:
    src: int   # sender server id
    dst: int   # receiver server id
    term: int  # sender's current term


@dataclass
class RequestVote(Message):
    last_log_index: int  # index of the candidate's last log entry
    last_log_term: int   # term of that entry


@dataclass
class VoteReply(Message):
    granted: bool


@dataclass
class AppendEntries(Message):
    prev_index: int      # index of the entry just before the new ones
    prev_term: int       # its term: the follower must have this entry to accept
    entries: list        # new log entries, empty for a heartbeat
    leader_commit: int   # leader's commit index


@dataclass
class AppendReply(Message):
    success: bool
    match_index: int     # on success: last index known to match the leader
    conflict_index: int  # on failure: where the leader should retry from


@dataclass
class ClientRequest(Message):
    command: dict        # {"client", "seq", "op", "key", "value"}


@dataclass
class ClientReply(Message):
    seq: int             # which request this answers
    ok: bool
    result: object = None
    leader_hint: object = None  # where to retry if ok is False
