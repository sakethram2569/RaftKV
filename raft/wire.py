"""Turn messages into one line of JSON and back, for sending over TCP.

Each message becomes {"type": "AppendEntries", "src": 0, ...} followed by a
newline. Newline-delimited JSON is easy to read in a terminal and needs no
length prefix: a reader just splits the byte stream on newlines.
"""
import json
from dataclasses import asdict

from raft import messages

TYPES = {cls.__name__: cls for cls in (
    messages.RequestVote, messages.VoteReply, messages.AppendEntries, messages.AppendReply,
    messages.ClientRequest, messages.ClientReply,
)}


def encode(msg) -> bytes:
    body = asdict(msg)
    body["type"] = type(msg).__name__
    return (json.dumps(body) + "\n").encode()


def decode(line: bytes):
    body = json.loads(line)
    cls = TYPES[body.pop("type")]
    if cls is messages.AppendEntries:
        body["entries"] = [tuple(e) for e in body["entries"]]  # JSON has no tuples
    return cls(**body)
