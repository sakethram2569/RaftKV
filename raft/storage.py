"""Durable storage for the state Raft must not forget.

The paper (Figure 2) names three pieces of state that must be on stable
storage BEFORE a server answers any message:
  current_term - otherwise a restarted server could act in an old term
  voted_for    - otherwise it could vote twice in one term and help elect
                 two leaders
  log          - otherwise a committed entry could vanish from a majority

Everything else (commit index, the key-value data, the client session
table) is rebuilt after a restart by re-applying the log as the server
learns what is committed.

MemoryStorage keeps the state in an object that outlives the server object,
which is how the simulator models a disk. FileStorage writes real files.
"""
import json
import os


class MemoryStorage:
    def __init__(self):
        self.term, self.voted_for, self.log = 0, None, []

    def load(self):
        return self.term, self.voted_for, list(self.log)

    def save_meta(self, term, voted_for):
        self.term, self.voted_for = term, voted_for

    def append(self, entries):
        self.log.extend(entries)

    def truncate(self, keep):
        del self.log[keep:]


class FileStorage:
    """Two files in a directory:
      meta.json - {"term": .., "voted_for": ..}, replaced atomically
      log.jsonl - one JSON entry per line, append-only

    Atomic replace: write meta.json.tmp, fsync it, then os.replace() it over
    meta.json. A crash at any point leaves either the old or the new file,
    never a half-written one.

    Torn writes: a crash in the middle of an append can leave a partial last
    line. It was never acknowledged (we only reply after the write), so on
    load a line that does not parse is dropped.
    """

    def __init__(self, directory, sync=True):
        self.dir = directory
        self.sync = sync  # fsync makes writes survive power loss, at a cost
        os.makedirs(directory, exist_ok=True)
        self.meta_path = os.path.join(directory, "meta.json")
        self.log_path = os.path.join(directory, "log.jsonl")
        self._count = len(self._read_log())

    def _fsync(self, f):
        if self.sync:
            f.flush()
            os.fsync(f.fileno())

    def _read_log(self):
        if not os.path.exists(self.log_path):
            return []
        entries = []
        with open(self.log_path, encoding="utf-8") as f:
            for line in f:
                try:
                    term, command = json.loads(line)
                except json.JSONDecodeError:
                    break  # torn final write: everything after it is garbage
                entries.append((term, command))
        return entries

    def load(self):
        term, voted_for = 0, None
        if os.path.exists(self.meta_path):
            with open(self.meta_path, encoding="utf-8") as f:
                meta = json.load(f)
            term, voted_for = meta["term"], meta["voted_for"]
        log = self._read_log()
        self._rewrite(log)  # drop any torn tail so later appends start clean
        return term, voted_for, log

    def save_meta(self, term, voted_for):
        tmp = self.meta_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"term": term, "voted_for": voted_for}, f)
            self._fsync(f)
        os.replace(tmp, self.meta_path)

    def append(self, entries):
        with open(self.log_path, "a", encoding="utf-8") as f:
            for term, command in entries:
                f.write(json.dumps([term, command]) + "\n")
            self._fsync(f)
        self._count += len(entries)

    def truncate(self, keep):
        # Rare (only when a follower's uncommitted tail conflicts with a new
        # leader), so rewriting the file is fine.
        self._rewrite(self._read_log()[:keep])

    def _rewrite(self, entries):
        tmp = self.log_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            for term, command in entries:
                f.write(json.dumps([term, command]) + "\n")
            self._fsync(f)
        os.replace(tmp, self.log_path)
        self._count = len(entries)
