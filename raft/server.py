"""Run a Raft key-value server over real TCP.

    python -m raft.server --id 0 --cluster 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002

The Raft logic is the same KVServer object the simulator tests. This file
only connects it to the outside world:
  - a timer calls node.tick() with the real elapsed milliseconds
  - lines arriving on TCP are decoded and passed to node.receive()
  - messages the node puts in its outbox are encoded and sent to the peer
    (or back to the client) they are addressed to

Peers and clients use the same port and the same newline-delimited JSON. If
a peer is unreachable its messages are dropped, which Raft already handles,
and the connection is retried on the next send.

Real timers are coarser than the simulator's (asyncio sleeps, Windows'
~15 ms timer, Python pauses), so the defaults here are a little more
relaxed: 300-600 ms election timeout, 100 ms heartbeat.
"""
import argparse
import asyncio
import json
import os
import random
import time

from raft import wire
from raft.kv import KVServer
from raft.messages import ClientReply, ClientRequest
from raft.storage import FileStorage

TICK_S = 0.01


def parse_cluster(text):
    addrs = []
    for part in text.split(","):
        host, port = part.strip().rsplit(":", 1)
        addrs.append((host, int(port)))
    return addrs


class RaftServer:
    def __init__(self, node_id, cluster, data_dir, election_timeout=(300, 600),
                 heartbeat_ms=100, sync=True):
        self.id = node_id
        self.cluster = cluster  # list of (host, port), index = server id
        storage = FileStorage(data_dir, sync=sync)
        self.node = KVServer(node_id, list(range(len(cluster))), rng=random.Random(),
                             election_timeout=election_timeout, heartbeat_ms=heartbeat_ms,
                             storage=storage)
        self.peer_writers = {}    # server id -> StreamWriter
        self.client_writers = {}  # client id -> StreamWriter
        self.all_writers = set()  # every open connection, to close on stop
        self.server = None
        self.tasks = []

    # --------------------------------------------------------- lifecycle
    async def start(self):
        host, port = self.cluster[self.id]
        self.server = await asyncio.start_server(self._handle_conn, host, port)
        self.tasks.append(asyncio.create_task(self._tick_loop()))
        for peer in self.node.peers:  # connect early so the first votes are not lost
            asyncio.create_task(self._connect(peer))

    async def stop(self):
        """Stop abruptly, like a crash: no goodbye messages."""
        for t in self.tasks:
            t.cancel()
        self.server.close()
        for w in list(self.peer_writers.values()) + list(self.all_writers):
            w.close()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        await self.server.wait_closed()

    # ----------------------------------------------------------- inbound
    async def _handle_conn(self, reader, writer):
        self.all_writers.add(writer)
        try:
            while line := await reader.readline():
                msg = wire.decode(line)
                if isinstance(msg, ClientRequest):
                    self.client_writers[msg.src] = writer
                    if msg.command.get("op") == "status":  # answered directly, not via the log
                        self._send(ClientReply(src=self.id, dst=msg.src, term=0,
                                               seq=msg.command["seq"], ok=True, result=self.status()))
                        continue
                self.node.receive(msg)
                self._flush()
        except (ConnectionError, json.JSONDecodeError, asyncio.IncompleteReadError):
            pass
        finally:
            self.all_writers.discard(writer)
            writer.close()

    # ---------------------------------------------------------- outbound
    async def _tick_loop(self):
        last = time.monotonic()
        while True:
            await asyncio.sleep(TICK_S)
            now = time.monotonic()
            self.node.tick(int((now - last) * 1000))
            last = now
            self._flush()

    def _flush(self):
        out, self.node.outbox[:] = list(self.node.outbox), []
        for msg in out:
            self._send(msg)

    def _send(self, msg):
        data = wire.encode(msg)
        if msg.dst in range(len(self.cluster)) and not isinstance(msg, ClientReply):
            w = self.peer_writers.get(msg.dst)
            if w is None or w.is_closing():
                self.peer_writers.pop(msg.dst, None)
                asyncio.create_task(self._connect(msg.dst))
                return  # dropped: Raft retries on its own
            w.write(data)
        else:
            w = self.client_writers.get(msg.dst)
            if w is not None and not w.is_closing():
                w.write(data)

    async def _connect(self, peer):
        if peer in self.peer_writers:
            return
        self.peer_writers[peer] = _Pending()  # avoid parallel connects
        try:
            host, port = self.cluster[peer]
            reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), 0.5)
            self.peer_writers[peer] = writer
            asyncio.create_task(self._drain_replies(reader, writer))
        except (OSError, asyncio.TimeoutError):
            self.peer_writers.pop(peer, None)

    async def _drain_replies(self, reader, writer):
        """Peers answer on the connection we opened to them."""
        await self._handle_conn(reader, writer)

    def status(self):
        n = self.node
        return {"id": n.id, "state": n.state, "term": n.current_term, "leader": n.leader_id,
                "commit_index": n.commit_index, "log_length": len(n.log), "keys": len(n.kv.data)}


class _Pending:
    """Placeholder writer while a connection is being opened."""
    def is_closing(self):
        return False

    def write(self, data):
        pass  # dropped, like a lost packet

    def close(self):
        pass


def main():
    ap = argparse.ArgumentParser(description="Run one RaftKV server")
    ap.add_argument("--id", type=int, required=True, help="this server's index in --cluster")
    ap.add_argument("--cluster", required=True, help="host:port of every server, comma separated")
    ap.add_argument("--data", default=None, help="data directory (default data/node<id>)")
    args = ap.parse_args()
    cluster = parse_cluster(args.cluster)
    data = args.data or os.path.join("data", f"node{args.id}")

    async def run():
        srv = RaftServer(args.id, cluster, data)
        await srv.start()
        print(f"server {args.id} listening on {cluster[args.id][0]}:{cluster[args.id][1]}, data in {data}",
              flush=True)
        await asyncio.Event().wait()

    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
