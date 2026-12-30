"""Client for a running RaftKV cluster: a Python API and a command line.

    python -m raft.client --cluster 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 put x 1
    python -m raft.client --cluster ... get x
    python -m raft.client --cluster ... delete x
    python -m raft.client --cluster ... status

The client finds the leader itself: it tries a server, follows the
leader hint in "not leader" replies, and moves on after a timeout. Every
request carries (client id, seq), so retrying after a timeout can never
apply a write twice.
"""
import argparse
import asyncio
import json
import random

from raft import wire
from raft.messages import ClientRequest
from raft.server import parse_cluster


class Client:
    def __init__(self, cluster, attempt_timeout=1.0, total_timeout=15.0):
        self.cluster = cluster
        self.id = random.getrandbits(48) + 1000  # never collides with server ids
        self.seq = 0
        self.leader = 0
        self.attempt_timeout = attempt_timeout
        self.total_timeout = total_timeout
        self.conns = {}  # server id -> (reader, writer)

    async def _conn(self, server):
        if server not in self.conns or self.conns[server][1].is_closing():
            host, port = self.cluster[server]
            self.conns[server] = await asyncio.wait_for(asyncio.open_connection(host, port),
                                                        self.attempt_timeout)
        return self.conns[server]

    async def _ask(self, server, command):
        reader, writer = await self._conn(server)
        writer.write(wire.encode(ClientRequest(src=self.id, dst=server, term=0, command=command)))
        await writer.drain()
        while True:
            line = await asyncio.wait_for(reader.readline(), self.attempt_timeout)
            if not line:  # the server closed the connection (it crashed)
                self.conns.pop(server, None)
                raise ConnectionResetError(f"server {server} closed the connection")
            reply = wire.decode(line)
            if reply.seq == command["seq"]:
                return reply

    async def request(self, op, key=None, value=None):
        self.seq += 1
        command = {"client": self.id, "seq": self.seq, "op": op, "key": key, "value": value}
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.total_timeout
        server = self.leader
        while loop.time() < deadline:
            try:
                reply = await self._ask(server, command)
                if reply.ok:
                    self.leader = server
                    return reply.result
                if reply.leader_hint is not None and reply.leader_hint != server:
                    server = reply.leader_hint  # go straight to the leader
                    continue
            except (OSError, asyncio.TimeoutError, json.JSONDecodeError, ValueError):
                self.conns.pop(server, None)  # dead or slow server: drop the connection
            await asyncio.sleep(0.05)
            server = (server + 1) % len(self.cluster)
        raise TimeoutError(f"no answer for {op} {key} within {self.total_timeout}s")

    async def status(self, server):
        self.seq += 1
        reply = await self._ask(server, {"client": self.id, "seq": self.seq, "op": "status"})
        return reply.result

    async def put(self, key, value):
        return await self.request("put", key, value)

    async def get(self, key):
        return await self.request("get", key)

    async def delete(self, key):
        return await self.request("delete", key)

    async def close(self):
        for _, w in self.conns.values():
            w.close()


def main():
    ap = argparse.ArgumentParser(description="RaftKV client")
    ap.add_argument("--cluster", required=True)
    ap.add_argument("op", choices=["put", "get", "delete", "append", "status"])
    ap.add_argument("key", nargs="?")
    ap.add_argument("value", nargs="?")
    args = ap.parse_args()

    async def run():
        c = Client(parse_cluster(args.cluster))
        try:
            if args.op == "status":
                for i in range(len(c.cluster)):
                    try:
                        print(await c.status(i))
                    except (OSError, asyncio.TimeoutError):
                        print({"id": i, "state": "unreachable"})
            else:
                print(await c.request(args.op, args.key, args.value))
        finally:
            await c.close()

    asyncio.run(run())


if __name__ == "__main__":
    main()
