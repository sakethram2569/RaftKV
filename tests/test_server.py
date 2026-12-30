"""Integration tests: real servers talking TCP on localhost, in one process."""
import asyncio
import socket

from raft import wire
from raft.client import Client
from raft.messages import AppendEntries, ClientReply
from raft.server import RaftServer, parse_cluster


def free_ports(n):
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


def test_wire_round_trip():
    msg = AppendEntries(src=0, dst=1, term=3, prev_index=2, prev_term=2,
                        entries=[(3, {"op": "put", "key": "x", "value": "1"}), (3, None)],
                        leader_commit=2)
    assert wire.decode(wire.encode(msg)) == msg
    reply = ClientReply(src=0, dst=99, term=0, seq=4, ok=False, leader_hint=2)
    assert wire.decode(wire.encode(reply)) == reply


def test_parse_cluster():
    assert parse_cluster("127.0.0.1:7000, localhost:7001") == [("127.0.0.1", 7000), ("localhost", 7001)]


async def wait_for_leader(client, servers, timeout=10.0):
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while loop.time() < end:
        for i, s in servers.items():
            if s is not None and s.node.state == "leader":
                return i
        await asyncio.sleep(0.05)
    raise TimeoutError("no leader")


def test_cluster_over_tcp_survives_leader_crash(tmp_path):
    async def scenario():
        cluster = [("127.0.0.1", p) for p in free_ports(3)]
        servers = {}
        for i in range(3):
            servers[i] = RaftServer(i, cluster, tmp_path / f"node{i}", sync=False)
            await servers[i].start()
        client = Client(cluster, attempt_timeout=0.5)
        try:
            leader = await wait_for_leader(client, servers)
            for j in range(10):
                assert await client.put(f"k{j}", str(j)) == "OK"
            assert await client.get("k3") == "3"

            await servers[leader].stop()  # crash the leader
            servers[leader] = None
            new_leader = await wait_for_leader(client, servers)
            assert new_leader != leader
            assert await client.get("k9") == "9"      # data survived
            assert await client.put("after", "crash") == "OK"

            # Bring the old leader back from its files: it catches up.
            servers[leader] = RaftServer(leader, cluster, tmp_path / f"node{leader}", sync=False)
            await servers[leader].start()
            for _ in range(100):
                if servers[leader].node.kv.data.get("after") == "crash":
                    break
                await asyncio.sleep(0.05)
            assert servers[leader].node.kv.data.get("after") == "crash"
            assert servers[leader].node.state == "follower"

            status = await client.status(new_leader)
            assert status["state"] == "leader" and status["keys"] == 11
        finally:
            await client.close()
            for s in servers.values():
                if s is not None:
                    await s.stop()

    asyncio.run(scenario())
