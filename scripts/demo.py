"""Live demo: start 3 real server processes, write data, kill the leader,
watch a new leader take over with no data lost, then restart the old leader
and watch it catch up.

    python scripts/demo.py
"""
import asyncio
import os
import shutil
import subprocess
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from raft.client import Client  # noqa: E402

CLUSTER = [("127.0.0.1", 7100 + i) for i in range(3)]
CLUSTER_ARG = ",".join(f"{h}:{p}" for h, p in CLUSTER)
DATA = os.path.join("data", "demo")


def start(i):
    return subprocess.Popen(
        [sys.executable, "-m", "raft.server", "--id", str(i), "--cluster", CLUSTER_ARG,
         "--data", os.path.join(DATA, f"node{i}")],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


async def statuses(client):
    out = {}
    for i in range(len(CLUSTER)):
        try:
            out[i] = await asyncio.wait_for(client.status(i), 0.5)
        except (OSError, asyncio.TimeoutError):
            client.conns.pop(i, None)
            out[i] = None
    return out


async def wait_leader(client, timeout=10):
    end = time.time() + timeout
    while time.time() < end:
        for i, s in (await statuses(client)).items():
            if s and s["state"] == "leader":
                return i, s
        await asyncio.sleep(0.1)
    raise TimeoutError("no leader elected")


def show(st):
    for i, s in st.items():
        print(f"    server {i}: " + ("DOWN" if s is None else
              f"{s['state']:<9} term {s['term']}  log {s['log_length']:>3}  keys {s['keys']}"))


async def main():
    shutil.rmtree(DATA, ignore_errors=True)
    procs = {i: start(i) for i in range(3)}
    client = Client(CLUSTER, attempt_timeout=0.5)
    try:
        print("1. Starting 3 servers and waiting for an election...")
        leader, s = await wait_leader(client)
        print(f"   server {leader} is leader (term {s['term']})")

        print("2. Writing 20 keys...")
        t0 = time.perf_counter()
        for j in range(20):
            await client.put(f"key{j}", f"value{j}")
        ms = (time.perf_counter() - t0) * 1000 / 20
        print(f"   done, {ms:.1f} ms per committed write")
        show(await statuses(client))

        print(f"3. Killing the leader (server {leader})...")
        procs[leader].kill()
        procs[leader].wait()
        t0 = time.perf_counter()
        new_leader, s = await wait_leader(client)
        print(f"   server {new_leader} took over in {(time.perf_counter() - t0) * 1000:.0f} ms (term {s['term']})")
        print(f"   get key7 -> {await client.get('key7')}   (no data lost)")
        await client.put("written-after-crash", "yes")
        show(await statuses(client))

        print(f"4. Restarting server {leader} from its files on disk...")
        procs[leader] = start(leader)
        await asyncio.sleep(1.5)
        show(await statuses(client))
        print("   it rejoined as a follower and caught up on the write it missed")
    finally:
        await client.close()
        for p in procs.values():
            p.kill()
        for p in procs.values():
            p.wait()


if __name__ == "__main__":
    asyncio.run(main())
