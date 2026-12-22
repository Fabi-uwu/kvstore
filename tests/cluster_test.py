#!/usr/bin/env python3
"""End-to-end fault-tolerance test: three real kvnode processes over TCP.

1. Writes keys through any node (followers redirect to the leader).
2. SIGKILLs the leader, keeps writing to the surviving majority.
3. Restarts the dead node and waits for it to catch up from the log.
4. Kills a different node and checks every acknowledged write is still readable.

Usage: cluster_test.py path/to/kvnode
"""
import signal
import subprocess
import sys
import tempfile

from kvclient import ClusterClient, free_ports, wait_until


def main() -> int:
    if len(sys.argv) != 2:
        print(__doc__)
        return 2
    binary = sys.argv[1]
    ports = free_ports(6)
    members = {i: ("127.0.0.1", ports[2 * (i - 1)], ports[2 * (i - 1) + 1]) for i in (1, 2, 3)}
    spec = ",".join(f"{i}={h}:{r}:{c}" for i, (h, r, c) in members.items())
    data = tempfile.mkdtemp(prefix="kvcluster-")
    procs: dict[int, subprocess.Popen] = {}

    def start(i: int) -> None:
        procs[i] = subprocess.Popen(
            [binary, "--id", str(i), "--cluster", spec, "--data", f"{data}/n{i}"],
            stderr=subprocess.DEVNULL,
        )

    def kill(i: int) -> None:
        procs[i].send_signal(signal.SIGKILL)
        procs[i].wait()

    client = ClusterClient([(h, c) for (h, _, c) in members.values()])
    try:
        for i in members:
            start(i)
        leader = wait_until(client.leader_id, timeout=10, what="initial leader election")
        print(f"leader elected: node {leader}")

        written = {}
        for n in range(200):
            written[f"user:{n}"] = f"v{n}"
            client.put(f"user:{n}", f"v{n}")
        client.delete("user:0")
        del written["user:0"]
        assert client.get("user:0") is None, "deleted key is still visible"

        kill(leader)
        print(f"killed leader node {leader} with SIGKILL")
        new_leader = wait_until(lambda: client.leader_id(exclude=leader), timeout=10, what="re-election")
        assert new_leader != leader
        print(f"new leader: node {new_leader}")
        for n in range(200, 400):
            written[f"user:{n}"] = f"v{n}"
            client.put(f"user:{n}", f"v{n}")

        start(leader)
        wait_until(lambda: client.caught_up(leader), timeout=15, what="restarted node to catch up")
        print(f"node {leader} restarted and caught up")

        other = next(i for i in members if i not in (leader, new_leader))
        kill(other)
        print(f"killed node {other}; majority is {leader}+{new_leader}")
        missing = [k for k, v in written.items() if client.get(k) != v]
        assert not missing, f"lost acknowledged writes: {missing[:5]}"
        print(f"all {len(written)} acknowledged writes survived two node failures")
        return 0
    finally:
        for p in procs.values():
            if p.poll() is None:
                p.kill()
                p.wait()
        subprocess.run(["rm", "-rf", data], check=False)


if __name__ == "__main__":
    sys.exit(main())
