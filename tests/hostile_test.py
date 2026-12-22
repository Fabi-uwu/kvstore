#!/usr/bin/env python3
"""Attacks a live 3-node cluster from the network and checks it survives:

- forged Raft messages: non-contiguous entries, an absurd term, a spoofed sender
- a frame header announcing 20 MiB followed by silence
- more connections than the node accepts

After each attack the cluster must still elect a leader and serve writes.

Usage: hostile_test.py path/to/kvnode
"""
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time

from kvclient import ClusterClient, free_ports, wait_until

REQUEST_VOTE, APPEND_ENTRIES = 1, 3


def encode(msg_type: int, frm: int, to: int, term: int, prev_index: int = 0, prev_term: int = 0,
           commit: int = 0, entries: list[tuple[int, int, bytes]] = ()) -> bytes:
    """Same layout as encodeMessage in src/raft/message.cpp."""
    body = struct.pack("<BQQQQQBQQQQQ", msg_type, frm, to, term, 0, 0, 0, prev_index, prev_term, commit, 0, 0)
    body += struct.pack("<I", len(entries))
    for e_term, e_index, data in entries:
        body += struct.pack("<QQI", e_term, e_index, len(data)) + data
    return struct.pack("<I", len(body)) + body


def send_raw(port: int, payload: bytes) -> None:
    with socket.create_connection(("127.0.0.1", port), timeout=2) as s:
        s.sendall(payload)
        time.sleep(0.2)


def main() -> int:
    binary = sys.argv[1]
    ports = free_ports(6)
    members = {i: ("127.0.0.1", ports[2 * (i - 1)], ports[2 * (i - 1) + 1]) for i in (1, 2, 3)}
    spec = ",".join(f"{i}={h}:{r}:{c}" for i, (h, r, c) in members.items())
    data = tempfile.mkdtemp(prefix="kvhostile-")
    procs = {i: subprocess.Popen([binary, "--id", str(i), "--cluster", spec, "--data", f"{data}/n{i}"],
                                 stderr=subprocess.DEVNULL) for i in members}
    client = ClusterClient([(h, c) for (h, _, c) in members.values()])
    held: list[socket.socket] = []
    try:
        leader = wait_until(client.leader_id, 10, "leader election")
        client.put("before", "1")
        victim = next(i for i in members if i != leader)
        raft_port = members[victim][1]
        term = int(client.status(victim - 1)["term"])

        send_raw(raft_port, encode(APPEND_ENTRIES, leader, victim, term, entries=[(term, 1_000_000, b"x")]))
        send_raw(raft_port, encode(APPEND_ENTRIES, leader, victim, term, commit=500,
                                   entries=[(1, 1, b"a")] * 50))
        send_raw(raft_port, encode(REQUEST_VOTE, leader, victim, 2**64 - 1))
        send_raw(raft_port, encode(REQUEST_VOTE, 99, victim, term + 5))  # not a member
        print("sent forged AppendEntries, an absurd term and a spoofed sender")

        for _ in range(20):  # each announces 20 MiB and never sends it
            s = socket.create_connection(("127.0.0.1", raft_port))
            s.sendall(struct.pack("<I", 20 * 1024 * 1024))
            held.append(s)
        for _ in range(300):  # more than the node's connection cap
            try:
                held.append(socket.create_connection(("127.0.0.1", members[victim][2]), timeout=1))
            except OSError:
                break
        print(f"holding {len(held)} idle connections to node {victim}")

        assert all(p.poll() is None for p in procs.values()), "a node crashed"
        st = client.status(victim - 1) or {}
        assert int(st.get("term", 0)) < 2**62, f"forged term was accepted: {st}"
        client.put("after", "2")
        assert client.get("before") == "1" and client.get("after") == "2"
        wait_until(lambda: client.caught_up(victim), 10, "attacked node to stay in sync")
        print("all nodes alive, term untouched, cluster still serving writes")

        procs[leader].send_signal(signal.SIGKILL)
        procs[leader].wait()
        wait_until(lambda: client.leader_id(exclude=leader), 10, "re-election after the attack")
        client.put("final", "3")
        print("cluster still elects a new leader after losing the old one")
        return 0
    finally:
        for s in held:
            s.close()
        for p in procs.values():
            if p.poll() is None:
                p.kill()
                p.wait()
        subprocess.run(["rm", "-rf", data], check=False)


if __name__ == "__main__":
    sys.exit(main())
