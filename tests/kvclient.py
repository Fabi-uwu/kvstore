"""Minimal client for the kvnode text protocol (stdlib only).

Follows REDIRECT replies to the leader and retries transient errors, which is
what a real client of a Raft cluster has to do.
"""
import socket
import time
from typing import Callable, Optional, TypeVar

T = TypeVar("T")


def free_ports(n: int) -> list[int]:
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


def wait_until(fn: Callable[[], T], timeout: float, what: str) -> T:
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {what}")


class ClusterClient:
    def __init__(self, nodes: list[tuple[str, int]], timeout: float = 15.0):
        self.nodes = nodes
        self.timeout = timeout
        self.conns: dict[tuple[str, int], tuple[socket.socket, object]] = {}

    def _send(self, addr: tuple[str, int], line: str) -> Optional[str]:
        try:
            if addr not in self.conns:
                s = socket.create_connection(addr, timeout=5)
                self.conns[addr] = (s, s.makefile("r"))
            s, f = self.conns[addr]
            s.sendall((line + "\n").encode())
            reply = f.readline()
            if not reply:
                raise OSError("connection closed")
            return reply.rstrip("\n")
        except OSError:
            conn = self.conns.pop(addr, None)
            if conn:
                conn[0].close()
            return None

    def request(self, line: str) -> str:
        """Sends a command to the leader, following redirects and retrying."""
        deadline = time.time() + self.timeout
        i = 0
        addr = self.nodes[0]
        while time.time() < deadline:
            reply = self._send(addr, line)
            if reply is None or reply.startswith("ERR no leader") or reply.startswith("ERR leadership"):
                i += 1
                addr = self.nodes[i % len(self.nodes)]
                time.sleep(0.05)
                continue
            if reply.startswith("REDIRECT "):
                host, port = reply.split()[1].rsplit(":", 1)
                addr = (host, int(port))
                continue
            if reply.startswith("ERR"):
                raise RuntimeError(f"{line!r} -> {reply}")
            return reply
        raise TimeoutError(f"no answer for {line!r}")

    def put(self, key: str, value: str) -> None:
        assert self.request(f"PUT {key} {value}") == "OK"

    def delete(self, key: str) -> None:
        assert self.request(f"DEL {key}") == "OK"

    def get(self, key: str) -> Optional[str]:
        reply = self.request(f"GET {key}")
        return None if reply == "NOT_FOUND" else reply[len("VALUE "):]

    def status(self, node_index: int) -> Optional[dict]:
        reply = self._send(self.nodes[node_index], "STATUS")
        if not reply or not reply.startswith("STATUS "):
            return None
        return dict(kv.split("=") for kv in reply.split()[1:])

    def leader_id(self, exclude: int = 0) -> int:
        for i in range(len(self.nodes)):
            st = self.status(i)
            if st and st["role"] == "leader" and int(st["id"]) != exclude:
                return int(st["id"])
        return 0

    def caught_up(self, node_id: int) -> bool:
        statuses = [self.status(i) for i in range(len(self.nodes))]
        leader = next((s for s in statuses if s and s["role"] == "leader"), None)
        node = statuses[node_id - 1]
        return bool(leader and node and int(node["applied"]) >= int(leader["commit"]))
