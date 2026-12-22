#!/usr/bin/env python3
"""Throughput/latency of a local 3-node cluster under concurrent clients.

Usage: cluster_bench.py path/to/kvnode [--clients N] [--seconds S] [--no-fsync]
"""
import argparse
import os
import statistics
import subprocess
import sys
import tempfile
import multiprocessing as mp
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "tests"))
from kvclient import ClusterClient, free_ports, wait_until  # noqa: E402


def worker(idx: int, leader_addr: tuple[str, int], stop_at: float) -> list[float]:
    client = ClusterClient([leader_addr])
    latencies = []
    n = 0
    while time.time() < stop_at:
        t0 = time.perf_counter()
        client.put(f"c{idx}-k{n}", "x" * 100)
        latencies.append((time.perf_counter() - t0) * 1000)
        n += 1
    return latencies


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("kvnode")
    ap.add_argument("--clients", type=int, default=16)
    ap.add_argument("--seconds", type=float, default=10.0)
    ap.add_argument("--no-fsync", action="store_true")
    ap.add_argument("--tick-ms", type=int, default=10)
    args = ap.parse_args()
    if args.clients < 1 or args.seconds <= 0:
        ap.error("--clients must be >= 1 and --seconds > 0")

    ports = free_ports(6)
    members = {i: ("127.0.0.1", ports[2 * (i - 1)], ports[2 * (i - 1) + 1]) for i in (1, 2, 3)}
    spec = ",".join(f"{i}={h}:{r}:{c}" for i, (h, r, c) in members.items())
    data = tempfile.mkdtemp(prefix="kvbench-cluster-")
    extra = ["--tick-ms", str(args.tick_ms)] + (["--no-fsync"] if args.no_fsync else [])
    procs = [
        subprocess.Popen([args.kvnode, "--id", str(i), "--cluster", spec, "--data", f"{data}/n{i}", *extra],
                         stderr=subprocess.DEVNULL)
        for i in members
    ]
    nodes = [(h, c) for (h, _, c) in members.values()]
    try:
        leader = wait_until(ClusterClient(nodes).leader_id, timeout=10, what="leader election")
        leader_addr = nodes[leader - 1]
        stop_at = time.time() + args.seconds
        # Processes, not threads: Python threads would contend on the GIL and
        # the benchmark would measure the client instead of the cluster.
        with mp.Pool(args.clients) as pool:
            start = time.time()
            results = pool.starmap(worker, [(i, leader_addr, stop_at) for i in range(args.clients)])
            elapsed = time.time() - start
        all_lat = sorted(x for lat in results for x in lat)
        p = lambda q: all_lat[min(len(all_lat) - 1, int(q * len(all_lat)))]  # noqa: E731
        print(f"3-node cluster, {args.clients} clients, fsync={'off' if args.no_fsync else 'on'}, 100B values")
        print(f"replicated writes: {len(all_lat)} in {elapsed:.1f}s = {len(all_lat) / elapsed:,.0f} ops/s")
        print(f"latency ms: p50 {p(0.5):.2f}  p99 {p(0.99):.2f}  mean {statistics.mean(all_lat):.2f}")
        return 0
    finally:
        for proc in procs:
            proc.kill()
            proc.wait()
        subprocess.run(["rm", "-rf", data], check=False)


if __name__ == "__main__":
    sys.exit(main())
