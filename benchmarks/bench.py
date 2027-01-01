"""Throughput benchmark for Redish.

Start a server, then run::

    python benchmarks/bench.py --port 6380

It measures two workloads:

* sequential  -- one client, one command per round trip (latency bound),
* pipelined   -- 250 commands sent per batch before reading replies
                 (throughput bound), which is how real Redis clients
                 maximise speed.
"""

from __future__ import annotations

import argparse
import socket
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from redish.client import RedishClient  # noqa: E402
from redish.protocol import RespParser, encode  # noqa: E402


def bench_sequential(host: str, port: int, operations: int) -> tuple[float, float]:
    client = RedishClient(host, port, timeout=30).connect()
    try:
        client.execute("SET", "bench:seq", "x")
        start = time.perf_counter()
        for _ in range(operations):
            client.execute("GET", "bench:seq")
        elapsed = time.perf_counter() - start
    finally:
        client.close()
    return operations / elapsed, elapsed


def bench_pipelined(
    host: str, port: int, payload: bytes, batch: int, batches: int
) -> tuple[float, float]:
    parser = RespParser()
    sock = socket.create_connection((host, port), timeout=30)
    total = batch * batches
    start = time.perf_counter()
    try:
        for _ in range(batches):
            sock.sendall(payload * batch)
            received = 0
            while received < batch:
                chunk = sock.recv(1 << 16)
                if not chunk:
                    raise ConnectionError("server closed the connection mid-benchmark")
                received += len(parser.feed(chunk))
    finally:
        sock.close()
    elapsed = time.perf_counter() - start
    return total / elapsed, elapsed


def main() -> int:
    parser = argparse.ArgumentParser(description="Throughput benchmark for Redish.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6380)
    parser.add_argument("--operations", type=int, default=3000)
    parser.add_argument("--batch", type=int, default=250)
    parser.add_argument("--batches", type=int, default=20)
    args = parser.parse_args()

    try:
        RedishClient(args.host, args.port, timeout=5).connect().close()
    except OSError as exc:
        print(f"could not connect to {args.host}:{args.port}: {exc}", file=sys.stderr)
        return 1

    results: list[tuple[str, float, float]] = []

    ops, elapsed = bench_sequential(args.host, args.port, args.operations)
    results.append(("GET (sequential)", ops, elapsed))

    set_payload = encode([b"SET", b"bench:key", b"x" * 64])
    ops, elapsed = bench_pipelined(
        args.host, args.port, set_payload, args.batch, args.batches
    )
    results.append(("SET 64B (pipelined)", ops, elapsed))

    get_payload = encode([b"GET", b"bench:key"])
    ops, elapsed = bench_pipelined(
        args.host, args.port, get_payload, args.batch, args.batches
    )
    results.append(("GET 64B (pipelined)", ops, elapsed))

    incr_payload = encode([b"INCR", b"bench:counter"])
    ops, elapsed = bench_pipelined(
        args.host, args.port, incr_payload, args.batch, args.batches
    )
    results.append(("INCR (pipelined)", ops, elapsed))

    print(f"{'benchmark':<24}{'ops/sec':>14}{'time (s)':>10}")
    print("-" * 48)
    for name, ops, elapsed in results:
        print(f"{name:<24}{ops:>14,.0f}{elapsed:>10.3f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
