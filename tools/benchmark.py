#!/usr/bin/env python3
"""Closed-loop, end-to-end benchmark via persistent C++ Clerks on localhost."""
import argparse
import concurrent.futures
import contextlib
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import random
import subprocess
import sys
import tempfile
import threading
import time

from cluster import DEFAULT_BIN, ROOT, isolated, wait_until
from fault_test import run as fault_round, success


def command(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def source_hash():
    # Works with a dirty tree. Include untracked C++ files but no runtime results.
    sha = hashlib.sha256()
    files = [ROOT / "CMakeLists.txt"]
    for directory in ("RPC", "Raft", "Storage"):
        files += [p for p in (ROOT / directory).rglob("*") if
                  p.name == "CMakeLists.txt" or p.suffix in (".cc", ".cpp", ".h", ".proto")]
    for p in sorted(files):
        sha.update(str(p.relative_to(ROOT)).encode() + b"\0" + p.read_bytes())
    return sha.hexdigest()


def environment(args):
    cache = (args.bin.resolve().parent / "CMakeCache.txt").read_text().splitlines()
    kind = next(line.split("=", 1)[1] for line in cache if line.startswith("CMAKE_BUILD_TYPE:"))
    fs = command("findmnt", "-n", "-o", "FSTYPE", "--target", os.getenv("RAFTKV_TMPDIR", tempfile.gettempdir()))
    return dict(os=platform.platform(), cpu_count=len(os.sched_getaffinity(0)),
                mem_kib=int(Path("/proc/meminfo").read_text().split()[1]), filesystem=fs,
                compiler=command("c++", "-dumpfullversion"), build=kind or "default",
                git_head=command("git", "rev-parse", "HEAD"),
                netlib=command("git", "-C", "NetLib", "rev-parse", "HEAD"),
                source_sha256=source_hash(), dirty=bool(command("git", "status", "--porcelain")),
                binary_sha256={p: hashlib.sha256((args.bin / p).read_bytes()).hexdigest()
                               for p in ("kvNode", "kvctl")})


def counters(cluster, interval):
    # 让最后一个 commit 传播到所有节点，避免把预热期间的落后写计入正式阶段。
    def drained():
        states = list(cluster.status().values())
        if len(states) != 3 or len({s["term"] for s in states}) != 1:
            return None
        index = max(s["last"] for s in states)
        if all(s["applied"] == index and s["snapshot"] == index // interval * interval
               for s in states):
            return {field: sum(s[field] for s in states) for field in ("written_bytes", "fsyncs")}
    return wait_until(drained)


def percentile(samples, p):
    if not samples:
        return None
    return sorted(samples)[math.ceil(p * len(samples)) - 1]


def phase(clients, args, reads, seconds, seed):
    # Barrier action sets a common monotonic start. Drain all in-flight calls at the end.
    start = []
    barrier = threading.Barrier(len(clients), action=lambda: start.append(time.monotonic()), timeout=10)

    def worker(i):
        rng = random.Random(seed + i)
        value = chr(65 + i % 26) * args.value_bytes
        samples = []
        barrier.wait()
        while time.monotonic() < start[0] + seconds:
            key = f"k{rng.randrange(args.keys):07d}"
            read = rng.random() < reads
            reply = clients[i].call("get", key) if read else clients[i].call("put", key, value)
            timeout = reply["code"] == "TIMEOUT"
            if not timeout:
                returned = success(reply)
                if read and len(returned) != args.value_bytes:
                    raise RuntimeError("wrong value size")
            elif not read:
                success(clients[i].call("retry"))
            samples.append((read, reply["us"], timeout, reply["attempts"]))
        return samples, time.monotonic()

    with concurrent.futures.ThreadPoolExecutor(len(clients)) as pool:
        batches = list(pool.map(worker, range(len(clients))))
    elapsed = max(end for _, end in batches) - start[0]
    return [s for batch, _ in batches for s in batch], elapsed


def profile(args, name, reads):
    with isolated(args.bin, args.snapshot) as cluster, contextlib.ExitStack() as stack:
        clients = [stack.enter_context(cluster.session()) for _ in range(args.clients)]
        for i in range(args.keys):
            success(clients[0].call("put", f"k{i:07d}", "a" * args.value_bytes))
        phase(clients, args, reads, args.warmup, args.seed + 10000)
        before = counters(cluster, args.snapshot)
        samples, seconds = phase(clients, args, reads, args.seconds, args.seed)
        after = counters(cluster, args.snapshot)

    ok = [(r, us) for r, us, timeout, _ in samples if not timeout]
    times = [us for _, us in ok]
    writes = sum(not read for read, _ in ok)
    written = after["written_bytes"] - before["written_bytes"]
    fsyncs = after["fsyncs"] - before["fsyncs"]
    return dict(profile=name, seconds=round(seconds, 4), requests=len(samples),
                writes=writes, reads=len(ok) - writes,
                qps=round(len(ok) / seconds, 2), read_qps=round((len(ok)-writes)/seconds, 2),
                write_qps=round(writes / seconds, 2),
                p50_us=percentile(times, .50), p99_us=percentile(times, .99),
                timeouts=len(samples) - len(ok), timeout_rate=1 - len(ok) / len(samples),
                retries=sum(attempts - 1 for _, _, _, attempts in samples),
                written_bytes=written, bytes_per_write=round(written/writes, 2) if writes else None,
                fsyncs=fsyncs, fsync_per_sec=round(fsyncs/seconds, 2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, default=DEFAULT_BIN)
    parser.add_argument("--out", type=Path, default=Path("artifacts"))
    parser.add_argument("--clients", type=int, default=4)
    parser.add_argument("--keys", type=int, default=64)
    parser.add_argument("--value-bytes", type=int, default=128)
    parser.add_argument("--snapshot", type=int, default=128)
    parser.add_argument("--warmup", type=float, default=2)
    parser.add_argument("--seconds", type=float, default=10)
    parser.add_argument("--seed", type=int, default=721)
    parser.add_argument("--fault-rounds", type=int, default=5)
    args = parser.parse_args()
    if min(args.clients, args.keys, args.value_bytes, args.snapshot, args.seconds) <= 0 or \
            args.warmup < 0 or args.fault_rounds < 0:
        parser.error("invalid benchmark limits")
    args.out.mkdir(parents=True, exist_ok=True)
    report = dict(environment=environment(args), command=sys.argv,
                  parameters={k: v for k, v in vars(args).items() if k not in ("out", "bin")},
                  profiles=[], faults=[])
    path = args.out / "baseline.json"

    def save():
        path.write_text(json.dumps(report, indent=2) + "\n")

    for name, reads in (("put", 0), ("get", 1), ("mixed", .5)):
        result = profile(args, name, reads)
        print(result, flush=True)
        report["profiles"].append(result)
        save()
    for n in range(args.fault_rounds):
        seed = args.seed + n
        try:
            fault = fault_round(args.bin, seed, args.out)
        except Exception:
            report["faults"].append(dict(seed=seed, passed=False))
            save()
            raise
        report["faults"].append({k: v for k, v in fault.items()
                                 if k not in ("history", "kill_ns", "down_ns")})
        save()
    print(path)


if __name__ == "__main__":
    main()
