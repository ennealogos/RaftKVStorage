#!/usr/bin/env python3
"""Run a real three-node fault scenario. Save seeds and histories for offline replay."""
import argparse
import concurrent.futures
import contextlib
import json
import random
import socket
import struct
import threading
import time
from pathlib import Path

from cluster import DEFAULT_BIN, Session, isolated, wait_until
from history import check


def require(ok, detail):
    if not ok:
        raise AssertionError(detail)


def success(reply):
    require(reply["code"] == "OK", reply)
    return reply["value"]


def frame(stream):
    head = stream.read(4)
    length, = struct.unpack("!I", head)
    require(8 <= length <= 64 * 1024 * 1024, length)
    body = stream.read(length - 4)
    require(len(body) == length - 4, "truncated RPC")
    return head + body


def lose_reply(c, leader):
    # TCP 代理完整收取第一个响应后断开。仅第二次转发响应，比较两次 Op 的字节。
    host, raft_port, kv_port = c.nodes[leader]
    with socket.socket() as proxy:
        proxy.settimeout(8)
        proxy.bind(("127.0.0.1", 0))
        proxy.listen()
        path = c.root / "proxy.conf"
        path.write_text(f"{leader} {host} {raft_port} {proxy.getsockname()[1]}\n")

        def forward():
            args = []
            for i in range(2):
                conn, _ = proxy.accept()
                with conn, socket.create_connection((host, kv_port), 4) as target:
                    conn.settimeout(4)
                    with conn.makefile("rb") as source, target.makefile("rb") as dest:
                        request = frame(source)
                        hsize, = struct.unpack("!I", request[4:8])
                        args.append(request[8 + hsize:])
                        target.sendall(request)
                        reply = frame(dest)
                        if i:
                            conn.sendall(reply)
            require(args[0] and args[0] == args[1], "retry changed Op bytes")

        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            work = pool.submit(forward)
            with Session(c.ctl, path) as client:
                r = client.call("append", "lost", "once")
                success(r)
                require(r["attempts"] >= 2, r)
            work.result()
    with c.session() as client:
        require(success(client.call("get", "lost")) == "once", "duplicated append")


def await_applied(c, index, follower=None):
    def caught_up():
        states = c.status()
        if len(states) == len(c.nodes) and all(s["applied"] >= index for s in states.values()):
            if follower is None or states[follower]["snapshot_bytes"] > 0:
                return states
    return wait_until(caught_up, 15)


def catch_up(c, interval):
    leader = c.ready()
    node = next(i for i in c.nodes if i != leader["id"])
    before = await_applied(c, leader["commit"])[node]
    c.stop_node(node, crash=True)
    with c.session() as client:
        for i in range(interval + 4):
            success(client.call("put", "lag", str(i)))
    target = c.status()[leader["id"]]["commit"]
    start = time.monotonic_ns()
    c.start_node(node)
    state = await_applied(c, target, node)[node]
    return dict(lag_entries=target - before["applied"], snapshot_bytes=state["snapshot_bytes"],
                catchup_ms=round((time.monotonic_ns() - start) / 1e6, 2))


def quorum_timeout(c):
    # 暂停两个副本，让 4 个 KV worker 全部阻塞。恢复后仍需 Raft RPC 完成复制。
    import os
    import signal
    leader = c.ready()["id"]
    followers = [c.pid(i) for i in c.nodes if i != leader]
    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        with contextlib.ExitStack() as stack:
            sessions = [stack.enter_context(c.session(220)) for _ in range(4)]
            for client in sessions:
                success(client.call("get", "lost"))
            try:
                for pid in followers:
                    os.kill(pid, signal.SIGSTOP)
                calls = [pool.submit(client.call, "append", f"pending{i}", "x")
                         for i, client in enumerate(sessions)]
                first = [job.result() for job in calls]
                for i, client in enumerate(sessions):
                    require(first[i]["code"] == "TIMEOUT", first[i])
                    require(client.call("put", "other", "y")["code"] == "PENDING_WRITE", first[i])
            finally:
                for pid in followers:
                    os.kill(pid, signal.SIGCONT)
            c.ready()
            for i, client in enumerate(sessions):
                def retry():
                    result = client.call("retry")
                    require(result["seq"] == first[i]["seq"], result)
                    if result["code"] == "TIMEOUT":
                        return False
                    success(result)
                    return True
                wait_until(retry)
            with c.session() as verify:
                for i in range(4):
                    require(success(verify.call("get", f"pending{i}")) == "x", "bad retry")


def concurrent_history(c, seed, record):
    history = record["history"]
    leader = c.ready()
    gate = threading.Barrier(4, timeout=10)
    trigger = random.Random(seed).randint(5, 20)
    record["kill_after"] = trigger
    lock = threading.Lock()
    keys = ["alpha", "beta"]

    def invoke(client, op, key, arg=""):
        start = time.monotonic_ns()
        reply = client.call(op, key, arg) if op != "get" else client.call(op, key)
        end = time.monotonic_ns()
        with lock:
            history.append(dict(start=start, end=end, op=op, key=key, arg=arg, **reply))
            if len(history) == trigger:
                record["kill_ns"] = time.monotonic_ns()
                c.stop_node(leader["id"], crash=True)
                record["down_ns"] = time.monotonic_ns()
        require(reply["code"] in ("OK", "NOT_FOUND"), reply)
        return reply

    def worker(i):
        rng = random.Random(seed * 10 + i)
        with c.session(12000) as client:
            gate.wait()
            for j in range(16):
                key = rng.choice(keys)
                if rng.random() < .30:
                    invoke(client, "get", key)
                else:
                    invoke(client, "append", key, f"<{i}.{j}>")

    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        list(pool.map(worker, range(4)))
    new = c.ready(set(c.nodes) - {leader["id"]}, leader["term"])
    resumed = min(e["end"] for e in history if e["end"] >= record["down_ns"] and
                  e["node"] == new["id"] and e["code"] == "OK")
    record.update(old_leader=leader["id"], new_leader=new["id"],
                  recovery_ms=round((resumed - record["kill_ns"]) / 1e6, 2))
    c.start_node(leader["id"])
    c.ready()
    with c.session() as client:
        for key in keys:
            invoke(client, "get", key)
    # 全量硬重启，保留原目录。
    old_index = c.ready()["commit"]
    c.stop(crash=True)
    c.start()
    # 在发出任何 Get 前，验证新 Leader 的 NOOP 已经推动日志重放。
    await_applied(c, old_index + 1)
    with c.session() as client:
        for key in keys:
            reply = invoke(client, "get", key)
            tokens = [e["arg"] for e in history if e["op"] == "append" and e["key"] == key]
            require(all(reply["value"].count(token) == 1 for token in tokens), reply)
        require(success(client.call("get", "lost")) == "once", "lost confirmed write")
    check(history)


def run(binaries, seed, out):
    record = dict(seed=seed, history=[], passed=False)
    try:
        with isolated(binaries, interval=12) as c:
            lose_reply(c, c.ready()["id"])
            quorum_timeout(c)
            record.update(catch_up(c, 12))
            concurrent_history(c, seed, record)
        record["passed"] = True
    except BaseException as exc:
        record["error"] = repr(exc)
        raise
    finally:
        out.mkdir(parents=True, exist_ok=True)
        path = out / f"history-{seed}.json"
        path.write_text(json.dumps(record, indent=2) + "\n")
        print(path, {k: v for k, v in record.items() if k != "history"}, flush=True)
    return record


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, default=DEFAULT_BIN)
    parser.add_argument("--out", type=Path, default=Path("artifacts"))
    parser.add_argument("--seed", type=int, default=721)
    parser.add_argument("--rounds", type=int, default=1)
    args = parser.parse_args()
    for n in range(args.rounds):
        run(args.bin, args.seed + n, args.out)
