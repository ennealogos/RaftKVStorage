#!/usr/bin/env python3
"""Exact per-key linearizability check for small Get/Put/Append histories."""
import argparse
import bisect
import functools
import json
from collections import defaultdict
from pathlib import Path


def check_key(events, limit=200000):
    # 按返回时间排序，每次调用开始前已经结束的操作构成一个前缀。
    # 超时写可能在超时后才提交，允许它无限期挂起或完全不执行。
    events = sorted(events, key=lambda e: e["end"] if e["code"] != "TIMEOUT" else float("inf"))
    ends = [e["end"] if e["code"] != "TIMEOUT" else float("inf") for e in events]
    required = (1 << sum(e["code"] != "TIMEOUT" for e in events)) - 1
    before = [(1 << bisect.bisect_left(ends, e["start"])) - 1 for e in events]
    if len(events) > 400:
        raise RuntimeError("history too long; use smaller independent keys or rounds")
    visits = 0

    @functools.lru_cache(None)
    def search(done, value):
        nonlocal visits
        visits += 1
        if visits > limit:
            raise RuntimeError("inconclusive: history search budget exhausted")
        if done & required == required:
            return True
        for i, event in enumerate(events):
            if done & (1 << i) or before[i] & ~done:
                continue
            op = event["op"]
            if op == "get":
                actual = None if event["code"] == "NOT_FOUND" else event["value"]
                if value != actual:
                    continue
                updated = value
            elif op == "put":
                updated = event["arg"]
            else:
                updated = (value or "") + event["arg"]
            if search(done | (1 << i), updated):
                return True
        return False
    return search(0, None)


def check(history):
    # 逻辑请求跨网络重试只算一次。超时读没有返回值，可以略去。
    by_key = defaultdict(list)
    requests = set()
    for e in history:
        identity = e["client"], e["seq"]
        if identity in requests:
            raise ValueError(f"duplicate logical request {identity}")
        requests.add(identity)
        if e["start"] > e["end"] or e["op"] not in ("get", "put", "append"):
            raise ValueError("invalid history entry")
        if e["code"] == "TIMEOUT" and e["op"] == "get":
            continue
        if e["code"] not in ("OK", "TIMEOUT") and not (
                e["op"] == "get" and e["code"] == "NOT_FOUND"):
            raise ValueError(f"unexpected response {e}")
        by_key[e["key"]].append(e)
    if not by_key:
        raise ValueError("empty history")
    for key, events in by_key.items():
        if not check_key(events):
            raise ValueError(f"no linearization for key {key!r}")


def self_test():
    def event(i, op, a, b, data, code="OK"):
        return dict(client=i, seq=1, op=op, key="k", start=a, end=b,
                    value=data, arg=data, code=code)

    a = event(0, "append", 0, 3, "a")
    b = event(1, "append", 1, 2, "b")
    read = event(2, "get", 4, 5, "ba")
    check([a, b, read])  # 重叠写允许两种顺序
    timeout = event(3, "append", 0, 1, "a", "TIMEOUT")
    check([timeout, b, read])  # 超时后才生效
    check([timeout, b, dict(read, value="b")])  # 未生效
    check([event(4, "put", 0, 1, "b"), dict(a, start=2), read])
    for bad in ([a, b, dict(read, value="a")], [a, b, dict(read, value="baa")],
                [dict(a, end=1), dict(b, start=2, end=3), read],
                [a, dict(read, code="NOT_FOUND")]):
        try:
            check(bad)
        except ValueError:
            continue
        raise AssertionError("accepted an impossible history")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path, nargs="?")
    args = parser.parse_args()
    if args.path:
        check(json.loads(args.path.read_text())["history"])
    else:
        self_test()
    print("history check passed")
