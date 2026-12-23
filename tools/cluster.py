#!/usr/bin/env python3
"""Local launcher and process helpers shared by integration tests and benchmarks."""
# 第一次读可以从文件末尾的 __main__ 开始，沿着这条路径看：
# python3 tools/cluster.py start → Cluster.start() → 每个节点调用一次 start_node() → ready()
# Python 负责启动和观察进程。选举、日志复制和读写都在各自的 kvNode 进程中完成。
import argparse
import concurrent.futures
import contextlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import time

# 从脚本所在的 tools/ 往上找项目根目录，默认路径不依赖运行命令时的工作目录。
ROOT = Path(__file__).resolve().parents[1]
DEFAULT_BIN = ROOT / "build/delivery/Raft"


def wait_until(check, timeout=12):
    # check 是可重复调用的函数。例如 ready() 传入 election，选举完成时返回 Leader 的状态。
    # 用单调时钟计算等待时间，避免系统时间被校准时影响超时判断。
    end = time.monotonic() + timeout
    while True:
        result = check()
        if result:
            return result
        if time.monotonic() >= end:
            raise TimeoutError(f"timed out waiting for {check.__name__}")
        time.sleep(.035)


def identity(pid):
    # Linux 会复用 PID，所以还要核对进程启动时间。进程名可能含空格，先跳过最后一个右括号。
    # 剩下的第 0 项是状态（Z 表示僵尸进程），第 19 项是原始 stat 的第 22 字段 starttime。
    try:
        stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        if stat[0] != "Z":
            return stat[19]
    except (FileNotFoundError, ProcessLookupError):
        pass
    return None


def temporary_config(path):
    # 测试用三个节点，每个节点需要 Raft 和 KV 两个端口。绑定端口 0 让内核选空闲端口。
    # ExitStack 在选完六个端口后统一关闭 socket，避免挑选期间重复分配同一端口。
    with contextlib.ExitStack() as stack:
        ports = []
        for _ in range(6):
            sock = stack.enter_context(socket.socket())
            sock.bind(("127.0.0.1", 0))
            ports.append(sock.getsockname()[1])
        path.write_text("".join(f"{i} 127.0.0.1 {ports[i]} {ports[i+3]}\n" for i in range(3)))


class Session:
    """One long-lived kvctl process and Clerk per sequential client."""
    def __init__(self, binary, config, timeout=8000):
        # 这里启动的是客户端 kvctl。复用同一进程才能保留 Clerk 的 UUID、请求序号和待重试的写。
        # timeout 是一次逻辑请求的毫秒预算，传给 Raft/apps/kvctl.cpp 的 session 模式。
        self.proc = subprocess.Popen([binary, config, "session", str(timeout)],
                                     text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    def call(self, *args):
        # 通过两根管道与 kvctl 通信：写一行命令并刷新，等它完成 RPC 后读一行 JSON。
        # 参数分别加引号，kvctl 用 std::quoted 读取，含空格的值也能保持为一个参数。
        self.proc.stdin.write(" ".join(json.dumps(a, ensure_ascii=False) for a in args) + "\n")
        self.proc.stdin.flush()
        line = self.proc.stdout.readline()
        if not line:
            raise RuntimeError(f"kvctl exited unexpectedly: {self.proc.poll()}")
        reply = json.loads(line)
        reply["value"] = bytes.fromhex(reply.pop("hex")).decode()
        return reply

    def __enter__(self):
        return self

    def __exit__(self, *_):
        # 关闭输入使 kvctl 读到 EOF，正常结束会话。若迟迟不退出，再强制回收子进程。
        try:
            self.proc.stdin.close()
            if self.proc.wait(timeout=10):
                raise RuntimeError(f"kvctl exit {self.proc.returncode}")
        finally:
            if self.proc.poll() is None:
                self.proc.kill()
                self.proc.wait()
            self.proc.stdout.close()


class Cluster:
    def __init__(self, binaries, root, config, interval=128, detach=False):
        # 构造时只整理配置。root 是所有节点共用的数据根目录，interval 按已应用的日志条数计。
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.config = Path(config).resolve()
        self.interval = interval
        self.bin = Path(binaries).resolve()
        self.ctl = self.bin / "kvctl"
        self.detach = detach
        self.children = {}  # 节点 ID → 本次 Python 进程创建的 Popen 对象
        self.nodes = {}     # 节点 ID → (IP, Raft 端口, KV 端口)，包括尚未启动的节点
        for line in self.config.read_text().splitlines():
            parts = line.partition("#")[0].split()
            if parts:
                node, host, raft, kv = parts
                self.nodes[int(node)] = (host, int(raft), int(kv))

    def session(self, timeout=8000):
        return Session(self.ctl, self.config, timeout)

    def pid(self, node):
        # start 和 stop 往往是两次独立的脚本调用。后一次没有 Popen 对象，需要从磁盘找回 PID。
        filename = self.root / f"{node}.pid"
        if not filename.exists():
            return None
        pid, start = filename.read_text().split()
        pid = int(pid)
        if pid <= 1 or identity(pid) != start:
            return None
        try:
            # /proc 中的命令行用空字节分隔。再核对程序名、节点 ID 和数据根目录，减少误停风险。
            cmd = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
        except (FileNotFoundError, ProcessLookupError):
            return None
        if len(cmd) < 5 or Path(os.fsdecode(cmd[0])).name != "kvNode" or \
                cmd[2:4] != [str(node).encode(), os.fsencode(self.root)]:
            return None
        return pid

    def start_node(self, node):
        # 只启动一个节点。node 是配置文件中的逻辑 ID，child.pid 才是操作系统分配的进程号。
        if self.pid(node):
            raise RuntimeError(f"node {node} already running")
        # 子进程继承日志文件描述符，离开 with 后仍可把标准输出和错误追加到 <ID>.log。
        with (self.root / f"{node}.log").open("ab") as log:
            # 列表直接对应 Raft/apps/kvNode.cpp 的 main(argc, argv)，无需经过 shell。
            # 例如节点 0 等价于执行：build/delivery/Raft/kvNode config/local.conf 0 .raftkv 128
            # Popen 创建进程后就返回。命令行模式下让节点另建会话，启动脚本随后可以退出。
            child = subprocess.Popen([self.bin / "kvNode", self.config, str(node),
                                      self.root, str(self.interval)], stdout=log,
                                     stderr=log, stdin=subprocess.DEVNULL,
                                     start_new_session=self.detach)
        # 当前脚本用 child.wait() 回收子进程，下一次运行脚本则用 .pid 文件重新核对身份。
        self.children[node] = child
        (self.root / f"{node}.pid").write_text(f"{child.pid} {identity(child.pid)}\n")

    def stop_node(self, node, crash=False):
        pid = self.pid(node)
        child = self.children.pop(node, None)
        if pid:
            # 正常停止时 SIGTERM 会触发 kvNode.cpp 的 stop()。故障测试用 SIGKILL 跳过清理流程。
            os.kill(pid, signal.SIGKILL if crash else signal.SIGTERM)
        if child:
            try:
                rc = child.wait(timeout=9)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
                raise
            if rc != (-signal.SIGKILL if crash else 0):
                raise RuntimeError(f"node {node} exited with {rc}; see {self.root}/{node}.log")
        elif pid:
            # 其他脚本启动的进程无法用本进程的 Popen.wait() 回收，轮询到它退出即可。
            wait_until(lambda: not self.pid(node), 9)
        # 只移除进程记录。node-<ID>/ 下的 state 和快照留给下一次启动恢复。
        (self.root / f"{node}.pid").unlink(missing_ok=True)

    def stop(self, crash=False, nodes=None):
        # 并行停止选定节点。job.result() 会把工作线程中的异常传回调用者。
        ids = list(self.nodes if nodes is None else nodes)
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            jobs = [pool.submit(self.stop_node, i, crash) for i in ids]
            for job in jobs:
                job.result()

    def status(self):
        # 先检查本次启动的子进程是否意外退出，失败时附上节点日志末尾，方便定位原因。
        for node, process in self.children.items():
            if process.poll() is not None:
                log = (self.root / f"{node}.log").read_text(errors="replace")
                raise RuntimeError(f"node {node} exited {process.returncode}: {log[-500:]}")
        # kvctl status 向各节点的 KV 端口查询状态，每个成功响应的节点输出一行 JSON。
        raw = subprocess.check_output([self.ctl, self.config, "status"], text=True,
                                      timeout=3 + len(self.nodes))
        return {s["id"]: s for s in map(json.loads, raw.splitlines())}

    def ready(self, ids=None, after=0):
        # 进程已启动不代表选举已完成。故障测试还能指定存活节点，并要求任期高于换主前的 after。
        expected = set(self.nodes if ids is None else ids)

        def election():
            # 一轮采样要同时满足：预期节点全部响应、只有一个 Leader、大家认同同一任期和 Leader。
            # 这里只判断选主情况，落后副本是否已经应用完所有日志需要另查 applied。
            states = self.status()
            if set(states) != expected:
                return None
            leaders = [s for s in states.values() if s["is_leader"]]
            if len(leaders) != 1 or leaders[0]["term"] <= after:
                return None
            leader = leaders[0]
            if all(s["leader"] == leader["id"] and s["term"] == leader["term"]
                   for s in states.values()):
                return leader
        return wait_until(election)

    def start(self):
        # 第一步，临时绑定所有端口，尽早发现地址冲突。退出 with 时释放端口，交给 kvNode 监听。
        with contextlib.ExitStack() as stack:
            for host, raft, kv in self.nodes.values():
                for port in (raft, kv):
                    sock = stack.enter_context(socket.socket())
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    sock.bind((host, port))
        # 第二步，先把所有节点都启动，再统一等待选举。三节点集群只启动第一个节点时还凑不够多数票。
        started = []
        try:
            for node in self.nodes:
                self.start_node(node)
                started.append(node)
            return self.ready()
        except BaseException:
            # 部分启动失败或等待超时时，只回收这次已经启动的节点。
            self.stop(nodes=started)
            raise


@contextlib.contextmanager
def isolated(binaries, interval=128):
    # 测试和压测通过 with isolated(...) as c 临时建集群。yield 把控制权交给测试代码，
    # 离开 with 时先在 finally 停掉节点，再由 TemporaryDirectory 删除临时数据。
    with tempfile.TemporaryDirectory(prefix="raftkv-", dir=os.getenv("RAFTKV_TMPDIR")) as tmp:
        config = Path(tmp) / "cluster.conf"
        temporary_config(config)
        cluster = Cluster(binaries, tmp, config, interval)
        try:
            cluster.start()
            yield cluster
        finally:
            cluster.stop(nodes=list(cluster.children))


if __name__ == "__main__":
    # 命令行入口。其他脚本 import cluster 时不会执行下面的命令解析和启停操作。
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["start", "stop", "restart", "status"])
    parser.add_argument("--config", default=ROOT / "config/local.conf", type=Path)
    parser.add_argument("--data", default=ROOT / ".raftkv", type=Path)
    parser.add_argument("--bin", default=DEFAULT_BIN, type=Path)
    parser.add_argument("--snapshot", type=int, default=128)
    args = parser.parse_args()
    cluster = Cluster(args.bin, args.data, args.config, args.snapshot, detach=True)
    # restart 会依次进入两个 if，先停旧进程，再用同一个数据目录启动新进程。
    if args.action in ("stop", "restart"):
        cluster.stop()
        print("stopped; data retained in", cluster.root)
    if args.action in ("start", "restart"):
        print("ready", cluster.start())
    if args.action == "status":
        states = cluster.status()
        for node in cluster.nodes:
            print(node, cluster.pid(node), states.get(node, "offline"))
