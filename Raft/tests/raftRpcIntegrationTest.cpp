#include "RaftNode.h"
#include "Logger.h"

#include <arpa/inet.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <new>
#include <stdexcept>
#include <thread>

namespace {
using namespace std::chrono_literals;
using Cluster = std::array<RaftPeerEndpoint, 3>;
constexpr const char* commands[] = {"before-failover", "after-failover"};

// Linux 测试用的控制和观察通道。父进程只向 Leader 下发一次提案。
// 每个子进程只访问自己的 Probe，投票和日志复制全部经过真实 TCP。
static_assert(std::atomic<int>::is_always_lock_free);
struct Probe {
    std::atomic<int> leader{-1};       // 本机知道的 Leader
    std::atomic<int> leaderTerm{0};    // 仅本机是 Leader 时非零
    std::atomic<int> request{0};       // 父进程写入命令编号 1 或 2
    std::atomic<int> acceptedTerm{0};
    std::atomic<int> appliedTerm[2]{};
};
using Observations = std::array<Probe, 3>;

[[noreturn]] void runChild(const Cluster& cluster, int id, const std::string& dir,
                           Probe& probe) {
    setLogLevel(ERROR);
    std::signal(SIGPIPE, SIG_IGN);
    std::vector<RaftPeerEndpoint> peers;
    for (const auto& peer : cluster) {
        if (peer.id != id) peers.push_back(peer);
    }

    EventLoop loop;
    RaftNode node(loop, cluster[id], peers, dir + "/raft-" + std::to_string(id),
                  [&](const ApplyMsg& msg) {
        // Raft 持锁调用这里。不要再调用 raft()，也不要在这里等待。
        int i = msg.commandIndex - 1;
        if (!msg.commandValid || i < 0 || i >= 2 || msg.command != commands[i] ||
            probe.appliedTerm[i].exchange(msg.commandTerm) != 0) {
            std::cerr << "unexpected apply on node " << id << std::endl;
            ::_exit(2);
        }
    });

    // 这个定时器只服务于测试。真正的 tick 在 RaftNode::run 中。
    loop.runEvery(20, [&] {
        Raft& raft = node.raft();
        probe.leader = raft.leaderId();
        probe.leaderTerm = raft.isLeader() ? raft.currentTerm() : 0;
        int n = probe.request.exchange(0);
        if (!n) return;
        int index = 0, term = 0;
        if (!raft.start(commands[n - 1], &index, &term, nullptr) || index != n) {
            std::cerr << "proposal rejected or index mismatch on node " << id << std::endl;
            ::_exit(3);
        }
        probe.acceptedTerm = term;
    });
    node.run();
    ::_exit(4);  // 本测试仅通过模拟进程崩溃来停止节点
}

// 让系统分配回环端口。三个端口全部拿到之后再释放临时 socket。
Cluster endpoints() {
    Cluster cluster;
    int sockets[3];
    for (int i = 0; i < 3; ++i) {
        int fd = sockets[i] = ::socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        auto* addr = reinterpret_cast<sockaddr*>(&address);
        socklen_t len = sizeof(address);
        if (fd < 0 || ::bind(fd, addr, len) || ::getsockname(fd, addr, &len))
            throw std::runtime_error("cannot allocate loopback port");
        cluster[i] = {i, "127.0.0.1", ntohs(address.sin_port)};
    }
    for (int fd : sockets) ::close(fd);
    return cluster;
}

struct TestCluster {
    pid_t pids[3]{};
    std::string dir;
    Observations* probes = nullptr;

    void launch() {
        Cluster cluster = endpoints();
        char path[] = "/tmp/raft-rpc-XXXXXX";
        if (!::mkdtemp(path)) throw std::runtime_error("mkdtemp failed");
        dir = path;
        void* mem = ::mmap(nullptr, sizeof(Observations), PROT_READ | PROT_WRITE,
                           MAP_SHARED | MAP_ANONYMOUS, -1, 0);
        if (mem == MAP_FAILED) throw std::runtime_error("mmap failed");
        probes = new (mem) Observations{};

        // 父进程始终是单线程。所有 NetLib / RPC 线程都在 fork 后创建。
        pid_t parent = ::getpid();
        for (int id = 0; id < 3; ++id) {
            pid_t pid = ::fork();
            if (pid < 0) throw std::runtime_error("fork failed");
            if (pid == 0) {
                // CTest 强制终止父进程时也要退出。
                if (::prctl(PR_SET_PDEATHSIG, SIGKILL) || ::getppid() != parent) ::_exit(5);
                try { runChild(cluster, id, dir, (*probes)[id]); }
                catch (...) { ::_exit(6); }
            }
            pids[id] = pid;
        }
    }

    bool crash(int id) {
        pid_t pid = pids[id];
        if (pid <= 0) return false;
        bool sent = ::kill(pid, SIGKILL) == 0;
        int status = 0;
        pid_t result;
        do { result = ::waitpid(pid, &status, 0); } while (result < 0 && errno == EINTR);
        pids[id] = 0;
        return sent && result == pid && WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL;
    }

    ~TestCluster() {
        for (int i = 0; i < 3; ++i) crash(i);
        if (probes) ::munmap(probes, sizeof(Observations));
        std::error_code ec;
        if (!dir.empty()) std::filesystem::remove_all(dir, ec);
    }

    template<class Predicate>
    void waitFor(const char* description, Predicate ready) {
        auto deadline = Raft::Clock::now() + 7s;
        while (Raft::Clock::now() < deadline) {
            for (int i = 0; i < 3; ++i) {
                if (!pids[i]) continue;
                int status = 0;
                if (::waitpid(pids[i], &status, WNOHANG) == pids[i]) {
                    pids[i] = 0;
                    throw std::runtime_error("node " + std::to_string(i) +
                                             " exited, status=" + std::to_string(status));
                }
            }
            if (ready()) return;
            std::this_thread::sleep_for(10ms);
        }
        throw std::runtime_error(std::string("timeout: ") + description);
    }

    // 等所有存活节点认可同一个 Leader，且新任期大于上次任期。
    std::pair<int, int> waitLeader(int previousTerm) {
        int id = -1, term = 0;
        waitFor("leader election", [&] {
            id = -1;
            for (int i = 0; i < 3; ++i) {
                if (!pids[i]) continue;
                int t = (*probes)[i].leaderTerm.load();
                if (!t) continue;
                if (id >= 0) return false;
                id = i;
                term = t;
            }
            if (id < 0 || term <= previousTerm) return false;
            for (int i = 0; i < 3; ++i)
                if (pids[i] && (*probes)[i].leader != id) return false;
            return true;
        });
        std::cout << "leader=" << id << " term=" << term << std::endl;
        return {id, term};
    }

    void proposeAndCheck(int leader, int term, int n) {
        (*probes)[leader].request = n;
        waitFor(commands[n - 1], [&] {
            if ((*probes)[leader].acceptedTerm != term) return false;
            for (int i = 0; i < 3; ++i)
                if (pids[i] && (*probes)[i].appliedTerm[n - 1] != term) return false;
            return true;
        });
        std::cout << "applied by all live nodes: index=" << n << " term=" << term
                  << " command=" << commands[n - 1] << std::endl;
    }
};
} // namespace

int main() try {
    TestCluster cluster;
    cluster.launch();
    auto [first, term1] = cluster.waitLeader(0);
    cluster.proposeAndCheck(first, term1, 1);

    if ((*cluster.probes)[first].leaderTerm != term1 || !cluster.crash(first))
        throw std::runtime_error("could not stop the elected leader");
    std::cout << "stopped leader=" << first << std::endl;
    auto [second, term2] = cluster.waitLeader(term1);
    cluster.proposeAndCheck(second, term2, 2);
    return 0;
} catch (const std::exception& error) {
    std::cerr << error.what() << std::endl;
    return 1;
}
