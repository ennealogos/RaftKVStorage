#include "FilePersister.h"
#include "MemoryNetwork.h"
#include "MemoryPersister.h"
#include "Raft.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <memory>
#include <string>
#include <system_error>
#include <vector>

#include <unistd.h>

namespace {

int gChecks = 0;
int gFailures = 0;

#define CHECK(cond)                                                     \
    do {                                                                \
        ++gChecks;                                                      \
        if (!(cond)) {                                                  \
            std::cerr << "FAILED: " #cond " at " << __FILE__ << ":"     \
                      << __LINE__ << std::endl;                         \
            ++gFailures;                                                \
        }                                                               \
    } while (0)

struct TempDir {
    explicit TempDir(const std::string& name) {
        static int counter = 0;
        path = std::filesystem::temp_directory_path() /
               ("raft2d-" + std::to_string(::getpid()) + "-" +
                std::to_string(counter++) + "-" + name);

        std::error_code error;
        std::filesystem::remove_all(path, error);
        std::filesystem::create_directories(path, error);
        if (error) {
            std::cerr << "cannot create temp dir: " << path << std::endl;
            std::abort();
        }
    }

    ~TempDir() {
        std::error_code error;
        std::filesystem::remove_all(path, error);
    }

    std::filesystem::path path;
};

std::string readFile(const std::filesystem::path& path) {
    std::ifstream input(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(input),
                       std::istreambuf_iterator<char>());
}

void writeFile(const std::filesystem::path& path, const std::string& data) {
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    output.write(data.data(), static_cast<std::streamsize>(data.size()));
}

class CaptureTransport : public Transport {
public:
    std::vector<RequestVoteReply> voteReplies;
    std::vector<AppendEntriesReply> appendReplies;
    std::vector<InstallSnapshotReply> snapshotReplies;

    void sendRequestVote(int, int, const RequestVoteArgs&) override {}
    void sendRequestVoteReply(int,
                              int,
                              const RequestVoteReply& reply) override {
        voteReplies.push_back(reply);
    }

    void sendAppendEntries(int, int, const AppendEntriesArgs&) override {}
    void sendAppendEntriesReply(int,
                                int,
                                const AppendEntriesReply& reply) override {
        appendReplies.push_back(reply);
    }

    void sendInstallSnapshot(int, int, const InstallSnapshotArgs&) override {}
    void sendInstallSnapshotReply(int,
                                  int,
                                  const InstallSnapshotReply& reply) override {
        snapshotReplies.push_back(reply);
    }
};

RaftConfig makeConfig(std::uint32_t seed) {
    RaftConfig config;
    config.electionTimeoutMinMs = 100;
    config.electionTimeoutMaxMs = 250;
    config.heartbeatMs = 50;
    config.seed = seed;
    return config;
}

bool hasSnapshotMessage(const std::vector<ApplyMsg>& messages,
                        const std::string& data) {
    return std::any_of(
        messages.begin(), messages.end(),
        [&data](const ApplyMsg& msg) {
            return msg.snapshotValid && msg.snapshot == data;
        });
}

bool hasCommand(const std::vector<ApplyMsg>& messages,
                const std::string& command) {
    return std::any_of(
        messages.begin(), messages.end(),
        [&command](const ApplyMsg& msg) {
            return msg.commandValid && msg.command == command;
        });
}

int countCommand(const std::vector<ApplyMsg>& messages,
                 const std::string& command) {
    return static_cast<int>(std::count_if(
        messages.begin(), messages.end(),
        [&command](const ApplyMsg& msg) {
            return msg.commandValid && msg.command == command;
        }));
}

void testFileSnapshotPersistence() {
    TempDir dir("file-snapshot");
    FilePersister persister((dir.path / "raftstate").string());

    const std::string data = std::string("snapshot\0\ndata", 14);
    const SnapshotMeta meta{7, 3};

    CHECK(persister.saveSnapshot(meta, data));
    CHECK(!persister.loadSnapshot(meta, nullptr));

    std::string loadedData;
    CHECK(persister.loadSnapshot(meta, &loadedData));
    CHECK(loadedData == data);

    // 文件名匹配但内容中的任期不同，也必须拒绝。
    const std::string path = persister.snapshotPath(meta);
    const SnapshotMeta wrongTerm{7, 4};
    writeFile(persister.snapshotPath(wrongTerm), readFile(path));
    CHECK(!persister.loadSnapshot(wrongTerm, &loadedData));

    // 损坏快照文件应被拒绝。
    std::string bytes = readFile(path);
    CHECK(bytes.size() > 8);
    if (bytes.size() > 8) {
        bytes[bytes.size() / 2] ^= 0x5a;
        writeFile(path, bytes);
        CHECK(!persister.loadSnapshot(meta, &loadedData));
    }

    // 不存在的快照文件。
    FilePersister missing((dir.path / "other" / "raftstate").string());
    CHECK(!missing.loadSnapshot(meta, &loadedData));
}

// 内存和磁盘使用同一套版本匹配、删除和清理规则。
void checkSnapshotVersions(Persister& persister) {
    const SnapshotMeta old{7, 2};
    const SnapshotMeta keep{7, 3};
    const SnapshotMeta newer{8, 3};
    std::string data;

    CHECK(persister.saveSnapshot(old, "old"));
    CHECK(persister.saveSnapshot(keep, "keep"));
    CHECK(persister.saveSnapshot(newer, "newer"));
    CHECK(!persister.loadSnapshot(keep, nullptr));
    CHECK(!persister.loadSnapshot({7, 4}, &data));

    // 引用不存在或不合法时，即使有其他可读版本也不能清理。
    CHECK(!persister.cleanupSnapshot({9, 4}));
    CHECK(!persister.cleanupSnapshot({0, 1}));
    CHECK(persister.loadSnapshot(old, &data) && data == "old");
    CHECK(persister.loadSnapshot(keep, &data) && data == "keep");
    CHECK(persister.loadSnapshot(newer, &data) && data == "newer");

    CHECK(persister.removeSnapshot(old));
    CHECK(persister.removeSnapshot(old));
    CHECK(!persister.loadSnapshot(old, &data));
    CHECK(persister.loadSnapshot(keep, &data) && data == "keep");
    CHECK(persister.loadSnapshot(newer, &data) && data == "newer");

    CHECK(persister.cleanupSnapshot(keep));
    CHECK(persister.cleanupSnapshot(keep));
    CHECK(!persister.loadSnapshot(newer, &data));
    CHECK(persister.loadSnapshot(keep, &data) && data == "keep");
    CHECK(persister.cleanupSnapshot({0, 0}));
    CHECK(!persister.loadSnapshot(keep, &data));
}

void testSnapshotCleanup() {
    MemoryPersister memory;
    checkSnapshotVersions(memory);
    CHECK(!memory.hasSnapshot());

    TempDir dir("cleanup");
    FilePersister disk((dir.path / "raftstate").string());
    const auto tmp = disk.snapshotPath({12, 4}) + ".tmp";
    const auto backup = disk.snapshotPath({8, 3}) + ".bak";
    const auto unrelated = dir.path / "raftstate100.3";
    const auto otherNode = dir.path / "raftstate2.snapshot.8.3";
    writeFile(tmp, "partial");
    writeFile(backup, "backup");
    writeFile(unrelated, "unrelated");
    writeFile(otherNode, "other");

    checkSnapshotVersions(disk);
    CHECK(!std::filesystem::exists(tmp));
    CHECK(readFile(backup) == "backup");
    CHECK(readFile(unrelated) == "unrelated");
    CHECK(readFile(otherNode) == "other");
}

void checkSnapshotRestart(Persister& persister) {
    const SnapshotMeta old{3, 1};
    const SnapshotMeta next{5, 2};
    RaftState state;
    state.currentTerm = 2;
    state.snapshot = old;
    CHECK(persister.saveSnapshot(old, "three"));
    CHECK(persister.save(state));
    CHECK(persister.saveSnapshot(next, "five"));
    std::string data;

    // 中断点 1：新快照已经写入，状态文件仍引用旧快照。
    {
        Raft restarted(0, {}, nullptr, &persister);
        std::vector<ApplyMsg> applied;
        restarted.setApplyCallback([&](const ApplyMsg& msg) { applied.push_back(msg); });
        CHECK(applied.size() == 1 && hasSnapshotMessage(applied, "three"));
        CHECK(persister.loadSnapshot(old, &data) && data == "three");
        CHECK(!persister.loadSnapshot(next, &data));
    }

    // 中断点 2：状态文件已切换，旧快照还没删除。
    CHECK(persister.saveSnapshot(next, "five"));
    state.snapshot = next;
    CHECK(persister.save(state));
    Raft restarted(0, {}, nullptr, &persister);
    std::vector<ApplyMsg> applied;
    restarted.setApplyCallback([&](const ApplyMsg& msg) { applied.push_back(msg); });
    CHECK(applied.size() == 1 && hasSnapshotMessage(applied, "five"));
    CHECK(persister.loadSnapshot(next, &data) && data == "five");
    CHECK(!persister.loadSnapshot(old, &data));
}

void testInterruptedSnapshotRestart() {
    MemoryPersister memory;
    checkSnapshotRestart(memory);
    TempDir dir("interrupted");
    FilePersister disk((dir.path / "raftstate").string());
    checkSnapshotRestart(disk);
}

void testInstallSnapshotBasic() {
    MemoryPersister persister;
    CaptureTransport transport;
    Raft node(0, {}, &transport, &persister, makeConfig(11));

    std::vector<ApplyMsg> applied;
    node.setApplyCallback([&applied](const ApplyMsg& msg) {
        applied.push_back(msg);
    });

    InstallSnapshotArgs args;
    args.term = 2;
    args.leaderId = 1;
    args.lastIncludeIndex = 3;
    args.lastIncludeTerm = 1;
    args.data = "snap-3";

    node.onInstallSnapshot(1, args);

    CHECK(transport.snapshotReplies.size() == 1);
    if (!transport.snapshotReplies.empty()) {
        CHECK(transport.snapshotReplies[0].success);
        CHECK(transport.snapshotReplies[0].term == 2);
        CHECK(transport.snapshotReplies[0].matchIndex == 3);
    }

    CHECK(persister.hasSnapshot());
    CHECK(persister.snapshotMeta().lastIncludedIndex == 3);
    CHECK(persister.snapshotMeta().lastIncludedTerm == 1);
    CHECK(persister.snapshotData() == "snap-3");
    CHECK(persister.state().snapshot.lastIncludedIndex == 3);
    CHECK(persister.state().logs.empty());

    // 快照必须先于其后的日志 apply。
    CHECK(applied.size() == 1);
    if (applied.size() == 1) {
        CHECK(applied[0].snapshotValid);
        CHECK(applied[0].snapshot == "snap-3");
        CHECK(applied[0].snapshotIndex == 3);
        CHECK(applied[0].snapshotTerm == 1);
    }

    AppendEntriesArgs append;
    append.term = 2;
    append.leaderId = 1;
    append.prevLogIndex = 3;
    append.prevLogTerm = 1;
    append.leaderCommit = 4;
    append.entries.push_back(LogEntry{2, 4, "four"});

    node.onAppendEntries(1, append);

    CHECK(transport.appendReplies.size() == 1);
    if (!transport.appendReplies.empty()) {
        CHECK(transport.appendReplies[0].success);
        CHECK(transport.appendReplies[0].matchIndex == 4);
    }

    CHECK(persister.state().snapshot.lastIncludedIndex == 3);
    CHECK(persister.state().logs.size() == 1);
    if (persister.state().logs.size() == 1) {
        CHECK(persister.state().logs[0].index == 4);
    }

    CHECK(applied.size() == 2);
    if (applied.size() == 2) {
        CHECK(applied[1].commandValid);
        CHECK(applied[1].command == "four");
        CHECK(applied[1].commandIndex == 4);
    }

    // 再次安装更新的快照后，旧版本应立即回收。
    args.lastIncludeIndex = 5;
    args.lastIncludeTerm = 2;
    args.data = "snap-5";
    CHECK(node.handleInstallSnapshot(1, args).success);
    std::string data;
    CHECK(!persister.loadSnapshot({3, 1}, &data));
    CHECK(persister.loadSnapshot({5, 2}, &data) && data == "snap-5");
}

void testStaleSnapshotDoesNotOverwriteCommittedState() {
    MemoryPersister persister;
    CaptureTransport transport;
    Raft node(0, {}, &transport, &persister, makeConfig(12));

    std::vector<ApplyMsg> applied;
    node.setApplyCallback([&applied](const ApplyMsg& msg) {
        applied.push_back(msg);
    });

    AppendEntriesArgs append;
    append.term = 1;
    append.leaderId = 1;
    append.prevLogIndex = 0;
    append.prevLogTerm = 0;
    append.leaderCommit = 5;
    for (int i = 1; i <= 5; ++i) {
        append.entries.push_back(
            LogEntry{1, i, "cmd-" + std::to_string(i)});
    }

    node.onAppendEntries(1, append);
    CHECK(transport.appendReplies.size() == 1);
    CHECK(persister.state().logs.size() == 5);
    CHECK(countCommand(applied, "cmd-5") == 1);

    // 快照只覆盖到 index=3，但本地已经提交到 index=5；
    // 这个快照不能清空本地已提交日志。
    InstallSnapshotArgs stale;
    stale.term = 2;
    stale.leaderId = 2;
    stale.lastIncludeIndex = 3;
    stale.lastIncludeTerm = 1;
    stale.data = "stale-snap";

    node.onInstallSnapshot(2, stale);

    CHECK(transport.snapshotReplies.size() == 1);
    if (!transport.snapshotReplies.empty()) {
        CHECK(transport.snapshotReplies[0].success);
        CHECK(transport.snapshotReplies[0].matchIndex == 5);
    }

    CHECK(persister.state().snapshot.lastIncludedIndex == 0);
    CHECK(persister.state().logs.size() == 5);
    CHECK(!persister.hasSnapshot());
    CHECK(!hasSnapshotMessage(applied, "stale-snap"));
}

void testSnapshotWithUnconfirmedSuffix() {
    for (bool matches : {true, false}) {
        MemoryPersister disk;
        RaftState state;
        state.currentTerm = 2;
        state.logs = {{1, 1, "a"}, {1, 2, "b"}, {2, 3, "c"}};
        CHECK(disk.save(state));
        Raft follower(0, {1, 2}, nullptr, &disk);
        std::vector<ApplyMsg> applied;
        follower.setApplyCallback([&](const ApplyMsg& msg) { applied.push_back(msg); });
        InstallSnapshotArgs snap;
        snap.term = 3;
        snap.leaderId = 1;
        snap.lastIncludeIndex = 2;
        snap.lastIncludeTerm = matches ? 1 : 2;
        snap.data = "ab";
        CHECK(follower.handleInstallSnapshot(1, snap).success);
        CHECK(disk.state().logs.size() == (matches ? 1u : 0u));

        AppendEntriesArgs heartbeat;
        heartbeat.term = 3;
        heartbeat.leaderId = 1;
        heartbeat.prevLogIndex = 2;
        heartbeat.prevLogTerm = snap.lastIncludeTerm;
        heartbeat.leaderCommit = 3;
        CHECK(follower.handleAppendEntries(1, heartbeat).success);
        CHECK(applied.size() == 1 && applied.front().snapshotValid);

        heartbeat.entries.push_back({2, 3, "c"});
        CHECK(follower.handleAppendEntries(1, heartbeat).success);
        CHECK(applied.size() == 2 && applied.back().command == "c");
    }
}

void testSnapshotBoundaryAppendEntries() {
    MemoryPersister persister;
    CaptureTransport transport;
    Raft node(0, {}, &transport, &persister, makeConfig(15));

    InstallSnapshotArgs snapshot;
    snapshot.term = 2;
    snapshot.leaderId = 1;
    snapshot.lastIncludeIndex = 3;
    snapshot.lastIncludeTerm = 1;
    snapshot.data = "snap-3";
    node.onInstallSnapshot(1, snapshot);

    // 快照边界 index=3 的 term 不匹配，必须返回失败且只返回一次。
    AppendEntriesArgs termMismatch;
    termMismatch.term = 2;
    termMismatch.leaderId = 1;
    termMismatch.prevLogIndex = 3;
    termMismatch.prevLogTerm = 2;
    node.onAppendEntries(1, termMismatch);

    CHECK(transport.appendReplies.size() == 1);
    if (transport.appendReplies.size() == 1) {
        CHECK(!transport.appendReplies[0].success);
        CHECK(transport.appendReplies[0].conflictTerm == 1);
        CHECK(transport.appendReplies[0].conflictIndex == 3);
    }

    // prevLogIndex 落在快照之前，应要求 Leader 从快照边界之后重发。
    AppendEntriesArgs belowSnapshot;
    belowSnapshot.term = 2;
    belowSnapshot.leaderId = 1;
    belowSnapshot.prevLogIndex = 2;
    belowSnapshot.prevLogTerm = 0;
    belowSnapshot.leaderCommit = 3;
    belowSnapshot.entries.push_back(LogEntry{2, 3, "duplicate"});
    node.onAppendEntries(1, belowSnapshot);

    CHECK(transport.appendReplies.size() == 2);
    if (transport.appendReplies.size() == 2) {
        CHECK(!transport.appendReplies[1].success);
        CHECK(transport.appendReplies[1].conflictTerm == -1);
        CHECK(transport.appendReplies[1].conflictIndex == 4);
    }

    CHECK(persister.state().snapshot.lastIncludedIndex == 3);
    CHECK(persister.state().logs.empty());
}

void testLocalSnapshotAndRestart() {
    TempDir dir("restart");
    FilePersister persister((dir.path / "raftstate").string());
    const RaftConfig config = makeConfig(13);

    {
        CaptureTransport transport;
        Raft node(0, {}, &transport, &persister, config);

        std::vector<ApplyMsg> applied;
        node.setApplyCallback([&applied](const ApplyMsg& msg) {
            applied.push_back(msg);
        });

        auto now = Raft::Clock::now() + std::chrono::seconds(1);
        node.tick(now);
        CHECK(node.isLeader());

        int index = 0;
        int term = 0;
        bool isLeader = false;
        CHECK(node.start("one", &index, &term, &isLeader));
        CHECK(node.start("two", &index, &term, &isLeader));
        CHECK(node.start("three", &index, &term, &isLeader));

        CHECK(applied.size() == 3);
        CHECK(node.snapshot(1, "snap-1"));
        CHECK(node.snapshot(3, "snap-3"));

        RaftState savedState;
        CHECK(persister.load(&savedState));
        CHECK(savedState.snapshot.lastIncludedIndex == 3);
        CHECK(savedState.snapshot.lastIncludedTerm > 0);
        CHECK(savedState.logs.empty());

        std::string savedData;
        CHECK(!persister.loadSnapshot({1, term}, &savedData));
        CHECK(persister.loadSnapshot(savedState.snapshot, &savedData));
        CHECK(savedData == "snap-3");
    }

    // 用同一个 FilePersister 重建节点，模拟重启。
    CaptureTransport transport;
    Raft restarted(0, {}, &transport, &persister, config);

    std::vector<ApplyMsg> applied;
    restarted.setApplyCallback([&applied](const ApplyMsg& msg) {
        applied.push_back(msg);
    });

    // 状态机应从快照恢复，而不是从已删除的旧日志重放。
    CHECK(applied.size() == 1);
    if (applied.size() == 1) {
        CHECK(applied[0].snapshotValid);
        CHECK(applied[0].snapshot == "snap-3");
        CHECK(applied[0].snapshotIndex == 3);
    }
}

struct Cluster {
    MemoryNetwork net;
    std::vector<std::unique_ptr<MemoryPersister>> persisters;
    std::vector<std::unique_ptr<Raft>> nodes;
    std::vector<std::vector<ApplyMsg>> applied;
    Raft::Clock::time_point now = Raft::Clock::now();

    explicit Cluster(int nodeCount, std::uint32_t baseSeed) {
        applied.resize(static_cast<std::size_t>(nodeCount));
        persisters.reserve(static_cast<std::size_t>(nodeCount));
        nodes.reserve(static_cast<std::size_t>(nodeCount));

        for (int id = 0; id < nodeCount; ++id) {
            std::vector<int> peers;
            for (int other = 0; other < nodeCount; ++other) {
                if (other != id) {
                    peers.push_back(other);
                }
            }

            persisters.push_back(std::make_unique<MemoryPersister>());

            RaftConfig config = makeConfig(
                baseSeed + static_cast<std::uint32_t>(id));
            nodes.push_back(std::make_unique<Raft>(
                id, peers, &net, persisters.back().get(), config));

            const int nodeId = id;
            nodes.back()->setApplyCallback(
                [this, nodeId](const ApplyMsg& msg) {
                    applied[static_cast<std::size_t>(nodeId)]
                        .push_back(msg);
                });

            net.addNode(id, nodes.back().get());
        }
    }

    void tick(int steps) {
        for (int i = 0; i < steps; ++i) {
            now += std::chrono::milliseconds(10);
            net.tick(now);
        }
    }

    int leader() const {
        for (int id = 0; id < static_cast<int>(nodes.size()); ++id) {
            if (!net.isDown(id) && nodes[id]->isLeader()) {
                return id;
            }
        }
        return -1;
    }

    bool elect(int maxSteps = 500) {
        for (int step = 0; step < maxSteps; ++step) {
            tick(1);
            if (leader() != -1) {
                return true;
            }
        }
        return false;
    }
};

void testLeaderShipsSnapshotToLaggingFollower() {
    Cluster cluster(5, 21000);
    CHECK(cluster.elect());

    const int leader = cluster.leader();
    CHECK(leader != -1);

    const int follower = (leader + 1) % 5;
    cluster.net.down(follower);

    int index = 0;
    int term = 0;
    bool isLeader = false;
    CHECK(cluster.nodes[leader]->start("one", &index, &term, &isLeader));
    CHECK(cluster.nodes[leader]->start("two", &index, &term, &isLeader));
    CHECK(cluster.nodes[leader]->start("three", &index, &term, &isLeader));

    cluster.tick(300);

    CHECK(cluster.nodes[leader]->snapshot(2, "cluster-snap-2"));

    cluster.net.up(follower);
    cluster.tick(800);

    const auto& followerMessages =
        cluster.applied[static_cast<std::size_t>(follower)];

    CHECK(hasSnapshotMessage(followerMessages, "cluster-snap-2"));
    CHECK(hasCommand(followerMessages, "three"));
    CHECK(countCommand(followerMessages, "one") == 0);
    CHECK(countCommand(followerMessages, "two") == 0);

    CHECK(cluster.persisters[static_cast<std::size_t>(follower)]
              ->state()
              .snapshot.lastIncludedIndex == 2);
}

}  // namespace

int main() {
    testFileSnapshotPersistence();
    testSnapshotCleanup();
    testInterruptedSnapshotRestart();
    testInstallSnapshotBasic();
    testStaleSnapshotDoesNotOverwriteCommittedState();
    testSnapshotWithUnconfirmedSuffix();
    testSnapshotBoundaryAppendEntries();
    testLocalSnapshotAndRestart();
    testLeaderShipsSnapshotToLaggingFollower();

    if (gFailures == 0) {
        std::cout << "ALL RAFT 2D TESTS PASSED (" << gChecks
                  << " checks)" << std::endl;
        return 0;
    }

    std::cerr << gFailures << " / " << gChecks << " checks FAILED" << std::endl;
    return 1;
}
