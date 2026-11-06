#include "FilePersister.h"
#include "MemoryPersister.h"
#include "Raft.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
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
               ("raft2c-" + std::to_string(::getpid()) + "-" +
                std::to_string(counter++) + "-" + name);

        std::error_code error;
        std::filesystem::remove_all(path, error);
        std::filesystem::create_directories(path, error);
        if (error) {
            std::cerr << "cannot create temp dir: " << path << ": "
                      << error.message() << std::endl;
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

    void sendInstallSnapshot(int,
                             int,
                             const InstallSnapshotArgs&) override {}
    void sendInstallSnapshotReply(
        int,
        int,
        const InstallSnapshotReply&) override {}
};

RaftConfig makeConfig(std::uint32_t seed) {
    RaftConfig config;
    config.seed = seed;
    return config;
}

void testFilePersisterRoundTrip() {
    TempDir dir("roundtrip");
    FilePersister persister((dir.path / "raftstate").string());

    CHECK(!persister.exists());

    RaftState input;
    input.currentTerm = 7;
    input.votedFor = 3;
    input.logs.push_back(LogEntry{2, 1, "alpha"});
    input.logs.push_back(LogEntry{3, 2, std::string("bin\0ary\n", 8)});
    input.logs.push_back(LogEntry{3, 3, ""});

    CHECK(persister.save(input));
    CHECK(persister.exists());

    RaftState output;
    CHECK(persister.load(&output));
    CHECK(output.currentTerm == 7);
    CHECK(output.votedFor == 3);
    CHECK(output.snapshot.lastIncludedIndex == 0);
    CHECK(output.snapshot.lastIncludedTerm == 0);
    CHECK(output.logs.size() == 3);
    if (output.logs.size() == 3) {
        CHECK(output.logs[0].term == 2);
        CHECK(output.logs[0].index == 1);
        CHECK(output.logs[0].command == "alpha");
        CHECK(output.logs[1].term == 3);
        CHECK(output.logs[1].index == 2);
        CHECK(output.logs[1].command.size() == 8);
        CHECK(output.logs[1].command == input.logs[1].command);
        CHECK(output.logs[2].command.empty());
    }

    // 覆盖保存：旧文件应被完整替换。
    input.currentTerm = 8;
    input.votedFor = -1;
    input.logs.pop_back();
    CHECK(persister.save(input));
    CHECK(persister.load(&output));
    CHECK(output.currentTerm == 8);
    CHECK(output.votedFor == -1);
    CHECK(output.logs.size() == 2);

    // 快照元数据也应往返。
    RaftState snapshotState;
    snapshotState.currentTerm = 9;
    snapshotState.votedFor = 4;
    snapshotState.snapshot.lastIncludedIndex = 5;
    snapshotState.snapshot.lastIncludedTerm = 2;
    snapshotState.logs.push_back(LogEntry{3, 6, "six"});

    CHECK(persister.save(snapshotState));
    CHECK(persister.load(&output));
    CHECK(output.snapshot.lastIncludedIndex == 5);
    CHECK(output.snapshot.lastIncludedTerm == 2);
    CHECK(output.logs.size() == 1);
    if (output.logs.size() == 1) {
        CHECK(output.logs[0].index == 6);
        CHECK(output.logs[0].command == "six");
    }
}

void testFilePersisterErrors() {
    TempDir dir("errors");
    const std::string path = (dir.path / "raftstate").string();
    FilePersister persister(path);

    RaftState state;
    state.currentTerm = 1;
    state.votedFor = -1;
    state.logs.push_back(LogEntry{1, 1, "x"});

    RaftState output;
    CHECK(!persister.exists());
    CHECK(!persister.load(&output));

    CHECK(persister.save(state));
    const std::string valid = readFile(path);
    CHECK(!valid.empty());

    // 临时路径不可写时，旧正式文件不能被破坏。
    const std::string tempPath = path + ".tmp";
    std::filesystem::create_directory(tempPath);

    RaftState newer = state;
    newer.currentTerm = 2;
    newer.logs.push_back(LogEntry{2, 2, "y"});
    CHECK(!persister.save(newer));

    CHECK(persister.load(&output));
    CHECK(output.currentTerm == 1);
    CHECK(output.logs.size() == 1);
    if (!output.logs.empty()) {
        CHECK(output.logs[0].command == "x");
    }

    std::filesystem::remove(tempPath);

    // 损坏正文中的一个字节，checksum 应拒绝该文件。
    std::string damaged = valid;
    CHECK(damaged.size() > 8);
    if (damaged.size() > 8) {
        damaged[damaged.size() / 2] ^= 0x5a;
        writeFile(path, damaged);
        CHECK(!persister.load(&output));
    }

    // 临时文件残留不能影响正式文件。
    CHECK(persister.save(state));
    writeFile(path + ".tmp", "garbage");
    CHECK(persister.load(&output));

    // 截断正式文件应被拒绝。
    writeFile(path, valid.substr(0, valid.size() / 2));
    CHECK(!persister.load(&output));

    // 不存在父目录时 save 应失败，而不是创建半成品。
    FilePersister missing(
        (dir.path / "no-such-directory" / "raftstate").string());
    CHECK(!missing.save(state));
    CHECK(!missing.exists());
}

void testRaftVoteRecovery() {
    TempDir dir("vote");
    FilePersister persister((dir.path / "raftstate").string());
    const RaftConfig config = makeConfig(7);

    {
        CaptureTransport transport;
        Raft node(0, {}, &transport, &persister, config);

        RequestVoteArgs args;
        args.term = 5;
        args.candidateId = 42;
        args.lastLogIndex = 0;
        args.lastLogTerm = 0;

        node.onRequestVote(42, args);

        CHECK(transport.voteReplies.size() == 1);
        if (!transport.voteReplies.empty()) {
            CHECK(transport.voteReplies[0].voteGranted);
            CHECK(transport.voteReplies[0].term == 5);
        }
    }

    // 用同一个持久化文件重建节点，模拟进程重启。
    CaptureTransport transport;
    Raft restarted(0, {}, &transport, &persister, config);
    CHECK(restarted.currentTerm() == 5);

    RequestVoteArgs other;
    other.term = 5;
    other.candidateId = 43;
    other.lastLogIndex = 0;
    other.lastLogTerm = 0;

    restarted.onRequestVote(43, other);

    CHECK(transport.voteReplies.size() == 1);
    if (!transport.voteReplies.empty()) {
        // 同一个 term 已经投给 42，重启后不能改投 43。
        CHECK(!transport.voteReplies[0].voteGranted);
        CHECK(transport.voteReplies[0].term == 5);
    }
}

void testRaftLogRecovery() {
    TempDir dir("log");
    FilePersister persister((dir.path / "raftstate").string());
    const RaftConfig config = makeConfig(11);

    {
        CaptureTransport transport;
        Raft node(0, {}, &transport, &persister, config);

        AppendEntriesArgs args;
        args.term = 2;
        args.leaderId = 1;
        args.prevLogIndex = 0;
        args.prevLogTerm = 0;
        args.leaderCommit = 0;
        args.entries.push_back(LogEntry{2, 1, "one"});

        node.onAppendEntries(1, args);

        CHECK(transport.appendReplies.size() == 1);
        if (!transport.appendReplies.empty()) {
            CHECK(transport.appendReplies[0].success);
            CHECK(transport.appendReplies[0].matchIndex == 1);
        }
    }

    CaptureTransport transport;
    Raft restarted(0, {}, &transport, &persister, config);

    std::vector<std::string> applied;
    restarted.setApplyCallback([&applied](const ApplyMsg& msg) {
        if (msg.commandValid) {
            applied.push_back(msg.command);
        }
    });

    AppendEntriesArgs args;
    args.term = 2;
    args.leaderId = 1;
    args.prevLogIndex = 1;
    args.prevLogTerm = 2;
    args.leaderCommit = 2;
    args.entries.push_back(LogEntry{2, 2, "two"});

    restarted.onAppendEntries(1, args);

    CHECK(transport.appendReplies.size() == 1);
    if (!transport.appendReplies.empty()) {
        CHECK(transport.appendReplies[0].success);
        CHECK(transport.appendReplies[0].matchIndex == 2);
    }

    CHECK(applied.size() == 2);
    if (applied.size() == 2) {
        CHECK(applied[0] == "one");
        CHECK(applied[1] == "two");
    }
}

void testMemoryPersisterExistsContract() {
    MemoryPersister persister;
    CHECK(!persister.exists());

    RaftState state;
    CHECK(!persister.load(&state));

    state.currentTerm = 3;
    state.votedFor = 1;
    CHECK(persister.save(state));
    CHECK(persister.exists());

    RaftState loaded;
    CHECK(persister.load(&loaded));
    CHECK(loaded.currentTerm == 3);
    CHECK(loaded.votedFor == 1);
}

void testPersistCalledOncePerMutation() {
    MemoryPersister persister;
    CaptureTransport transport;
    Raft node(0, {}, &transport, &persister, makeConfig(13));

    RequestVoteArgs args;
    // 保持 term 不变，只测试“投票状态变更”这一条持久化路径。
    args.term = 0;
    args.candidateId = 9;
    args.lastLogIndex = 0;
    args.lastLogTerm = 0;

    node.onRequestVote(9, args);

    // 一次投票状态变更只能触发一次 save；重复 save 是旧实现中的问题。
    CHECK(persister.saveCount() == 1);
    CHECK(transport.voteReplies.size() == 1);
    if (!transport.voteReplies.empty()) {
        CHECK(transport.voteReplies[0].voteGranted);
    }
}

}  // namespace

int main() {
    testFilePersisterRoundTrip();
    testFilePersisterErrors();
    testRaftVoteRecovery();
    testRaftLogRecovery();
    testMemoryPersisterExistsContract();
    testPersistCalledOncePerMutation();

    if (gFailures == 0) {
        std::cout << "ALL RAFT 2C TESTS PASSED (" << gChecks
                  << " checks)" << std::endl;
        return 0;
    }

    std::cerr << gFailures << " / " << gChecks << " checks FAILED" << std::endl;
    return 1;
}
