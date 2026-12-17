#include "kv/KvServer.h"
#include "MemoryPersister.h"

#include <chrono>
#include <cstdint>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>

// 测试访问器：仅用于检查等待表/结果缓存状态，并精确控制换主时序。
struct KvServerTestPeer {
    using ApplyResult = KvServer::ApplyResult;

    static bool hasWaiter(KvServer& server, int index, int term) {
        std::lock_guard<std::mutex> lock(server.waitMtx_);
        return server.waiters_.find(KvServer::ProposalKey{index, term}) !=
               server.waiters_.end();
    }

    static bool hasCached(KvServer& server, int index, int term) {
        std::lock_guard<std::mutex> lock(server.waitMtx_);
        return server.appliedResults_.find(
                   KvServer::ProposalKey{index, term}) !=
               server.appliedResults_.end();
    }

    static bool waitApplied(KvServer& server,
                            int index,
                            int term,
                            const std::string& clientId,
                            std::int64_t requestId,
                            int timeoutMs,
                            ApplyResult& result) {
        return server.waitApplied(KvServer::ProposalKey{index, term},
                                  clientId, requestId, timeoutMs, result);
    }

    static std::string storeValue(KvServer& server, const std::string& key) {
        std::lock_guard<std::mutex> lock(server.stateMtx_);
        std::string value;
        if (!server.store_.get(key, &value)) {
            return {};
        }
        return value;
    }
};

namespace {

#define CHECK(cond)                                                        \
    do {                                                                   \
        if (!(cond)) {                                                     \
            std::cerr << "FAILED: " #cond " at line " << __LINE__ << '\n'; \
            return 1;                                                      \
        }                                                                  \
    } while (false)

kvrpc::PutAppendReply::Code putAppend(KvServer& server, kvrpc::Op::Kind kind,
                                      int requestId, const char* value) {
    kvrpc::PutAppendArgs request;
    auto* op = request.mutable_op();
    op->set_kind(kind);
    op->set_client_id("writer");
    op->set_request_id(requestId);
    op->set_key("key");
    op->set_value(value);
    kvrpc::PutAppendReply reply;
    server.PutAppend(nullptr, &request, &reply, nullptr);
    return reply.code();
}

kvrpc::GetReply get(KvServer& server, int requestId) {
    kvrpc::GetArgs request;
    request.set_client_id("reader");
    request.set_request_id(requestId);
    request.set_key("key");
    kvrpc::GetReply reply;
    server.Get(nullptr, &request, &reply, nullptr);
    return reply;
}

std::string serializeOp(const kvrpc::Op& op) {
    std::string command;
    op.SerializeToString(&command);
    return command;
}

kvrpc::Op makeWriteOp(kvrpc::Op::Kind kind,
                      const std::string& clientId,
                      std::int64_t requestId,
                      const std::string& key,
                      const std::string& value) {
    kvrpc::Op op;
    op.set_kind(kind);
    op.set_client_id(clientId);
    op.set_request_id(requestId);
    op.set_key(key);
    op.set_value(value);
    return op;
}

// 不回复任何消息的 Transport：让节点停在“追加了日志但拿不到多数派确认”的状态。
class SilentTransport : public Transport {
public:
    void sendRequestVote(int, int, const RequestVoteArgs&) override {}
    void sendRequestVoteReply(int, int, const RequestVoteReply&) override {}
    void sendAppendEntries(int, int, const AppendEntriesArgs&) override {}
    void sendAppendEntriesReply(int, int, const AppendEntriesReply&) override {}
    void sendInstallSnapshot(int, int, const InstallSnapshotArgs&) override {}
    void sendInstallSnapshotReply(int, int,
                                  const InstallSnapshotReply&) override {}
};

// 3 节点集群中自己的一票不够，补一张 node 1 的同意票让 node 0 成为 term 1 Leader。
void becomeTerm1Leader(Raft& raft) {
    raft.tick(Raft::Clock::now() + std::chrono::seconds(1));
    RequestVoteReply grant;
    grant.term = raft.currentTerm();
    grant.voteGranted = true;
    raft.onRequestVoteReply(1, grant);
}

// 构造 term 2 Leader 在 index 1 覆盖旧日志的 AppendEntries。
AppendEntriesArgs overwriteAtTerm2(const std::string& command) {
    AppendEntriesArgs args;
    args.term = 2;
    args.leaderId = 1;
    args.prevLogIndex = 0;
    args.prevLogTerm = 0;
    args.leaderCommit = 1;
    args.entries.push_back(LogEntry{2, 1, command});
    return args;
}

bool waitForWaiter(KvServer& server, int index, int term) {
    for (int i = 0; i < 500; ++i) {
        if (KvServerTestPeer::hasWaiter(server, index, term)) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    return false;
}

bool waitForCached(KvServer& server, int index, int term) {
    for (int i = 0; i < 500; ++i) {
        if (KvServerTestPeer::hasCached(server, index, term)) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    return false;
}

}  // namespace

int testInvalidWritesNeverEnterLog() {
    MemoryPersister disk;
    Raft raft(0, {}, nullptr, &disk);
    KvServer server(0, &raft);
    server.start();
    raft.tick(Raft::Clock::now() + std::chrono::seconds(1));
    CHECK(raft.isLeader());

    kvrpc::PutAppendArgs request;
    kvrpc::PutAppendReply reply;
    server.PutAppend(nullptr, &request, &reply, nullptr);
    CHECK(reply.code() == kvrpc::PutAppendReply::ERR_INVALID_ARGUMENT);

    *request.mutable_op() = makeWriteOp(kvrpc::Op::PUT, "", 1, "key", "value");
    server.PutAppend(nullptr, &request, &reply, nullptr);
    CHECK(reply.code() == kvrpc::PutAppendReply::ERR_INVALID_ARGUMENT);
    CHECK(putAppend(server, kvrpc::Op::APPEND, 0, "x") ==
          kvrpc::PutAppendReply::ERR_INVALID_ARGUMENT);
    CHECK(putAppend(server, kvrpc::Op::GET, 1, "x") ==
          kvrpc::PutAppendReply::ERR_INVALID_ARGUMENT);
    CHECK(disk.state().logs.empty());
    CHECK(putAppend(server, kvrpc::Op::PUT, 1, "ok") == kvrpc::PutAppendReply::OK);
    CHECK(get(server, 1).value() == "ok");
    return 0;
}

int testBasicKvFlow() {
    MemoryPersister disk;
    {
        Raft raft(0, {}, nullptr, &disk);
        // 每条命令执行后生成快照，析构时等待 apply 线程完成。
        KvServer server(0, &raft, 1);
        server.start();
        CHECK(putAppend(server, kvrpc::Op::PUT, 1, "a") ==
              kvrpc::PutAppendReply::ERR_WRONG_LEADER);

        raft.tick(Raft::Clock::now() + std::chrono::seconds(1));
        CHECK(raft.isLeader());
        CHECK(get(server, 1).code() == kvrpc::GetReply::ERR_NO_KEY);
        CHECK(putAppend(server, kvrpc::Op::PUT, 1, "a") == kvrpc::PutAppendReply::OK);
        CHECK(putAppend(server, kvrpc::Op::APPEND, 2, "b") == kvrpc::PutAppendReply::OK);
    }
    CHECK(disk.hasSnapshot());

    // 每次恢复后再生成快照，验证去重表在第二次重启时仍可解析。
    for (int round = 0; round < 2; ++round) {
        const int oldIndex = disk.snapshotMeta().lastIncludedIndex;
        {
            Raft restarted(0, {}, nullptr, &disk);
            KvServer server(0, &restarted, 1);
            server.start();
            restarted.tick(Raft::Clock::now() + std::chrono::seconds(1));
            const auto restored = get(server, 2 + 2 * round);
            CHECK(restored.code() == kvrpc::GetReply::OK);
            CHECK(restored.value() == "ab");

            CHECK(putAppend(server, kvrpc::Op::APPEND, 2, "b") == kvrpc::PutAppendReply::OK);
            const auto reply = get(server, 3 + 2 * round);
            CHECK(reply.code() == kvrpc::GetReply::OK);
            CHECK(reply.value() == "ab");
        }
        CHECK(disk.snapshotMeta().lastIncludedIndex > oldIndex);
    }
    return 0;
}

// 时序 1：旧请求 A 已注册 waiter，term 2 的 B 随后覆盖同一 index。
int testStaleWriteWaiterRegisteredFirst() {
    MemoryPersister disk;
    SilentTransport transport;
    RaftConfig config;
    config.seed = 7;
    Raft raft(0, {1, 2}, &transport, &disk, config);
    becomeTerm1Leader(raft);
    CHECK(raft.isLeader());

    KvServer server(0, &raft, 0);
    server.start();

    kvrpc::PutAppendArgs requestA;
    auto* opA = requestA.mutable_op();
    opA->set_kind(kvrpc::Op::APPEND);
    opA->set_client_id("client-A");
    opA->set_request_id(1);
    opA->set_key("k");
    opA->set_value("A");

    kvrpc::PutAppendReply replyA;
    std::thread caller([&] {
        server.PutAppend(nullptr, &requestA, &replyA, nullptr);
    });

    const bool registered = waitForWaiter(server, 1, 1);

    const std::string commandB =
        serializeOp(makeWriteOp(kvrpc::Op::PUT, "client-B", 1, "k", "B"));
    const AppendEntriesReply aer =
        raft.handleAppendEntries(1, overwriteAtTerm2(commandB));

    caller.join();

    CHECK(registered);
    CHECK(aer.success);
    // A 的日志已被 B 覆盖，旧调用方不能收到成功响应。
    CHECK(replyA.code() != kvrpc::PutAppendReply::OK);
    CHECK(KvServerTestPeer::storeValue(server, "k") == "B");

    server.stop();
    return 0;
}

// 时序 1（读请求）：旧 Get 等待期间，同一 index 被 term 2 的 PUT 覆盖。
int testStaleReadWaiterRegisteredFirst() {
    MemoryPersister disk;
    SilentTransport transport;
    RaftConfig config;
    config.seed = 11;
    Raft raft(0, {1, 2}, &transport, &disk, config);
    becomeTerm1Leader(raft);
    CHECK(raft.isLeader());

    KvServer server(0, &raft, 0);
    server.start();

    kvrpc::GetArgs requestA;
    requestA.set_client_id("reader-A");
    requestA.set_request_id(1);
    requestA.set_key("k");

    kvrpc::GetReply replyA;
    std::thread caller([&] {
        server.Get(nullptr, &requestA, &replyA, nullptr);
    });

    const bool registered = waitForWaiter(server, 1, 1);

    const std::string commandB =
        serializeOp(makeWriteOp(kvrpc::Op::PUT, "client-B", 1, "k", "B"));
    const AppendEntriesReply aer =
        raft.handleAppendEntries(1, overwriteAtTerm2(commandB));

    caller.join();

    CHECK(registered);
    CHECK(aer.success);
    CHECK(replyA.code() != kvrpc::GetReply::OK);
    CHECK(replyA.value() != "B");

    server.stop();
    return 0;
}

// 时序 2：term 2 的 B 先 apply 并进入结果缓存，旧请求随后才进入等待阶段。
int testStaleRequestAfterApplyCached() {
    MemoryPersister disk;
    SilentTransport transport;
    RaftConfig config;
    config.seed = 13;
    Raft raft(0, {1, 2}, &transport, &disk, config);
    becomeTerm1Leader(raft);
    CHECK(raft.isLeader());

    KvServer server(0, &raft, 0);
    server.start();

    // 模拟旧请求已经完成 raft.start：term 1 在 index 1 追加 A（尚未提交）。
    kvrpc::Op opA;
    opA.set_kind(kvrpc::Op::GET);
    opA.set_client_id("client-A");
    opA.set_request_id(1);
    opA.set_key("k");
    const std::string commandA = serializeOp(opA);
    int index = 0;
    int term = 0;
    bool isLeader = false;
    CHECK(raft.start(commandA, &index, &term, &isLeader));
    CHECK(isLeader);
    CHECK(index == 1);
    CHECK(term == 1);

    // 新任期在 index 1 覆盖为 B 并提交，B 的结果进入 appliedResults_[(1, 2)]。
    const std::string commandB =
        serializeOp(makeWriteOp(kvrpc::Op::PUT, "client-B", 1, "k", "B"));
    const AppendEntriesReply aer =
        raft.handleAppendEntries(1, overwriteAtTerm2(commandB));
    CHECK(aer.success);
    CHECK(waitForCached(server, 1, 2));

    // 旧请求随后才进入 waitApplied(1, 1)：不能命中 B 的 (1, 2) 缓存。
    KvServerTestPeer::ApplyResult result;
    const bool got = KvServerTestPeer::waitApplied(
        server, 1, 1, "client-A", 1, 100, result);
    CHECK(!got);

    // 即使 (index, term) 相同，身份不同也不能返回别人的结果。
    KvServerTestPeer::ApplyResult mismatched;
    const bool wrongIdentity = KvServerTestPeer::waitApplied(
        server, 1, 2, "client-other", 999, 100, mismatched);
    CHECK(!wrongIdentity);

    server.stop();
    return 0;
}

int main() {
    int failures = 0;

    std::cout << "[testInvalidWritesNeverEnterLog]\n";
    failures += (testInvalidWritesNeverEnterLog() != 0);

    std::cout << "[testBasicKvFlow]\n";
    failures += (testBasicKvFlow() != 0);

    std::cout << "[testStaleWriteWaiterRegisteredFirst]\n";
    failures += (testStaleWriteWaiterRegisteredFirst() != 0);

    std::cout << "[testStaleReadWaiterRegisteredFirst]\n";
    failures += (testStaleReadWaiterRegisteredFirst() != 0);

    std::cout << "[testStaleRequestAfterApplyCached]\n";
    failures += (testStaleRequestAfterApplyCached() != 0);

    if (failures != 0) {
        std::cerr << failures << " kvServerTest case(s) failed\n";
        return 1;
    }
    std::cout << "all kvServerTest cases passed\n";
    return 0;
}
