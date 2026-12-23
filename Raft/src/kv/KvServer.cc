#include "kv/KvServer.h"
#include "FilePersister.h"

#include <algorithm>
#include <chrono>
#include <utility>
#include <cstdio>
#include <cstdlib>
#include <limits>

namespace {

// 快照文件头：4 字节魔数 + 4 字节版本
constexpr std::uint32_t kSnapshotMagic = 0x4e53564b;  // "KVSN"
constexpr std::uint32_t kSnapshotVersion = 1;

// ---------------- 小端序列化辅助 ----------------

void appendU32(std::string& out, std::uint32_t v) {
    for (int i = 0; i < 4; ++i) {
        out.push_back(static_cast<char>((v >> (8 * i)) & 0xFF));
    }
}

void appendU64(std::string& out, std::uint64_t v) {
    for (int i = 0; i < 8; ++i) {
        out.push_back(static_cast<char>((v >> (8 * i)) & 0xFF));
    }
}

bool readU32(const std::string& in, std::size_t& pos, std::uint32_t& v) {
    if (in.size() - pos < 4) return false;
    v = 0;
    for (int i = 0; i < 4; ++i) {
        v |= static_cast<std::uint32_t>(
                 static_cast<unsigned char>(in[pos + i]))
             << (8 * i);
    }
    pos += 4;
    return true;
}

bool readU64(const std::string& in, std::size_t& pos, std::uint64_t& v) {
    if (in.size() - pos < 8) return false;
    v = 0;
    for (int i = 0; i < 8; ++i) {
        v |= static_cast<std::uint64_t>(
                 static_cast<unsigned char>(in[pos + i]))
             << (8 * i);
    }
    pos += 8;
    return true;
}

// 无论 done 是否为空都安全
void finish(google::protobuf::Closure* done) {
    if (done != nullptr) {
        done->Run();
    }
}

// 检查 op 是否合法
bool validWrite(const kvrpc::Op& op) {
    return (op.kind() == kvrpc::Op::PUT ||
            op.kind() == kvrpc::Op::APPEND) &&
            !op.client_id().empty() &&
            op.request_id() > 0;
}

} // namespace

// --------------------------------------------------------
// 构造 / 析构
// --------------------------------------------------------

KvServer::KvServer(int nodeId, Raft* raft, int snapshotThreshold)
: raft_(raft), nodeId_(nodeId), snapshotThreshold_(snapshotThreshold) {}

KvServer::~KvServer() {
    stop(); // 停止 apply 线程并解除 Raft 回调
}

// 错误处理函数
// 状态机遇到不可恢复错误，记录日志并终止进程
[[noreturn]] void KvServer::failApply (const ApplyMsg& msg, const char* reason) const {

    std::fprintf(stderr,
        "KV fatal node=%d, index=%d, reason=%s\n",
        nodeId_,
        msg.snapshotValid ? msg.snapshotIndex : msg.commandIndex,
        reason);

    std::abort();
}

// --------------------------------------------------------
// 生命周期
// --------------------------------------------------------

void KvServer::start() {
    // 防止重复启动覆盖线程对象
    if (raft_ == nullptr || running_.exchange(true)) {
        return;
    }

    draining_ = false;
    // 关键顺序：必须先设置回调，再启动线程。
    // setApplyCallback() 内部会把"已提交但尚未 apply"的日志同步推给回调，
    // 此时 applyThread_ 还没起来，消息先堆在 queue_ 里，之后由线程处理。
    //
    // 回调运行在 Raft 锁内，只能入队，绝不能调用任何 Raft 或 KvServer 的阻塞接口，
    // 否则会与 Raft 的 mu_ 形成死锁。
    raft_->setApplyCallback([this] (const ApplyMsg& msg) {
        if (!running_.load(std::memory_order_relaxed)) {
            return;
        }
        {
            std::lock_guard<std::mutex> lock(queueMtx_);
            queue_.push_back(msg);
        }
        queueCv_.notify_one();
    });

    applyThread_ = std::thread([this] { applyLoop(); });
}

void KvServer::beginShutdown() {
    std::lock_guard lock(waitMtx_);
    draining_ = true;
    for (auto& [_, waiter] : waiters_) {
        std::lock_guard guard(waiter->mtx);
        waiter->done = true;
        waiter->matched = false;
        waiter->cv.notify_all();
    }
    waiters_.clear();
}

void KvServer::stop() {
    if (!running_.load()) return;
    beginShutdown();
    // 先解除回调，等 Raft 锁内的最后一次投递完成，再排空队列。
    if (raft_ != nullptr) {
        raft_->setApplyCallback(nullptr);
    }
    {
        std::lock_guard<std::mutex> lock(queueMtx_);
        running_.store(false);
    }
    queueCv_.notify_all();

    if (applyThread_.joinable()) {
        applyThread_.join();
    }
}

// --------------------------------------------------------
// apply 线程
// --------------------------------------------------------

void KvServer::applyLoop() {
    while (true) {
        ApplyMsg msg;

        {
            std::unique_lock<std::mutex> lock(queueMtx_);

            // 释放锁，阻塞调用 apply 线程
            // 直到：1. 运行中且队列非空 2. 不在运行中
            // 然后尝试持有锁
            queueCv_.wait(lock, [this] {
                return !running_.load(std::memory_order_relaxed) ||
                       !queue_.empty();
            });

            // running = false 且队列已经排空 -> 退出
            if (queue_.empty()) {
                return;
            }

            msg = std::move(queue_.front());
            queue_.pop_front();
        }

        applyOne(msg);
    }
}

void KvServer::applyOne (const ApplyMsg& msg) {

    // ---------- 1. 验证 ApplyMsg 类型 ----------
    // 要么是一个快照消息，要么是一个待应用的普通日志
    if (msg.commandValid == msg.snapshotValid) {
        // 两者有且仅有一个为 true
        failApply(msg, "invalid ApplyMsg, flags");
    }

    // ---------- 2. 处理快照消息 ----------
    if (msg.snapshotValid) {
        // 内部会恢复 store_ / clients_ / appliedIndex_
        if (!loadSnapshot(msg.snapshot, msg.snapshotIndex)) {
            failApply(msg, "invalid snapshot or index mismatch");
        }
        // 安装快照跳过的日志无法再逐条匹配，相关客户端需要用原 ID 重试。
        std::lock_guard lock(waitMtx_);
        publishedIndex_ = msg.snapshotIndex;
        for (auto it = waiters_.begin(); it != waiters_.end() && it->first.index <= publishedIndex_;) {
            auto waiter = it->second;
            it = waiters_.erase(it);
            std::lock_guard guard(waiter->mtx);
            waiter->done = true;
            waiter->matched = false;
            waiter->cv.notify_all();
        }
        return;
    }

    // ---------- 3. 反序列化普通日志 ----------
    kvrpc::Op op;
    if (!op.ParseFromString(msg.command)) {
        failApply(msg, "cannot decode committed command");
    }

    // ---------- 4. 执行日志并推进 appliedIndex_ ----------
    ApplyResult result;
    {
        std::lock_guard<std::mutex> lock(stateMtx_);

        // 检查日志是否连续
        if (msg.commandIndex <= 0 || msg.commandIndex - 1 != appliedIndex_) {
            failApply(msg, "non-contiguous log index");
        }
        // 成功执行后才能推进 appliedIndex
        result = execute(op, msg);
        appliedIndex_ = msg.commandIndex;
    }

    // ---------- 5. 唤醒等待该 index 的 RPC 线程 ----------
    {
        std::lock_guard<std::mutex> lock(waitMtx_);

        ProposalKey key{msg.commandIndex, msg.commandTerm};
        publishedIndex_ = msg.commandIndex;
        if (!waiters_.contains(key)) {
            appliedResults_[key] = CachedResult{result, op.client_id(), op.request_id()};
            if (appliedResults_.size() > kMaxCachedResults)
                appliedResults_.erase(appliedResults_.begin());
        }

        // 同一索引已被更高任期的提案占用，立即唤醒旧提案的等待者。
        for (auto stale = waiters_.begin(); stale != waiters_.end();) {
            if (stale->first.index == msg.commandIndex && stale->first.term < msg.commandTerm) {
                auto waiter = stale->second;
                stale = waiters_.erase(stale);
                {
                    std::lock_guard<std::mutex> wl(waiter->mtx);
                    waiter->matched = false;
                    waiter->done = true;
                }
                waiter->cv.notify_all();
            } else {
                ++stale;
            }
        }

        auto it = waiters_.find(key);
        if (it != waiters_.end()) {
            auto waiter = it->second;
            waiters_.erase(it);

            const bool isSameRequest = waiter->clientId == op.client_id() && waiter->requestId == op.request_id();

            {
                std::lock_guard<std::mutex> wl(waiter->mtx);
                waiter->matched = isSameRequest;
                if (isSameRequest) {
                    waiter->result = result;
                }

                waiter->done = true;
            }
            waiter->cv.notify_all();
        }
    }
    // ---------- 6. 按需生成快照 ----------
    maybeSnapshot();
}

// --------------------------------------------------------
// 命令执行（只在 apply 线程调用）
// --------------------------------------------------------

KvServer::ApplyResult KvServer::execute(const kvrpc::Op& op, const ApplyMsg& msg) {

    ApplyResult result;
    result.code = kvrpc::GetReply::OK;

    switch (op.kind()) {
        // NOOP：Leader 刚当选时提交的空日志，用来推进 commitIndex。
        // 不修改任何状态，只是让"当前任期已有一条提交日志"成立。
        case kvrpc::Op::NOOP: return result;
        // GET: 只读，幂等，不需要去重
        // 走日志是为了保证读到的值至少和 Leader 提交顺序一致。
        case kvrpc::Op::GET: {
            std::string value;
            if (store_.get(op.key(), &value)) {
                result.code = kvrpc::GetReply::OK;
                result.value = std::move(value);
            } else {
                // 读取失败，库中没有对应的 key
                result.code = kvrpc::GetReply::ERR_NO_KEY;
            }
            return result;
        }

        // PUT 和 APPEND 共用已提交命令校验和请求去重逻辑。
        case kvrpc::Op::PUT:
        case kvrpc::Op::APPEND: {
            // 已提交日志的防御性检查
            if (!validWrite(op)) {
                failApply(msg, "invalid committed write");
            }

            ClientState& state = clients_[op.client_id()];

            // 已经执行过，返回上次结果
            if (op.request_id() <= state.lastRequestId) {
                return state.lastResult;
            }

            if (op.kind() == kvrpc::Op::APPEND) {
                std::string value;

                store_.get(op.key(), &value);
                value.append(op.value());

                store_.put(op.key(), value);
            } else {
                store_.put(op.key(), op.value());
            }

            state.lastRequestId = op.request_id();
            state.lastResult = result;

            return result;
        }

        default:
            failApply(msg, "unknown committed operation");
    } // switch
}

// --------------------------------------------------------
// 等待 apply 完成
// --------------------------------------------------------

bool KvServer::waitApplied(const ProposalKey& key,
                        const std::string& clientId,
                        std::int64_t requestId,
                        int timeoutMs,
                        ApplyResult& result) {
    auto waiter = std::make_shared<Waiter>();
    waiter->clientId = clientId;
    waiter->requestId = requestId;

    // 同一把锁保护缓存查询和等待者注册，避免错过两步之间的通知。
    {
        std::lock_guard<std::mutex> lock(waitMtx_);

        // 在已经应用的缓存中查找对应索引
        auto cached = appliedResults_.find(key);
        if (cached != appliedResults_.end()) {
            if (cached->second.clientId != clientId ||
                cached->second.requestId != requestId) {
                    // key 相同，但不是同一个请求
                    return false;
                }
            result = cached->second.result;
            appliedResults_.erase(cached);
            return true;
        }

        // 索引已被覆盖、快照跳过或结果已淘汰，继续等待也不会再被唤醒。
        if (draining_ || key.index <= publishedIndex_) return false;
        // 没找到就加入请求等待表
        waiters_[key] = waiter;
    }

    // ---------- 2. 阻塞等待 apply 线程唤醒 ----------
    std::unique_lock<std::mutex> lock(waiter->mtx);
    // 释放锁并阻塞指定时间，如果 waiter->done == true 就持有锁返回 true
    const bool ok = waiter->cv.wait_for(
        lock, std::chrono::milliseconds(std::max(1, timeoutMs)),
        [&waiter] { return waiter->done; });

    if (ok) {
        // 实际的提交与 waiter 等待的提交不匹配
        if (!waiter->matched) {
            return false;
        }
        result = waiter->result;
        return true;
    }

    // ---------- 3. 超时：把自己从等待表里摘掉 ----------
    lock.unlock();
    {
        std::lock_guard<std::mutex> guard(waitMtx_);
        auto it = waiters_.find(key);
        if (it != waiters_.end() && it->second == waiter) {
            waiters_.erase(it);
        }
    }
    return false;
}

// --------------------------------------------------------
//快照
// --------------------------------------------------------
/*
┌─────────────────────────────────────────┐
│          FilePersister 快照格式          │
│                                         │
│  Magic                                  │
│  Version                                │
│  lastIncludedIndex = 200                │
│  lastIncludedTerm  = 5                  │
│                                         │
│  ┌───────────────────────────────────┐  │
│  │          KV 快照数据               │  │
│  │                                   │  │
│  │  Magic                            │  │
│  │  Version                          │  │
│  │  appliedIndex = 200               │  │
│  │  SkipList 数据                     │  │
│  │  clients_ 去重表                   │  │
│  └───────────────────────────────────┘  │
│                                         │
│  Checksum                               │
└─────────────────────────────────────────┘
外层的 lastIncludedIndex 由 Raft 管理。
内层的 appliedIndex 由 KV 状态机管理。
*/

std::string KvServer::makeSnapshot() {
    // 只在 apply 线程调用，所以 appliedIndex_ / clients_ / store_ 是一致的快照
    std::lock_guard<std::mutex> lock(stateMtx_);

    std::string out;
    appendU32(out, kSnapshotMagic);
    appendU32(out, kSnapshotVersion);
    appendU32(out, static_cast<std::uint32_t>(appliedIndex_));

    // 1. 复用 StringKVStore 自己的 dump 格式
    const std::string storeBytes = store_.dump();
    appendU64(out, static_cast<std::uint64_t>(storeBytes.size()));
    out.append(storeBytes);

    // 2. 去重表必须一起进快照：
    //    否则重启后客户端重试会被当成新请求，造成重复执行
    appendU64(out, static_cast<std::uint64_t>(clients_.size()));
    for (const auto& entry : clients_) {
        const std::string& clientId = entry.first;
        appendU32(out, static_cast<std::uint32_t>(clientId.size()));
        out.append(clientId);
        appendU64(out, static_cast<std::uint64_t>(
                           entry.second.lastRequestId));
    }

    return out;
}

bool KvServer::loadSnapshot(const std::string& data, int expectedIndex) {
    // ---------- 1. 先在锁外完整解析，失败则不影响现有状态 ----------
    std::size_t pos = 0;
    std::uint32_t magic = 0;
    std::uint32_t version = 0;
    std::uint32_t appliedIdx = 0;
    std::uint64_t storeSize = 0;

    if (!readU32(data, pos, magic) || magic != kSnapshotMagic) {
        return false;
    }
    if (!readU32(data, pos, version) || version != kSnapshotVersion) {
        return false;
    }
    if (!readU32(data, pos, appliedIdx) ||
        expectedIndex <= 0 ||
        appliedIdx != static_cast<std::uint32_t>(expectedIndex)) {
            return false;
    }
    if (!readU64(data, pos, storeSize)) {
        return false;
    }
    if (storeSize > data.size() - pos) {
        return false;
    }

    const std::string storeBytes = data.substr(pos, storeSize);
    pos += storeSize;

    std::uint64_t clientCount = 0;
    if (!readU64(data, pos, clientCount)) {
        return false;
    }

    std::unordered_map<std::string, ClientState> clients;
    for (std::uint64_t i = 0; i < clientCount; ++i) {
        std::uint32_t idLen = 0;
        if (!readU32(data, pos, idLen)) {
            return false;
        }
        if (idLen == 0 || idLen > data.size() - pos) {
            return false;
        }

        std::string clientId = data.substr(pos, idLen);
        pos += idLen;

        std::uint64_t requestId = 0;
        if (!readU64(data, pos, requestId) ||
            requestId == 0 ||
            requestId > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
            return false;
        }

        ClientState state;
        state.lastRequestId = static_cast<std::int64_t>(requestId);

        // 检查是否存在重复的客户端 id
        // emplace() 的返回值中，.second 表示是否成功插入。如果快照中出现重复的 clientId，说明快照内容不符合预期。
        if (!clients.emplace(std::move(clientId), state).second) {
            return false;
        }
    }

    // 如果还有未读取完的记录，拒绝加载
    if (pos != data.size()) {
        return false;
    }

    // ---------- 2. 全部校验通过后再原子替换 ----------
    {
        std::lock_guard<std::mutex> lock(stateMtx_);

        // 防止状态回退
        if (expectedIndex <= appliedIndex_) {
            return false;
        }

        // StringKVStore::load 内部已经实现
        // 先解析到临时跳表，成功后再 swap
        if (!store_.load(storeBytes)) {
            return false;
        }

        clients_ = std::move(clients);

        appliedIndex_ = expectedIndex;
        lastSnapshotIndex_ = appliedIndex_;
    }
    return true;
}

void KvServer::maybeSnapshot() {
    if (snapshotThreshold_ <= 0) {
        return;  // 关闭自动快照
    }

    int snapshotIndex = 0;
    {
        std::lock_guard<std::mutex> lock(stateMtx_);
        if (appliedIndex_ - lastSnapshotIndex_ < snapshotThreshold_) {
            return;
        }
        snapshotIndex = appliedIndex_;
    }

    // 交给 Raft：Raft 会持久化快照并截断 index 及之前的日志
    const std::string data = makeSnapshot();
    if (!raft_->snapshot(snapshotIndex, data)) {
        return;  // 失败就下次再试
    }

    std::lock_guard<std::mutex> lock(stateMtx_);
    lastSnapshotIndex_ = snapshotIndex;
}

// --------------------------------------------------------
//对外 RPC
// --------------------------------------------------------

void KvServer::Status(google::protobuf::RpcController*, const kvrpc::StatusArgs*,
                      kvrpc::StatusReply* reply, google::protobuf::Closure* done) {
    const auto p = raft_->progress();
    reply->set_id(nodeId_);
    reply->set_term(p.term);
    reply->set_leader(p.leader);
    reply->set_is_leader(p.isLeader);
    reply->set_last_index(p.lastIndex);
    reply->set_commit(p.commitIndex);
    reply->set_snapshot(p.snapshotIndex);
    reply->set_received_snapshot_bytes(p.receivedSnapshotBytes);
    {
        std::lock_guard<std::mutex> lock(stateMtx_);
        reply->set_applied(appliedIndex_);
    }
    reply->set_written_bytes(FilePersister::writtenBytes());
    reply->set_fsyncs(FilePersister::fsyncCalls());
    finish(done);
}

void KvServer::Get(google::protobuf::RpcController* controller,
                   const kvrpc::GetArgs* request,
                   kvrpc::GetReply* response,
                   google::protobuf::Closure* done) {
    if (controller != nullptr) {
        controller->Reset();
    }

    if (raft_ == nullptr || request == nullptr || response == nullptr) {
        if (controller != nullptr) {
            controller->SetFailed("invalid Get request");
        }
        finish(done);
        return;
    }

    // 1. 封装成 Op
    kvrpc::Op op;
    op.set_kind(kvrpc::Op::GET);
    op.set_key(request->key());
    op.set_client_id(request->client_id());
    op.set_request_id(request->request_id());

    std::string command;
    if (!op.SerializeToString(&command)) {
        response->set_code(kvrpc::GetReply::ERR_INTERNAL);
        if (controller != nullptr) {
            controller->SetFailed("serialize Get op failed");
        }
        finish(done);
        return;
    }

    // 2. 提交到 Raft
    int index = 0;
    int term = 0;
    bool isLeader = false;
    if (draining_ || !raft_->start(command, &index, &term, &isLeader)) {
        // 不是 Leader（或日志追加失败）：让客户端换节点重试
        response->set_code(kvrpc::GetReply::ERR_WRONG_LEADER);
        response->set_leader_hint(raft_->leaderId());
        finish(done);
        return;
    }
    const ProposalKey key{index, term};

    // 3. 等待该日志被 apply
    ApplyResult result;
    if (waitApplied(key, op.client_id(), op.request_id(), kRequestTimeoutMs, result) == true) {
        // 4. 填回响应
        response->set_code(static_cast<kvrpc::GetReply::Code>(result.code));
        response->set_value(std::move(result.value));
        finish(done);
        return;
    }
    // 超时：无法确定是否已提交。
    // GET 幂等，让客户端按 leader_hint 重试即可。
    response->set_code(kvrpc::GetReply::ERR_WRONG_LEADER);
    response->set_leader_hint(raft_->leaderId());
    finish(done);
}

void KvServer::PutAppend(google::protobuf::RpcController* controller,
                         const kvrpc::PutAppendArgs* request,
                         kvrpc::PutAppendReply* response,
                         google::protobuf::Closure* done) {

    if (controller != nullptr) {
        controller->Reset();
    }

    if (raft_ == nullptr || request == nullptr || response == nullptr) {
        if (controller != nullptr) {
            controller->SetFailed("invalid PutAppend request");
        }
        finish(done);
        return;
    }

    if (!request->has_op() || !validWrite(request->op())) {
        response->set_code(kvrpc::PutAppendReply::ERR_INVALID_ARGUMENT);

        finish(done);
        return;
    }

    // PutAppendArgs 里直接带 Op，原样序列化进日志即可
    const kvrpc::Op& op = request->op();

    std::string command;
    if (!op.SerializeToString(&command)) {
        response->set_code(kvrpc::PutAppendReply::ERR_INTERNAL);
        if (controller != nullptr) {
            controller->SetFailed("serialize PutAppend op failed");
        }
        finish(done);
        return;
    }

    int index = 0;
    int term = 0;
    bool isLeader = false;
    if (draining_ || !raft_->start(command, &index, &term, &isLeader)) {
        response->set_code(kvrpc::PutAppendReply::ERR_WRONG_LEADER);
        response->set_leader_hint(raft_->leaderId());
        finish(done);
        return;
    }
    ProposalKey key {index, term};

    ApplyResult result;
    if (waitApplied(key, op.client_id(), op.request_id(), kRequestTimeoutMs, result) == true) {
        response->set_code(kvrpc::PutAppendReply::OK);
        finish(done);
        return;
    }
    // 超时：客户端会用同一个 client_id + request_id 重试，
    // 服务端的去重表保证不会重复执行。
    response->set_code(kvrpc::PutAppendReply::ERR_WRONG_LEADER);
    response->set_leader_hint(raft_->leaderId());
    finish(done);
    return;
}
