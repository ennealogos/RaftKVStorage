#pragma once

#include "Raft.h"
#include "StringKVStore.h"

#include "kv.pb.h"

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>

// KV 状态机：把 Raft 日志应用到 StringKVStore，并对外提供 KvService。
//
// 线程模型：
//   - applyThread_ 是唯一修改 store_ / clients_ 的线程；
//   - Raft 的 applyCallback 在 Raft 持锁时被调用，只负责把 ApplyMsg 入队；
//   - Get / PutAppend 运行在 RpcProvider 的工作线程里，通过 waitApplied() 等待结果。
class KvServer final : public kvrpc::KvService {
public:
    // nodeId 仅用于日志/调试；snapshotThreshold <= 0 表示关闭自动快照
    KvServer(int nodeId, Raft* raft, int snapshotThreshold = 1000);
    ~KvServer() override;

    // 注册 applyCallback 并启动  apply 线程
    void start();
    // 停止 apply 线程并解除 Raft 回调
    void stop();

    // 读请求。初版 GET 也走 Raft 日志，保证线性一致。
    void Get(google::protobuf::RpcController* controller,
             const kvrpc::GetArgs* request,
             kvrpc::GetReply* response,
             google::protobuf::Closure* done) override;

    // 写请求。命令序列化后提交到 Raft，按 client_id + request_id 去重。
    void PutAppend(google::protobuf::RpcController* controller,
                   const kvrpc::PutAppendArgs* request,
                   kvrpc::PutAppendReply* response,
                   google::protobuf::Closure* done) override;

private:
    // 测试访问器：用于验证等待表/结果缓存的内部状态并精确控制换主时序
    friend struct KvServerTestPeer;

    // 单条命令执行完的结果；code 沿用 kvrpc::GetReply::Code 的取值
    struct ApplyResult {
        int32_t code = 0;
        std::string value;
    };

    // 增加 clientId 与 requestId 用于 waiter 的防御性校验
    struct CachedResult {
        ApplyResult result;
        std::string clientId;
        std::int64_t requestId = 0;
    };

    // 一个客户端的去重状态
    struct ClientState {
        int64_t lastRequestId = 0;  // 已执行过的最大 request_id
        ApplyResult lastResult; // 该请求的返回值，用于重复请求直接回放
    };

    // 一个正在等待某个 index 被 apply 的 RPC 线程
    struct Waiter {
        std::mutex mtx;
        std::condition_variable cv;
        bool done = false;
        ApplyResult result;

        // 用于校验实际提交的是否是 waiter 等待的提案
        bool matched = false;
        int term = 0;
        std::string clientId;
        std::int64_t requestId = 0;
    };

    struct ApplyItem {
        ApplyMsg msg;
    };

    struct ProposalKey {
        int index = 0;
        int term = 0;

        bool operator==(const ProposalKey& other) const noexcept {
            return index == other.index && term == other.term;
        }
    };

    // 为每次提案生成唯一 hash key，用于计算 ProposalKey 在 map 中的桶号
    struct ProposalKeyHash {
        std::size_t operator() (const ProposalKey& key) const noexcept {
            const std::uint64_t hi =
                static_cast<std::uint32_t>(key.index);
            const std::uint64_t lo =
                static_cast<std::uint32_t>(key.term);
            return std::hash<std::uint64_t>{}((hi << 32) | lo);
        }
    };

    // apply 线程主循环：从 queue_ 取 ApplyMsg 并处理
    void applyLoop();
    // 处理单条 ApplyMsg：可能是普通命令，也可能是快照
    void applyOne(const ApplyMsg& msg);

    // 执行一条命令并修改 store_。
    // 约定：调用方必须持有 stateMtx_（只有 apply 线程会调用）。
    // 增加 ApplyMsg 是为了再遇到非法命令时能记录对应的日志索引
    ApplyResult execute(const kvrpc::Op& op, const ApplyMsg& msg);

    // 等待 index 被 apply，最多 timeoutMs 毫秒。
    // 返回 true 表示 result 有效；false 表示超时。
    bool waitApplied(const ProposalKey& key,
                    const std::string& clientId,
                    std::int64_t requestId,
                    int timeoutMs,
                    ApplyResult& result);

    // 把 store_ + clients_ + appliedIndex_ 序列化成快照字节
    std::string makeSnapshot();

    // 加载快照并验证快照索引
    // 用快照字节覆盖本地状态；解析失败时保持原状态不变
    bool loadSnapshot(const std::string& data, int expectedIndex);

    // 判断是否需要生成快照，需要则调用 raft_->snapshot()
    void maybeSnapshot();
    // 返回快照阈值
    int snapshotThreshold() const { return snapshotThreshold_; }

    // 错误处理函数
    // 状态机遇到不可恢复错误，记录日志并终止进程
    [[noreturn]] void failApply (const ApplyMsg& msg, const char* reason) const;

    // 单次 RPC 等待 apply 的超时时间
    static constexpr int kRequestTimeoutMs = 3000;
    // appliedResults_ 的缓存上限，防止无限增长
    static constexpr std::size_t kMaxCachedResults = 1024;

    Raft* raft_ = nullptr;
    int nodeId_ = -1;

    StringKVStore store_; // 跳表数据库


    std::thread applyThread_;
    std::atomic<bool> running_ {false};

    // ---- apply 队列（Raft 回调 → apply 线程） ----
    std::mutex queueMtx_;
    std::condition_variable queueCv_;
    std::deque<ApplyMsg> queue_;

    // ---- 状态机状态；只由 apply 线程修改 ----
    mutable std::mutex stateMtx_;
    int appliedIndex_ = 0;
    int lastSnapshotIndex_ = 0;
    int snapshotThreshold_ = 1000;
    std::unordered_map<std::string, ClientState> clients_;

    // ---- 请求等待表（RPC 线程 ↔ apply 线程） ----
    std::mutex waitMtx_;
    std::unordered_map<ProposalKey, std::shared_ptr<Waiter>, ProposalKeyHash>
        waiters_;
    std::unordered_map<ProposalKey, CachedResult, ProposalKeyHash>
        appliedResults_;
};
