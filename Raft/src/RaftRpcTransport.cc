#include "RaftRpcTransport.h"

#include "RpcController.h"

#include "EventLoop.h"
#include "EventLoopThread.h"

#include <thread>
#include <utility>

// ============================================================
// 每个 peer 一个 worker，槽位只保留最新一个待发任务
// ============================================================

class RaftRpcTransport::PeerWorker {
public:
    explicit PeerWorker(int id) : peerId(id) {}

    ~PeerWorker() {
        if (thread.joinable()) {
            thread.join();
        }
    }

    int peerId; // 线程对应的节点 id
    std::function<void()> task; // 线程待处理的任务
    bool hasTask = false;
    std::thread thread; // 线程
};

RaftRpcTransport::RaftRpcTransport(std::vector<RaftPeerEndpoint> peers, int rpcTimeoutMs)
: rpcTimeoutMs_(rpcTimeoutMs) {
    // 在 IO 线程之内创建 channel
    // TcpClient / Connector 的构造会触碰 EventLoop 的 Channel 注册，
    // 必须在 loop 线程执行才安全。
    // EventLoopThread::threadFunc 会先执行这个回调，再唤醒 startLoop，
    // 所以 startLoop() 返回时 channels_ 必然已就绪。
    ioThread_ = std::make_unique<EventLoopThread> ([this, peers] (EventLoop* loop) {
        for (const RaftPeerEndpoint& peer : peers) {
            auto channel = std::make_unique<RpcChannel>(loop, peer.ip, peer.port, rpcTimeoutMs_);
            stubs_[peer.id] = std::make_unique<raftrpc::RaftService::Stub>(channel.get()); // 传入原始指针
            channels_[peer.id] = std::move(channel);
        }
    }, "raft-rpc-io");

    // 主线程调用，启动子线程并阻塞等待子线程loop创建完成
    ioThread_->startLoop();

    for (const RaftPeerEndpoint& peer : peers) {
        auto worker = std::make_unique<PeerWorker>(peer.id);

        PeerWorker* raw = worker.get();
        worker->thread = std::thread([this, raw] {workerLoop(*raw); });
        workers_[peer.id] = std::move(worker);
    }
}

RaftRpcTransport::~RaftRpcTransport() {
    {
        std::lock_guard<std::mutex> lock(mu_);
        stopping_ = true;
    }
    cv_.notify_all();

    // 等待 worker 退出 （最坏等一个 rpcTimeoutMs）
    for (auto& entry : workers_) {
        PeerWorker& worker = *entry.second;
        if (worker.thread.joinable()) {
            worker.thread.join();
        }
    }
    workers_.clear();
    // 之后由成员逆序析构完成：
    // stubs_ -> channels_ -> ioThread_
    // channels_ 析构时会调用 client_->stop()，此时 ioThread_ 还活着。
}

// ============================================================
// 入队：同 peer 只保留最新任务
// ============================================================
// 将任务放入负责对应节点的工作线程
void RaftRpcTransport::post(int peer, std::function<void()> task) {
    {
        std::lock_guard<std::mutex> lock(mu_);

        if (stopping_) return;

        auto it = workers_.find(peer); // 找到负责目标节点的worker
        if (it == workers_.end() || it->second == nullptr) return;

        PeerWorker& worker = *it->second;

        // 覆盖旧任务：AppendEntries / RequestVote / InstallSnapshot 都幂等，
        // 丢弃尚未执行的旧请求不会影响正确性，只会让最新状态尽快发出。
        worker.task = std::move(task);
        worker.hasTask = true;
    }

    cv_.notify_all();
}

void RaftRpcTransport::workerLoop(PeerWorker& worker) {
    while (true) {
        std::function<void()> task;

        {
            std::unique_lock<std::mutex> lock(mu_);

            cv_.wait(lock, [this, &worker] {
                return stopping_ || worker.hasTask;
            });

            if (stopping_) {
                return;
            }

            task = std::move(worker.task);
            worker.task = nullptr;
            worker.hasTask = false;
        }
        // 执行任务
        task();
    }
}

// ---------------------------------------------
// RequestVote
// ---------------------------------------------
/*
【客户端 node A】                              【服务端 node B】
stubs_[to]->RequestVote(...)
  └─ RaftService_Stub::RequestVote
       └─ channel_->CallMethod(...)
            ├─ 序列化 + request_id
            └─ TCP ────────────────────────→ TcpServer 收到帧
                                             RpcProvider::dispatch()
                                               ├─ 按 service_name 查表
                                               ├─ 按 method_name 查表
                                               └─ service->CallMethod(...)   反射
                                                    └─ RaftRpcService::RequestVote
                                                         ├─ handleRequestVote()
                                                         └─ done->Run() → sendResponse()
            ←───────────────────────────────── TCP 回帧
       └─ onMessage 用 request_id 唤醒
       └─ response.ParseFromString()
  └─ 返回
*/
void RaftRpcTransport::sendRequestVote(int from, int to, const RequestVoteArgs& args) {
    (void)from;
    // candidate_id 已经在 args 里
    post(to, [this, to, args] {

        raftrpc::RequestVoteArgs request; // protobuf 对象
        request.set_term(args.term);
        request.set_candidate_id(args.candidateId);
        request.set_last_log_index(args.lastLogIndex);
        request.set_last_log_term(args.lastLogTerm);

        auto stubIt = stubs_.find(to);
        if (stubIt == stubs_.end() || stubIt->second == nullptr) return;

        RpcController controller;
        raftrpc::RequestVoteReply response;

        // stub 就是RaftService 客户端，由 protobuf 生成
        // 其内部调用 channel_->CallMethod(descriptor()->method(0), controller, request, response, done);
        // 项目中实现的是服务端
        stubIt->second->RequestVote(&controller, &request, &response, nullptr);

        // 网络失败 / 超时：不回调。
        // 竞选者会因选举超时重新发起新一轮选举。
        if (controller.Failed()) {
            return;
        }

        RequestVoteReply reply;
        reply.term = response.term();
        reply.voteGranted = response.vote_granted();

        if (raft_ != nullptr) {
            raft_->onRequestVoteReply(to, reply); // 处理回复
        }
    });
}

// ---------------------------------------------
// AppendEntries
// ---------------------------------------------
void RaftRpcTransport::sendAppendEntries(int from, int to, const AppendEntriesArgs& args) {
    (void)from;
    // args 按值捕获：Raft 调用 sendXxx 时持有 mu_，返回后 args 可能失效，
    // 必须把内容完整复制到任务里。
    post(to, [this, to, args] {
        raftrpc::AppendEntriesArgs request;
        request.set_term(args.term);
        request.set_leader_id(args.leaderId);
        request.set_prev_log_index(args.prevLogIndex);
        request.set_prev_log_term(args.prevLogTerm);
        request.set_leader_commit(args.leaderCommit);

        for (const LogEntry& entry : args.entries) {
            raftrpc::LogEntry* item = request.add_entries();
            item->set_term(entry.term);
            item->set_index(entry.index);
            item->set_command(entry.command);
        }

        auto stubIt = stubs_.find(to);
        if (stubIt == stubs_.end() || stubIt->second == nullptr) {
            return;
        }

        RpcController controller;
        raftrpc::AppendEntriesReply response;

        stubIt->second->AppendEntries(&controller, &request, &response, nullptr);

        // 失败不回包：Raft 的 pendingAppend_ 到期后会自动重发。
        if (controller.Failed()) {
            return;
        }

        // 解析回复（从 protobuf 中解析）
        AppendEntriesReply reply;
        reply.term = response.term();
        reply.success = response.success();
        reply.conflictTerm = response.conflict_term();
        reply.conflictIndex = response.conflict_index();
        reply.matchIndex = response.match_index();

        if (raft_ != nullptr) {
            raft_->onAppendEntriesReply(to, reply);
        }
    });
}

// ---------------------------------------------
// InstallSnapshot
// ---------------------------------------------
void RaftRpcTransport::sendInstallSnapshot(int from,
                                           int to,
                                           const InstallSnapshotArgs& args) {
    (void)from;

    post(to, [this, to, args] {
        // args -> request
        raftrpc::InstallSnapshotArgs request;
        request.set_term(args.term);
        request.set_leader_id(args.leaderId);
        request.set_last_included_index(args.lastIncludeIndex);
        request.set_last_included_term(args.lastIncludeTerm);
        request.set_data(args.data);

        // 初版一次性发送整份快照
        request.set_offset(0);
        request.set_done(true);

        auto stubIt = stubs_.find(to);
        if (stubIt == stubs_.end() || stubIt->second == nullptr) {
            return;
        }

        RpcController controller;
        raftrpc::InstallSnapshotReply response;

        stubIt->second->InstallSnapshot(&controller, &request, &response, nullptr);

        if (controller.Failed()) {
            return;
        }

        // response -> reply
        InstallSnapshotReply reply;
        reply.term = response.term();
        reply.success = response.success();
        reply.matchIndex = response.match_index();

        if (raft_ != nullptr) {
            raft_->onInstallSnapshotReply(to, reply);
        }
    });
}
