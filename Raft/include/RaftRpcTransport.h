#pragma once

#include "Raft.h"
#include "Transport.h"

#include "RpcClients.h"
#include "raft.pb.h"

#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>



// Raft 节点 的 RPC 地址（不存在向自己发送）
struct RaftPeerEndpoint {
    int id = 0;
    std::string ip = "127.0.0.1";
    std::uint16_t port = 0;
};

// 把 Transport 映射到真实 RPC。
//
// 线程模型：
//   - Raft 持锁调用 sendXxx() 时只把任务放进该 peer 的槽位，立即返回；
//   - 每个 peer 一个 worker 线程，串行执行阻塞式 RpcChannel::CallMethod；
//   - RPC 返回后在 worker 线程里回调 Raft::onXxxReply()，由 Raft 自己加锁。
//
// 生命周期：必须先构造 transport、再构造 Raft、最后 bindRaft()。
class RaftRpcTransport final : public Transport {
public:
    explicit RaftRpcTransport(std::vector<RaftPeerEndpoint> peers, int rpcTimeoutMs = 500);
    ~RaftRpcTransport() override;

    // 禁止拷贝构造和拷贝赋值
    RaftRpcTransport(const RaftRpcTransport&) = delete;
    RaftRpcTransport& operator=(const RaftRpcTransport&) = delete;

    // 绑定 raft 节点
    void bindRaft(Raft* raft) noexcept { raft_ = raft; }

    // ---------- 出站：Raft 锁内调用，只入队 ----------
    void sendRequestVote(int from, int to, const RequestVoteArgs& args) override;
    void sendAppendEntries(int from, int to, const AppendEntriesArgs& args) override;
    void sendInstallSnapshot(int from, int to, const InstallSnapshotArgs& args) override;

    // ---------- 入站回复：真实 RPC 由 RaftService 的 done->Run() 完成 ----------
    // 这里保持空实现。若误用 Raft::onXxx() 作为服务端入口，回复会丢失。
    void sendRequestVoteReply(int, int, const RequestVoteReply&) override {}
    void sendAppendEntriesReply(int, int, const AppendEntriesReply&) override {}
    void sendInstallSnapshotReply(int, int, const InstallSnapshotReply&) override {}


private:
    class PeerWorker;

    // 把任务放进节点的任务槽；新任务直接覆盖旧任务
    void post(int peer, std::function<void()> task);

    void workerLoop(PeerWorker& worker);

    Raft* raft_ = nullptr; // 绑定的 raft 节点
    RpcClients clients_;
    std::map<int, std::unique_ptr<raftrpc::RaftService::Stub>> stubs_;

    std::mutex mu_;
    std::condition_variable cv_;
    bool stopping_ = false;
    // key：对端节点 id，value：PeerWorker：一个专属线程 + 一个待发任务槽
    std::map<int, std::unique_ptr<PeerWorker>> workers_;
};
