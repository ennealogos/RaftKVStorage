#pragma once

#include "EventLoop.h"
#include "FilePersister.h"
#include "InetAddress.h"
#include "RaftRpcTransport.h"
#include "RaftService.h"
#include "RpcProvider.h"

#include <memory>
#include <string>
#include <utility>
#include <vector>

class RaftNode {
public:
    RaftNode(EventLoop& loop, const RaftPeerEndpoint& self,
             const std::vector<RaftPeerEndpoint>& peers,
             const std::string& stateFile,
             Raft::ApplyCallback onApply)
        : loop_(loop), disk_(stateFile), transport_(peers),
          provider_(&loop, InetAddress(self.port, self.ip), "raft-" + std::to_string(self.id), 2, 0) {

        std::vector<int> ids;
        for (const auto& peer : peers) {
            ids.push_back(peer.id);
        }

        // 出站请求经过 transport 发出，回复由 worker 回调本机 Raft
        raft_ = std::make_unique<Raft>(self.id, ids, &transport_, &disk_);
        // Raft 需要 Transport 来发送请求。Transport 收到回复后需要调用 Raft。
        // 所以 transport 还需要绑定 raft
        transport_.bindRaft(raft_.get());

        // 注册日志应用回调
        raft_->setApplyCallback(std::move(onApply));

        // 入站请求经过 provider 分发到 service，再进入同一个 raft
        service_ = std::make_unique<RaftRpcService>(raft_.get());
        provider_.notifyService(service_.get());
    }

    // 返回 raft 的引用
    Raft& raft() { return *raft_; }

    // 只调用一次，阻塞至本节点的事件循环退出
    void run() {
        // 开启 RPC 监听
        provider_.start();
        // 每 10ms 驱动一次 Raft
        const auto timer = loop_.runEvery(10, [this] {
            raft_->tick(Raft::Clock::now());
        });
        // 进入事件循环
        loop_.loop();
        // 事件循环退出后取消定时器
        loop_.cancelTimer(timer);
    }

private:
    // 以声明顺序的逆序析构, provider 依赖 service，transport 的 worker 可能回调 raft
    // 因此先销毁 transport ，最后释放 raft 与 disk
    EventLoop& loop_;
    FilePersister disk_;
    std::unique_ptr<Raft> raft_;
    RaftRpcTransport transport_;
    std::unique_ptr<RaftRpcService> service_;
    RpcProvider provider_;
};
