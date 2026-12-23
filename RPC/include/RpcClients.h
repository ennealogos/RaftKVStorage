#pragma once

#include "EventLoop.h"
#include "EventLoopThread.h"
#include "RpcChannel.h"

#include <future>
#include <map>
#include <memory>

// 同一组出站连接共用一个 I/O 线程。调用者先停止发送并等待所有同步调用返回。
// 在 I/O 线程释放 TcpClient 和 Channel，避免析构与回调并发。
/*
RpcClients:
*/
class RpcClients {
public:
    template<class Endpoints>
    RpcClients(const Endpoints& peers, int timeoutMs)
        : thread_([this, &peers, timeoutMs](EventLoop* loop) {
            for (const auto& peer : peers) {
                channels_[peer.id] = std::make_unique<RpcChannel>(
                    loop, peer.ip, peer.port, timeoutMs);
            }
        }, "rpc-clients"), loop_(thread_.startLoop()) {}

    ~RpcClients() {
        std::promise<void> closed;
        auto done = closed.get_future();
        loop_->queueInLoop([this, &closed] {
            channels_.clear();
            // Connector 释放时可能排入清理任务，下一轮处理完再退出。
            loop_->queueInLoop([&closed] { closed.set_value(); });
        });
        done.wait();
        thread_.quit();
    }

    // 根据传入的 id，获取对应节点的 RpcChannel 的原始指针
    RpcChannel* at(int id) const { return channels_.at(id).get(); }

private:
    std::map<int, std::unique_ptr<RpcChannel>> channels_;
    EventLoopThread thread_;
    EventLoop* loop_;
};
