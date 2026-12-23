#include "RaftNode.h"
#include "kv/ClusterConfig.h"
#include "kv/KvServer.h"
#include "Logger.h"

#include <algorithm>
#include <csignal>
#include <filesystem>
#include <iostream>
#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>

namespace {
// 信号处理函数只设置标记。真正的退出操作交给主线程的定时回调，避免在信号处理中加锁或等待线程。
volatile std::sig_atomic_t stopping = 0;
void stop(int) { stopping = 1; }
}

// 一个 kvNode 进程只运行一个节点。tools/cluster.py 的 Cluster.start_node() 为每个 ID 启动一次。
// 例如：kvNode config/local.conf 0 .raftkv 128
// argv[0] 是程序名，后面四项依次是配置文件、节点 ID、数据根目录、自动快照间隔。
int main(int argc, char** argv) try {
    if (argc != 5) {
        std::cerr << "usage: kvNode CONFIG NODE_ID DATA_ROOT SNAPSHOT_INTERVAL\n";
        return 2;
    }
    setLogLevel(ERROR);
    // 对端断开后再写 socket 可能产生 SIGPIPE，忽略它可避免整个节点因此退出。
    std::signal(SIGPIPE, SIG_IGN);
    std::signal(SIGTERM, stop);
    std::signal(SIGINT, stop);

    // 1. 所有进程读取同一张成员表，按 ID 找到自己的地址。以默认配置的节点 0 为例，
    // 18100 用于节点之间的 Raft RPC，18200 用于客户端的 KV RPC。
    // 读配置文件并返回每个节点的地址配置
    const auto nodes = readCluster(argv[1]);
    // 当前节点的 ID
    const int id = std::stoi(argv[2]);
    // 每应用 threshold 条日志触发一次快照，0 表示关闭自动快照。Get 和 NOOP 也占日志位置。
    const int threshold = std::stoi(argv[4]);
    // 拿到当前节点对应的地址配置
    auto self = std::find_if(nodes.begin(), nodes.end(), [id](auto& n) { return n.id == id; });
    if (self == nodes.end() || threshold < 0) throw std::invalid_argument("invalid node or snapshot interval");

    // 2. 各进程共用数据根目录，但各自保存副本。例如节点 0 只使用 .raftkv/node-0/。
    const auto dir = std::filesystem::path(argv[3]) / ("node-" + std::to_string(id));
    std::filesystem::create_directories(dir);
    // LOCK_EX 要求独占，LOCK_NB 表示拿不到锁就立即失败，防止两个实例同时改写同一份状态。
    // 特意让文件描述符保持打开直到进程退出。即使上次被强杀后 lock 文件还在，内核锁也已释放。
    int lock = ::open((dir / "lock").c_str(), O_CREAT | O_CLOEXEC | O_RDWR, 0600);
    if (lock < 0 || ::flock(lock, LOCK_EX | LOCK_NB) != 0)
        throw std::runtime_error("cannot lock " + dir.string());

    // 3. 过滤掉自己。节点 0 只向节点 1、2 的 Raft 端口发送投票、日志和快照请求。
    std::vector<RaftPeerEndpoint> peers;
    for (const auto& n : nodes)
        if (n.id != id) peers.push_back({n.id, n.ip, n.raftPort});

    // 4. 把两个服务接到同一个主事件循环。RaftNode 内部组装磁盘、节点间通信和 Raft 核心。
    // 最后的 {} 表示暂时没有应用回调，下面构造出 KvServer 后再注册。
    EventLoop loop;
    RaftNode node(loop, {id, self->ip, self->raftPort}, peers, (dir / "state").string(), {});
    // kv 借用 node 持有的同一个 Raft 对象。声明顺序保证退出时先析构 kv，再析构 node。
    KvServer kv(id, &node.raft(), threshold);
    // start() 先注册回调，让待恢复的快照等消息入队，再启动独立的 apply 线程按序处理。
    // 它不会等待快照全部应用完毕。客户端的 Get 和写请求也必须排到相应的日志位置执行。
    kv.start();

    // 这里的 provider 专门接待客户端。4 个工作线程执行业务，0 个额外 I/O 线程表示复用主循环。
    // RaftNode 内还有一个独立的 Raft RPC 工作池，KV 请求等待提交时仍能处理投票和复制。
    RpcProvider provider(&loop, InetAddress(self->kvPort, self->ip), "kv", 4, 0);
    provider.notifyService(&kv);
    provider.start();
    // 5. 新 Leader 主动提出一条本任期的空操作。NOOP 不修改键值，但占一个日志位置。
    // 它获得多数派确认后，可以带动之前的日志一起提交，重启后即使没有新写入也能推进重放。
    kvrpc::Op noop;
    noop.set_kind(kvrpc::Op::NOOP);
    int announcedTerm = 0;
    // 此处只是注册每 20 ms 执行的回调。等下面 node.run() 进入事件循环后才会触发。
    loop.runEvery(20, [&] {
        if (stopping) {
            loop.quit();
            return;
        }
        const auto p = node.raft().progress();  // 返回节点状态
        // start() 接受提案时通过第三个参数写回任期，同一任期后续检查便不会重复提 NOOP。
        // announcedTerm 只记录已提案的任期，不能用来判断这条日志是否已经提交。
        if (p.isLeader && p.term != announcedTerm)
            node.raft().start(noop.SerializeAsString(), nullptr, &announcedTerm, nullptr);
    });

    // 6. RaftNode::run() 开启 Raft 端口监听，注册另一个 10 ms 定时器驱动 Raft::tick()，
    // 再进入 loop.loop() 处理网络和定时事件。正常运行期间主线程会一直停留在这个调用中。
    node.run();

    // 7. 收到 SIGTERM 或 SIGINT 后，上面的定时回调让循环退出，主线程才会走到这里。
    // 先唤醒等待提交结果的 KV 请求。返回时按声明逆序析构，provider 等工作线程退出，
    // kv 停止 apply 线程，随后才释放 node 和 loop。
    kv.beginShutdown();
    return 0;
} catch (const std::exception& e) {
    std::cerr << "kvNode: " << e.what() << '\n';
    return 1;
}
