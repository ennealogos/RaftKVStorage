# RaftKVStorage

用 C++20 实现的单 Raft Group 分布式键值存储。三个独立进程通过 TCP 和 Protobuf RPC 通信，每个节点都有自己的日志、快照、去重表和跳表。支持 `Get`、`Put`、`Append`。读写都经过 Raft 提交，便于观察一致性和持久化成本。

[验收与复现](#验收与复现) · [故障测试](tools/fault_test.py) · [性能基线脚本](tools/benchmark.py)

## 本机快速演示

需要 Linux、支持 C++20 的编译器、CMake 3.22+、Protobuf 编译器和开发库、Python 3.9+。完整集群需要 [NetLib](https://github.com/ennealogos/NetLib) 子模块的读取权限。已检出子模块的工作区可以跳过第一条命令。

```bash
git submodule update --init --recursive
cmake -S . -B build/delivery -DCMAKE_BUILD_TYPE=Release
cmake --build build/delivery --parallel 2
python3 tools/cluster.py start

build/delivery/Raft/kvctl config/local.conf put city Bei
build/delivery/Raft/kvctl config/local.conf append city jing
build/delivery/Raft/kvctl config/local.conf get city
python3 tools/cluster.py status
python3 tools/cluster.py restart
build/delivery/Raft/kvctl config/local.conf get city
python3 tools/cluster.py stop
```

两次读取都应返回 `Beijing`。脚本按节点状态等待选举，停止时发送 SIGTERM 并保留数据。默认目录为 `.raftkv/node-<id>/`，日志在 `.raftkv/<id>.log`。指定 `--data`、`--config` 或 `--bin` 后各条管理命令需沿用相同参数。勿用相同目录启动不同成员配置。

[配置文件](config/local.conf) 每行依次是节点 ID、IPv4、Raft 端口、KV 端口。默认只监听本机，面向可信开发环境，未实现 TLS、身份认证或动态成员变更。单独启动一个节点的命令为 `build/delivery/Raft/kvNode config/local.conf 0 .raftkv 128`，末尾数字指每应用 128 条日志生成一份快照，0 关闭自动快照。

`status` 列出 PID、任期、Leader、末条日志索引 `last`、提交索引 `commit`、KV 执行索引 `applied` 和快照索引 `snapshot`。这是本机诊断采样，业务读请用 `get`。

## 验收与复现

```bash
ctest --test-dir build/delivery --output-on-failure
python3 tools/fault_test.py --seed 721 --rounds 5
python3 tools/history.py artifacts/history-721.json
python3 tools/benchmark.py --seed 721 --fault-rounds 5
```

测试与基线各自创建临时目录和回环端口，退出后自动回收节点。测试无需提前启动演示集群。操作历史和性能报告默认写入 `artifacts/`，可传入 `--out` 指定其他目录。复用相同目录和种子会覆盖旧记录。固定种子重现操作选择和故障触发计数，线程调度、选举结果和每次耗时会变化。原始历史可离线重新检查。

没有 NetLib 权限时，以下命令可以独立构建 Protobuf、存储、Raft 核心、KV 状态机并运行历史检查器自测。完整 TCP 运行需要子模块。

```bash
cmake -S . -B build/core -DRAFTKV_WITH_NETLIB=OFF
cmake --build build/core --parallel 2
ctest --test-dir build/core --output-on-failure
```

## 按一条 Append 理解代码

1. [kvctl](Raft/apps/kvctl.cpp) 调用 [Clerk](Raft/src/kv/Clerk.cc)。每个 Clerk 有一个 UUID，串行分配递增请求号。遇到断连或换主时按提示切换节点，每轮尝试所有节点后随机退避。
2. [节点入口](Raft/apps/kvNode.cpp) 组装 [RaftNode](Raft/include/RaftNode.h) 与 [KvServer](Raft/src/kv/KvServer.cc)。Raft 和 KV 分端口、分工作线程池，等待提交的 KV 请求不会占用投票线程。
3. Leader 调用 [Raft::start](Raft/src/Raft.cc) 追加日志，先持久化，再由 [RaftRpcTransport](Raft/src/RaftRpcTransport.cc) 发往其他节点。当前任期日志获得多数派确认后推进提交。新 Leader 每个任期主动提交一次 NOOP，帮助重启后重放旧日志。
4. KV 线程顺序应用日志，按客户端 ID 和请求号去重。等待者同时匹配索引、任期和请求身份，避免换主后同一索引的另一条命令唤醒旧请求。快照同时保存数据和去重表。
5. [故障测试](tools/fault_test.py) 用 TCP 代理丢掉一个完整响应，比较重试前后 Op 的字节，最后读回数据确认追加只执行了一次。[历史检查器](tools/history.py) 按键搜索满足真实时间顺序和 KV 语义的执行顺序。

### 写超时的处理

单次 RPC 上限 400 ms，默认一次逻辑调用的重试预算 8 s。写超时后结果未知，原 Clerk 保留请求，新操作返回 `PENDING_WRITE`。调用 `retryPending()` 或在同一个 `kvctl config/local.conf session` 进程中输入 `retry` 可继续使用原编号。会话模式每行输入一条命令，响应中的 `hex` 是值的十六进制编码。一次性命令每次创建新会话，客户端退出后没有持久保存请求身份，不能用新的 Append 命令盲目重试超时写。

每个客户端只保留一个写入进度，使用不同 Clerk 实现并发。客户端数量持续增长时去重表也会增长。此版本全量重写持久化状态，Get 同样写日志。长日志、超大值、快照分块和客户端会话回收属于后续优化范围。
