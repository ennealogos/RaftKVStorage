#pragma once

#include <cstdint>
#include <string>
#include <vector>

struct NodeAddress {
    int id;
    std::string ip;
    std::uint16_t raftPort;
    std::uint16_t kvPort;
};

// 文件顺序决定客户端首次尝试的节点。提示和投票使用稳定的节点 ID。
std::vector<NodeAddress> readCluster(const std::string& path);
