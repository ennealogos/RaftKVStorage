#include "kv/ClusterConfig.h"

#include <arpa/inet.h>
#include <fstream>
#include <set>
#include <sstream>
#include <stdexcept>

// 读取配置文件，然后返回每个节点的地址配置（NodeAddress: id, ip, raftPort, kvPort）
std::vector<NodeAddress> readCluster(const std::string& path) {
    std::ifstream file(path);
    if (!file) throw std::runtime_error("cannot open " + path);
    std::vector<NodeAddress> nodes;
    std::set<int> ids;
    std::set<std::pair<std::string, int>> addresses;
    std::string line;
    int number = 0;
    while (std::getline(file, line)) {
        ++number;
        std::istringstream row(line.substr(0, line.find('#')));
        row >> std::ws;
        if (row.eof()) continue;
        int id, raft, kv;
        std::string ip, extra;
        in_addr addr{};
        if (!(row >> id >> ip >> raft >> kv) || (row >> extra) ||
            id < 0 || !ids.insert(id).second || inet_pton(AF_INET, ip.c_str(), &addr) != 1 ||
            raft <= 0 || raft > 65535 || kv <= 0 || kv > 65535 ||
            !addresses.emplace(ip, raft).second || !addresses.emplace(ip, kv).second) {
            throw std::runtime_error("invalid node or duplicate endpoint at " + path +
                                     ":" + std::to_string(number));
        }
        nodes.push_back({id, ip, static_cast<uint16_t>(raft), static_cast<uint16_t>(kv)});
    }
    if (file.bad() || nodes.empty()) throw std::runtime_error("invalid cluster " + path);
    return nodes;
}
