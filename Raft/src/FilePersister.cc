#include "FilePersister.h"

#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <limits>
#include <string>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>
#include <charconv>
#include <filesystem>
#include <string_view>
#include <system_error>
#include <vector>

// 匿名命名空间的工具类与函数
namespace {
std::atomic<std::uint64_t> totalBytes{0}, totalSyncs{0};

int countedFsync(int fd) {
    totalSyncs.fetch_add(1, std::memory_order_relaxed);
    return ::fsync(fd);
}

constexpr char kMagic[] = "RFTSTATE"; // 魔数
constexpr std::size_t kMagicLen = sizeof(kMagic) - 1;
constexpr std::uint32_t kVersion = 1;

constexpr char kSnapshotMagic[] = "RFTSNAP1";
constexpr std::size_t kSnapshotMagicLen = sizeof(kSnapshotMagic) - 1;
constexpr std::uint32_t kSnapshotVersion = 1;

// 追加 32 无符号整数到 string 中
void appendU32(std::string& out, std::uint32_t value) {
    out.push_back(static_cast<char>((value >> 24) & 0xff));
    out.push_back(static_cast<char>((value >> 16) & 0xff));
    out.push_back(static_cast<char>((value >> 8) & 0xff));
    out.push_back(static_cast<char>(value & 0xff));
}

// 追加 32 有符号整数到 string 中
void appendI32 (std::string& out, int value) {
    appendU32(out, static_cast<std::uint32_t>(value));
}

// 追加 string 2 到 string 1 中，2 的大小不能超过 size_t 的最大大小
bool appendString (std::string& out, const std::string& value) {
    if (value.size() > static_cast<std::size_t>(std::numeric_limits<std::uint32_t>::max())) {
        return false;
    }

    appendU32(out, static_cast<std::uint32_t>(value.size()));
    out.append(value);
    return true;
}

// 计算 data 的校验和，用于后续检查数据是否有损坏
std::uint32_t fnv1a(const char* data, std::size_t size) {
    std::uint32_t hash =  2166136261u;
    for (std::size_t i = 0; i < size; ++i) {
        hash ^= static_cast<unsigned char>(data[i]);
        hash *= 16777619u;
    }
    return hash;
}

// 从 data 的 offset 处开始读取 32位无符号整数
bool readU32At(const std::string& data, std::size_t offset, std::uint32_t* value) {
    // 非法的存储介质（value），偏移量越界，数据残缺
    if (value == nullptr || offset > data.size() || data.size() - offset < 4) {
        return false;
    }

    *value = (static_cast<std::uint32_t>(
             static_cast<unsigned char>(data[offset])) << 24) |
        (static_cast<std::uint32_t>(
             static_cast<unsigned char>(data[offset + 1])) << 16) |
        (static_cast<std::uint32_t>(
             static_cast<unsigned char>(data[offset + 2])) << 8) |
        static_cast<std::uint32_t>(
            static_cast<unsigned char>(data[offset + 3]));

    return true;
}

// 提前声明：writeAtomic/readWholeFile 定义在辅助函数之前。
bool writeAll(int fd, const std::string& data);
bool readAll(int fd, std::string* data);
std::string parentDirectory(const std::string& path);
bool syncDirectory(const std::string& directory);

// 原子写入
bool writeAtomic(const std::string& path, const std::string& data) {
    // 临时文件路径
    const std::string tmpPath = path + ".tmp";
    // 打开文件
    const int fd = ::open(tmpPath.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) {
        return false;
    }

    // 尝试一次性写入
    bool ok = writeAll(fd, data);

    // 如果写入成功，将其刷新到磁盘
    if (ok && countedFsync(fd) != 0) {
        ok = false;
    }
    // 关闭文件
    if (::close(fd) != 0) {
        ok = false;
    }
    // 写入失败或关闭失败，删除该文件
    if (!ok) {
        ::unlink(tmpPath.c_str());
        return false;
    }

    // 重命名临时文件，用其替代就文件
    if (::rename(tmpPath.c_str(), path.c_str()) != 0) {
        // 失败删除临时文件
        ::unlink(tmpPath.c_str());
        return false;
    }
    // 将其替代后的文件的信息更新到父目录的磁盘状态中
    return syncDirectory(parentDirectory(path));

}

// 读取整个文件
bool readWholeFile(const std::string& path, std::string* data) {
    if (data == nullptr) {
        return false;
    }

    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        return false;
    }

    bool ok = readAll(fd, data);
    if (::close(fd) != 0) {
        ok = false;
    }
    return ok;
}

class Reader {
public:
    Reader(const std::string& data, std::size_t offset)
        : data_(data), offset_(offset) {}

    // 从 data_ 中读取32位无符号整数到 value 中，并移动光标
    bool readU32(std::uint32_t* value) {
        if (!readU32At(data_, offset_, value)) {
            return false;
        }
        offset_ += 4;
        return true;
    }

    bool readI32(int* value) {
        std::uint32_t raw = 0;
        if (!readU32(&raw)) {
            return false;
        }
        *value = static_cast<std::int32_t>(raw);
        return true;
    }

    // 根据开始的32位无符号整数确定本次读取 string 的大小，然后将其读取到传入的 string（指针）中
    bool readString(std::string* value) {
        std::uint32_t size = 0;
        if (!readU32(&size)) {
            return false;
        }
        if (offset_ > data_.size() || size > data_.size() - offset_) {
            return false;
        }

        value->assign(data_.data() + offset_, static_cast<std::size_t>(size));
        offset_ += size;
        return true;
    }

    // 判断光标是否到达了末尾
    bool atEnd() const {
        return offset_ == data_.size();
    }

private:
    const std::string& data_; // Reader 存储的数据
    std::size_t offset_ = 0; // 读取光标
};

// 将 data 一次性写入 fd 中，遇到错误返回 false
bool writeAll (int fd, const std::string& data) {
    std::size_t offset = 0;

    while (offset < data.size()) {
        const ssize_t written = ::write(fd, data.data() + offset, data.size() - offset);
        if (written < 0) {
            // 系统调用被信号中断了，这次调用没有完成，但通常可以安全地重试
            if (errno == EINTR) {
                continue;
            }
            return false;
        }

        if (written == 0) {
            return false;
        }
        totalBytes.fetch_add(written, std::memory_order_relaxed);
        offset += static_cast<std::size_t> (written);
    }
    return true;
}

// 从 fd 中一次性读入全部数据，失败返回 false
bool readAll (int fd, std::string* data) {
    struct stat info {};

    if (::fstat(fd, &info) != 0 || info.st_size < 0) {
        return false;
    }

    data->resize(static_cast<std::size_t>(info.st_size));
    std::size_t offset = 0;

    while (offset < data->size()) {
        const ssize_t n = ::read(fd, data->data() + offset, data->size() - offset);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }

        if (n == 0) {
            return false;
        }
        offset += static_cast<std::size_t>(n);
    }
    return true;
}

// 返回上级目录的路径
std::string parentDirectory(const std::string& path) {
    const std::size_t slash = path.find_last_of('/');

    if (slash == std::string::npos) {
        return ".";
    }
    if (slash == 0) {
        return "/";
    }
    return path.substr(0, slash);
}

// 把“目录项变更”真正刷到磁盘，保证 rename() 这种操作在崩溃后仍然有效。
bool syncDirectory(const std::string& directory) {
    const int fd = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY);
    if (fd < 0) {
        return false;
    }
    /*
    对目录调用 fsync，会把目录的元数据变更刷到磁盘
    例如：文件创建、删除、rename() 造成的目录项变化
    */
    const bool ok = countedFsync(fd) == 0;
    ::close(fd);
    return ok;
}
} // namespace

std::string FilePersister::snapshotPath(const SnapshotMeta& meta) const {
    return path_ + ".snapshot." + std::to_string(meta.lastIncludedIndex) + "." +
            std::to_string(meta.lastIncludedTerm);
}

std::uint64_t FilePersister::writtenBytes() { return totalBytes.load(); }
std::uint64_t FilePersister::fsyncCalls() { return totalSyncs.load(); }

FilePersister::FilePersister(std::string path) 
    : path_(std::move(path)) {}

bool FilePersister::exists() const {
    if (path_.empty()) {
        return false;
    }

    struct stat info {};
    if (::stat(path_.c_str(), &info) == 0) {
        return true;
    }

    // 只有“路径不存在”才表示新节点；权限等错误应让 load 失败，
    // 从而避免启动时静默丢弃已有状态。
    return errno != ENOENT && errno != ENOTDIR;
}

// 将 PersistentState 保存到 path_ 指定的文件中
/* 
流程：
write(temp) // 一次性写入到临时文件
fsync(temp)        // 临时文件内容持久
rename(temp, target) // 重命名临时文件来替代旧文件
fsync(parent dir)  // 临时文件名/目录项持久

格式：
magic[8]          "RFTSTATE"
version[4]        1
currentTerm[4]
votedFor[4]
snapshotIndex[4]
snapshotTerm[4]
logCount[4]
repeat logCount:
    term[4]
    index[4]
    commandSize[4]
    command[commandSize]
checksum[4]       FNV-1a，覆盖前面所有字节
*/
bool FilePersister::save (const RaftState& state) {
    
    // 保证路径有效，且 logs 的大小没有超出限制（uint32 的最大值）
    if (path_.empty() || state.logs.size() > static_cast<std::size_t>(std::numeric_limits<std::uint32_t>::max())) {
        return false;
    }

    std::string payload;
    payload.append(kMagic, kMagicLen); // 先添加魔数
    appendU32(payload, kVersion); // 追加版本号
    appendI32(payload, state.currentTerm); // 节点当前任期
    appendI32(payload, state.votedFor); // 为谁投过票，-1 表示没有投票
    appendI32(payload, state.snapshot.lastIncludedIndex);
    appendI32(payload, state.snapshot.lastIncludedTerm);
    appendU32(payload, static_cast<std::uint32_t>(state.logs.size()));

    // 日志数组
    for (const LogEntry& entry : state.logs) {
        appendI32(payload, entry.term);
        appendI32(payload, entry.index);
        // appendString 内部已经写入 commandSize，不能再额外追加一次。
        if (!appendString(payload, entry.command)) {
            return false;
        }
    }

    std::string fileData = payload;
    appendU32(fileData, fnv1a(payload.data(), payload.size()));

    const std::string tempPath = path_ + ".tmp";

    // 打开文件
    const int fd = ::open(tempPath.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);

    if (fd < 0) {
        return false;
    }

    // 尝试一次性写入
    bool ok = writeAll(fd, fileData);
    if (ok && countedFsync(fd) != 0) {
        ok = false;
    }
    if (::close(fd) != 0) {
        ok = false;
    }
    if (!ok) {
        ::unlink(tempPath.c_str());
        return false;
    }
    // 将临时文件重命名为 path_ 代替旧文件
    if (::rename(tempPath.c_str(), path_.c_str()) != 0) {
        ::unlink(tempPath.c_str());
        return false;
    }
    // 重命名之后 fsync 父目录，保证目录项也持久化。
    return syncDirectory(parentDirectory(path_));
}


// 读取文件到 传入的 state
bool FilePersister::load (RaftState* state) {
    if (state == nullptr) {
        return false;
    }

    // 打开文件
    const int fd = ::open(path_.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        return false;
    }

    std::string data;
    // 尝试一次性读入
    bool ok = readAll(fd, &data);
    // 关闭文件
    if (::close(fd) != 0) {
        ok = false;
    }

    // 检查读入数据是否合法
    if (!ok || data.size() < 4) {
        return false;
    }

    // 检查数据是否有损坏
    // 减去了尾部的 32 位校验和
    const std::size_t bodySize = data.size() - 4;
    std::uint32_t expectedCheckSum = 0;
    // 读取保存的校验和
    if (!readU32At(data, bodySize, &expectedCheckSum)) {
        return false;
    }
    // 计算读入数据的校验和并比较两个校验和是否一致
    if (fnv1a(data.data(), bodySize) != expectedCheckSum) {
        return false;
    }

    const std::string body = data.substr(0, bodySize);
    if (body.size() < kMagicLen || body.compare(0, kMagicLen, kMagic) != 0) {
        return false; // 魔数不一致
    }

    Reader reader(body, kMagicLen); // 光标初始位置在魔数之后

    // 读取并检查版本是否一致
    std::uint32_t version = 0;
    if (!reader.readU32(&version) || version != kVersion) {
        return false;
    }

    // 解析数据为 PersistentState
    RaftState loaded;
    std::uint32_t logCount = 0;
    if (!reader.readI32(&loaded.currentTerm) ||
        !reader.readI32(&loaded.votedFor) ||
        !reader.readI32(&loaded.snapshot.lastIncludedIndex) ||
        !reader.readI32(&loaded.snapshot.lastIncludedTerm) ||
        !reader.readU32(&logCount)) {
        return false;
    }

    // 每条日志最少 12 字节，防止损坏文件导致超大 reserve。
    if (logCount > body.size() / 12) {
        return false;
    }

    // 重新为日志数组分配空间
    loaded.logs.reserve(static_cast<std::size_t>(logCount));
    int expectedIndex = loaded.snapshot.lastIncludedIndex + 1;
    for (std::uint32_t i = 0; i < logCount; ++i) {
        LogEntry entry;
        if (!reader.readI32(&entry.term) ||
            !reader.readI32(&entry.index) ||
            !reader.readString(&entry.command)) {
            return false;
        }

        // 2C 没有快照时，期望 index 从 1 开始连续递增。
        if (entry.index != expectedIndex) {
            return false;
        }
        ++expectedIndex;
        loaded.logs.push_back(std::move(entry));
    }

    // 检查光标是否移动道末尾，如果没有，出错
    if (!reader.atEnd()) {
        return false;
    }
    *state = std::move(loaded);
    return true;
}


// 独立文件：path_ + ".snapshot"
/*
格式：
    magic[8]        "RFTSNAP1"
    version[4]      1
    lastIncludedIndex[4]
    lastIncludedTerm[4]
    dataSize[4]     // dataSize 由 appendString() 自动写入
    data[dataSize]
    checksum[4]
*/

// 保存快照文件
bool FilePersister::saveSnapshot(const SnapshotMeta& meta, const std::string& data) {
    if (path_.empty()) {
        return false;
    }

    std::string payload;

    payload.append(kSnapshotMagic, kSnapshotMagicLen); // 魔数
    appendU32(payload, kSnapshotVersion); // 版本号
    appendI32(payload, meta.lastIncludedIndex); // 快照包含的最新日志
    appendI32(payload, meta.lastIncludedTerm); // 快照的最新任期

    // appendString 会写入 dataSize 和 data，不要额外 appendU32
    if (!appendString(payload, data)) {
        return false;
    }

    std::string fileData = payload;
    // 添加校验和
    appendU32(fileData, fnv1a(payload.data(), payload.size()));

    std::string filePath = snapshotPath(meta);

    return writeAtomic(filePath, fileData);
}

// 加载快照文件
bool FilePersister::loadSnapshot(const SnapshotMeta& expected, std::string* data) {
    if (data == nullptr || path_.empty()) {
        return false;
    }

    // 构造正确的路径
    std::string filePath = snapshotPath(expected);

    // 读取文件
    std::string bytes;
    if (!readWholeFile(filePath, &bytes)) {
        return false;
    }

    // 至少需要包含校验和
    if (bytes.size() < 4) {
        return false;
    }
    // 去掉校验和的大小
    const std::size_t bodySize = bytes.size() - 4;

    std::uint32_t expectedChecksum = 0;
    if (!readU32At(bytes, bodySize, &expectedChecksum)) {
        return false;
    }

    // 检查数据是否损坏
    if (fnv1a(bytes.data(), bodySize) != expectedChecksum) {
        return false;
    }

    const std::string body = bytes.substr(0, bodySize);

    if (body.size() < kSnapshotMagicLen ||
        body.compare(0, kSnapshotMagicLen, kSnapshotMagic) != 0) {
        return false;
    }

    Reader reader(body, kSnapshotMagicLen);

    std::uint32_t version = 0;
    SnapshotMeta loadedMeta;
    std::string loadedData;

    if (!reader.readU32(&version) ||
        version != kSnapshotVersion ||
        !reader.readI32(&loadedMeta.lastIncludedIndex) ||
        !reader.readI32(&loadedMeta.lastIncludedTerm) ||
        !reader.readString(&loadedData)) {
        return false;
    }

    if (!reader.atEnd()) {
        return false;
    }

    if (loadedMeta.lastIncludedIndex != expected.lastIncludedIndex ||
        loadedMeta.lastIncludedTerm != expected.lastIncludedTerm) {
            return false;
    }

    *data = std::move(loadedData);
    return true;
}

// 删除指定版本的快照（正常生成或安装新快照之后，精确删除上一个版本）
bool FilePersister::removeSnapshot(const SnapshotMeta& meta) {
    // 之前没有生成过快照
    if (meta.lastIncludedIndex <= 0) {
        return true;
    }

    if (path_.empty()) {
        return false; // 没有指定快照的保存目录
    }

    const std::string file_path = snapshotPath(meta);

    if (::unlink(file_path.c_str()) != 0) {
        // 文件不存在，视作删除成功
        if (errno == ENOENT) {
            return true;
        }

        return false;
    }

    return syncDirectory(parentDirectory(path_));
}

// 清理当前状态未引用的快照（节点启动恢复成功之后，扫描目录，清理遗留文件）
// keep 为当前 raft 状态引用的快照，需要保留
bool FilePersister::cleanupSnapshot(const SnapshotMeta& keep) {
    namespace fs = std::filesystem;

    if (path_.empty()) {
        return false;
    }

    // {0, 0} 说明的当前节点的 RaftState 未引用任何快照
    const bool noSnapshot = keep.lastIncludedIndex == 0 && keep.lastIncludedTerm == 0;

    // 检查当前引用的快照元数据是否合法
    if (!noSnapshot && (keep.lastIncludedIndex <= 0 || keep.lastIncludedTerm <=0)) {
        // 引用了快照，但是快照元数据不合法
        return false;
    }

    // 1. 获取快照所在目录，文件名前缀，需要保留的文件名
    const std::string dir = parentDirectory(path_); // 快照所在目录

    const std::string prefix = fs::path(path_).filename().string() + ".snapshot.";

    const std::string active = fs::path(snapshotPath(keep)).filename().string(); // 当前引用的文件

    // 辅助匿名函数，用于检查快照后缀中的 index 与 term 是否为合法的正整数
    auto validNumber = [](std::string_view s) {
        if (s.empty() || s.front() == '0') {
            return false;
        }

        int n = 0;
        const char* end = s.data() + s.size();

        auto [ptr, err] = std::from_chars(s.data(), end, n);

        return err == std::errc{} && ptr == end && n > 0;
    };

    // 当前引用快照是否存在
    bool foundActive = noSnapshot;
    // 待删除的文件集合
    std::vector<fs::path> pending;

    // 3. 创建目录迭代器
    std::error_code ec;
    fs::directory_iterator it (dir, ec), end;

    if (ec) {
        return false;
    }

    // 遍历目录，收集需要删除的文件
    for (; it != end; it.increment(ec)) {

        // 获取文件名（不包含目录路径）
        const std::string name = it->path().filename().string();

        // 前缀不匹配，说明这个文件不属于当前节点
        if (!name.starts_with(prefix)) {
            continue;
        }

        // 跳过目录，符号链接等非普通文件
        const auto status = it->symlink_status(ec);
        if (ec) return false;

        if (!fs::is_regular_file(status)) {
            continue;
        }

        // 保留当前 raft 状态引用的文件
        if (name == active) {
            foundActive = true;
            continue;
        }

        // 5. 去掉文件名前缀
        // raftstate.snapshot.100.3 -> 100.3
        std::string_view suffix = name;
        suffix.remove_prefix(prefix.size());

        // 处理宕机时遗留的临时文件
        // 100.3.tmp -> 100.3
        if (suffix.ends_with(".tmp")) {
            suffix.remove_suffix(4); // 直接去掉临时文件后缀
        }

        // 6. 检查剩余的文件名是否符合 index.term 的格式
        const auto dot = suffix.find('.');

        if (dot == std::string_view::npos ||
            !validNumber(suffix.substr(0, dot)) ||
            !validNumber(suffix.substr(dot+1))) {
                continue;
        }
        // 找到的属于当前节点的无效快照或遗留临时文件
        pending.push_back(it->path());
    }

    // 7. 目录遍历失败，或找不到当前有效文件，放弃本次清理，避免误删
    // 如果当前引用的快照已经丢失，那么剩下的，即使是旧快照也不应该继续删除
    if (ec || !foundActive) {
        return false;
    }

    // 没有需要删除的文件
    if (pending.empty()) {
        return true;
    }

    // 8. 确保当前状态文件的目录项已经持久化
    if (!syncDirectory(dir)) {
        return false;
    }

    // 9. 批量删除无效快照
    bool ok = true;

    for (const auto& file : pending) {
        if (::unlink(file.c_str()) != 0 && errno != ENOENT) {
            ok = false;
        }
    }

    // 10. 同步父目录，持久化删除操作
    if (!syncDirectory(dir)) {
        ok = false;
    }

    return ok;
}

