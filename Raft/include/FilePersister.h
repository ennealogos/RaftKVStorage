#pragma once

#include "Persister.h"

#include <string>

class FilePersister final : public Persister {
public:
    explicit FilePersister(std::string path);

    bool exists() const override;
    // 从 path_ 指定的文件读取信息到传入的 state 中
    bool load(PersistentState* state) override;
    // 将 PersistentState 保存到 path_ 指定的文件中
    bool save(const PersistentState& state) override;

private: 
    std::string path_;
};