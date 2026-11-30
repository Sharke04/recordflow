#pragma once

#include <filesystem>

namespace recordflow::state {

class DirectoryLock {
public:
    static constexpr const char* kFileName = "recordflow.lock";

    explicit DirectoryLock(const std::filesystem::path& data_dir);
    ~DirectoryLock();
    DirectoryLock(const DirectoryLock&) = delete;
    DirectoryLock& operator=(const DirectoryLock&) = delete;

private:
    int fd_ = -1;
};

}
