#pragma once

#include <sys/types.h>

#include <chrono>
#include <filesystem>
#include <map>
#include <optional>
#include <string>

namespace recordflow::it {

class RecordflowProcess {
public:
    RecordflowProcess(const std::map<std::string, std::string>& env, std::filesystem::path log_file);
    ~RecordflowProcess();
    RecordflowProcess(const RecordflowProcess&) = delete;
    RecordflowProcess& operator=(const RecordflowProcess&) = delete;

    bool wait_for_log(const std::string& text, std::chrono::milliseconds timeout);

    void signal(int signal);
    void kill_hard() { signal(9); }

    std::optional<int> wait_exit(std::chrono::milliseconds timeout);

    bool running();
    std::string log() const;
    pid_t pid() const { return pid_; }

private:
    pid_t pid_ = -1;
    std::optional<int> exit_code_;
    std::filesystem::path log_file_;
};

}
