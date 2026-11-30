#pragma once

#include <chrono>
#include <cstddef>
#include <optional>
#include <utility>
#include <vector>

#include "core/change_event.hpp"
#include "core/version.hpp"

namespace recordflow::sink {

struct BufferStats {
    std::size_t rows = 0;
    std::size_t bytes = 0;
    std::size_t committed_rows = 0;
    std::optional<std::chrono::steady_clock::time_point> oldest;
    bool commit_pending = false;
};

class TxBuffer {
public:
    void begin();
    void append(core::ChangeEvent event);
    void commit(core::Lsn commit_end);
    void abort();

    bool in_transaction() const { return in_transaction_; }
    BufferStats stats() const;

    struct Drained {
        std::vector<core::ChangeEvent> events;
        std::optional<core::Lsn> last_commit_end;
        std::vector<std::pair<std::size_t, core::Lsn>> commits;
    };

    Drained drain(bool include_open);

private:
    static std::size_t estimate(const core::ChangeEvent& event);

    std::vector<core::ChangeEvent> committed_;
    std::vector<core::ChangeEvent> open_;
    std::optional<core::Lsn> last_commit_end_;
    std::vector<std::pair<std::size_t, core::Lsn>> commits_;
    std::size_t committed_bytes_ = 0;
    std::size_t open_bytes_ = 0;
    bool in_transaction_ = false;
    std::optional<std::chrono::steady_clock::time_point> oldest_;
};

}
