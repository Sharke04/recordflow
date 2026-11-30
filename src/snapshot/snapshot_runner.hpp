#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "core/change_event.hpp"
#include "core/table_schema.hpp"
#include "core/version.hpp"
#include "pg/snapshot_queries.hpp"
#include "pgoutput/messages.hpp"
#include "snapshot/chunk_window.hpp"
#include "snapshot/visibility.hpp"
#include "state/state.hpp"

namespace recordflow::snapshot {

struct RunnerSettings {
    std::string slot;
    std::size_t chunk_size = 1000;
    std::chrono::milliseconds chunk_delay{0};
    std::chrono::seconds window_timeout{60};
};

enum class PassStatus {
    Inactive,
    Running,
    Complete,
};

struct CommitInfo {
    core::Lsn commit_lsn = 0;
    std::int64_t commit_ts = 0;
};

struct AcceptedChunk {
    std::vector<core::ChangeEvent> rows;
    state::SnapshotProgress progress;
};

struct SweepBounds {
    core::Version below;
    core::Version tombstone;
    std::int64_t commit_ts = 0;
};

class SnapshotRunner {
public:
    using Clock = std::chrono::steady_clock;

    SnapshotRunner(core::TableSchema table, RunnerSettings settings);

    void start(const state::SnapshotProgress& progress);

    PassStatus status() const;
    const state::SnapshotProgress& progress() const { return progress_; }
    bool window_open() const { return phase_ != Phase::Idle; }

    bool ready_for_chunk(Clock::time_point now) const;

    void open_window(pg::SnapshotQueries& queries, const std::deque<core::Xid>& recent_xids,
                     std::optional<core::Xid> open_xid, Clock::time_point now);

    void on_message(const pgoutput::LogicalMessage& message, core::Lsn commit_lsn);
    void on_change(const core::ChangeEvent& event);
    void on_truncate(const core::ChangeEvent& event);
    std::optional<AcceptedChunk> on_commit(const CommitInfo& commit, Clock::time_point now);

    void abort_window(std::string_view reason);
    void on_tick(Clock::time_point now);

    std::optional<core::Xid> xid_horizon() const { return horizon_; }
    int retries() const { return retries_; }

    static constexpr int kMaxRetries = 10;

    SweepBounds sweep_bounds() const;
    void finish();

private:
    enum class Phase { Idle, AwaitLow, InWindow };

    std::string new_window_id();
    void retry(const std::string& reason);
    bool check_before_low(const core::ChangeEvent& event);
    core::ChangeEvent read_event(core::Row row, core::Lsn high_lsn, std::int64_t commit_ts) const;

    core::TableSchema table_;
    RunnerSettings settings_;
    std::mt19937_64 random_;

    bool active_ = false;
    bool complete_ = false;
    state::SnapshotProgress progress_;

    Phase phase_ = Phase::Idle;
    std::string window_id_;
    Clock::time_point opened_at_{};
    Clock::time_point next_chunk_at_{};
    ChunkWindow chunk_;
    std::optional<std::vector<std::string>> read_max_;
    bool first_chunk_ = false;
    core::Lsn low_lsn_ = 0;
    std::optional<core::Lsn> high_lsn_;
    std::int64_t last_high_ts_ = 0;
    PgSnapshot snapshot_;
    std::optional<core::Xid> horizon_;
    int retries_ = 0;
};

}
