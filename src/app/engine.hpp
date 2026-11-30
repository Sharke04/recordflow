#pragma once

#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <string_view>

#include "config/config.hpp"
#include "core/table_schema.hpp"
#include "core/transaction_assembler.hpp"
#include "core/version.hpp"
#include "runtime/errors.hpp"
#include "pgoutput/decoder.hpp"
#include "pgoutput/messages.hpp"
#include "runtime/backoff.hpp"
#include "sink/flush_policy.hpp"
#include "snapshot/snapshot_runner.hpp"
#include "state/directory_lock.hpp"
#include "state/state.hpp"
#include "state/state_store.hpp"

namespace recordflow::pg {
class CopyData;
class QueryConnection;
class ReplicationConnection;
}

namespace recordflow::sink {
class Sink;
}

namespace recordflow::app {

class Engine {
public:
    explicit Engine(config::Config config);
    ~Engine();
    Engine(const Engine&) = delete;
    Engine& operator=(const Engine&) = delete;

    int run();

    static constexpr std::chrono::seconds kPositionCheckpointInterval{1};

private:
    void startup();
    void start_replication();
    void connect_and_start(const std::string& slot, const std::string& publication);
    void recover(const TransientError& error);

    void retry_transient(std::string_view what, const std::function<void()>& step,
                         const std::function<void()>& on_failure = {});

    int stream();
    int shutdown();
    void handle_frame(const pg::CopyData& copy);
    void dispatch(const pgoutput::Message& message);
    void check_relation(const pgoutput::TableInfo& relation);

    [[noreturn]] void stop_on_schema_change(std::string_view where, std::optional<core::Lsn> detected,
                                            const std::string& diff);
    std::string schema_change_report(const std::string& target, std::string_view where,
                                     std::optional<core::Lsn> stored, std::optional<core::Lsn> detected,
                                     const std::string& diff) const;
    bool tracked(const core::ChangeEvent& event) const;
    bool tracked_change(const core::ChangeEvent& event);

    void start_snapshot();
    void snapshot_step();
    void open_chunk(std::chrono::steady_clock::time_point now);
    void finish_snapshot();
    void on_commit(const pgoutput::Commit& commit);

    void maybe_flush();
    void flush_and_checkpoint(bool include_open);
    void advance(core::Lsn lsn, bool now);
    void checkpoint_if_due(bool force = false);
    void confirm_now();

    config::Config config_;
    state::StateStore store_;
    std::optional<state::DirectoryLock> lock_;
    state::State state_;
    core::TableSchema table_;
    std::unique_ptr<pg::QueryConnection> query_;
    std::unique_ptr<pg::ReplicationConnection> repl_;
    std::unique_ptr<sink::Sink> sink_;
    pgoutput::PgoutputDecoder decoder_;
    core::TransactionAssembler assembler_;
    sink::FlushPolicy policy_;

    std::optional<snapshot::SnapshotRunner> snapshot_;
    struct PendingProgress {
        state::SnapshotProgress progress;
        core::Lsn commit_end = 0;
    };
    std::optional<PendingProgress> pending_progress_;
    runtime::Backoff chunk_backoff_;
    std::chrono::steady_clock::time_point next_chunk_after_{};

    core::Lsn transaction_lsn_ = 0;
    core::Lsn stored_lsn_ = 0;
    std::chrono::steady_clock::time_point last_checkpoint_{};
};

}
