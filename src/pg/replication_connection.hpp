#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>

#include "core/version.hpp"
#include "pg/conninfo.hpp"

struct pg_conn;
struct pg_result;

namespace recordflow::pg {

class CopyData {
public:
    CopyData(char* data, std::size_t size) : data_(data), size_(size) {}
    CopyData(CopyData&& other) noexcept;
    CopyData& operator=(CopyData&& other) noexcept;
    CopyData(const CopyData&) = delete;
    CopyData& operator=(const CopyData&) = delete;
    ~CopyData();

    const char* data() const { return data_; }
    std::size_t size() const { return size_; }

private:
    char* data_ = nullptr;
    std::size_t size_ = 0;
};

struct SystemIdentity {
    std::string system_id;
    std::uint32_t timeline = 0;
    core::Lsn xlogpos = 0;
    std::string dbname;
};

class ReplicationConnection {
public:
    explicit ReplicationConnection(const KeyValues& params);
    ~ReplicationConnection();
    ReplicationConnection(const ReplicationConnection&) = delete;
    ReplicationConnection& operator=(const ReplicationConnection&) = delete;

    SystemIdentity identify_system();

    void start(const std::string& slot, const std::string& publication, core::Lsn start_lsn);

    std::optional<CopyData> poll(std::chrono::milliseconds timeout);

    bool ended() const { return ended_; }

    void confirm(core::Lsn lsn);
    core::Lsn confirmed() const { return confirmed_; }

    void maybe_send_status(std::chrono::steady_clock::time_point now, bool force = false);

    void finish(std::chrono::milliseconds timeout);

    static constexpr std::chrono::seconds kStatusInterval{10};

private:
    void finish_copy();
    std::string escape_identifier(const std::string& name);
    std::string escape_literal(const std::string& text);

    void send_status(std::chrono::steady_clock::time_point now);
    static void on_notice(void* self, const pg_result* notice);
    void check_notices();

    pg_conn* conn_ = nullptr;
    bool ended_ = false;
    std::optional<std::string> missing_publication_;
    core::Lsn confirmed_ = 0;
    core::Lsn last_sent_ = 0;
    std::chrono::steady_clock::time_point last_sent_at_{};
};

}
