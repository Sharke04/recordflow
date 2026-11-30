#pragma once

#include <functional>
#include <optional>
#include <string>

#include "config/config.hpp"
#include "core/schema_guard.hpp"
#include "core/table_schema.hpp"
#include "runtime/backoff.hpp"
#include "runtime/errors.hpp"
#include "sink/clickhouse/client.hpp"
#include "sink/clickhouse/table_sink.hpp"
#include "sink/sink.hpp"
#include "sink/tx_buffer.hpp"

namespace recordflow::sink::clickhouse {

class ClickHouseSink : public Sink {
public:
    ClickHouseSink(const config::ClickHouseSection& section, const config::RetrySection& retry);

    PrepareResult prepare(const core::TableSchema& source) override;

    void begin() override { buffer_.begin(); }
    void append(const core::ChangeEvent& event) override { buffer_.append(event); }
    void commit(core::Lsn commit_end) override { buffer_.commit(commit_end); }
    void abort() override { buffer_.abort(); }

    BufferStats stats() const override { return buffer_.stats(); }
    bool in_transaction() const override { return buffer_.in_transaction(); }

    std::optional<core::Lsn> flush(bool include_open = false) override;
    void sweep(core::Version below, core::Version tombstone, std::int64_t commit_ts) override;

    std::string target() const;

private:
    struct ExistingTable {
        std::string uuid;
        core::TargetSchema schema;
        core::SchemaDiff meta_diff;
    };

    void with_retry(const std::function<void()>& write);
    void write_rows();
    [[noreturn]] void write_before_failure(const TxBuffer::Drained& drained, std::size_t written,
                                           std::size_t failed, const SchemaChangeError& error);
    bool database_exists();
    InterventionError missing_database() const;
    std::optional<ExistingTable> read_table();

    config::ClickHouseSection section_;
    Client client_;
    runtime::Backoff backoff_;
    std::string table_;
    core::TableSchema source_;
    std::optional<TableSink> rows_;
    TxBuffer buffer_;
};

}
