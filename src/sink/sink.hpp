#pragma once

#include <optional>
#include <string>

#include "core/change_event.hpp"
#include "core/schema_guard.hpp"
#include "core/table_schema.hpp"
#include "core/version.hpp"
#include "runtime/errors.hpp"
#include "sink/tx_buffer.hpp"

namespace recordflow::sink {

struct PrepareResult {
    std::string target;
    std::string table_identity;
    bool created = false;
    core::SchemaDiff diff;
};

class FlushSchemaChangeError : public SchemaChangeError {
public:
    FlushSchemaChangeError(const SchemaChangeError& cause, std::optional<core::Lsn> stored, core::Version at)
        : SchemaChangeError(cause.what(), cause.diff()), stored_(stored), at_(at) {}
    const std::optional<core::Lsn>& stored() const { return stored_; }
    core::Version at() const { return at_; }

private:
    std::optional<core::Lsn> stored_;
    core::Version at_;
};

class Sink {
public:
    virtual ~Sink() = default;

    virtual PrepareResult prepare(const core::TableSchema& source) = 0;

    virtual void begin() = 0;
    virtual void append(const core::ChangeEvent& event) = 0;
    virtual void commit(core::Lsn commit_end) = 0;
    virtual void abort() = 0;

    virtual BufferStats stats() const = 0;
    virtual bool in_transaction() const = 0;

    virtual std::optional<core::Lsn> flush(bool include_open = false) = 0;

    virtual void sweep(core::Version below, core::Version tombstone, std::int64_t commit_ts) = 0;
};

}
