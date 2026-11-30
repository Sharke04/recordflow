#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <unordered_map>

#include "pgoutput/messages.hpp"
#include "pgoutput/wire.hpp"

namespace recordflow::pgoutput {

class PgoutputDecoder {
public:
    Message decode(const char* data, std::size_t len);

    void reset();

private:
    std::shared_ptr<const TableInfo> relation(std::uint32_t oid) const;
    Relation decode_relation(ByteReader& buf);
    Change decode_change(ByteReader& buf, core::Op op);
    Truncate decode_truncate(ByteReader& buf) const;
    core::Row decode_tuple(ByteReader& buf, const TableInfo& table) const;

    std::unordered_map<std::uint32_t, std::shared_ptr<const TableInfo>> relations_;
};

}
