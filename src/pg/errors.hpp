#pragma once

#include <string>
#include <string_view>

#include "runtime/errors.hpp"

struct pg_conn;
struct pg_result;

namespace recordflow::pg {

enum class ErrorClass { Transient, SlotBusy, Intervention, Unexpected };

class SlotBusyError : public TransientError {
public:
    explicit SlotBusyError(const std::string& what)
        : TransientError(Resource::PostgresReplication, what) {}
};

ErrorClass classify(std::string_view sqlstate, std::string_view message, bool connection_lost);

[[noreturn]] void raise(Resource resource, std::string_view context, pg_conn* conn,
                        const pg_result* result = nullptr);

}
