#pragma once

#include <gtest/gtest.h>

#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace clickhouse {
class Client;
}

struct pg_conn;

namespace recordflow::it {

bool integration_enabled();

std::string setting(const std::string& key, const std::string& fallback);

std::unique_ptr<clickhouse::Client> clickhouse_admin();

class PgAdmin {
public:
    PgAdmin();
    ~PgAdmin();
    PgAdmin(const PgAdmin&) = delete;
    PgAdmin& operator=(const PgAdmin&) = delete;

    void exec(const std::string& sql);
    std::vector<std::vector<std::string>> query(const std::string& sql);

private:
    pg_conn* conn_ = nullptr;
};

std::string unique_name(const std::string& prefix);

bool wait_until(const std::function<bool()>& predicate,
                std::chrono::milliseconds timeout,
                std::chrono::milliseconds interval = std::chrono::milliseconds(200));

}

#define RECORDFLOW_REQUIRE_INTEGRATION()                                         \
    do {                                                                         \
        if (!::recordflow::it::integration_enabled()) {                          \
            GTEST_SKIP() << "set RECORDFLOW_IT=1 and start docker compose to run " \
                            "integration tests";                                 \
        }                                                                        \
    } while (0)
