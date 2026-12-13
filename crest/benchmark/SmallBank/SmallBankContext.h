#pragma once

#include <memory>

#include "Generator.h"
#include "SmallBank/SmallBankConstant.h"
#include "common/Type.h"
#include "db/PoolHashIndex.h"
#include "util/JsonConfig.h"
#include "util/Macros.h"

struct SmallBankConfig {
    int num_accounts;
    int num_hot_accounts;
    int hot_txn_percent;
    double zipfian;

    int frequency_amalgamate;
    int frequency_write_check;
    int frequency_transact_savings;
    int frequency_send_payment;
    int frequency_deposit_checking;
    int frequency_balance;

    PoolHashIndex::Config accounts_index_conf;
    PoolHashIndex::Config savings_index_conf;
    PoolHashIndex::Config checkings_index_conf;
};

ALWAYS_INLINE
SmallBankConfig ParseSmallBankConfig(const std::string& fname) {
    auto json_config = JsonConfig::load_file(fname);
    auto table_config = json_config.get("smallbank");
    SmallBankConfig config;

    // The Warehouse records can be directly indexed by its id
    config.num_accounts = table_config.get("num_accounts").get_uint64();
    config.num_hot_accounts =
        table_config.get("num_hot_accounts").get_uint64(config.num_accounts);
    config.hot_txn_percent = table_config.get("hot_txn_percent").get_int64(-1);
    config.zipfian = table_config.get("zipfian").get_double(0.99);

    config.frequency_amalgamate = table_config.get("frequency_amalgamate")
                                     .get_uint64(smallbank::FREQUENCY_AMALGAMATE);
    config.frequency_write_check = table_config.get("frequency_write_check")
                                      .get_uint64(smallbank::FREQUENCY_WRITE_CHECK);
    config.frequency_transact_savings = table_config.get("frequency_transact_savings")
                                           .get_uint64(smallbank::FREQUENCY_TRANSACT_SAVINGS);
    config.frequency_send_payment = table_config.get("frequency_send_payment")
                                       .get_uint64(smallbank::FREQUENCY_SEND_PAYMENT);
    config.frequency_deposit_checking = table_config.get("frequency_deposit_checking")
                                           .get_uint64(smallbank::FREQUENCY_DEPOSIT_CHECKING);
    config.frequency_balance =
        table_config.get("frequency_balance").get_uint64(smallbank::FREQUENCY_BALANCE);

    int frequency_sum = config.frequency_amalgamate + config.frequency_write_check +
                        config.frequency_transact_savings + config.frequency_send_payment +
                        config.frequency_deposit_checking + config.frequency_balance;
    ASSERT(frequency_sum == 100, "SmallBank transaction frequencies must sum to 100");
    ASSERT(config.hot_txn_percent >= -1 && config.hot_txn_percent <= 100,
           "SmallBank hot_txn_percent must be -1 or between 0 and 100");
    ASSERT(config.num_accounts > 0 && config.num_hot_accounts > 0 &&
               config.num_hot_accounts <= config.num_accounts,
           "Invalid SmallBank account counts");

    config.accounts_index_conf.bucket_num_ = config.num_accounts;
    config.accounts_index_conf.records_per_bucket_ = 1;
    config.accounts_index_conf.hash_type_ = kDirect;

    config.savings_index_conf.bucket_num_ = config.num_accounts;
    config.savings_index_conf.records_per_bucket_ = 1;
    config.savings_index_conf.hash_type_ = kDirect;

    config.checkings_index_conf.bucket_num_ = config.num_accounts;
    config.checkings_index_conf.records_per_bucket_ = 1;
    config.checkings_index_conf.hash_type_ = kDirect;

    return config;
}

struct SmallBankContext {
    SmallBankContext(const SmallBankConfig& config) : config(config) {
        if (config.hot_txn_percent < 0) {
            zipf = std::make_unique<ZipfGenerator>(config.num_accounts, config.zipfian);
        }
    }

    int64_t GenerateLegacyAccountsId() {
        ASSERT(zipf != nullptr, "Legacy SmallBank Zipf generator is disabled");
        return zipf->GetNextNumber() % config.num_accounts;
    }

    std::unique_ptr<ZipfGenerator> zipf;
    SmallBankConfig config;
};
