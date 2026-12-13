#include <algorithm>
#include <cstdint>
#include <unordered_set>
#include <vector>

#include "TPCC/TpccConstant.h"
#include "TPCC/TpccTxnImpl.h"
#include "transaction/Enums.h"

namespace tpcc {

bool TxnStockLevel(Txn* txn, TxnId txn_id, StockLevelTxnParam* params,
                   StockLevelTxnResult* result, coro_yield_t& yield, bool return_results) {
  txn->Begin(txn_id, TxnType::READ_ONLY, 0, "TxnStockLevel");

  auto district =
      txn->SelectRecord(DISTRICT_TABLE, params->DistrictKey(), AccessMode::READ_ONLY);
  district->add_ro_column(D_NEXT_OID);

  Status s = txn->Deref(yield);
  if (!s.ok()) return false;
  uint64_t next_o_id = district->Get<uint64_t>(D_NEXT_OID);
  district->finish();

  const uint64_t first_o_id = next_o_id > STOCK_LEVEL_ORDERS
                                  ? next_o_id - STOCK_LEVEL_ORDERS
                                  : 0;
  std::vector<TxnRecordRef> order_records;
  order_records.reserve(next_o_id - first_o_id);
  for (uint64_t o_id = first_o_id; o_id < next_o_id; ++o_id) {
    auto order = txn->SelectRecord(ORDER_TABLE, params->OrderKey(o_id), AccessMode::READ_ONLY);
    order->add_ro_column(O_OL_CNT);
    order_records.push_back(order);
  }

  s = txn->Deref(yield);
  if (!s.ok()) return false;

  std::vector<int32_t> order_line_counts;
  order_line_counts.reserve(order_records.size());
  for (auto& order : order_records) {
    int32_t line_count = order->Get<int32_t>(O_OL_CNT);
    if (line_count < MIN_OL_CNT || line_count > MAX_OL_CNT) {
      txn->Abort(yield);
      return false;
    }
    order_line_counts.push_back(line_count);
    order->finish();
  }

  std::vector<TxnRecordRef> order_lines;
  for (size_t i = 0; i < order_line_counts.size(); ++i) {
    uint64_t o_id = first_o_id + i;
    for (int line = 0; line < order_line_counts[i]; ++line) {
      auto order_line = txn->SelectRecord(ORDER_LINE_TABLE,
                                          params->OrderLineKey(o_id, line),
                                          AccessMode::READ_ONLY);
      order_line->add_ro_column(OL_I_ID);
      order_lines.push_back(order_line);
    }
  }

  s = txn->Deref(yield);
  if (!s.ok()) return false;

  std::unordered_set<int32_t> item_ids;
  item_ids.reserve(order_lines.size());
  for (auto& order_line : order_lines) {
    item_ids.insert(order_line->Get<int32_t>(OL_I_ID));
    order_line->finish();
  }

  std::vector<TxnRecordRef> stock_records;
  stock_records.reserve(item_ids.size());
  for (int32_t item_id : item_ids) {
    auto stock =
        txn->SelectRecord(STOCK_TABLE, params->StockKey(item_id), AccessMode::READ_ONLY);
    stock->add_ro_column(S_QUANTITY);
    stock_records.push_back(stock);
  }

  s = txn->Deref(yield);
  if (!s.ok()) return false;

  int32_t low_stock_count = 0;
  for (auto& stock : stock_records) {
    if (stock->Get<int32_t>(S_QUANTITY) < params->threshold_) ++low_stock_count;
    stock->finish();
  }

  s = txn->Commit(yield);
  if (!s.ok()) return false;
  if (return_results) {
    result->SetCommitTimestamp(txn->GetCommitTimestamp());
    result->low_stock_count_ = low_stock_count;
  }
  return true;
}

}  // namespace tpcc
