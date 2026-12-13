#include <cstdint>
#include <vector>

#include "TPCC/TpccConstant.h"
#include "TPCC/TpccTxnImpl.h"
#include "transaction/Enums.h"

namespace tpcc {

bool TxnDelivery(Txn* txn, TxnId txn_id, DeliveryTxnParam* params, DeliveryTxnResult* result,
                 coro_yield_t& yield, bool return_results) {
  (void)result;
  (void)return_results;
  txn->Begin(txn_id, TxnType::READ_WRITE, 0, "TxnDelivery");

  const int district_count = params->ctx_->config.num_district_per_warehouse;
  std::vector<TxnRecordRef> district_records;
  std::vector<uint64_t> order_ids(district_count);
  std::vector<int> active_districts;
  district_records.reserve(district_count);
  active_districts.reserve(district_count);

  // A hash index cannot perform TPC-C's "lowest NO_O_ID" range lookup.
  // Maintain that queue head transactionally in each district instead.
  for (int d_id = 0; d_id < district_count; ++d_id) {
    auto district =
        txn->SelectRecord(DISTRICT_TABLE, params->DistrictKey(d_id), AccessMode::READ_WRITE);
    district->add_ro_column(D_NEXT_OID);
    district->add_rw_column(D_NEXT_DELIVERY_OID);
    district_records.push_back(district);
  }

  Status s = txn->Deref(yield);
  if (!s.ok()) return false;

  for (int d_id = 0; d_id < district_count; ++d_id) {
    const uint64_t queue_head =
        district_records[d_id]->Get<uint64_t>(D_NEXT_DELIVERY_OID);
    const uint64_t next_order_id = district_records[d_id]->Get<uint64_t>(D_NEXT_OID);
    if (queue_head < next_order_id) {
      order_ids[d_id] = queue_head;
      active_districts.push_back(d_id);
      district_records[d_id]->Write<uint64_t>(D_NEXT_DELIVERY_OID, queue_head + 1);
    }
    district_records[d_id]->finish();
  }

  // TPC-C Delivery skips a district when it has no pending NEW_ORDER row;
  // the other districts in this transaction must still be processed.
  if (active_districts.empty()) return txn->Commit(yield).ok();

  std::vector<TxnRecordRef> new_order_records;
  std::vector<TxnRecordRef> order_records;
  std::vector<int32_t> customer_ids(active_districts.size());
  std::vector<int32_t> order_line_counts(active_districts.size());
  new_order_records.reserve(active_districts.size());
  order_records.reserve(active_districts.size());

  for (int d_id : active_districts) {
    auto new_order = txn->SelectRecord(NEW_ORDER_TABLE,
                                       params->NewOrderKey(d_id, order_ids[d_id]),
                                       AccessMode::DELETE);
    auto order = txn->SelectRecord(ORDER_TABLE, params->OrderKey(d_id, order_ids[d_id]),
                                   AccessMode::READ_WRITE);
    order->add_ro_columns({O_C_ID, O_OL_CNT});
    order->add_rw_column(O_CARRIER_ID);
    new_order_records.push_back(new_order);
    order_records.push_back(order);
  }

  s = txn->Deref(yield);
  if (!s.ok()) return false;

  for (size_t i = 0; i < active_districts.size(); ++i) {
    customer_ids[i] = order_records[i]->Get<int32_t>(O_C_ID);
    order_line_counts[i] = order_records[i]->Get<int32_t>(O_OL_CNT);
    if (order_line_counts[i] < MIN_OL_CNT || order_line_counts[i] > MAX_OL_CNT) {
      txn->Abort(yield);
      return false;
    }
    order_records[i]->Write<int32_t>(O_CARRIER_ID, params->o_carrier_id_);
    new_order_records[i]->finish();
    order_records[i]->finish();
  }

  std::vector<std::vector<TxnRecordRef>> order_line_records(active_districts.size());
  for (size_t i = 0; i < active_districts.size(); ++i) {
    const int d_id = active_districts[i];
    order_line_records[i].reserve(order_line_counts[i]);
    for (int line = 0; line < order_line_counts[i]; ++line) {
      auto order_line = txn->SelectRecord(
          ORDER_LINE_TABLE, params->OrderLineKey(d_id, order_ids[d_id], line),
          AccessMode::READ_WRITE);
      order_line->add_ro_column(OL_AMOUNT);
      order_line->add_rw_column(OL_DELIVERY_D);
      order_line_records[i].push_back(order_line);
    }
  }

  s = txn->Deref(yield);
  if (!s.ok()) return false;

  std::vector<double> order_line_sums(active_districts.size(), 0.0);
  for (size_t i = 0; i < active_districts.size(); ++i) {
    for (auto& order_line : order_line_records[i]) {
      order_line_sums[i] += order_line->Get<double>(OL_AMOUNT);
      order_line->Write<uint32_t>(OL_DELIVERY_D,
                                  static_cast<uint32_t>(params->ol_delivery_d_));
      order_line->finish();
    }
  }

  std::vector<TxnRecordRef> customer_records;
  customer_records.reserve(active_districts.size());
  for (size_t i = 0; i < active_districts.size(); ++i) {
    const int d_id = active_districts[i];
    auto customer = txn->SelectRecord(
        CUSTOMER_TABLE, params->CustomerKey(d_id, customer_ids[i]), AccessMode::READ_WRITE);
    customer->add_rw_column(C_BALANCE);
    customer->add_rw_column(C_DELIVERY_CNT);
    customer_records.push_back(customer);
  }

  s = txn->Deref(yield);
  if (!s.ok()) return false;

  for (size_t i = 0; i < active_districts.size(); ++i) {
    double balance = customer_records[i]->Get<double>(C_BALANCE);
    uint32_t delivery_count = customer_records[i]->Get<uint32_t>(C_DELIVERY_CNT);
    customer_records[i]->Write<double>(C_BALANCE, balance + order_line_sums[i]);
    customer_records[i]->Write<uint32_t>(C_DELIVERY_CNT, delivery_count + 1);
    customer_records[i]->finish();
  }

  return txn->Commit(yield).ok();
}

}  // namespace tpcc
