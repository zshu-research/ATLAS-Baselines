#include "TATP/TATPConstant.h"
#include "TATP/TATPTxnImpl.h"
#include "transaction/Enums.h"

namespace tatp {

bool TxnDeleteCallForwarding(Txn* txn, TxnId txn_id, DeleteCallForwardingTxnParam* params,
                             DeleteCallForwardingTxnResult* result, coro_yield_t& yield,
                             bool return_results) {
    (void)result;
    (void)return_results;
    txn->Begin(txn_id, TxnType::READ_WRITE, 0, "TxnDeleteCallForwarding");

    auto secondary = txn->SelectRecord(SECONDARY_SUBSCRIBER_TABLE,
                                       params->SecSubscriberKey(), AccessMode::READ_ONLY);
    secondary->add_ro_column(SEC_SUB_SID);
    auto call_forwarding = txn->SelectRecord(CALL_FORWARDING_TABLE,
                                             params->CallForwardingKey(), AccessMode::DELETE);

    Status s = txn->Deref(yield);
    if (!s.ok()) return false;

    (void)secondary->Get<int32_t>(SEC_SUB_SID);
    secondary->finish();
    call_forwarding->finish();
    return txn->Commit(yield).ok();
}

}  // namespace tatp
