#include "base/workload.h"
#include <vector>

std::vector<size_t> WorkloadConfig::TABLE_VALUE_SIZE;
std::vector<size_t> WorkloadConfig::SLOT_NUM;
std::vector<size_t> WorkloadConfig::ATTR_BAR_SIZE;
std::vector<int> WorkloadConfig::ATTRIBUTE_NUM;
std::vector<std::vector<int>> WorkloadConfig::ATTR_SIZE;
std::string WorkloadConfig::CUR_WORKLOAD;

size_t align_to_hugepage(size_t size) {
  return (size + HUGEPAGE_SIZE - 1) & HUGEPAGE_MASK;
}

size_t align_to_KB(size_t size) {
  return (size + KB - 1) & KB_MASK;
}

void WorkloadConfig::Initialize(const std::string& workload) {
  CUR_WORKLOAD = workload;
  
  if (workload == "TPCC" || workload == "tpcc") {
    TABLE_VALUE_SIZE = {
      sizeof(tpcc_warehouse_val_t),
      sizeof(tpcc_district_val_t),
      sizeof(tpcc_customer_val_t),
      sizeof(tpcc_history_val_t),
      sizeof(tpcc_new_order_val_t),
      sizeof(tpcc_order_val_t),
      sizeof(tpcc_order_line_val_t),
      sizeof(tpcc_item_val_t),
      sizeof(tpcc_stock_val_t),
      sizeof(tpcc_customer_index_val_t),
      sizeof(tpcc_order_index_val_t)
    };
    SLOT_NUM = {1, 1, 3, 15, 15, 15, 15, 1, 4, 1, 15};
    ATTR_BAR_SIZE = {
      // warehouse, fixed
      sizeof(tpcc_warehouse_val_t::w_ytd) * MAX_VCELL_NUM,
  
      // district, max(d_ytd, d_next_o_id), fixed
      sizeof(tpcc_district_val_t::d_next_o_id) * MAX_VCELL_NUM,
  
      // customer, max(c_balance+c_ytd_payment+c_payment_cnt, c_balance+c_ytd_payment+c_payment_cnt+c_data, c_balance+c_delivery_cnt)
      // (sizeof(tpcc_customer_val_t::c_balance) + sizeof(tpcc_customer_val_t::c_ytd_payment) + sizeof(tpcc_customer_val_t::c_payment_cnt) + sizeof(tpcc_customer_val_t::c_data)) * MAX_VCELL_NUM,
      12 * MAX_VCELL_NUM + 513 * 1 + 8 * 1,  // according to the frequency
  
      // history, fixed, insert -> update
      (sizeof(tpcc_history_val_t::h_date) + sizeof(tpcc_history_val_t::h_amount) + sizeof(tpcc_history_val_t::h_data)) * MAX_VCELL_NUM,
  
      // new order, fixed, insert -> update
      sizeof(tpcc_new_order_val_t::no_dummy) * MAX_VCELL_NUM,
  
      // order, max(o_c_id+o_carrier_id+o_ol_cnt+o_all_local+o_entry_d <insert -> update>, o_carrier_id)
      // (sizeof(tpcc_order_val_t::o_c_id) + sizeof(tpcc_order_val_t::o_carrier_id) + sizeof(tpcc_order_val_t::o_ol_cnt) + sizeof(tpcc_order_val_t::o_all_local) + sizeof(tpcc_order_val_t::o_entry_d)) * MAX_VCELL_NUM,
      20 * (MAX_VCELL_NUM / 2) + 4 * (MAX_VCELL_NUM / 2),  // according to the frequency
  
      // order line, max(ol_i_id+ol_delivery_d+ol_amount+ol_supply_w_id+pl_quantity <insert->update>, ol_delivery_d)
      // (sizeof(tpcc_order_line_val_t::ol_i_id) + sizeof(tpcc_order_line_val_t::ol_delivery_d) + sizeof(tpcc_order_line_val_t::ol_amount) + sizeof(tpcc_order_line_val_t::ol_supply_w_id) + sizeof(tpcc_order_line_val_t::ol_quantity)) * MAX_VCELL_NUM,
      20 * (MAX_VCELL_NUM / 2 + 1) + 4 * (MAX_VCELL_NUM / 2),  // according to the frequency
  
      // item
      0,
  
      // stock, s_quantity+s_ytd+s_remote_cnt, fixed
      (sizeof(tpcc_stock_val_t::s_quantity) + sizeof(tpcc_stock_val_t::s_ytd) + sizeof(tpcc_stock_val_t::s_remote_cnt)) * MAX_VCELL_NUM,
  
      // customer index
      0,
  
      // order index, o_id, fixed
      sizeof(tpcc_order_index_val_t::o_id) * MAX_VCELL_NUM,
    };
    ATTRIBUTE_NUM = {8, 9, 18, 3, 1, 5, 6, 4, 6, 1, 1};
    ATTR_SIZE.resize(TPCC_TOTAL_TABLES);
    ATTR_SIZE[0] = {    // warehouse
      0,                                    // used for easy calculating attribute index
      sizeof(tpcc_warehouse_val_t::w_tax),  // 1-st attribute
      sizeof(tpcc_warehouse_val_t::w_ytd),
      sizeof(tpcc_warehouse_val_t::w_name),
      sizeof(tpcc_warehouse_val_t::w_street_1),
      sizeof(tpcc_warehouse_val_t::w_street_2),
      sizeof(tpcc_warehouse_val_t::w_city),
      sizeof(tpcc_warehouse_val_t::w_state),
      sizeof(tpcc_warehouse_val_t::w_zip)
    };
    ATTR_SIZE[1] = {    // district
      0,  // used for easy calculating attribute index
      sizeof(tpcc_district_val_t::d_tax),
      sizeof(tpcc_district_val_t::d_ytd),
      sizeof(tpcc_district_val_t::d_next_o_id),
      sizeof(tpcc_district_val_t::d_name),
      sizeof(tpcc_district_val_t::d_street_1),
      sizeof(tpcc_district_val_t::d_street_2),
      sizeof(tpcc_district_val_t::d_city),
      sizeof(tpcc_district_val_t::d_state),
      sizeof(tpcc_district_val_t::d_zip)
    };
    ATTR_SIZE[2] = {    // customer
      0,  // used for easy calculating attribute index
      sizeof(tpcc_customer_val_t::c_credit_lim),
      sizeof(tpcc_customer_val_t::c_data),
      sizeof(tpcc_customer_val_t::c_discount),
      sizeof(tpcc_customer_val_t::c_balance),
      sizeof(tpcc_customer_val_t::c_ytd_payment),
      sizeof(tpcc_customer_val_t::c_payment_cnt),
      sizeof(tpcc_customer_val_t::c_delivery_cnt),
      sizeof(tpcc_customer_val_t::c_first),
      sizeof(tpcc_customer_val_t::c_middle),
      sizeof(tpcc_customer_val_t::c_last),
      sizeof(tpcc_customer_val_t::c_street_1),
      sizeof(tpcc_customer_val_t::c_street_2),
      sizeof(tpcc_customer_val_t::c_city),
      sizeof(tpcc_customer_val_t::c_state),
      sizeof(tpcc_customer_val_t::c_zip),
      sizeof(tpcc_customer_val_t::c_phone),
      sizeof(tpcc_customer_val_t::c_since),
      sizeof(tpcc_customer_val_t::c_credit)
    };
    ATTR_SIZE[3] = {    // history
      0,  // used for easy calculating attribute index
      sizeof(tpcc_history_val_t::h_amount),
      sizeof(tpcc_history_val_t::h_date),
      sizeof(tpcc_history_val_t::h_data)
    };
    ATTR_SIZE[4] = {    // new order
      0,  // used for easy calculating attribute index
      sizeof(tpcc_new_order_val_t::no_dummy)
    };
    ATTR_SIZE[5] = {    // order
      0,  // used for easy calculating attribute index
      sizeof(tpcc_order_val_t::o_c_id),
      sizeof(tpcc_order_val_t::o_carrier_id),
      sizeof(tpcc_order_val_t::o_ol_cnt),
      sizeof(tpcc_order_val_t::o_all_local),
      sizeof(tpcc_order_val_t::o_entry_d)
    };
    ATTR_SIZE[6] = {    // order line
      0,  // used for easy calculating attribute index
      sizeof(tpcc_order_line_val_t::ol_i_id),
      sizeof(tpcc_order_line_val_t::ol_supply_w_id),
      sizeof(tpcc_order_line_val_t::ol_quantity),
      sizeof(tpcc_order_line_val_t::ol_amount),
      sizeof(tpcc_order_line_val_t::ol_delivery_d),
      sizeof(tpcc_order_line_val_t::ol_dist_info)
    };
    ATTR_SIZE[7] = {    // item
      0,  // used for easy calculating attribute index
      sizeof(tpcc_item_val_t::i_im_id),
      sizeof(tpcc_item_val_t::i_price),
      sizeof(tpcc_item_val_t::i_name),
      sizeof(tpcc_item_val_t::i_data)
    };
    ATTR_SIZE[8] = {    // stock
      0,  // used for easy calculating attribute index
      sizeof(tpcc_stock_val_t::s_quantity),
      sizeof(tpcc_stock_val_t::s_ytd),
      sizeof(tpcc_stock_val_t::s_order_cnt),
      sizeof(tpcc_stock_val_t::s_remote_cnt),
      sizeof(tpcc_stock_val_t::s_dist),
      sizeof(tpcc_stock_val_t::s_data)
    };
    ATTR_SIZE[9] = {    // customer index
      0,  // used for easy calculating attribute index
      sizeof(tpcc_customer_index_val_t::c_id)
    };
    ATTR_SIZE[10] = {    // order index
      0,  // used for easy calculating attribute index
      sizeof(tpcc_order_index_val_t::o_id)
    };
  }
  else if (workload == "TATP" || workload == "tatp") {
    TABLE_VALUE_SIZE = {
      sizeof(tatp_sub_val_t),
      sizeof(tatp_sec_sub_val_t),
      sizeof(tatp_specfac_val_t),
      sizeof(tatp_accinf_val_t),
      sizeof(tatp_callfwd_val_t)
    };
    SLOT_NUM = {1, 5, 5, 5, 5};
    ATTR_BAR_SIZE = {
      4 * MAX_VCELL_NUM + 2 * 1,  // according to the frequency
      0,
      // fixed
      sizeof(tatp_specfac_val_t::data_a) * MAX_VCELL_NUM,
      0,
      // fixed
      (sizeof(tatp_callfwd_val_t::end_time) + sizeof(tatp_callfwd_val_t::numberx)) * MAX_VCELL_NUM,
    };
    ATTRIBUTE_NUM = {7, 1, 4, 4, 2};
    ATTR_SIZE.resize(TATP_TOTAL_TABLES);
    ATTR_SIZE[0] = {
      0,
      sizeof(tatp_sub_val_t::sub_number),
      sizeof(tatp_sub_val_t::sub_number_unused),
      sizeof(tatp_sub_val_t::hex),
      sizeof(tatp_sub_val_t::bytes),
      sizeof(tatp_sub_val_t::bits),
      sizeof(tatp_sub_val_t::msc_location),
      sizeof(tatp_sub_val_t::vlr_location)
    };
    ATTR_SIZE[1] = {
      0,
      sizeof(tatp_sec_sub_val_t::s_id)
    };
    ATTR_SIZE[2] = {
      0,
      sizeof(tatp_specfac_val_t::is_active),
      sizeof(tatp_specfac_val_t::error_cntl),
      sizeof(tatp_specfac_val_t::data_a),
      sizeof(tatp_specfac_val_t::data_b)
    };
    ATTR_SIZE[3] = {
      0,
      sizeof(tatp_accinf_val_t::data1),
      sizeof(tatp_accinf_val_t::data2),
      sizeof(tatp_accinf_val_t::data3),
      sizeof(tatp_accinf_val_t::data4)
    };
    ATTR_SIZE[4] = {
      0,
      sizeof(tatp_callfwd_val_t::end_time),
      sizeof(tatp_callfwd_val_t::numberx)
    };
  }
  else if (workload == "SmallBank" || workload == "smallbank") {
    TABLE_VALUE_SIZE = {
      sizeof(smallbank_savings_val_t),
      sizeof(smallbank_checking_val_t)
    };
    SLOT_NUM = {1, 1};

    ATTR_BAR_SIZE = {
      // fixed
      sizeof(smallbank_savings_val_t::bal) * MAX_VCELL_NUM,
      // fixed
      sizeof(smallbank_checking_val_t::bal) * MAX_VCELL_NUM,
    };
    
    ATTRIBUTE_NUM = {1, 1};
    
    ATTR_SIZE.resize(SmallBank_TOTAL_TABLES);
    ATTR_SIZE[0] = {
      0, 
      sizeof(smallbank_savings_val_t::bal)
    };
    ATTR_SIZE[1] = {
      0, 
      sizeof(smallbank_checking_val_t::bal)
    };
  }
  else if (workload == "MICRO" || workload == "micro") {
    TABLE_VALUE_SIZE = {sizeof(micro_val_t)};
    SLOT_NUM = {1};

    ATTR_BAR_SIZE = {
      // fixed
      sizeof(micro_val_t::d2) * MAX_VCELL_NUM,
    };
    
    ATTRIBUTE_NUM = {5};

    ATTR_SIZE.resize(MICRO_TOTAL_TABLES);
    ATTR_SIZE[0] = {
      0,
      sizeof(micro_val_t::d1),
      sizeof(micro_val_t::d2),
      sizeof(micro_val_t::d3),
      sizeof(micro_val_t::d4),
      sizeof(micro_val_t::d5)
    };
  }
}