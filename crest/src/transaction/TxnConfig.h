#pragma once

struct TxnConfig {
  static constexpr bool ENABLE_LOCAL_EXECUTION = true;

  static constexpr bool ENABLE_REDO_LOG = true;

  // 4 times retry should be enough for most cases as a transaction only takes
  // 3~4 RTTs to commit in our system
  static constexpr int MAX_EXECUTE_COUNT = 2;

  // RDMA requests normally complete within milliseconds. A local delegation epoch
  // that cannot make progress for this long is broken and must be aborted instead
  // of stalling every coroutine sharing the record handle.
  static constexpr int LOCAL_DATA_READY_TIMEOUT_MS = 1000;

  // A follower does not own any delegated RDMA operation. If the owner does not
  // publish data promptly, abort the follower so an orphaned sharing epoch can drain
  // and the next transaction can become the delegate.
  static constexpr int LOCAL_FOLLOWER_WAIT_TIMEOUT_MS = 10;

  static constexpr bool UPDATE_ADDRESS_CACHE_WHEN_CHECK_BKT = false;

  static constexpr bool ENABLE_CN_CACHE = true;
};
