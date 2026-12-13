#pragma once

#include <chrono>
#include <cstdint>

// class TimeStampAllocator {
// private:
//     using Clock = std::chrono::steady_clock;
//     using TimePoint = Clock::time_point;
    
//     const TimePoint start_time;
    
// public:
//     TimeStampAllocator() : start_time(Clock::now()) {}
    
//     uint64_t AllocTimestamp() {
//         return std::chrono::duration_cast<std::chrono::nanoseconds>(
//             Clock::now() - start_time).count();
//     }

//     bool IsExpired(uint64_t old_version) {
//         uint64_t current_version = AllocTimestamp();
//         uint64_t time_diff_ns = current_version - old_version;
//         uint64_t time_diff_ms = time_diff_ns / 1000000;
//         return time_diff_ms > 500;
//     }
// };

class TimeStampAllocator {
private:
  using Clock = std::chrono::system_clock;
  using TimePoint = Clock::time_point;
      
public:
  uint64_t AllocTimestamp() {
    return std::chrono::duration_cast<std::chrono::microseconds>(
      Clock::now().time_since_epoch()).count();
  }

  bool IsExpired(uint64_t old_timestamp) {
    uint64_t current_timestamp = AllocTimestamp();
    uint64_t time_diff_us = current_timestamp - old_timestamp;
    uint64_t time_diff_ms = time_diff_us / 1000;
    return time_diff_ms > 500;
  }
};