#ifndef RDMA_DADA_TESTING_GPU_PRESSURE_PLAN_H
#define RDMA_DADA_TESTING_GPU_PRESSURE_PLAN_H

#include <cstdint>
#include <string>

namespace rdma_dada {
namespace testing {

struct GpuPressurePlan {
    std::uint64_t block_bytes;
    std::uint64_t target_bits_per_second;
    std::uint64_t duration_seconds;
    std::uint64_t blocks_per_second;
    std::uint64_t block_count;
    std::uint64_t bytes_per_second;
    std::uint64_t total_bytes;
};

bool MakeGpuPressurePlan(std::uint64_t block_bytes,
                         std::uint64_t target_bits_per_second,
                         std::uint64_t duration_seconds,
                         GpuPressurePlan* plan,
                         std::string* error);

std::uint64_t ScheduledOffsetNs(std::uint64_t block_index,
                                std::uint64_t blocks_per_second);

struct FixedCadenceSlot {
    std::uint64_t index;
    std::uint64_t missed;
    bool done;
};

bool ValidateFixedCadence(std::uint64_t count, std::uint64_t rate,
                         std::string* error);
// elapsed is relative to the original epoch; cursor is the next unhandled slot.
// Returned future slots must be slept to and reselected after waking.
FixedCadenceSlot SelectFixedCadenceSlot(std::uint64_t cursor,
                                       std::uint64_t count,
                                       std::uint64_t rate,
                                       std::uint64_t elapsed);

struct PressureAccounting {
    std::uint64_t planned, offered, attempted, published;
    std::uint64_t ring_full_dropped, missed_deadline, late_commit;
};
bool ValidPressureAccounting(const PressureAccounting& accounting);
// Signed result: -1 is invalid IPC/state, 0 is full, 1 is reusable. Caller
// must first establish sole-writer/single-reader/one-transfer ownership.
int SingleReaderSlotReady(unsigned pending_transfers, int clear_credits);

}  // namespace testing
}  // namespace rdma_dada

#endif
