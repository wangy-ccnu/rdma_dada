#include "rdma_dada/testing/gpu_pressure_plan.h"

#include <cstdint>
#include <iostream>
#include <limits>
#include <string>

namespace {

int failures = 0;

void Expect(bool condition, const std::string& message) {
    if (!condition) {
        std::cerr << "FAIL: " << message << '\n';
        ++failures;
    }
}

}  // namespace

int main() {
    using rdma_dada::testing::GpuPressurePlan;
    using rdma_dada::testing::MakeGpuPressurePlan;
    using rdma_dada::testing::ScheduledOffsetNs;

    GpuPressurePlan plan = {};
    std::string error;
    Expect(MakeGpuPressurePlan(52428800U, 30000000000ULL, 60U,
                               &plan, &error),
           "build a 30 Gbps pressure plan");
    Expect(plan.blocks_per_second == 72U,
           "round target rate upward to whole blocks per second");
    Expect(plan.block_count == 4320U, "derive the exact finite block count");
    Expect(plan.bytes_per_second == 3774873600ULL,
           "report the block-aligned byte rate");
    Expect(plan.total_bytes == 226492416000ULL,
           "report the exact finite byte count");
    Expect(ScheduledOffsetNs(0U, 72U) == 0U,
           "first block is scheduled at the epoch");
    Expect(ScheduledOffsetNs(72U, 72U) == 1000000000ULL,
           "rational scheduling has no one-second drift");
    // Catches overflow in remainder * 1e9, independent of whole seconds.
    Expect(ScheduledOffsetNs(999999999999999999ULL,
                             1000000000000000000ULL) == 999999999ULL,
           "fraction calculation does not overflow");
    using rdma_dada::testing::FixedCadenceSlot;
    using rdma_dada::testing::SelectFixedCadenceSlot;
    using rdma_dada::testing::ValidateFixedCadence;
    using rdma_dada::testing::PressureAccounting;
    using rdma_dada::testing::ValidPressureAccounting;
    Expect(ValidateFixedCadence(10U, 10U, &error), "finite cadence is valid");
    Expect(!ValidateFixedCadence(10U, 1000000001U, &error),
           "reject indistinguishable subnanosecond slots");
    Expect(!ValidateFixedCadence(10U, 0U, &error), "reject zero cadence");
    Expect(!ValidateFixedCadence(std::numeric_limits<std::uint64_t>::max(),
                                1U, &error), "reject overflowing window");
    FixedCadenceSlot slot = SelectFixedCadenceSlot(0U, 10U, 10U, 0U);
    Expect(slot.index == 0U && slot.missed == 0U && !slot.done,
           "first slot starts at the fixed epoch");
    slot = SelectFixedCadenceSlot(1U, 10U, 10U, 350000000U);
    Expect(slot.index == 3U && slot.missed == 2U && !slot.done,
           "skip completely elapsed slots, never replay them");
    slot = SelectFixedCadenceSlot(4U, 10U, 10U, 350000000U);
    Expect(slot.index == 4U && slot.missed == 0U && !slot.done,
           "a completed slot is not retried before the next deadline");
    slot = SelectFixedCadenceSlot(4U, 10U, 10U, 1000000000U);
    Expect(slot.index == 10U && slot.missed == 6U && slot.done,
           "window cutoff counts all remaining slots missed, no late offer");
    slot = SelectFixedCadenceSlot(0U, 3U, 3U, 333333333U);
    Expect(slot.index == 1U && slot.missed == 1U,
           "rational slot boundary belongs only to the next slot");
    PressureAccounting accounting = {10U, 10U, 7U, 5U, 2U, 3U, 1U};
    Expect(ValidPressureAccounting(accounting),
           "published, ring-full, and missed partition offers; lateness is independent");
    accounting.attempted = 8U;
    Expect(!ValidPressureAccounting(accounting), "detect impossible attempt count");
    accounting = {10U, 10U, 0U, 0U, 0U, 10U, 0U};
    Expect(ValidPressureAccounting(accounting), "zero publication is valid accounting");
    accounting = {10U, 10U, 10U, 0U, 10U, 0U, 0U};
    Expect(ValidPressureAccounting(accounting), "all capacity drops remain valid source accounting");
    accounting = {10U, 10U, 10U, 10U, 0U, 0U, 11U};
    Expect(!ValidPressureAccounting(accounting), "late commits cannot exceed publications");
    using rdma_dada::testing::SingleReaderSlotReady;
    Expect(SingleReaderSlotReady(0, 0) == 1, "fresh slot needs no CLEAR token");
    Expect(SingleReaderSlotReady(1, 0) == 0, "reader-held slot is not reusable");
    Expect(SingleReaderSlotReady(1, 1) == 1, "released slot can consume one CLEAR");
    Expect(SingleReaderSlotReady(0, -1) == -1, "semaphore error is not capacity");
    Expect(SingleReaderSlotReady(2, 10) == -1, "multiple transfers violate gate assumptions");

    Expect(!MakeGpuPressurePlan(0U, 1U, 1U, &plan, &error),
           "reject a zero block size");
    Expect(!MakeGpuPressurePlan(1U, 0U, 1U, &plan, &error),
           "reject a zero target rate");
    Expect(!MakeGpuPressurePlan(
               std::numeric_limits<std::uint64_t>::max(),
               std::numeric_limits<std::uint64_t>::max(), 2U,
               &plan, &error),
           "reject plan arithmetic overflow");

    if (failures != 0) return 1;
    std::cout << "gpu pressure plan tests passed\n";
    return 0;
}
