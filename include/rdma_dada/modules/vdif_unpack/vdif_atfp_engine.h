#pragma once

#include "rdma_dada/config/pipeline_config.h"
#include "rdma_dada/modules/vdif_unpack/atfp_block_view.h"
#include "rdma_dada/modules/vdif_unpack/payload_copy.h"
#include "rdma_dada/modules/vdif_unpack/vdif_timeline.h"
#include "rdma_dada/modules/vdif_unpack/vdif_unpack_config.h"

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace rdma_dada {
namespace modules {
namespace vdif_unpack {

enum class AtfpPayloadStorage { WindowCopy, DirectComputeRing };

// A physical writer lease, not a modulo-indexed pointer. Tokens are physical
// block indices [0, compute_ring_blocks); generations strictly increase on
// reuse.
struct AtfpDirectBlockLease {
    std::uint64_t block_sequence;
    std::uint64_t token;
    std::uint64_t generation;
    std::uint8_t* data;
    std::uint64_t capacity;
};

// Non-owning external storage boundary. The coordinator alone calls these
// methods; workers only copy or zero-fill validated, disjoint destinations. Reserve
// acquires FIFO blocks and can apply downstream backpressure. Publish commits
// exactly valid_bytes in sequence. Failed Publish must retain the reservation.
// Reserve is not assumed failure/exception atomic. Unknown acquisition remains
// visible in statistics until Abort (including owner cleanup) proves success.
// Abort is fail-stop: never publish unfinished bytes, and leave external ring
// cleanup to its owner if safe cancellation is unavailable. No implicit stop,
// zero-byte commits, or automatic restart are permitted by this interface.
class AtfpDirectBlockStore {
   public:
    virtual ~AtfpDirectBlockStore() {}
    virtual bool Reserve(std::uint64_t block_sequence,
                         std::uint64_t valid_bytes, AtfpDirectBlockLease* lease,
                         std::string* error) = 0;
    virtual bool Publish(const AtfpDirectBlockLease& lease,
                         std::uint64_t valid_bytes, std::string* error) = 0;
    virtual bool Abort(std::string* error) = 0;
};

struct VdifAtfpWorkerTiming {
    int cpu;
    AtfpTimingAggregate parse;
    AtfpTimingAggregate copy;
    std::uint64_t copy_bytes;
};

struct VdifAtfpStatistics {
    PayloadCopyMode copy_mode;
    PayloadCopyStatistics payload_copy;
    AtfpPayloadStorage payload_storage;
    std::uint64_t private_payload_bytes;
    std::uint64_t direct_reserved_blocks;
    std::uint64_t direct_published_blocks;
    std::uint64_t direct_active_reservations;
    // Known counts exclude a Reserve that failed/threw after acquisition.
    // False is restored only after successful cleanup or a proven Reserve.
    bool direct_ownership_uncertain;
    std::uint64_t direct_reservations_high_watermark;
    bool timing_diagnostics_enabled;
    AtfpTimingAggregate worker_parse;
    AtfpTimingAggregate worker_copy;
    AtfpTimingAggregate parse_workers;
    AtfpTimingAggregate copy_workers;
    AtfpTimingAggregate prepare_missing;
    AtfpTimingAggregate lease_wait;
    std::uint64_t worker_copy_bytes;
    std::uint64_t prepare_missing_zero_calls;
    std::uint64_t prepare_missing_zero_bytes;
    std::uint64_t prepare_missing_parallel_blocks;
    // Indexed in the configured parser-worker order; cpu=-1 means unpinned.
    std::vector<VdifAtfpWorkerTiming> workers;
    std::uint64_t received_records;
    std::uint64_t accepted_packets;
    std::uint64_t invalid_header_packets;
    std::uint64_t invalid_data_packets;
    std::uint64_t unknown_station_packets;
    std::uint64_t duplicate_packets;
    std::uint64_t late_packets;
    std::uint64_t out_of_range_packets;
    std::uint64_t completed_groups;
    std::uint64_t incomplete_groups;
    std::uint64_t fully_missing_groups;
    std::uint64_t missing_station_packets;
    std::uint64_t expected_station_packets;
    std::uint64_t large_gap_advances;
    std::uint64_t large_gap_advanced_groups;
    std::uint64_t max_station_ordinal_skew;
    std::uint64_t single_station_raw_blocks;
    std::uint64_t mixed_station_raw_blocks;
    std::uint64_t max_station_records_per_raw_block;
    std::uint64_t max_consecutive_station_records;
    std::uint64_t payload_copy_calls;
    std::uint64_t payload_copy_bytes;
    std::uint64_t emitted_blocks;
    std::uint64_t emitted_bytes;
    std::uint64_t raw_block_service_samples;
    std::uint64_t raw_block_service_ns_total;
    std::uint64_t raw_block_service_ns_max;
    std::uint64_t raw_block_service_ns_p50;
    std::uint64_t raw_block_service_ns_p95;
    std::uint64_t raw_block_arrival_interval_samples;
    std::uint64_t raw_block_arrival_interval_ns_total;
    std::uint64_t raw_block_arrival_interval_ns_max;
    std::uint64_t raw_block_arrival_interval_ns_p50;
    std::uint64_t raw_block_arrival_interval_ns_p95;
    std::uint64_t timing_quantization_ns;
    std::vector<std::uint64_t> station_observed_packets;
    std::vector<std::uint64_t> station_accepted_packets;
    std::vector<std::uint64_t> station_late_packets;
    std::vector<std::uint64_t> station_highest_ordinals;
    std::vector<std::uint64_t> missing_station_packets_per_second;
};

// One cache-friendly parse result. The raw-record address is reconstructed
// from record_index so descriptors never own pointers or heap storage.
struct ParsedRecordDescriptor {
    std::uint64_t ordinal;
    std::uint32_t record_index;
    std::uint16_t antenna;
    std::uint8_t flags;
    std::uint8_t reserved;
};

typedef std::function<bool(const AtfpBlockView&, std::string*)>
    VdifAtfpBlockEmitter;

class VdifAtfpUnpackEngine {
public:
    VdifAtfpUnpackEngine();
    ~VdifAtfpUnpackEngine();

    // Select before Prepare. With a direct store, emitters are unused and may
    // be empty; all output is published through the store on this coordinator.
    // Store must outlive transfer operations. Successful transfers may repeat;
    // a failed/aborted direct engine must be replaced after owner cleanup.
    bool ConfigureDirectStore(AtfpDirectBlockStore* store, std::string* error);
    bool ConfigureCopyMode(PayloadCopyMode mode, std::string* error);
    // Parallel by default with a direct store; otherwise serial.
    // Override before Prepare; enabling explicitly requires a direct store.
    bool ConfigureParallelMissingFill(bool enabled, std::string* error);
    // Coordinator only, between Consume/Finish calls, after workers quiesce.
    // Idempotent; false retains unresolved ownership and permits a retry.
    bool AbortDirectTransfer(std::string* error);
    bool Prepare(const VdifUnpackConfig& config,
                 const PipelineConfig& pipeline,
                 const VdifUnpackLayout& layout,
                 std::string* error);
    // Ordered CPUs: coordinator, one or more parse/copy workers, writer.
    bool ConfigureThreadCpus(const std::vector<int>& cpus,
                             std::string* error);
    bool BeginTransfer(const VdifTimeline& timeline, std::string* error);
    bool BeginTransfer(const VdifTimeline& timeline,
                       bool collect_missing_per_second,
                       std::string* error);
    bool BeginTransfer(const VdifTimeline& timeline,
                       bool collect_missing_per_second,
                       bool discard_before_timeline_start,
                       std::string* error);
    bool Configure(const VdifUnpackConfig& config,
                   const PipelineConfig& pipeline,
                   const VdifUnpackLayout& layout,
                   const VdifTimeline& timeline,
                   std::string* error);
    bool BeginTransfer(const VdifTimeline& timeline,
                       bool collect_missing_per_second,
                       bool discard_before_timeline_start,
                       bool timing_diagnostics,
                       std::string* error);
    bool ConsumeRawBlock(const std::uint8_t* data,
                         std::uint64_t size,
                         std::uint64_t raw_block_sequence,
                         const VdifAtfpBlockEmitter& emit,
                         std::string* error);
    bool ConsumeRawBlockAsync(const std::uint8_t* data,
                              std::uint64_t size,
                              std::uint64_t raw_block_sequence,
                              const VdifAtfpBlockEmitter& emit,
                              std::string* error);
    bool Finish(const VdifAtfpBlockEmitter& emit, std::string* error);
    bool FinishAsync(const VdifAtfpBlockEmitter& emit, std::string* error);
    bool ReleasePublishedBlock(std::uint64_t lease_id, std::string* error);
    // Coordinator-owned snapshot only: call between Consume/Finish calls,
    // never concurrently with them. Worker totals are derived idempotently.
    const VdifAtfpStatistics& statistics() const;
    bool prepared() const;
    std::uint64_t prepared_window_bytes() const;

private:
    bool ConsumeRawBlockAsyncImpl(const std::uint8_t* data,
                                  std::uint64_t size,
                                  std::uint64_t raw_block_sequence,
                                  const VdifAtfpBlockEmitter& emit,
                                  std::string* error);
    bool FinishAsyncImpl(const VdifAtfpBlockEmitter& emit, std::string* error);
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace vdif_unpack
}  // namespace modules
}  // namespace rdma_dada
