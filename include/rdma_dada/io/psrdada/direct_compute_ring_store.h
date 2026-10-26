#pragma once
#include "rdma_dada/modules/vdif_unpack/vdif_atfp_engine.h"
#include <array>

namespace rdma_dada {
namespace io {
namespace psrdada {
using modules::vdif_unpack::AtfpDirectBlockLease;
using modules::vdif_unpack::AtfpPayloadStorage;
using modules::vdif_unpack::AtfpTimingAggregate;

const char* PayloadStorageName(AtfpPayloadStorage mode);
bool ParsePayloadStorage(const std::string& value, AtfpPayloadStorage* mode);

// Thin block-level binding to installed ipcio. No cancellation/stop operation
// exists here: those APIs publish reservations rather than safely discard them.
class DirectComputeBlockApi {
public:
    virtual ~DirectComputeBlockApi() {}
    virtual std::uint64_t BlockCount() const = 0;
    virtual std::uint64_t BlockCapacity() const = 0;
    virtual std::uint8_t* Open(std::uint64_t* physical_token,
                               std::string* error) = 0;
    virtual bool Close(std::uint64_t valid_bytes, std::string* error) = 0;
};
struct DirectComputeStoreStatistics {
    std::uint64_t reserved_blocks, published_blocks, active_reservations;
    bool ownership_uncertain;
    AtfpTimingAggregate reserve, publish;
};
class DirectComputeRingStore
    : public modules::vdif_unpack::AtfpDirectBlockStore {
public:
    DirectComputeRingStore();
    bool Configure(DirectComputeBlockApi* api, std::uint64_t capacity,
                   bool timing, std::string* error);
    bool BeginTransfer(std::string* error);
    bool Reserve(std::uint64_t sequence, std::uint64_t valid_bytes,
                 AtfpDirectBlockLease* lease, std::string* error) override;
    bool Publish(const AtfpDirectBlockLease& lease, std::uint64_t valid_bytes,
                 std::string* error) override;
    bool Abort(std::string* error) override;
    bool SafeForEod() const;
    const DirectComputeStoreStatistics& statistics() const;

private:
    struct Reservation {
        AtfpDirectBlockLease lease;
        std::uint64_t bytes;
    };
    DirectComputeBlockApi* api_;
    std::uint64_t capacity_, next_sequence_;
    std::size_t head_, size_;
    bool configured_, failed_, timing_, tail_;
    std::array<std::uint64_t, 48> generations_;
    std::array<Reservation, 48> pending_;
    DirectComputeStoreStatistics statistics_;
};
}  // namespace psrdada
}  // namespace io
}  // namespace rdma_dada
