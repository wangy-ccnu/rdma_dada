#include "rdma_dada/io/psrdada/direct_compute_ring_store.h"
#include <algorithm>
#include <chrono>
#include <limits>
namespace rdma_dada {
namespace io {
namespace psrdada {
namespace {
bool Fail(const char* text, std::string* error) {
    if (error) *error = text;
    return false;
}
void Record(AtfpTimingAggregate* out,
            std::chrono::steady_clock::time_point begin) {
    const auto ns = static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - begin)
            .count());
    ++out->samples;
    out->total_ns += ns;
    out->max_ns = std::max(out->max_ns, ns);
}
}  // namespace
const char* PayloadStorageName(AtfpPayloadStorage mode) {
    return mode == AtfpPayloadStorage::DirectComputeRing ? "direct-compute-ring"
                                                         : "window-copy";
}
bool ParsePayloadStorage(const std::string& value, AtfpPayloadStorage* mode) {
    if (!mode) return false;
    if (value == "window-copy")
        *mode = AtfpPayloadStorage::WindowCopy;
    else if (value == "direct-compute-ring")
        *mode = AtfpPayloadStorage::DirectComputeRing;
    else
        return false;
    return true;
}
DirectComputeRingStore::DirectComputeRingStore()
    : api_(NULL),
      capacity_(0),
      next_sequence_(0),
      head_(0),
      size_(0),
      configured_(false),
      failed_(false),
      timing_(false),
      tail_(false),
      generations_(),
      pending_(),
      statistics_() {}
bool DirectComputeRingStore::Configure(DirectComputeBlockApi* api,
                                       std::uint64_t capacity, bool timing,
                                       std::string* error) {
    if (configured_)
        return Fail("direct compute store is already configured", error);
    if (!api || api->BlockCount() != 48 || api->BlockCapacity() != capacity ||
        !capacity)
        return Fail(
            "direct compute store requires actual 48-block ring and matching "
            "capacity",
            error);
    api_ = api;
    capacity_ = capacity;
    timing_ = timing;
    configured_ = true;
    return true;
}
bool DirectComputeRingStore::BeginTransfer(std::string* error) {
    if (!SafeForEod())
        return Fail(
            "direct store requires owner cleanup before another transfer",
            error);
    next_sequence_ = 0;
    head_ = 0;
    tail_ = false;
    statistics_ = DirectComputeStoreStatistics();
    return true;
}
bool DirectComputeRingStore::Reserve(std::uint64_t sequence,
                                     std::uint64_t bytes,
                                     AtfpDirectBlockLease* lease,
                                     std::string* error) {
    if (!configured_ || failed_ || tail_ || !lease ||
        sequence != next_sequence_ || !bytes || bytes > capacity_ ||
        size_ >= 47)
        return Fail("invalid or exhausted direct compute reservation", error);
    // A failed/throwing Open may have acquired a physical buffer already.
    failed_ = true;
    statistics_.ownership_uncertain = true;
    std::chrono::steady_clock::time_point begin;
    if (timing_) begin = std::chrono::steady_clock::now();
    std::uint64_t token = 48;
    std::uint8_t* data = api_->Open(&token, error);
    if (timing_) Record(&statistics_.reserve, begin);
    if (!data) return false;
    if (token >= 48 ||
        generations_[token] == std::numeric_limits<std::uint64_t>::max())
        return Fail("invalid direct physical block token/generation", error);
    for (std::size_t i = 0; i < size_; ++i)
        if (pending_[(head_ + i) % 48].lease.token == token)
            return Fail("direct physical block still owned", error);
    AtfpDirectBlockLease result = {sequence, token, ++generations_[token], data,
                                   capacity_};
    pending_[(head_ + size_) % 48] = Reservation{result, bytes};
    ++size_;
    ++next_sequence_;
    ++statistics_.reserved_blocks;
    statistics_.active_reservations = size_;
    statistics_.ownership_uncertain = false;
    failed_ = false;
    *lease = result;
    return true;
}
bool DirectComputeRingStore::Publish(const AtfpDirectBlockLease& lease,
                                     std::uint64_t bytes, std::string* error) {
    if (!configured_ || failed_ || !size_)
        return Fail("direct compute store not publishable", error);
    const Reservation& first = pending_[head_];
    if (lease.block_sequence != first.lease.block_sequence ||
        lease.token != first.lease.token ||
        lease.generation != first.lease.generation ||
        lease.data != first.lease.data ||
        lease.capacity != first.lease.capacity || bytes != first.bytes ||
        (bytes < capacity_ && size_ != 1)) {
        failed_ = true;
        return Fail(
            "direct publication must match FIFO lease and compact bytes",
            error);
    }
    failed_ = true;
    statistics_.ownership_uncertain = true;
    std::chrono::steady_clock::time_point begin;
    if (timing_) begin = std::chrono::steady_clock::now();
    const bool ok = api_->Close(bytes, error);
    if (timing_) Record(&statistics_.publish, begin);
    if (!ok) return false;
    head_ = (head_ + 1) % 48;
    --size_;
    ++statistics_.published_blocks;
    statistics_.active_reservations = size_;
    statistics_.ownership_uncertain = false;
    tail_ = bytes < capacity_;
    failed_ = false;
    return true;
}
bool DirectComputeRingStore::Abort(std::string* error) {
    // Installed ipcio has no safe discard. Never close/stop/unlock pending
    // data.
    failed_ = true;
    if (size_ || statistics_.ownership_uncertain)
        return Fail("direct reservations require exact owner ring cleanup",
                    error);
    return true;
}
bool DirectComputeRingStore::SafeForEod() const {
    return configured_ && !failed_ && !size_ &&
           !statistics_.ownership_uncertain;
}
const DirectComputeStoreStatistics& DirectComputeRingStore::statistics() const {
    return statistics_;
}
}  // namespace psrdada
}  // namespace io
}  // namespace rdma_dada
