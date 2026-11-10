#pragma once
#include <cstddef>
#include <cstdint>

namespace rdma_dada { namespace modules { namespace vdif_unpack {
enum class PayloadCopyMode { Memcpy, NonTemporal };
const char* PayloadCopyModeName(PayloadCopyMode mode);
bool ParsePayloadCopyMode(const char* text, PayloadCopyMode* mode);
bool PayloadCopyModeSupported(PayloadCopyMode mode);
struct PayloadCopyStatistics {
    std::uint64_t nt_bytes = 0;
    std::uint64_t cached_bytes = 0;
    std::uint64_t store_fence_count = 0;
};
// Thread-confined phase. No copy may be issued after Finish. Finish and the
// destructor are idempotent; fence precedes publication and timing completion.
class PayloadCopyBatch {
 public:
    explicit PayloadCopyBatch(PayloadCopyMode mode);
    ~PayloadCopyBatch();
    void Copy(void* destination, const void* source, std::size_t size);
    void Finish() noexcept;
    const PayloadCopyStatistics& statistics() const { return statistics_; }
 private:
    PayloadCopyBatch(const PayloadCopyBatch&) = delete;
    PayloadCopyBatch& operator=(const PayloadCopyBatch&) = delete;
    PayloadCopyMode mode_;
    PayloadCopyStatistics statistics_;
    bool finished_;
};
}}}  // namespace rdma_dada::modules::vdif_unpack
