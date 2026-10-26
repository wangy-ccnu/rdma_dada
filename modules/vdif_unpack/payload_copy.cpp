#include "rdma_dada/modules/vdif_unpack/payload_copy.h"
#include <algorithm>
#include <cstring>
#include <stdexcept>
#if defined(__x86_64__) || defined(_M_X64)
#include <emmintrin.h>
#endif

namespace rdma_dada { namespace modules { namespace vdif_unpack {
const char* PayloadCopyModeName(PayloadCopyMode mode) {
    return mode == PayloadCopyMode::NonTemporal ? "non-temporal" : "memcpy";
}
bool ParsePayloadCopyMode(const char* text, PayloadCopyMode* mode) {
    if (!text || !mode) return false;
    if (std::strcmp(text, "memcpy") == 0) *mode = PayloadCopyMode::Memcpy;
    else if (std::strcmp(text, "non-temporal") == 0) *mode = PayloadCopyMode::NonTemporal;
    else return false;
    return true;
}
bool PayloadCopyModeSupported(PayloadCopyMode mode) {
    if (mode == PayloadCopyMode::Memcpy) return true;
#if defined(__x86_64__) || defined(_M_X64)
    return mode == PayloadCopyMode::NonTemporal;
#else
    return false;
#endif
}
PayloadCopyBatch::PayloadCopyBatch(PayloadCopyMode mode) : mode_(mode), finished_(false) {
    if (!PayloadCopyModeSupported(mode))
        throw std::invalid_argument("non-temporal payload copy requires x86-64 SSE2");
}
PayloadCopyBatch::~PayloadCopyBatch() { Finish(); }
void PayloadCopyBatch::Copy(void* destination, const void* source, std::size_t size) {
    if (finished_) throw std::logic_error("payload copy batch already finished");
    if (!size) return;
    auto* dst = static_cast<std::uint8_t*>(destination);
    const auto* src = static_cast<const std::uint8_t*>(source);
    if (mode_ == PayloadCopyMode::Memcpy) {
        std::memcpy(dst, src, size);
        statistics_.cached_bytes += size;
        return;
    }
#if defined(__x86_64__) || defined(_M_X64)
    const std::size_t prefix = std::min(size, static_cast<std::size_t>(
        (64U - reinterpret_cast<std::uintptr_t>(dst) % 64U) % 64U));
    if (prefix) std::memcpy(dst, src, prefix);
    dst += prefix; src += prefix; size -= prefix;
    const std::size_t body = size / 64U * 64U;
    for (std::size_t offset = 0; offset < body; offset += 64U) {
        for (std::size_t lane = 0; lane < 64U; lane += 16U) {
            const __m128i value = _mm_loadu_si128(
                reinterpret_cast<const __m128i*>(src + offset + lane));
            _mm_stream_si128(reinterpret_cast<__m128i*>(dst + offset + lane), value);
        }
    }
    const std::size_t tail = size - body;
    if (tail) std::memcpy(dst + body, src + body, tail);
    statistics_.nt_bytes += body;
    statistics_.cached_bytes += prefix + tail;
#endif
}
void PayloadCopyBatch::Finish() noexcept {
    if (finished_) return;
#if defined(__x86_64__) || defined(_M_X64)
    if (statistics_.nt_bytes) { _mm_sfence(); ++statistics_.store_fence_count; }
#endif
    finished_ = true;
}
}}}
