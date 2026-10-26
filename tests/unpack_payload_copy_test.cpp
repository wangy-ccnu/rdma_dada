#include "rdma_dada/modules/vdif_unpack/payload_copy.h"
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <vector>
#if defined(__unix__) || defined(__APPLE__)
#include <sys/mman.h>
#include <unistd.h>
#endif
namespace u = rdma_dada::modules::vdif_unpack;
int main() {
    u::PayloadCopyMode parsed=u::PayloadCopyMode::Memcpy;
    if (!u::ParsePayloadCopyMode("non-temporal",&parsed) || parsed!=u::PayloadCopyMode::NonTemporal
        || u::ParsePayloadCopyMode("unknown",&parsed)
        || !u::ParsePayloadCopyMode("memcpy",&parsed) || parsed!=u::PayloadCopyMode::Memcpy) return 7;
    const std::size_t lengths[] = {0,1,8,24,63,64,65,72,127,128,4095,4096,4097,8192};
    for (u::PayloadCopyMode mode : {u::PayloadCopyMode::Memcpy, u::PayloadCopyMode::NonTemporal}) {
        if (!u::PayloadCopyModeSupported(mode)) {
            bool rejected = false;
            try { u::PayloadCopyBatch batch(mode); } catch (const std::invalid_argument&) { rejected = true; }
            if (!rejected) return 1;
            std::cout << "explicit non-temporal unsupported: rejected (not executed)\n";
            continue;
        }
        {
            alignas(64) std::uint8_t src[128]={},dst[128]={};
            u::PayloadCopyBatch phase(mode);
            phase.Copy(NULL,NULL,0);
            phase.Copy(dst,src,64); phase.Copy(dst+64,src+64,64);
            phase.Finish(); phase.Finish();
            if (phase.statistics().store_fence_count!=(mode==u::PayloadCopyMode::NonTemporal ? 1U:0U)) return 6;
        }
        for (auto size : lengths) for (std::size_t so=0; so<64; ++so) for (std::size_t d=0; d<64; ++d) {
            std::vector<std::uint8_t> source(size+128), destination(size+256, 0xa5);
            for (std::size_t i=0; i<source.size(); ++i) source[i]=static_cast<std::uint8_t>(i*37+so);
            auto* target=destination.data()+64+d;
            const auto address=reinterpret_cast<std::uintptr_t>(target);
            const auto prefix=std::min(size, static_cast<std::size_t>((64-address%64)%64));
            const auto nt=mode==u::PayloadCopyMode::NonTemporal ? ((size-prefix)/64)*64 : 0;
            u::PayloadCopyBatch batch(mode);
            batch.Copy(target, source.data()+so, size);
            batch.Finish(); batch.Finish();
            const auto stats=batch.statistics();
            if (stats.nt_bytes!=nt || stats.cached_bytes!=size-nt || stats.store_fence_count!=(nt ? 1U:0U)
                || std::memcmp(target,source.data()+so,size)!=0
                || !std::all_of(destination.begin(),destination.begin()+64+d,[](std::uint8_t c){return c==0xa5;})
                || !std::all_of(destination.begin()+64+d+size,destination.end(),[](std::uint8_t c){return c==0xa5;})) return 2;
        }
#if defined(__unix__) || defined(__APPLE__)
        const auto page=static_cast<std::size_t>(sysconf(_SC_PAGESIZE));
        auto* mapping=static_cast<std::uint8_t*>(mmap(NULL,page*4,PROT_READ|PROT_WRITE,MAP_PRIVATE|MAP_ANON,-1,0));
        if (mapping==MAP_FAILED) return 3;
        if (mprotect(mapping+page,page,PROT_NONE) || mprotect(mapping+page*3,page,PROT_NONE)) return 4;
        for (auto size : lengths) if (size<=page) {
            std::memset(mapping+page-size,0x38,size);
            { // Destructor must fence even on unwind, before consumer reads.
                try {
                    u::PayloadCopyBatch batch(mode);
                    batch.Copy(mapping+page*3-size,mapping+page-size,size);
                    throw 7;
                } catch (int) {}
            }
            if (std::memcmp(mapping+page*3-size,mapping+page-size,size)) return 5;
        }
        munmap(mapping,page*4);
#endif
    }
    std::cout << "unpack_payload_copy_test passed\n";
}
