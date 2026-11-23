#pragma once

#include "rdma_dada/simulation/udp_vdif_sender.h"
#include "rdma_dada/simulation/vdif_sender_batch.h"

namespace rdma_dada {
namespace simulation {

class PacedVdifTransport {
public:
    virtual ~PacedVdifTransport() = default;
    virtual const char* Backend() const = 0;
    virtual bool Initialize(const VdifSenderSimConfig&, std::string*) = 0;
    // Acquire returns initialized storage that is not in flight. After Send,
    // the transport owns that storage until it can safely return it again.
    virtual VdifSenderBatch* Acquire(std::string*) = 0;
    virtual std::uint32_t Send(VdifSenderBatch&, VdifSenderStats*, std::string*) = 0;
    virtual bool Drain(VdifSenderStats*, std::string*) = 0;
};

bool RunPacedVdifSender(const VdifSenderSimConfig& config,
                        PacedVdifTransport& transport,
                        VdifSenderStats* stats, std::string* error,
                        std::ostream* progress_output = nullptr);

}  // namespace simulation
}  // namespace rdma_dada
