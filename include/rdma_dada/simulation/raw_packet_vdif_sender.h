#pragma once

#include "rdma_dada/simulation/vdif_sender_sim.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

namespace rdma_dada {
namespace simulation {

class PacedVdifTransport;

struct RawPacketVdifOptions {
    std::string device;
    unsigned int port = 1;
    std::string source_mac;
    std::string destination_mac;
};

constexpr std::size_t kRawPacketVdifHeaderBytes = 42;

// The caller supplies only the Ethernet/IPv4/UDP prefix. The VDIF record is a
// second SGE, and the NIC generates its UDP checksum through IBV_SEND_IP_CSUM.
bool BuildRawPacketVdifHeader(const RawPacketVdifOptions& options,
                             const VdifSenderSimConfig& config,
                             std::size_t record_bytes,
                             std::uint16_t ipv4_id,
                             std::uint8_t* header,
                             std::size_t header_capacity,
                             std::string* error);

std::unique_ptr<PacedVdifTransport> CreateRawPacketVdifTransport(
    const RawPacketVdifOptions& options);

}  // namespace simulation
}  // namespace rdma_dada
