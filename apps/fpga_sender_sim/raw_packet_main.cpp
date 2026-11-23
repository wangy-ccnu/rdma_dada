#include "rdma_dada/simulation/paced_vdif_transport.h"
#include "rdma_dada/simulation/raw_packet_vdif_sender.h"

#include <cstring>
#include <iostream>
#include <memory>
#include <string>

int main(int argc, char** argv) {
    const bool progress = argc == 8 &&
        std::strcmp(argv[7], "--progress-1hz") == 0;
    const bool probe = argc == 8 && std::strcmp(argv[7], "--probe-only") == 0;
    if ((argc != 7 && !progress && !probe) ||
        std::strcmp(argv[2], "--raw-packet") != 0) {
        std::cerr << "usage: fpga_sender_sim_raw_packet CONFIG.json --raw-packet "
                     "DEVICE PORT SOURCE_MAC DESTINATION_MAC "
                     "[--progress-1hz|--probe-only]\n";
        return 2;
    }

    unsigned int port = 0;
    for (const char* p = argv[4]; *p; ++p) {
        if (*p < '0' || *p > '9' || port > 25U ||
            (port == 25U && *p > '5')) {
            std::cerr << "CONFIG_ERROR: RAW_PACKET port must be in 1..255\n";
            return 1;
        }
        port = port * 10U + static_cast<unsigned int>(*p - '0');
    }
    if (port == 0 || argv[3][0] == '\0') {
        std::cerr << "CONFIG_ERROR: RAW_PACKET device and port are required\n";
        return 1;
    }
    namespace sim = rdma_dada::simulation;
    sim::VdifSenderSimConfig config = {};
    std::string error;
    if (!sim::LoadVdifSenderSimConfig(argv[1], &config, &error)) {
        std::cerr << "CONFIG_ERROR: " << error << '\n';
        return 1;
    }
    sim::RawPacketVdifOptions options;
    options.device = argv[3];
    options.port = port;
    options.source_mac = argv[5];
    options.destination_mac = argv[6];
    auto transport = sim::CreateRawPacketVdifTransport(options);
    if (probe) {
        if ((config.schema_version != 2U && config.schema_version != 3U) ||
            config.mode != "PACED") {
            std::cerr << "CONFIG_ERROR: RAW_PACKET requires PACED v2/v3\n";
            return 1;
        }
        if (!transport->Initialize(config, &error)) {
            std::cerr << "RAW_PACKET_PROBE_ERROR: " << error << '\n';
            return 1;
        }
        std::cout << "RAW_PACKET_READY\n";
        return 0;
    }
    sim::VdifSenderStats stats = {};
    if (!sim::RunPacedVdifSender(
            config, *transport, &stats, &error, progress ? &std::cout : nullptr)) {
        // Preserve the three boundaries separately even if QP submission fails.
        std::cerr << "SEND_ERROR: " << error
                  << "; posted=" << stats.tx_posted_packets
                  << " completed=" << stats.tx_completed_packets
                  << " cq_errors=" << stats.tx_cq_errors << '\n';
        return 1;
    }
    std::cout << sim::FormatVdifSenderStatsJson(config, stats);
    return 0;
}
