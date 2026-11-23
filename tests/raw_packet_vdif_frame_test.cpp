#include "rdma_dada/simulation/raw_packet_vdif_sender.h"

#include <cstdint>
#include <cstring>
#include <iostream>
#include <string>

namespace s = rdma_dada::simulation;

namespace {
int failures = 0;
void Check(bool condition, const char* message) {
    if (!condition) { std::cerr << "FAIL: " << message << '\n'; ++failures; }
}
std::uint16_t Word(const std::uint8_t* p) {
    return static_cast<std::uint16_t>((unsigned(p[0]) << 8) | p[1]);
}
}

int main() {
    s::RawPacketVdifOptions options;
    options.device = "mlx5_0"; options.port = 1;
    options.source_mac = "ec:0d:9a:1d:fb:46";
    options.destination_mac = "ec:0d:9a:1e:0b:9d";
    s::VdifSenderSimConfig config = {};
    config.source_ip = "174.0.1.100"; config.source_port = 45871;
    config.destination_ip = "174.0.1.103"; config.destination_port = 1000;
    config.path_mtu = 9000;
    std::string error;
    std::uint8_t header[43]; std::memset(header, 0xa5, sizeof(header));
    Check(s::BuildRawPacketVdifHeader(options, config, 4128, 0x1234,
                                    header, 42, &error), "valid UDP wire header");
    const std::uint8_t expected[] = {
        0xec,0x0d,0x9a,0x1e,0x0b,0x9d, 0xec,0x0d,0x9a,0x1d,0xfb,0x46,
        0x08,0x00, 0x45,0x00,0x10,0x3c,0x12,0x34,0x40,0x00,0x40,0x11,
        // IPv4 checksum is checked independently below.
        0x00,0x00, 0xae,0x00,0x01,0x64, 0xae,0x00,0x01,0x67,
        0xb3,0x2f,0x03,0xe8,0x10,0x28,0x00,0x00
    };
    for (std::size_t i=0; i<sizeof(expected); ++i)
        if (i!=24 && i!=25) Check(header[i]==expected[i], "golden Ethernet/IPv4/UDP byte");
    std::uint32_t sum=0;
    for (std::size_t i=14; i<34; i+=2) sum+=Word(header+i);
    while (sum>>16) sum=(sum&0xffffU)+(sum>>16);
    Check(sum==0xffffU, "IPv4 header checksum validates");
    Check(header[42]==0xa5, "builder writes exactly 42 bytes");
    Check(Word(header+16)==4156 && Word(header+38)==4136,
          "MTU excludes Ethernet while UDP length includes UDP header");

    s::VdifSenderSimConfig changed=config;
    changed.path_mtu=4156;
    Check(s::BuildRawPacketVdifHeader(options,changed,4128,0,header,42,&error),
          "exactly fitting path MTU accepted");
    changed.path_mtu=4155;
    Check(!s::BuildRawPacketVdifHeader(options,changed,4128,0,header,42,&error),
          "no IPv4 fragmentation on undersized MTU");
    changed=config; changed.source_port=0;
    Check(!s::BuildRawPacketVdifHeader(options,changed,4128,0,header,42,&error), "zero source port rejected");
    changed=config; changed.destination_port=0;
    Check(!s::BuildRawPacketVdifHeader(options,changed,4128,0,header,42,&error), "zero destination port rejected");
    for (const char* ip : {"174.0.1", "174.0.1.256", "224.0.0.1", "0.0.0.0", "255.255.255.255"}) {
        changed=config; changed.destination_ip=ip;
        Check(!s::BuildRawPacketVdifHeader(options,changed,4128,0,header,42,&error), "invalid destination IPv4 rejected");
        changed=config; changed.source_ip=ip;
        Check(!s::BuildRawPacketVdifHeader(options,changed,4128,0,header,42,&error), "invalid source IPv4 rejected");
    }
    for (const char* mac : {"ec:0d:9a:1d:fb", "ec:0d:9a:1d:fb:46junk", "gg:00:00:00:00:00", "01:00:5e:00:00:01", "00:00:00:00:00:00"}) {
        s::RawPacketVdifOptions bad=options; bad.source_mac=mac;
        Check(!s::BuildRawPacketVdifHeader(bad,config,4128,0,header,42,&error), "invalid source MAC rejected");
        bad=options; bad.destination_mac=mac;
        Check(!s::BuildRawPacketVdifHeader(bad,config,4128,0,header,42,&error), "invalid destination MAC rejected");
    }
    Check(!s::BuildRawPacketVdifHeader(options,config,31,0,header,42,&error), "record shorter than VDIF header rejected");
    changed=config; changed.path_mtu=65535;
    Check(!s::BuildRawPacketVdifHeader(options,changed,65508,0,header,42,&error), "IPv4 length overflow rejected");
    Check(!s::BuildRawPacketVdifHeader(options,config,4128,0,header,41,&error), "short output rejected");
    Check(!s::BuildRawPacketVdifHeader(options,config,4128,0,nullptr,42,&error), "null output rejected");
    if (failures) return 1;
    std::cout << "raw packet frame tests PASS\n";
    return 0;
}
