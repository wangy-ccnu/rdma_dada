#include "rdma_dada/simulation/raw_packet_vdif_sender.h"

#include <arpa/inet.h>
#include <cstring>

namespace rdma_dada {
namespace simulation {
namespace {

bool Fail(const char* message, std::string* error) {
    if (error) *error = message;
    return false;
}

int Hex(char c) {
    if (c >= '0' && c <= '9') return c-'0';
    if (c >= 'a' && c <= 'f') return c-'a'+10;
    if (c >= 'A' && c <= 'F') return c-'A'+10;
    return -1;
}

bool Mac(const std::string& text, std::uint8_t* bytes) {
    if (text.size() != 17) return false;
    bool nonzero = false;
    for (std::size_t i=0; i<6; ++i) {
        const int high=Hex(text[i*3]), low=Hex(text[i*3+1]);
        if (high < 0 || low < 0 || (i<5 && text[i*3+2]!=':')) return false;
        bytes[i]=static_cast<std::uint8_t>((high<<4)|low);
        nonzero=nonzero || bytes[i]!=0;
    }
    return nonzero && (bytes[0]&1U)==0;
}

bool Ip(const std::string& text, std::uint8_t* bytes) {
    in_addr address = {};
    if (inet_pton(AF_INET,text.c_str(),&address)!=1) return false;
    const std::uint32_t host=ntohl(address.s_addr);
    if (host==0 || host==0xffffffffU || (host>>24)==0 || (host>>28)>=14) return false;
    std::memcpy(bytes,&address.s_addr,4);
    return true;
}

void Word(std::uint8_t* p, std::uint16_t value) {
    p[0]=static_cast<std::uint8_t>(value>>8);
    p[1]=static_cast<std::uint8_t>(value);
}

}  // namespace

bool BuildRawPacketVdifHeader(const RawPacketVdifOptions& options,
                             const VdifSenderSimConfig& config,
                             std::size_t record_bytes,
                             std::uint16_t ipv4_id,
                             std::uint8_t* header,
                             std::size_t header_capacity,
                             std::string* error) {
    if (!header || header_capacity<kRawPacketVdifHeaderBytes)
        return Fail("RAW_PACKET header output must hold 42 bytes",error);
    if (record_bytes<32 || record_bytes>65535U-28U ||
        config.path_mtu>65535U || config.path_mtu<record_bytes+28U)
        return Fail("RAW_PACKET record must fit the unfragmented IPv4 path MTU",error);
    if (!config.source_port || !config.destination_port)
        return Fail("RAW_PACKET UDP ports must be nonzero",error);
    std::uint8_t bytes[kRawPacketVdifHeaderBytes] = {};
    if (!Mac(options.destination_mac,bytes) || !Mac(options.source_mac,bytes+6))
        return Fail("RAW_PACKET requires canonical nonzero unicast MAC addresses",error);
    if (!Ip(config.source_ip,bytes+26) || !Ip(config.destination_ip,bytes+30))
        return Fail("RAW_PACKET requires numeric unicast IPv4 endpoints",error);
    Word(bytes+12,0x0800);
    bytes[14]=0x45;  // IPv4, no options and no VLAN: receiver strips 42 bytes.
    Word(bytes+16,static_cast<std::uint16_t>(record_bytes+28));
    Word(bytes+18,ipv4_id);
    Word(bytes+20,0x4000);  // Never fragment.
    bytes[22]=64; bytes[23]=17;
    std::uint32_t sum=0;
    for (std::size_t i=14; i<34; i+=2)
        sum+=(static_cast<std::uint32_t>(bytes[i])<<8)|bytes[i+1];
    while (sum>>16) sum=(sum&0xffffU)+(sum>>16);
    Word(bytes+24,static_cast<std::uint16_t>(~sum));
    Word(bytes+34,config.source_port); Word(bytes+36,config.destination_port);
    Word(bytes+38,static_cast<std::uint16_t>(record_bytes+8));
    // UDP checksum stays zero here; Initialize requires NIC checksum offload.
    std::memcpy(header,bytes,sizeof(bytes));
    return true;
}

}  // namespace simulation
}  // namespace rdma_dada
