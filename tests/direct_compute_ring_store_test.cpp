#include "rdma_dada/io/psrdada/direct_compute_ring_store.h"
#include "rdma_dada/modules/vdif_unpack/project_vdif_v1.h"
#include <iostream>
#include <stdexcept>
#include <vector>

namespace io = rdma_dada::io::psrdada;
namespace unpack = rdma_dada::modules::vdif_unpack;
int failures = 0;
void Expect(bool value, const char* text) {
    if (!value) {
        std::cerr << "FAIL: " << text << '\n';
        ++failures;
    }
}
struct Api : io::DirectComputeBlockApi {
    std::vector<std::vector<std::uint8_t>> buffers;
    std::vector<std::vector<std::uint8_t>> published;
    std::uint64_t cursor = 0, closes = 0, blocks = 48, capacity = 64;
    bool fail_open = false, throw_open = false, fail_close = false;
    explicit Api(std::uint64_t count = 48)
        : buffers(count, std::vector<std::uint8_t>(64, 0xcd)), blocks(count) {}
    std::uint64_t BlockCount() const override { return blocks; }
    std::uint64_t BlockCapacity() const override { return capacity; }
    std::uint8_t* Open(std::uint64_t* token, std::string*) override {
        *token = cursor++ % blocks;
        if (throw_open) throw std::runtime_error("acquired then threw");
        if (fail_open) return NULL;
        return buffers[*token].data();
    }
    bool Close(std::uint64_t bytes, std::string*) override {
        if (fail_close) return false;
        const auto& buffer = buffers[closes % blocks];
        published.emplace_back(buffer.begin(), buffer.begin() + bytes);
        ++closes;
        return true;
    }
};

void TestEngineThroughAdapterCompactTail() {
    Api api;
    api.capacity = 32;
    io::DirectComputeRingStore store;
    unpack::VdifAtfpUnpackEngine engine;
    std::string error;
    Expect(
        store.Configure(&api, 32, true, &error) && store.BeginTransfer(&error),
        "composed adapter begins");
    rdma_dada::PipelineConfig p = {};
    p.nant = 2;
    p.nchan = 2;
    p.npol = 1;
    p.payload_order = "TFP";
    p.packet_header_bytes = 32;
    p.packet_payload_bytes = 8;
    p.packet_samples = 2;
    p.packet_nbit = 16;
    p.sample_interval_us = 1;
    p.records_per_block = 4;
    p.raw_ring_blocks = 16;
    p.compute_ring_blocks = 48;
    p.utc_start = "2026-01-01-00:16:40";
    unpack::VdifUnpackConfig c = {};
    c.first_channel_id = 20;
    c.antenna_map = {10, 11};
    c.window_blocks = 33;
    c.reorder_horizon_groups = 32;
    c.max_window_bytes = 1056;
    c.output_memory = "HOST";
    unpack::VdifUnpackLayout l = {40, 4, 16, 66, 1056, 32};
    unpack::VdifTimeline t = {};
    t.group_period_ps = 2000000;
    t.start_reference_epoch = 52;
    t.start_seconds = 1000;
    t.expected_groups = 3;
    const bool prepared = engine.ConfigureDirectStore(&store, &error) &&
                          engine.Configure(c, p, l, t, &error);
    Expect(prepared, "real engine configures through adapter");
    if (!prepared) {
        std::cerr << "composed preparation: " << error << '\n';
        return;
    }
    auto record = [&](unsigned group, unsigned antenna) {
        unpack::ProjectVdifHeader h = {};
        h.seconds_from_reference_epoch = 1000;
        h.reference_epoch = 52;
        h.frame_number_within_second = group;
        h.station_id = 10 + antenna;
        h.first_channel_id = 20;
        h.nchan = 2;
        h.npol = 1;
        h.nsamp_per_packet = 2;
        h.component_bits = 8;
        h.frame_length_units_8_bytes = 5;
        std::vector<std::uint8_t> bytes(40);
        Expect(unpack::EncodeProjectVdifV1(h, bytes.data(), 32, &error),
               "composed record encodes");
        for (unsigned i = 0; i < 8; ++i)
            bytes[32 + i] = group * 32 + antenna * 8 + i;
        return bytes;
    };
    std::vector<std::uint8_t> first, second;
    for (unsigned a = 0; a < 2; ++a)
        for (unsigned g = 0; g < 2; ++g) {
            const auto b = record(g, a);
            first.insert(first.end(), b.begin(), b.end());
        }
    for (unsigned a = 0; a < 2; ++a) {
        const auto b = record(2, a);
        second.insert(second.end(), b.begin(), b.end());
    }
    Expect(engine.ConsumeRawBlock(first.data(), first.size(), 0, {}, &error) &&
               engine.ConsumeRawBlock(second.data(), second.size(), 1, {},
                                      &error) &&
               engine.Finish({}, &error),
           "real engine publishes through FIFO adapter");
    const std::vector<std::vector<std::uint8_t>> golden = {
        {0, 1, 2,  3,  4,  5,  6,  7,  32, 33, 34, 35, 36, 37, 38, 39,
         8, 9, 10, 11, 12, 13, 14, 15, 40, 41, 42, 43, 44, 45, 46, 47},
        {64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79}};
    Expect(api.published == golden,
           "composed engine/adapter matches literal ATFP full/tail golden");
    Expect(store.SafeForEod() && engine.prepared_window_bytes() == 0,
           "composed direct transfer owns no unfinished block/window");
}

int main() {
    TestEngineThroughAdapterCompactTail();
    std::string error;
    unpack::AtfpPayloadStorage mode = unpack::AtfpPayloadStorage::WindowCopy;
    Expect(std::string(io::PayloadStorageName(mode)) == "window-copy",
           "old mode defaults");
    Expect(io::ParsePayloadStorage("direct-compute-ring", &mode),
           "direct selector accepts");
    Expect(std::string(io::PayloadStorageName(mode)) == "direct-compute-ring",
           "direct selection records its actual name");
    Expect(!io::ParsePayloadStorage("direct", &mode) &&
               !io::ParsePayloadStorage("", &mode),
           "selector rejects unknown spelling");
    Expect(io::ParsePayloadStorage("window-copy", &mode),
           "reference selector accepts");
    {
        Api api;
        io::DirectComputeRingStore store;
        api.blocks = 8;
        Expect(!store.Configure(&api, 64, false, &error) && api.cursor == 0,
               "actual physical48 required before effects");
        api.blocks = 48;
        api.capacity = 32;
        Expect(!store.Configure(&api, 64, false, &error),
               "actual block capacity checked");
    }
    {
        Api api;
        io::DirectComputeRingStore store;
        const bool prepared = store.Configure(&api, 64, true, &error) &&
                              store.BeginTransfer(&error);
        Expect(prepared, "store prepares");
        if (!prepared) return 1;
        unpack::AtfpDirectBlockLease a = {}, b = {};
        Expect(store.Reserve(0, 64, &a, &error) &&
                   store.Reserve(1, 16, &b, &error),
               "multiple direct leases reserve FIFO");
        a.data[0] = 0x42;
        b.data[0] = 0x19;
        Expect(store.Publish(a, 64, &error) && store.Publish(b, 16, &error),
               "normal and compact tail publish");
        Expect(api.closes == 2 && store.SafeForEod() &&
                   store.statistics().published_blocks == 2,
               "owned bytes publish exactly once");
        Expect(store.BeginTransfer(&error), "successful transfer repeats");
        for (unsigned i = 0; i < 50; ++i) {
            unpack::AtfpDirectBlockLease lease = {};
            Expect(store.Reserve(i, 64, &lease, &error) &&
                       store.Publish(lease, 64, &error),
                   "fresh token generations survive physical wrap");
        }
        Expect(store.statistics().reserve.samples == 50 &&
                   store.statistics().publish.samples == 50,
               "block timings reset and record real calls");
    }
    for (unsigned fault = 0; fault < 5; ++fault) {
        Api api;
        io::DirectComputeRingStore store;
        Expect(store.Configure(&api, 64, false, &error) &&
                   store.BeginTransfer(&error),
               "fault store begins");
        unpack::AtfpDirectBlockLease a = {}, b = {};
        if (fault == 0 || fault == 1) {
            api.fail_open = fault == 0;
            api.throw_open = fault == 1;
            try {
                Expect(!store.Reserve(0, 64, &a, &error),
                       "failed open propagates");
            } catch (const std::runtime_error&) {
                Expect(fault == 1, "unexpected throw");
            }
        } else {
            Expect(store.Reserve(0, 64, &a, &error) &&
                       store.Reserve(1, 64, &b, &error),
                   "fault owns two blocks");
            if (fault == 2)
                Expect(!store.Publish(b, 64, &error),
                       "N+1 cannot close before N");
            if (fault == 3) {
                api.fail_close = true;
                Expect(!store.Publish(a, 64, &error),
                       "close failure propagates");
            }
            if (fault == 4) {
                ++a.generation;
                Expect(!store.Publish(a, 64, &error),
                       "stale generation cannot close block");
            }
        }
        Expect(!store.Abort(&error) && !store.SafeForEod(),
               "abort cannot claim physical cancellation");
        Expect(!store.BeginTransfer(&error),
               "failed/pending ring cannot restart");
        Expect(api.closes == 0,
               "abort never zero/full closes unfinished reservations");
        if (fault < 2)
            Expect(store.statistics().ownership_uncertain,
                   "failed/throwing open preserves ownership uncertainty");
    }
    {
        Api api;
        io::DirectComputeRingStore store;
        Expect(store.Configure(&api, 64, false, &error) &&
                   store.BeginTransfer(&error),
               "limit store begins");
        unpack::AtfpDirectBlockLease lease = {};
        for (unsigned i = 0; i < 47; ++i)
            Expect(store.Reserve(i, 64, &lease, &error),
                   "47 outstanding permitted");
        Expect(!store.Reserve(47, 64, &lease, &error) && api.cursor == 47,
               "48th open rejected before API");
        Expect(!store.Abort(&error) && api.closes == 0,
               "many-reservation abort leaves owner cleanup");
    }
    {
        Api api(75);
        io::DirectComputeRingStore store;
        const bool ready = store.Configure(&api, 64, true, &error) &&
                           store.BeginTransfer(&error);
        Expect(ready, "75 physical blocks support the one-second window");
        if (ready) {
            std::vector<unpack::AtfpDirectBlockLease> leases(74);
            for (unsigned i = 0; i < 74; ++i) {
                const bool reserved = store.Reserve(i, 64, &leases[i], &error);
                Expect(reserved, "74 simultaneous reservations are permitted");
                if (reserved) leases[i].data[0] = static_cast<std::uint8_t>(i);
            }
            unpack::AtfpDirectBlockLease overflow = {};
            Expect(!store.Reserve(74, 64, &overflow, &error) && api.cursor == 74,
                   "75th simultaneous reservation cannot reach the API");
            for (unsigned i = 0; i < 74; ++i) {
                Expect(store.Publish(leases[i], 64, &error) &&
                           api.published.back()[0] == i, "expanded window publishes FIFO");
            }
            for (unsigned i = 74; i < 77; ++i) {
                unpack::AtfpDirectBlockLease lease = {};
                const auto bytes = i == 76 ? 16U : 64U;
                Expect(store.Reserve(i, bytes, &lease, &error) &&
                           lease.token == i % 75 && store.Publish(lease, bytes, &error),
                       "expanded store wraps and publishes compact tail");
            }
            Expect(api.closes == 77 && store.SafeForEod(), "expanded window reaches EOD");
        }
    }
    if (failures) return 1;
    std::cout << "direct_compute_ring_store_test passed\n";
}
