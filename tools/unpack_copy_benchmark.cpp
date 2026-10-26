// Bounded memory-path diagnostic; deliberately not a DADA protocol benchmark.
#include "rdma_dada/modules/vdif_unpack/atfp_block_writer.h"
#include "rdma_dada/modules/vdif_unpack/project_vdif_v1.h"
#include "rdma_dada/modules/vdif_unpack/vdif_atfp_engine.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <vector>
#if defined(__linux__)
#include <sched.h>
#include <sys/shm.h>
#endif

namespace {
namespace unpack = rdma_dada::modules::vdif_unpack;
typedef std::chrono::steady_clock Clock;
std::uint64_t Now() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();
}
void Require(bool ok, const std::string& error) {
    if (!ok) throw std::runtime_error(error);
}
void Bind(int cpu) {
#if defined(__linux__)
    if (cpu >= 0) {
        cpu_set_t mask;
        CPU_ZERO(&mask);
        CPU_SET(cpu, &mask);
        Require(sched_setaffinity(0, sizeof(mask), &mask) == 0, "cannot bind benchmark CPU");
    }
#else
    Require(cpu < 0, "target execution requires Linux");
#endif
}
// IPC_PRIVATE, never a DADA key/semaphore. IPC_RMID immediately after attach
// makes mappings kernel-owned cleanup even when the wall timeout kills us.
class Buffer {
public:
    Buffer(std::uint64_t size, bool shared) : data_(NULL), shared_(shared) {
#if defined(__linux__)
        if (shared_) {
            const int id = shmget(IPC_PRIVATE, size, IPC_CREAT | 0600);
            Require(id >= 0, "shmget failed");
            void* address = shmat(id, NULL, 0);
            const int removed = shmctl(id, IPC_RMID, NULL);
            if (address == reinterpret_cast<void*>(-1))
                throw std::runtime_error("shmat failed; private segment marked for removal");
            data_ = static_cast<std::uint8_t*>(address);
            if (removed != 0) {
                shmdt(data_);
                throw std::runtime_error("cannot mark private segment for deletion");
            }
        } else
#endif
        {
            Require(!shared_, "shared target buffers require Linux");
            storage_.resize(static_cast<std::size_t>(size));
            data_ = storage_.data();
        }
        std::memset(data_, 0, static_cast<std::size_t>(size));
    }
    ~Buffer() {
#if defined(__linux__)
        if (shared_ && data_) shmdt(data_);
#endif
    }
    std::uint8_t* data() { return data_; }
private:
    std::uint8_t* data_;
    bool shared_;
    std::vector<std::uint8_t> storage_;
};

struct Geometry {
    std::uint32_t antennas, channels, samples, groups, window_blocks, raw_blocks, outputs, batch_blocks;
    std::uint64_t payload, record, raw_bytes, compute_bytes, window_groups, window_bytes;
    explicit Geometry(bool tiny) {
        antennas = tiny ? 3 : 469; channels = tiny ? 2 : 4;
        samples = tiny ? 6 : 512; groups = tiny ? 2 : 26;
        window_blocks = tiny ? 3 : 33; raw_blocks = tiny ? 3 : 16;
        outputs = 8; batch_blocks = 96;
        payload = samples * channels * 2U; record = 32U + payload;
        raw_bytes = record * antennas * groups;
        compute_bytes = payload * antennas * groups;
        window_groups = groups * window_blocks; window_bytes = compute_bytes * window_blocks;
    }
};
std::uint8_t Pattern(std::uint64_t group, std::uint64_t antenna, std::uint64_t byte) {
    return static_cast<std::uint8_t>(1U + group * 53U + antenna * 41U + byte * 7U + byte / 251U);
}
// Only sink lifecycle/accounting in Commit: no full-buffer checksum or memset.
class CyclingSink : public rdma_dada::pipeline::WritableBlockSink {
public:
    CyclingSink(Buffer* buffer, const Geometry& geometry)
        : buffer_(buffer), g_(geometry), committed(0), open(false) {}
    bool Acquire(std::uint8_t** data, std::uint64_t* capacity, std::string*) {
        if (open) return false;
        *data = buffer_->data() + (committed % g_.outputs) * g_.compute_bytes;
        *capacity = g_.compute_bytes; open = true; return true;
    }
    bool Commit(std::uint64_t bytes, std::string*) {
        if (!open || bytes != g_.compute_bytes) return false;
        ++committed; open = false; return true;
    }
    Buffer* buffer_;
    const Geometry& g_;
    std::uint64_t committed;
    bool open;
};

struct Totals {
    std::uint64_t blocks, measured_ns, initialization_ns, headers_ns, lifecycle_ns;
    std::uint64_t engine_copy_bytes, engine_copy_ns, parse_ns, worker_copy_ns, service_ns;
    std::uint64_t lease_wait_ns, zero_bytes, missing_packets, writer_copy_bytes, writer_copy_ns;
    std::uint64_t writer_commit_ns, writer_acquire_ns, enqueue_wait_ns, queue_high_watermark, queue_capacity;
    std::uint64_t release_count, wrap_views;
    std::vector<unpack::VdifAtfpWorkerTiming> workers;
    Totals() : blocks(0), measured_ns(0), initialization_ns(0), headers_ns(0), lifecycle_ns(0),
        engine_copy_bytes(0), engine_copy_ns(0), parse_ns(0), worker_copy_ns(0), service_ns(0),
        lease_wait_ns(0), zero_bytes(0), missing_packets(0), writer_copy_bytes(0), writer_copy_ns(0),
        writer_commit_ns(0), writer_acquire_ns(0), enqueue_wait_ns(0), queue_high_watermark(0), queue_capacity(0),
        release_count(0), wrap_views(0) {}
    void Add(const unpack::VdifAtfpStatistics& s, const Geometry& g) {
        Require(s.received_records == g.batch_blocks * g.groups * g.antennas &&
                s.accepted_packets == s.received_records && s.completed_groups == g.batch_blocks * g.groups &&
                s.emitted_blocks == g.batch_blocks && s.emitted_bytes == g.batch_blocks * g.compute_bytes &&
                !s.invalid_header_packets && !s.invalid_data_packets && !s.unknown_station_packets &&
                !s.duplicate_packets && !s.late_packets && !s.out_of_range_packets &&
                !s.incomplete_groups && !s.fully_missing_groups && !s.missing_station_packets &&
                !s.prepare_missing_zero_calls && !s.prepare_missing_zero_bytes &&
                s.worker_copy_bytes == g.batch_blocks * g.compute_bytes,
                "engine exact packet/block/zero/missing accounting failed");
        engine_copy_bytes += s.worker_copy_bytes; engine_copy_ns += s.copy_workers.total_ns;
        parse_ns += s.parse_workers.total_ns; worker_copy_ns += s.worker_copy.total_ns;
        service_ns += s.raw_block_service_ns_total; lease_wait_ns += s.lease_wait.total_ns;
        zero_bytes += s.prepare_missing_zero_bytes; missing_packets += s.missing_station_packets;
        if (workers.empty()) workers = s.workers;
        else for (std::size_t i = 0; i < workers.size(); ++i) {
            workers[i].copy_bytes += s.workers[i].copy_bytes;
            workers[i].copy.samples += s.workers[i].copy.samples;
            workers[i].copy.total_ns += s.workers[i].copy.total_ns;
            workers[i].copy.max_ns = std::max(workers[i].copy.max_ns, s.workers[i].copy.max_ns);
            workers[i].parse.samples += s.workers[i].parse.samples;
            workers[i].parse.total_ns += s.workers[i].parse.total_ns;
            workers[i].parse.max_ns = std::max(workers[i].parse.max_ns, s.workers[i].parse.max_ns);
        }
    }
};

void Headers(std::uint8_t* block, const Geometry& g, const unpack::VdifTimeline& timeline,
             std::uint64_t first, bool payload) {
    std::string error;
    for (std::uint64_t group = 0; group < g.groups; ++group) {
        unpack::ProjectVdifHeader header = {};
        Require(unpack::VdifOrdinalToTime(timeline, first + group,
                &header.seconds_from_reference_epoch, &header.frame_number_within_second, &error), error);
        header.reference_epoch = timeline.start_reference_epoch;
        header.first_channel_id = 20; header.nchan = g.channels; header.npol = 1;
        header.nsamp_per_packet = g.samples; header.component_bits = 8;
        header.frame_length_units_8_bytes = g.record / 8U;
        for (std::uint32_t antenna = 0; antenna < g.antennas; ++antenna) {
            header.station_id = 101 + antenna;
            std::uint8_t* record = block + (group * g.antennas + antenna) * g.record;
            Require(unpack::EncodeProjectVdifV1(header, record, 32, &error), error);
            if (payload) for (std::uint64_t byte = 0; byte < g.payload; ++byte)
                record[32 + byte] = Pattern((first + group) % (g.raw_blocks * g.groups), antenna, byte);
        }
    }
}
void CheckView(const unpack::AtfpBlockView& view, const Geometry& g, bool full) {
    for (std::uint64_t a = 0; a < g.antennas; ++a)
        for (std::uint64_t group = 0; group < view.group_count; ++group)
            for (std::uint64_t byte = 0; byte < g.payload; byte += full ? 1 : 251) {
                const std::uint64_t slot = (view.first_slot + group) % g.window_groups;
                Require(view.window_data[(a * g.window_groups + slot) * g.payload + byte] ==
                    Pattern((view.first_group_ordinal + group) % (g.raw_blocks * g.groups), a, byte),
                    "raw-to-window postcheck mismatch");
            }
}
void Handshake(const char* event, const char* expected, bool monitor) {
    if (!monitor) return;
    std::cout << "{\"event\":\"" << event << "\",\"monotonic_ns\":" << Now() << "}" << std::endl;
    std::string command;
    Require(static_cast<bool>(std::getline(std::cin, command)) && command == expected,
            "monitor handshake failed");
}

Totals Run(char mode, bool tiny, double seconds, bool monitor) {
    const std::uint64_t init_begin = Now();
    const Geometry g(tiny);
    Bind(tiny ? -1 : 14);
    Buffer raw(g.raw_bytes * g.raw_blocks, !tiny), output(g.compute_bytes * g.outputs, !tiny);
    CyclingSink sink(&output, g);
    unpack::VdifTimeline timeline = {};
    timeline.group_period_ps = g.samples * UINT64_C(1000000);
    timeline.start_reference_epoch = 10; timeline.start_seconds = 1000;
    timeline.expected_groups = g.batch_blocks * g.groups;
    for (std::uint64_t i = 0; i < g.raw_blocks; ++i)
        Headers(raw.data() + i * g.raw_bytes, g, timeline, i * g.groups, true);
    std::unique_ptr<unpack::VdifAtfpUnpackEngine> engine;
    std::vector<std::uint8_t> window;
    std::string error;
    if (mode != 'B') {
        engine.reset(new unpack::VdifAtfpUnpackEngine);
        rdma_dada::PipelineConfig p = {};
        p.nant = g.antennas; p.nchan = g.channels; p.npol = 1; p.payload_order = "TFP";
        p.packet_header_bytes = 32; p.packet_payload_bytes = g.payload; p.packet_samples = g.samples;
        p.packet_nbit = 16; p.sample_interval_us = 1; p.records_per_block = g.antennas * g.groups;
        p.raw_ring_blocks = g.raw_blocks; p.compute_ring_blocks = g.outputs; p.utc_start = "2026-01-01-00:00:00";
        unpack::VdifUnpackConfig c = {};
        c.first_channel_id = 20; c.window_blocks = g.window_blocks; c.max_window_bytes = g.window_bytes;
        c.reorder_horizon_groups = tiny ? g.groups : 416; c.output_memory = "HOST";
        for (std::uint32_t i = 0; i < g.antennas; ++i) c.antenna_map.push_back(101 + i);
        unpack::VdifUnpackLayout layout = {};
        layout.raw_record_bytes = g.record; layout.records_per_raw_block = p.records_per_block;
        layout.group_bytes = g.payload * g.antennas; layout.window_capacity_groups = g.window_groups;
        layout.window_bytes = g.window_bytes; layout.compute_block_bytes = g.compute_bytes;
        if (!tiny) Require(engine->ConfigureThreadCpus({14, 15, 16, 17, 18, 19}, &error), error);
        Require(engine->Prepare(c, p, layout, &error), error);
    } else {
        window.resize(g.window_bytes);
        for (std::uint64_t a = 0; a < g.antennas; ++a)
            for (std::uint64_t slot = 0; slot < g.window_groups; ++slot)
                for (std::uint64_t byte = 0; byte < g.payload; ++byte)
                    window[(a * g.window_groups + slot) * g.payload + byte] = Pattern(slot, a, byte);
    }
    std::mutex release_mutex;
    std::condition_variable released;
    std::uint64_t releases = 0;
    unpack::AtfpBlockWriter writer;
    unpack::AsyncAtfpBlockWriter async;
    const auto release = [&](std::uint64_t lease, std::string* why) {
        if (!engine->ReleasePublishedBlock(lease, why)) return false;
        { std::lock_guard<std::mutex> lock(release_mutex); ++releases; }
        released.notify_one(); return true;
    };
    if (mode == 'B') Require(writer.Configure(g.compute_bytes, &sink, &error, true), error);
    if (mode == 'C') Require(async.Configure(g.compute_bytes, g.window_blocks, tiny ? -1 : 19,
                                             &sink, release, &error, true), error);
    Totals totals;
    unpack::AtfpBlockView last = {};
    const auto emit = [&](const unpack::AtfpBlockView& view, std::string* why) {
        last = view;
        if (view.first_slot + view.group_count > g.window_groups) ++totals.wrap_views;
        return mode == 'C' ? async.Enqueue(view, why) : release(view.lease_id, why);
    };
    Bind(tiny ? -1 : (mode == 'B' ? 19 : 14));
    totals.initialization_ns = Now() - init_begin;
    Handshake("ready", "go", monitor);
    const std::uint64_t begin = Now();
    do {
        std::uint64_t stage = Now();
        if (engine) Require(engine->BeginTransfer(timeline, false, false, true, &error), error);
        totals.lifecycle_ns += Now() - stage;
        for (std::uint64_t block = 0; block < g.batch_blocks; ++block) {
            if (mode == 'B') {
                unpack::AtfpBlockView view = {};
                view.window_data = window.data(); view.window_capacity_groups = g.window_groups;
                view.first_slot = (1 + totals.blocks * g.groups) % g.window_groups;
                view.group_count = g.groups; view.nant = g.antennas; view.packet_payload_bytes = g.payload;
                if (view.first_slot + view.group_count > g.window_groups) ++totals.wrap_views;
                Require(writer.Write(view, &error), error);
            } else {
                std::uint8_t* input = raw.data() + (block % g.raw_blocks) * g.raw_bytes;
                stage = Now(); Headers(input, g, timeline, block * g.groups, false);
                totals.headers_ns += Now() - stage;
                Require(engine->ConsumeRawBlockAsync(input, g.raw_bytes, block, emit, &error), error);
            }
            ++totals.blocks;
        }
        if (engine) {
            stage = Now(); Require(engine->FinishAsync(emit, &error), error);
            std::unique_lock<std::mutex> lock(release_mutex);
            released.wait(lock, [&] { return releases == totals.blocks; });
            totals.lifecycle_ns += Now() - stage;
            totals.Add(engine->statistics(), g);
        }
    } while (!tiny && (Now() - begin) < static_cast<std::uint64_t>(seconds * 1e9));
    totals.measured_ns = Now() - begin;
    // Writer is alive and idle at this endpoint; the release mutex above
    // establishes visibility of sink counters and writer statistics.
    Handshake("measure_end", "ack", monitor);
    if (mode == 'C') Require(async.Finish(&error), error);
    if (mode == 'B') Require(writer.Finish(&error), error);
    if (engine) CheckView(last, g, tiny);
    if (mode != 'A') {
        Require(sink.committed == totals.blocks && !sink.open && totals.blocks >= g.outputs,
                "sink block lifecycle mismatch");
        for (std::uint64_t slot = 0; slot < g.outputs; ++slot) {
            const std::uint64_t sequence = totals.blocks - 1 - ((totals.blocks - 1 - slot) % g.outputs);
            const std::uint8_t* data = output.data() + slot * g.compute_bytes;
            for (std::uint64_t a = 0; a < g.antennas; ++a)
                for (std::uint64_t group = 0; group < g.groups; ++group)
                    for (std::uint64_t byte = 0; byte < g.payload; byte += tiny ? 1 : 251) {
                        const std::uint64_t source = mode == 'B'
                            ? (1 + sequence * g.groups + group) % g.window_groups
                            : ((sequence % g.batch_blocks) * g.groups + group) % (g.raw_blocks * g.groups);
                        Require(data[(a * g.groups + group) * g.payload + byte] == Pattern(source, a, byte),
                                "compute output postcheck mismatch");
                    }
        }
        const unpack::AtfpBlockWriterStatistics& s = mode == 'B' ? writer.statistics() : async.writer_statistics();
        Require(s.copy_bytes == totals.blocks * g.compute_bytes && s.committed_blocks == totals.blocks &&
                s.committed_bytes == s.copy_bytes && s.acquire_calls == totals.blocks && s.commit_calls == totals.blocks,
                "writer exact accounting mismatch");
        totals.writer_copy_bytes = s.copy_bytes; totals.writer_copy_ns = s.copy.total_ns;
        totals.writer_commit_ns = s.commit.total_ns; totals.writer_acquire_ns = s.acquire_wait_ns;
        if (mode == 'C') {
            totals.enqueue_wait_ns = async.statistics().enqueue_wait_ns;
            totals.queue_high_watermark = async.statistics().queue_high_watermark;
            totals.queue_capacity = async.statistics().queue_capacity;
            Require(totals.queue_capacity == g.window_blocks, "async queue capacity mismatch");
        }
    }
    totals.release_count = releases;
    Require(mode != 'B' || totals.wrap_views > 0, "B did not exercise split wrap");
    Require(mode == 'B' || releases == totals.blocks, "lease accounting mismatch");
    return totals;
}

void Print(char mode, const Totals& t) {
    const std::uint64_t bytes = t.blocks * 49946624U;
    std::cout << "{\"event\":\"result\",\"result\":{\"mode\":\"" << mode
        << "\",\"correctness\":true,\"backend\":\"IPC_PRIVATE_raw_compute_cycling_sink_vector_window\""
        << ",\"geometry\":{\"A\":469,\"F\":4,\"P\":1,\"packet_samples\":512,\"record_bytes\":4128,"
        << "\"groups_per_block\":26,\"raw_block_bytes\":50336832,\"raw_blocks\":16,"
        << "\"window_bytes\":1648238592,\"window_groups\":858,\"compute_block_bytes\":49946624,\"compute_blocks\":8,"
        << "\"numa_requested_node\":1,\"B_first_slot_offset\":1},\"blocks\":" << t.blocks
        << ",\"payload_bytes\":" << bytes << ",\"measured_ns\":" << t.measured_ns
        << ",\"initialization_ns\":" << t.initialization_ns << ",\"header_regeneration_ns\":" << t.headers_ns
        << ",\"batch_lifecycle_ns\":" << t.lifecycle_ns << ",\"engine_copy_bytes\":" << t.engine_copy_bytes
        << ",\"engine_copy_phase_wall_ns\":" << t.engine_copy_ns << ",\"engine_parse_phase_wall_ns\":" << t.parse_ns
        << ",\"worker_copy_sum_ns\":" << t.worker_copy_ns << ",\"engine_service_ns\":" << t.service_ns
        << ",\"lease_wait_ns\":" << t.lease_wait_ns << ",\"writer_copy_bytes\":" << t.writer_copy_bytes
        << ",\"writer_copy_ns\":" << t.writer_copy_ns << ",\"writer_commit_ns\":" << t.writer_commit_ns
        << ",\"writer_acquire_wait_ns\":" << t.writer_acquire_ns << ",\"enqueue_wait_ns\":" << t.enqueue_wait_ns
        << ",\"queue_high_watermark\":" << t.queue_high_watermark << ",\"release_count\":" << t.release_count
        << ",\"queue_capacity\":" << t.queue_capacity
        << ",\"wrap_views\":" << t.wrap_views << ",\"missing_packets\":" << t.missing_packets
        << ",\"zero_bytes\":" << t.zero_bytes << ",\"payload_GBps\":" << double(bytes) / t.measured_ns
        << ",\"engine_copy_GBps\":" << (t.engine_copy_ns ? double(t.engine_copy_bytes) / t.engine_copy_ns : 0)
        << ",\"writer_copy_GBps\":" << (t.writer_copy_ns ? double(t.writer_copy_bytes) / t.writer_copy_ns : 0)
        << ",\"workers\":[";
    for (std::size_t i = 0; i < t.workers.size(); ++i) {
        if (i) std::cout << ',';
        const unpack::VdifAtfpWorkerTiming& w = t.workers[i];
        std::cout << "{\"cpu\":" << w.cpu << ",\"copy_bytes\":" << w.copy_bytes
            << ",\"copy_ns\":" << w.copy.total_ns << ",\"parse_ns\":" << w.parse.total_ns
            << ",\"copy_samples\":" << w.copy.samples << ",\"parse_samples\":" << w.parse.samples << '}';
    }
    std::cout << "],\"boundary\":\"allocation_prefault_payload_fill_and_tiny_warmcheck_excluded;"
        << "96_complete_block_batches_include_header_regeneration_and_lifecycle;"
        << "parse_remains_in_A_and_C;copy_phase_is_not_whole_engine_memcpy\"}}" << std::endl;
}
}  // namespace

int main(int argc, char** argv) {
    try {
        bool selftest = false, monitor = false;
        char mode = 0;
        double seconds = 6;
        for (int i = 1; i < argc; ++i) {
            const std::string arg = argv[i];
            if (arg == "--selftest") selftest = true;
            else if (arg == "--monitor") monitor = true;
            else if (arg == "--mode" && i + 1 < argc) {
                const std::string value = argv[++i];
                Require(value.size() == 1 && (value[0] == 'A' || value[0] == 'B' || value[0] == 'C'), "mode must be A/B/C");
                mode = value[0];
            } else if (arg == "--seconds" && i + 1 < argc) {
                std::size_t consumed = 0;
                const std::string value = argv[++i]; seconds = std::stod(value, &consumed);
                Require(consumed == value.size() && std::isfinite(seconds) && seconds >= 1 && seconds <= 10,
                        "seconds must be 1..10");
            } else throw std::runtime_error("usage: unpack_copy_benchmark --selftest | --mode A/B/C [--seconds 6 --monitor]");
        }
        // Full-byte tiny end-to-end checks, circular wrap and all eight sink
        // slots before any measured full-size allocation/work.
        for (char test = 'A'; test <= 'C'; ++test) Run(test, true, 0, false);
        if (selftest) { std::cout << "unpack copy selftest PASS (A/B/C, wrap, exact lifecycle)\n"; return 0; }
        Require(mode != 0, "--mode is required");
        Print(mode, Run(mode, false, seconds, monitor));
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "unpack_copy_benchmark: " << error.what() << '\n'; return 1;
    }
}
