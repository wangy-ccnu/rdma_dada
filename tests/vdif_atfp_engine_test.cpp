#include "rdma_dada/modules/vdif_unpack/project_vdif_v1.h"
#include "rdma_dada/modules/vdif_unpack/vdif_atfp_engine.h"
#include "rdma_dada/modules/vdif_unpack/fixed_latency_histogram.h"
#include "rdma_dada/modules/vdif_unpack/vdif_unpack_engine.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cerrno>
#include <cstring>
#include <iostream>
#include <limits>
#include <string>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#if defined(__linux__)
#include <sched.h>
#endif

#if defined(__linux__) || defined(__APPLE__)
#include <sys/wait.h>
#include <unistd.h>
#include <signal.h>
#endif

namespace {

namespace unpack = rdma_dada::modules::vdif_unpack;
int failures = 0;

static_assert(sizeof(unpack::ParsedRecordDescriptor) == 16,
              "parallel unpack descriptor must remain 16 bytes");

void Expect(bool condition, const std::string& message) {
    if (!condition) {
        std::cerr << "FAIL: " << message << '\n';
        ++failures;
    }
}

std::vector<int> SelectNativeMultiworkerCpus(const std::vector<int>& allowed,
                                           std::string* error) {
    std::vector<int> selected = allowed;
    std::sort(selected.begin(), selected.end());
    selected.erase(std::unique(selected.begin(), selected.end()), selected.end());
    if (selected.size() < 5U) {
        if (error) *error = "ENV_BLOCKED: five allowed CPUs required for three parser workers";
        return {};
    }
    selected.resize(5U);
    return selected;
}

bool ConfigureObservedDirectTestWorkers(unpack::VdifAtfpUnpackEngine* engine,
                                        std::string* error) {
    std::vector<int> allowed;
#if defined(__linux__)
    cpu_set_t mask;
    CPU_ZERO(&mask);
    if (sched_getaffinity(0, sizeof(mask), &mask) != 0) {
        if (error) *error = "ENV_BLOCKED: cannot inspect native test affinity";
        return false;
    }
    for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu)
        if (CPU_ISSET(cpu, &mask)) allowed.push_back(cpu);
#else
    // The engine does not bind CPUs on these platforms. Preserve three
    // worker threads after checking reported logical processor capacity.
    for (unsigned cpu = 0; cpu < std::thread::hardware_concurrency(); ++cpu)
        allowed.push_back(static_cast<int>(cpu));
#endif
    const auto selected = SelectNativeMultiworkerCpus(allowed, error);
    if (selected.empty()) return false;
    std::cout << "direct native test CPU map:";
    for (int cpu : selected) std::cout << ' ' << cpu;
    std::cout << " (three parser workers)\n";
    return engine->ConfigureThreadCpus(selected, error);
}

void TestNativeMultiworkerCpuSelection() {
    std::string error;
    Expect(SelectNativeMultiworkerCpus({42, 7, 30, 2, 55, 17}, &error) ==
               std::vector<int>({2, 7, 17, 30, 42}),
           "native multiworker selection uses observed sparse CPUs");
    Expect(SelectNativeMultiworkerCpus({2, 7, 17, 30}, &error).empty() &&
               error.find("ENV_BLOCKED") != std::string::npos,
           "native multiworker selection never reduces three parser workers");
}

void TestFixedLatencyHistogramReportsBoundedQuantiles() {
    namespace unpack = rdma_dada::modules::vdif_unpack;
    unpack::FixedLatencyHistogram histogram(100U, 4U);
    histogram.Record(10U);
    histogram.Record(90U);
    histogram.Record(110U);
    histogram.Record(250U);
    histogram.Record(1000U);

    Expect(histogram.count() == 5U && histogram.total_ns() == 1460U &&
               histogram.maximum_ns() == 1000U,
           "latency histogram reports exact count, total and maximum");
    Expect(histogram.QuantileNs(0.50) == 200U,
           "latency histogram reports the median bucket upper bound");
    Expect(histogram.QuantileNs(0.95) == 1000U,
           "latency histogram reports observed maximum for overflow quantile");
    Expect(histogram.quantization_ns() == 100U,
           "latency histogram exposes quantization");
}

rdma_dada::PipelineConfig MakePipeline() {
    rdma_dada::PipelineConfig result = {};
    result.nant = 3;
    result.nchan = 2;
    result.npol = 2;
    result.payload_order = "TFP";
    result.packet_header_bytes = 32;
    result.packet_payload_bytes = 40;
    result.packet_samples = 5;
    result.packet_nbit = 16;
    result.sample_interval_us = 1.0;
    result.records_per_block = 6;
    result.raw_ring_blocks = 4;
    result.compute_ring_blocks = 4;
    result.file_blocks = 0;
    result.disk_enabled = false;
    result.direct_io = false;
    result.utc_start = "2026-08-08-00:00:00";
    return result;
}

unpack::VdifUnpackConfig MakeConfig() {
    unpack::VdifUnpackConfig result = {};
    result.first_channel_id = 20;
    result.antenna_map = {101, 205, 409};
    result.window_blocks = 2;
    result.max_window_bytes = 480;
    result.output_memory = "HOST";
    return result;
}

unpack::VdifUnpackLayout MakeLayout() {
    unpack::VdifUnpackLayout result = {};
    result.raw_record_bytes = 72;
    result.records_per_raw_block = 6;
    result.group_bytes = 120;
    result.window_capacity_groups = 4;
    result.window_bytes = 480;
    result.compute_block_bytes = 240;
    return result;
}

unpack::VdifTimeline MakeTimeline(std::uint64_t expected_groups) {
    unpack::VdifTimeline result = {};
    result.group_period_ps = 5000000;
    result.start_reference_epoch = 10;
    result.start_seconds = 1000;
    result.start_frame = 0;
    result.expected_groups = expected_groups;
    return result;
}

std::vector<std::uint8_t> MakePayload(std::uint64_t ordinal,
                                      std::uint32_t antenna) {
    std::vector<std::uint8_t> result(40);
    for (std::size_t index = 0; index < result.size(); ++index) {
        result[index] = static_cast<std::uint8_t>(
            1U + ordinal * 53U + antenna * 41U + index);
    }
    return result;
}

std::vector<std::uint8_t> MakeRecord(std::uint64_t ordinal,
                                     std::uint16_t station,
                                     std::uint32_t antenna,
                                     bool invalid_data = false) {
    std::vector<std::uint8_t> result(72, 0);
    unpack::ProjectVdifHeader header = {};
    header.invalid_data = invalid_data;
    header.seconds_from_reference_epoch = 1000;
    header.reference_epoch = 10;
    header.frame_number_within_second = static_cast<std::uint32_t>(ordinal);
    header.station_id = station;
    header.first_channel_id = 20;
    header.nchan = 2;
    header.npol = 2;
    header.nsamp_per_packet = 5;
    header.component_bits = 8;
    header.frame_length_units_8_bytes = 9;
    std::string error;
    Expect(unpack::EncodeProjectVdifV1(header, result.data(), 32, &error),
           "test record encodes: " + error);
    const std::vector<std::uint8_t> payload = MakePayload(ordinal, antenna);
    std::copy(payload.begin(), payload.end(), result.begin() + 32);
    return result;
}

std::vector<std::uint8_t> MakeTimelineRecord(
    const unpack::VdifTimeline& timeline, std::uint64_t ordinal,
    std::uint16_t station, std::uint32_t antenna) {
    std::uint32_t seconds = 0;
    std::uint32_t frame = 0;
    std::string error;
    Expect(unpack::VdifOrdinalToTime(timeline, ordinal, &seconds, &frame,
                                     &error),
           "test timeline record time resolves: " + error);
    std::vector<std::uint8_t> result = MakeRecord(
        ordinal, station, antenna);
    unpack::ProjectVdifHeader header = {};
    Expect(unpack::DecodeProjectVdifV1(result.data(), 32, &header, &error),
           "test timeline record decodes: " + error);
    header.seconds_from_reference_epoch = seconds;
    header.frame_number_within_second = frame;
    Expect(unpack::EncodeProjectVdifV1(header, result.data(), 32, &error),
           "test timeline record re-encodes: " + error);
    return result;
}

std::vector<std::uint8_t> MakeTimestampRecord(
    std::uint32_t seconds, std::uint32_t frame, std::uint16_t station,
    std::uint32_t antenna) {
    std::vector<std::uint8_t> result = MakeRecord(0, station, antenna);
    unpack::ProjectVdifHeader header = {};
    std::string error;
    Expect(unpack::DecodeProjectVdifV1(result.data(), 32, &header, &error),
           "timestamp record decodes: " + error);
    header.seconds_from_reference_epoch = seconds;
    header.frame_number_within_second = frame;
    Expect(unpack::EncodeProjectVdifV1(header, result.data(), 32, &error),
           "timestamp record re-encodes: " + error);
    return result;
}

void Append(std::vector<std::uint8_t>* block,
            const std::vector<std::uint8_t>& record) {
    block->insert(block->end(), record.begin(), record.end());
}

struct CollectedBlock {
    std::uint64_t first_ordinal;
    std::uint64_t group_count;
    std::vector<std::uint8_t> bytes;
};

unpack::VdifAtfpBlockEmitter Collect(std::vector<CollectedBlock>* output) {
    return [output](const unpack::AtfpBlockView& view, std::string* error) {
        if (!view.window_data || view.group_count == 0U || view.nant == 0U ||
            view.packet_payload_bytes == 0U ||
            view.first_slot >= view.window_capacity_groups ||
            view.group_count > view.window_capacity_groups) {
            if (error) *error = "invalid ATFP view in test collector";
            return false;
        }
        CollectedBlock block;
        block.first_ordinal = view.first_group_ordinal;
        block.group_count = view.group_count;
        block.bytes.resize(static_cast<std::size_t>(
            view.nant * view.group_count * view.packet_payload_bytes));
        const std::uint64_t first_groups = std::min(
            view.group_count, view.window_capacity_groups - view.first_slot);
        const std::uint64_t second_groups = view.group_count - first_groups;
        for (std::uint32_t antenna = 0; antenna < view.nant; ++antenna) {
            const std::uint8_t* plane =
                view.window_data +
                antenna * view.window_capacity_groups *
                    view.packet_payload_bytes;
            std::uint8_t* destination =
                block.bytes.data() +
                antenna * view.group_count * view.packet_payload_bytes;
            std::memcpy(destination,
                        plane + view.first_slot * view.packet_payload_bytes,
                        static_cast<std::size_t>(
                            first_groups * view.packet_payload_bytes));
            if (second_groups != 0U) {
                std::memcpy(
                    destination + first_groups * view.packet_payload_bytes,
                    plane,
                    static_cast<std::size_t>(
                        second_groups * view.packet_payload_bytes));
            }
        }
        output->push_back(block);
        return true;
    };
}

unpack::VdifGroupEmitter CollectLegacy(
    std::vector<std::vector<std::uint8_t> >* output) {
    return [output](const unpack::VdifGroupKey&, const std::uint8_t* bytes,
                    std::uint64_t size, std::string*) {
        output->push_back(std::vector<std::uint8_t>(bytes, bytes + size));
        return true;
    };
}

std::vector<std::uint8_t> AtfpToTfpa(const CollectedBlock& block) {
    const std::uint64_t sample_bytes = 2U;
    const std::uint64_t samples_per_payload = 40U / sample_bytes;
    std::vector<std::uint8_t> result(block.bytes.size());
    for (std::uint64_t group = 0; group < block.group_count; ++group) {
        for (std::uint64_t sample = 0; sample < samples_per_payload; ++sample) {
            for (std::uint64_t antenna = 0; antenna < 3U; ++antenna) {
                const std::uint64_t source =
                    (antenna * block.group_count * 40U) + group * 40U +
                    sample * sample_bytes;
                const std::uint64_t destination =
                    ((group * samples_per_payload + sample) * 3U + antenna) *
                    sample_bytes;
                std::memcpy(result.data() + destination,
                            block.bytes.data() + source,
                            static_cast<std::size_t>(sample_bytes));
            }
        }
    }
    return result;
}

std::vector<std::uint8_t> ExpectedBlock(
    std::uint64_t first_ordinal, std::uint64_t group_count,
    const std::vector<std::pair<std::uint64_t, std::uint32_t> >& present) {
    std::vector<std::uint8_t> expected(
        static_cast<std::size_t>(3U * group_count * 40U), 0);
    for (std::size_t item = 0; item < present.size(); ++item) {
        const std::uint64_t ordinal = present[item].first;
        const std::uint32_t antenna = present[item].second;
        if (ordinal < first_ordinal ||
            ordinal >= first_ordinal + group_count || antenna >= 3U) {
            continue;
        }
        const std::vector<std::uint8_t> payload =
            MakePayload(ordinal, antenna);
        const std::uint64_t local_group = ordinal - first_ordinal;
        std::copy(payload.begin(), payload.end(),
                  expected.begin() + static_cast<std::ptrdiff_t>(
                      (antenna * group_count + local_group) * 40U));
    }
    return expected;
}

void AppendCompleteGroup(std::vector<std::uint8_t>* block,
                         std::uint64_t ordinal) {
    Append(block, MakeRecord(ordinal, 409, 2));
    Append(block, MakeRecord(ordinal, 101, 0));
    Append(block, MakeRecord(ordinal, 205, 1));
}

void TestArbitraryArrivalProducesAtfpBlock() {
    unpack::VdifAtfpUnpackEngine engine;
    unpack::VdifUnpackEngine legacy;
    std::string error;
    Expect(engine.ConfigureThreadCpus(std::vector<int>{0, 1, 2, 3, 4},
                                      &error),
           "parallel thread map configures: " + error);
    Expect(engine.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                            MakeTimeline(2), &error),
           "ATFP engine configures: " + error);
    Expect(legacy.Configure(MakeConfig(), MakePipeline(), MakeLayout(), &error),
           "legacy reference engine configures: " + error);
    std::vector<CollectedBlock> output;
    std::vector<std::vector<std::uint8_t> > legacy_groups;
    const unpack::VdifAtfpBlockEmitter emit = Collect(&output);
    const unpack::VdifGroupEmitter legacy_emit = CollectLegacy(&legacy_groups);
    std::vector<std::uint8_t> first;
    Append(&first, MakeRecord(0, 205, 1));
    Append(&first, MakeRecord(1, 409, 2));
    Append(&first, MakeRecord(0, 101, 0));
    Expect(engine.ConsumeRawBlock(first.data(), first.size(), 0, emit, &error),
           "first arbitrary block consumes: " + error);
    Expect(legacy.ConsumeRawBlock(first.data(), first.size(), 0, legacy_emit,
                                  &error),
           "legacy first arbitrary block consumes: " + error);
    Expect(output.empty(), "incomplete output block stays private");

    std::vector<std::uint8_t> second;
    Append(&second, MakeRecord(1, 101, 0));
    Append(&second, MakeRecord(0, 409, 2));
    Append(&second, MakeRecord(1, 205, 1));
    Expect(engine.ConsumeRawBlock(second.data(), second.size(), 1, emit,
                                  &error),
           "second arbitrary block consumes: " + error);
    Expect(legacy.ConsumeRawBlock(second.data(), second.size(), 1, legacy_emit,
                                  &error),
           "legacy second arbitrary block consumes: " + error);
    Expect(output.size() == 1U, "one complete compute block emits");
    if (output.size() == 1U) {
        std::vector<std::pair<std::uint64_t, std::uint32_t> > present;
        for (std::uint64_t group = 0; group < 2; ++group)
            for (std::uint32_t antenna = 0; antenna < 3; ++antenna)
                present.push_back(std::make_pair(group, antenna));
        Expect(output[0].first_ordinal == 0U && output[0].group_count == 2U,
               "first ATFP block covers groups zero and one");
        Expect(output[0].bytes == ExpectedBlock(0, 2, present),
               "arbitrary Station arrival is physically ATFP");
        std::vector<std::uint8_t> legacy_tfpa;
        for (std::size_t index = 0; index < legacy_groups.size(); ++index) {
            legacy_tfpa.insert(legacy_tfpa.end(), legacy_groups[index].begin(),
                               legacy_groups[index].end());
        }
        Expect(AtfpToTfpa(output[0]) == legacy_tfpa,
               "ATFP plus independent transpose is byte-identical to legacy TFPA");
    }
    Expect(engine.Finish(emit, &error), "completed engine finishes: " + error);
    Expect(legacy.Finish(legacy_emit, &error),
           "legacy reference engine finishes: " + error);
    const unpack::VdifAtfpStatistics& stats = engine.statistics();
    Expect(stats.accepted_packets == 6U, "all six unique packets accepted");
    Expect(stats.payload_copy_calls == 6U,
           "each accepted packet performs one payload placement copy");
    Expect(stats.payload_copy_bytes == 240U,
           "payload placement bytes equal accepted payload bytes");
}

void TestWatermarkZeroFillAndSlotReuse() {
    unpack::VdifAtfpUnpackEngine engine;
    std::string error;
    Expect(engine.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                            MakeTimeline(8), &error),
           "watermark engine configures: " + error);
    std::vector<CollectedBlock> output;
    const unpack::VdifAtfpBlockEmitter emit = Collect(&output);

    std::vector<std::uint8_t> records;
    Append(&records, MakeRecord(0, 101, 0));
    AppendCompleteGroup(&records, 1);
    Expect(engine.ConsumeRawBlock(records.data(), records.size(), 10, emit,
                                  &error),
           "watermark prefix consumes: " + error);
    Expect(output.empty(), "group zero still waits inside reorder horizon");
    records.clear();
    AppendCompleteGroup(&records, 2);
    Expect(engine.ConsumeRawBlock(records.data(), records.size(), 11, emit,
                                  &error),
           "watermark advance consumes: " + error);
    Expect(output.size() == 1U, "group two stabilizes incomplete group zero");
    if (output.size() == 1U) {
        std::vector<std::pair<std::uint64_t, std::uint32_t> > present;
        present.push_back(std::make_pair(0U, 0U));
        for (std::uint32_t antenna = 0; antenna < 3; ++antenna)
            present.push_back(std::make_pair(1U, antenna));
        Expect(output[0].bytes == ExpectedBlock(0, 2, present),
               "missing Station slices are zero in ATFP positions");
    }

    records.clear();
    AppendCompleteGroup(&records, 6);
    Expect(engine.ConsumeRawBlock(records.data(), records.size(), 12, emit,
                                  &error),
           "far-future packet advances safe window: " + error);
    Expect(output.size() == 2U, "fully missing groups two/three publish once");
    if (output.size() >= 2U) {
        std::vector<std::pair<std::uint64_t, std::uint32_t> > present23;
        for (std::uint32_t antenna = 0; antenna < 3; ++antenna)
            present23.push_back(std::make_pair(2U, antenna));
        Expect(output[1].first_ordinal == 2U &&
                   output[1].bytes == ExpectedBlock(2, 2, present23),
               "capacity advance preserves group two and zero-fills group three");
    }

    records.clear();
    AppendCompleteGroup(&records, 4);
    AppendCompleteGroup(&records, 5);
    Expect(engine.ConsumeRawBlock(records.data(), records.size(), 13, emit,
                                  &error),
           "reused circular slots accept later groups: " + error);
    Expect(engine.Finish(emit, &error), "watermark engine EOD flushes: " + error);
    Expect(output.size() == 4U, "all four compute ranges publish exactly once");
    if (output.size() == 4U) {
        std::vector<std::pair<std::uint64_t, std::uint32_t> > present45;
        for (std::uint64_t group = 4; group < 6; ++group)
            for (std::uint32_t antenna = 0; antenna < 3; ++antenna)
                present45.push_back(std::make_pair(group, antenna));
        Expect(output[2].bytes == ExpectedBlock(4, 2, present45),
               "slot reuse does not leak stale group bytes");
        std::vector<std::pair<std::uint64_t, std::uint32_t> > present67;
        for (std::uint32_t antenna = 0; antenna < 3; ++antenna)
            present67.push_back(std::make_pair(6U, antenna));
        Expect(output[3].bytes == ExpectedBlock(6, 2, present67),
               "EOD preserves one far packet and zero-fills the trailing group");
    }
    const unpack::VdifAtfpStatistics& stats = engine.statistics();
    Expect(stats.fully_missing_groups == 2U,
           "groups three and seven are fully missing");
    Expect(stats.large_gap_advances == 1U,
           "far-future capacity advance is counted");
    Expect(stats.large_gap_advanced_groups == 2U,
           "capacity advance reports the number of emitted groups");
    Expect(stats.expected_station_packets == 24U,
           "loss denominator covers all EXPECTED_GROUPS");
}

void TestOneLeadingStationCannotEvictLaggingStations() {
    unpack::VdifAtfpUnpackEngine engine;
    std::string error;
    Expect(engine.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                            MakeTimeline(6), &error),
           "multi-Station watermark engine configures: " + error);
    std::vector<CollectedBlock> output;
    const unpack::VdifAtfpBlockEmitter emit = Collect(&output);

    std::vector<std::uint8_t> records;
    AppendCompleteGroup(&records, 0);
    Append(&records, MakeRecord(3, 205, 1));
    Expect(engine.ConsumeRawBlock(records.data(), records.size(), 40, emit,
                                  &error),
           "leading Station block consumes: " + error);
    Expect(output.empty(),
           "one leading Station cannot finalize a lagging incomplete group");

    records.clear();
    AppendCompleteGroup(&records, 1);
    Expect(engine.ConsumeRawBlock(records.data(), records.size(), 41, emit,
                                  &error),
           "lagging Station records remain in-window: " + error);
    Expect(output.size() == 1U,
           "completed lagging group emits one compute block");
    if (output.size() == 1U) {
        std::vector<std::pair<std::uint64_t, std::uint32_t> > present;
        for (std::uint64_t group = 0; group < 2; ++group)
            for (std::uint32_t antenna = 0; antenna < 3; ++antenna)
                present.push_back(std::make_pair(group, antenna));
        Expect(output[0].bytes == ExpectedBlock(0, 2, present),
               "lagging Station payloads are preserved instead of zero-filled");
    }
    const unpack::VdifAtfpStatistics& stats = engine.statistics();
    Expect(stats.late_packets == 0U,
           "multi-Station watermark does not create artificial late packets");
}

void TestExplicitMissingWaitLeavesStationSkewReserve() {
    unpack::VdifAtfpUnpackEngine engine;
    unpack::VdifUnpackConfig config = MakeConfig();
    config.window_blocks = 3;
    config.max_window_bytes = 720;
    config.reorder_horizon_groups = 2;
    unpack::VdifUnpackLayout layout = MakeLayout();
    layout.window_capacity_groups = 6;
    layout.window_bytes = 720;
    std::string error;
    Expect(engine.Configure(config, MakePipeline(), layout, MakeTimeline(8),
                            &error),
           "explicit missing-wait engine configures: " + error);
    std::vector<CollectedBlock> output;
    const unpack::VdifAtfpBlockEmitter emit = Collect(&output);

    std::vector<std::uint8_t> records;
    Append(&records, MakeRecord(0, 101, 0));
    AppendCompleteGroup(&records, 1);
    Append(&records, MakeRecord(5, 101, 0));
    Expect(engine.ConsumeRawBlock(records.data(), records.size(), 50, emit,
                                  &error),
           "leading Station fits in dedicated skew reserve: " + error);
    Expect(output.empty(), "incomplete group still waits two groups");

    records.clear();
    AppendCompleteGroup(&records, 2);
    Expect(engine.ConsumeRawBlock(records.data(), records.size(), 51, emit,
                                  &error),
           "missing wait expires independently of window capacity: " + error);
    Expect(output.size() == 1U,
           "explicit missing wait emits while skew reserve remains occupied");
}

void TestStaticPrepareThenBeginTransfer() {
    unpack::VdifAtfpUnpackEngine engine;
    unpack::VdifUnpackConfig config = MakeConfig();
    unpack::VdifUnpackLayout layout = MakeLayout();
    std::string error;
    Expect(engine.Prepare(config, MakePipeline(), layout, &error),
           "ATFP static resources prepare before timeline: " + error);
    Expect(engine.prepared(), "ATFP engine reports prepared state");
    Expect(engine.prepared_window_bytes() == layout.window_bytes,
           "prepared window byte count is exposed for readiness");
    Expect(engine.BeginTransfer(MakeTimeline(8), &error),
           "ATFP timeline begins without reallocating static resources: " + error);
}

void TestTimingDiagnosticsPreserveOutputAndReset() {
    std::vector<CollectedBlock> outputs[2];
    unpack::VdifAtfpUnpackEngine engine;
    std::string error;
    Expect(engine.ConfigureThreadCpus(std::vector<int>{0, 1, 2, 3, 4}, &error),
           "timing worker CPU order configures");
    Expect(engine.Prepare(MakeConfig(), MakePipeline(), MakeLayout(), &error),
           "timing engine prepares: " + error);
    for (int enabled = 0; enabled < 2; ++enabled) {
        Expect(engine.BeginTransfer(MakeTimeline(3), true, false,
                                    enabled != 0, &error),
               "timing transfer begins: " + error);
        std::vector<std::uint8_t> records;
        AppendCompleteGroup(&records, 0);
        Append(&records, MakeRecord(0, 101, 0)); // duplicate is not copied
        Append(&records, MakeRecord(1, 205, 1, true)); // zero-filled
        Expect(engine.ConsumeRawBlock(records.data(), records.size(), 0,
                                       Collect(&outputs[enabled]), &error),
               "timing records consume: " + error);
        Expect(engine.Finish(Collect(&outputs[enabled]), &error),
               "timing transfer finishes: " + error);
        const unpack::VdifAtfpStatistics& stats = engine.statistics();
        Expect(stats.timing_diagnostics_enabled == (enabled != 0),
               "timing availability is explicit");
        Expect(stats.worker_copy_bytes == (enabled ? 120U : 0U),
               "only accepted payloads count as worker copy bytes");
        Expect(stats.prepare_missing_zero_bytes == (enabled ? 240U : 0U) &&
                   stats.prepare_missing_zero_calls == (enabled ? 6U : 0U),
               "missing ranges and final tail report exact zero-fill bytes");
        Expect(stats.parse_workers.samples == static_cast<unsigned>(enabled) &&
                   stats.copy_workers.samples == static_cast<unsigned>(enabled) &&
                   stats.prepare_missing.samples == (enabled ? 2U : 0U),
               "timing batches and ranges are counted only when enabled");
        Expect(stats.lease_wait.samples == 0U,
               "an unblocked slot does not acquire timing samples");
        if (enabled) {
            Expect(stats.workers.size() == 3U &&
                       stats.workers[0].cpu == 1 && stats.workers[1].cpu == 2 &&
                       stats.workers[2].cpu == 3 &&
                       stats.workers[0].copy_bytes == 40U &&
                       stats.workers[1].copy_bytes == 80U &&
                       stats.workers[2].copy_bytes == 0U &&
                       stats.worker_parse.samples == 3U &&
                       stats.worker_copy.samples == 3U,
                   "each worker keeps CPU-correlated batch service and accepted bytes");
            Expect(stats.parse_workers.total_ns > 0U &&
                       stats.worker_parse.total_ns > 0U &&
                       stats.worker_copy.total_ns > 0U,
                   "enabled worker batches have measured service time");
        }
    }
    Expect(outputs[0].size() == 2U && outputs[1].size() == 2U,
           "both modes publish full plus tail block");
    if (outputs[0].size() == 2U && outputs[1].size() == 2U)
        Expect(outputs[0][0].bytes == outputs[1][0].bytes &&
                   outputs[0][1].bytes == outputs[1][1].bytes,
               "timing on/off outputs are byte-identical");
    Expect(engine.BeginTransfer(MakeTimeline(1), &error),
           "subsequent default transfer begins");
    Expect(!engine.statistics().timing_diagnostics_enabled &&
               engine.statistics().worker_copy_bytes == 0U &&
               engine.statistics().worker_parse.samples == 0U,
           "transfer reset disables timing and clears worker aggregates");
    std::vector<CollectedBlock> tail;
    Expect(engine.Finish(Collect(&tail), &error), "reset transfer finishes");
}

void TestTimingMeasuresOnlyBlockedLeaseAndAsyncReset() {
    unpack::VdifAtfpUnpackEngine engine;
    std::string error;
    Expect(engine.Prepare(MakeConfig(), MakePipeline(), MakeLayout(), &error),
           "lease timing engine prepares");
    for (int enabled = 1; enabled >= 0; --enabled) {
        Expect(engine.BeginTransfer(MakeTimeline(6), false, false,
                                    enabled != 0, &error),
               "async timing transfer begins");
        std::uint64_t held_lease = 0U;
        const unpack::VdifAtfpBlockEmitter emit =
            [&engine, &held_lease](const unpack::AtfpBlockView& view,
                                   std::string* failure) {
                if (held_lease == 0U) {
                    held_lease = view.lease_id;
                    return true;
                }
                return engine.ReleasePublishedBlock(view.lease_id, failure);
            };
        std::vector<std::uint8_t> records;
        AppendCompleteGroup(&records, 0);
        AppendCompleteGroup(&records, 1);
        Expect(engine.ConsumeRawBlockAsync(records.data(), records.size(), 0,
                                            emit, &error), "first lease held");
        records.clear();
        AppendCompleteGroup(&records, 2);
        AppendCompleteGroup(&records, 3);
        Expect(engine.ConsumeRawBlockAsync(records.data(), records.size(), 1,
                                            emit, &error), "second lease released");
        records.clear();
        AppendCompleteGroup(&records, 4);
        AppendCompleteGroup(&records, 5);
        std::atomic<bool> entered(false), completed(false);
        bool consumed = false;
        std::thread consumer([&] {
            entered.store(true);
            consumed = engine.ConsumeRawBlockAsync(records.data(), records.size(),
                                                    2, emit, &error);
            completed.store(true);
        });
        while (!entered.load()) std::this_thread::yield();
        std::this_thread::sleep_for(std::chrono::milliseconds(30));
        Expect(!completed.load(), "leased payload cannot be overwritten");
        std::string release_error;
        Expect(engine.ReleasePublishedBlock(held_lease, &release_error),
               "held lease releases");
        consumer.join();
        Expect(consumed && completed.load(), "consumer resumes after release");
        Expect(engine.FinishAsync(emit, &error), "async timed transfer finishes");
        Expect(engine.statistics().lease_wait.samples ==
                   static_cast<unsigned>(enabled),
               "only actual blocked leases count, and only when enabled");
        if (enabled)
            Expect(engine.statistics().lease_wait.total_ns > 0U,
                   "blocked lease records elapsed time");
        Expect(engine.statistics().worker_copy_bytes == (enabled ? 720U : 0U),
               "async transfer reset has no stale worker copy totals");
    }
}

void TestTimingRetainsPartialEvidenceAfterEmitterFailure() {
    unpack::VdifAtfpUnpackEngine engine;
    std::string error;
    Expect(engine.Prepare(MakeConfig(), MakePipeline(), MakeLayout(), &error) &&
               engine.BeginTransfer(MakeTimeline(2), false, false, true, &error),
           "failed-emitter timing transfer begins");
    std::vector<std::uint8_t> records;
    AppendCompleteGroup(&records, 0);
    AppendCompleteGroup(&records, 1);
    Expect(!engine.ConsumeRawBlock(records.data(), records.size(), 0,
               [](const unpack::AtfpBlockView&, std::string* failure) {
                   *failure = "injected emitter failure";
                   return false;
               }, &error), "emitter failure propagates");
    Expect(error == "injected emitter failure", "original failure is retained");
    Expect(engine.statistics().worker_copy_bytes == 240U &&
               engine.statistics().worker_copy.samples == 1U &&
               engine.statistics().workers[0].copy_bytes == 240U,
           "failure snapshot retains reconciled completed worker evidence");
    Expect(engine.statistics().worker_copy_bytes == 240U,
           "repeated failure snapshots are idempotent");
}

void TestOptionalMissingPacketsPerSecondStatistics() {
    unpack::VdifTimeline timeline = MakeTimeline(4);
    timeline.group_period_ps = UINT64_C(500000000000);

    unpack::VdifAtfpUnpackEngine disabled;
    std::string error;
    Expect(disabled.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                              timeline, &error),
           "default diagnostics engine configures: " + error);
    std::vector<CollectedBlock> disabled_output;
    Expect(disabled.Finish(Collect(&disabled_output), &error),
           "default diagnostics engine flushes: " + error);
    Expect(disabled.statistics().missing_station_packets_per_second.empty(),
           "per-second missing diagnostics are disabled by default");

    unpack::VdifAtfpUnpackEngine enabled;
    Expect(enabled.Prepare(MakeConfig(), MakePipeline(), MakeLayout(), &error),
           "per-second diagnostics engine prepares: " + error);
    Expect(enabled.BeginTransfer(timeline, true, &error),
           "per-second diagnostics transfer begins: " + error);
    std::vector<CollectedBlock> output;
    const unpack::VdifAtfpBlockEmitter emit = Collect(&output);

    std::vector<std::uint8_t> records;
    for (std::uint32_t antenna = 0; antenna < 3; ++antenna) {
        Append(&records, MakeTimelineRecord(
            timeline, 0, MakeConfig().antenna_map[antenna], antenna));
    }
    Append(&records, MakeTimelineRecord(timeline, 1, 101, 0));
    Append(&records, MakeTimelineRecord(timeline, 1, 205, 1));
    Expect(enabled.ConsumeRawBlock(records.data(), records.size(), 60, emit,
                                   &error),
           "first diagnostic second consumes: " + error);

    records.clear();
    for (std::uint32_t antenna = 0; antenna < 3; ++antenna) {
        Append(&records, MakeTimelineRecord(
            timeline, 3, MakeConfig().antenna_map[antenna], antenna));
    }
    Expect(enabled.ConsumeRawBlock(records.data(), records.size(), 61, emit,
                                   &error),
           "second diagnostic second consumes: " + error);
    Expect(enabled.Finish(emit, &error),
           "per-second diagnostics transfer flushes: " + error);

    const unpack::VdifAtfpStatistics& statistics = enabled.statistics();
    Expect(statistics.missing_station_packets == 4U,
           "one incomplete and one fully missing group count four packets");
    Expect(statistics.missing_station_packets_per_second.size() == 2U &&
               statistics.missing_station_packets_per_second[0] == 1U &&
               statistics.missing_station_packets_per_second[1] == 3U,
           "missing packets are counted in their expected VDIF second");
}

void TestPreTimelinePacketsAreExcludedFromFormalStatistics() {
    unpack::VdifAtfpUnpackEngine engine;
    unpack::VdifTimeline timeline = MakeTimeline(2);
    timeline.groups_per_second = 2U;
    std::string error;
    Expect(engine.Prepare(MakeConfig(), MakePipeline(), MakeLayout(), &error),
           "pre-timeline discard engine prepares: " + error);
    Expect(engine.BeginTransfer(timeline, false, true, &error),
           "pre-timeline discard policy begins: " + error);

    std::vector<CollectedBlock> output;
    const unpack::VdifAtfpBlockEmitter emit = Collect(&output);
    std::vector<std::uint8_t> records;
    Append(&records, MakeTimestampRecord(999, 7, 205, 1));
    Append(&records, MakeTimestampRecord(999, 8, 101, 0));
    Append(&records, MakeTimelineRecord(timeline, 0, 409, 2));
    Append(&records, MakeTimelineRecord(timeline, 0, 101, 0));
    Append(&records, MakeTimelineRecord(timeline, 0, 205, 1));
    Expect(engine.ConsumeRawBlock(records.data(), records.size(), 62, emit,
                                  &error),
           "preparation and formal records consume together: " + error);
    records.clear();
    Append(&records, MakeTimelineRecord(timeline, 1, 205, 1));
    Append(&records, MakeTimelineRecord(timeline, 1, 409, 2));
    Append(&records, MakeTimelineRecord(timeline, 1, 101, 0));
    Expect(engine.ConsumeRawBlock(records.data(), records.size(), 63, emit,
                                  &error),
           "formal Station order remains unrestricted: " + error);
    Expect(engine.Finish(emit, &error),
           "formal records flush after preparation discard: " + error);

    const unpack::VdifAtfpStatistics& statistics = engine.statistics();
    Expect(statistics.received_records == 6U,
           "pre-timeline records are excluded from formal record count");
    Expect(statistics.accepted_packets == 6U,
           "all formal Station records are accepted");
    Expect(statistics.completed_groups == 2U &&
               statistics.missing_station_packets == 0U &&
               statistics.out_of_range_packets == 0U,
           "formal interval starts complete at group zero");
}

void TestStationSkewAndRawBlockCompositionStatistics() {
    unpack::VdifAtfpUnpackEngine engine;
    std::string error;
    Expect(engine.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                            MakeTimeline(8), &error),
           "station statistics engine configures: " + error);
    std::vector<CollectedBlock> output;
    const unpack::VdifAtfpBlockEmitter emit = Collect(&output);
    std::vector<std::uint8_t> records;
    Append(&records, MakeRecord(0, 101, 0));
    Append(&records, MakeRecord(1, 101, 0));
    Append(&records, MakeRecord(2, 101, 0));
    Append(&records, MakeRecord(0, 205, 1));
    Append(&records, MakeRecord(0, 409, 2));
    Expect(engine.ConsumeRawBlock(records.data(), records.size(), 30, emit,
                                  &error),
           "station statistics block consumes: " + error);
    Expect(engine.statistics().raw_block_service_samples == 0U,
           "latency quantiles are deferred until transfer finish");
    Expect(engine.Finish(emit, &error),
           "station statistics transfer finishes: " + error);

    const unpack::VdifAtfpStatistics& stats = engine.statistics();
    Expect(stats.station_observed_packets.size() == 3U &&
               stats.station_observed_packets[0] == 3U &&
               stats.station_observed_packets[1] == 1U &&
               stats.station_observed_packets[2] == 1U,
           "observed records are counted by antenna index");
    Expect(stats.station_accepted_packets == stats.station_observed_packets,
           "in-window station records are accepted");
    Expect(stats.station_late_packets.size() == 3U &&
               stats.station_late_packets[0] == 0U &&
               stats.station_late_packets[1] == 0U &&
               stats.station_late_packets[2] == 0U,
           "station late counters start at zero");
    Expect(stats.station_highest_ordinals.size() == 3U &&
               stats.station_highest_ordinals[0] == 2U &&
               stats.station_highest_ordinals[1] == 0U &&
               stats.station_highest_ordinals[2] == 0U,
           "highest ordinal is retained per Station");
    Expect(stats.max_station_ordinal_skew == 2U,
           "maximum Station ordinal skew is measured at block boundaries");
    Expect(stats.mixed_station_raw_blocks == 1U &&
               stats.single_station_raw_blocks == 0U,
           "raw block Station diversity is classified");
    Expect(stats.max_station_records_per_raw_block == 3U,
           "maximum records from one Station in a raw block is measured");
    Expect(stats.max_consecutive_station_records == 3U,
           "maximum consecutive Station run is measured");
    Expect(stats.raw_block_service_samples == 1U &&
               stats.raw_block_service_ns_total > 0U &&
               stats.raw_block_service_ns_p50 > 0U &&
               stats.raw_block_service_ns_p95 >=
                   stats.raw_block_service_ns_p50,
           "raw-block active service latency is summarized once per block");
    Expect(stats.raw_block_arrival_interval_samples == 0U,
           "the first raw block has no arrival interval sample");
}

void TestPacketClassificationAndPartialEod() {
    unpack::VdifAtfpUnpackEngine engine;
    std::string error;
    Expect(engine.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                            MakeTimeline(3), &error),
           "classification engine configures: " + error);
    std::vector<CollectedBlock> output;
    const unpack::VdifAtfpBlockEmitter emit = Collect(&output);
    std::vector<std::uint8_t> records;
    Append(&records, MakeRecord(1, 101, 0));
    Append(&records, MakeRecord(1, 101, 0));
    Append(&records, MakeRecord(1, 999, 0));
    Append(&records, MakeRecord(1, 205, 1, true));
    Append(&records, MakeRecord(1, 409, 2));
    Append(&records, MakeRecord(3, 101, 0));
    Expect(engine.ConsumeRawBlock(records.data(), records.size(), 20, emit,
                                  &error),
           "recoverable packet classes consume: " + error);
    records.clear();
    Append(&records, MakeRecord(2, 101, 0));
    Append(&records, MakeRecord(2, 205, 1));
    Append(&records, MakeRecord(2, 409, 2));
    Append(&records, MakeRecord(1, 205, 1));
    Expect(engine.ConsumeRawBlock(records.data(), records.size(), 21, emit,
                                  &error),
           "classification watermark consumes: " + error);
    Expect(output.size() == 1U, "completed first range emits before EOD");

    records.clear();
    Append(&records, MakeRecord(0, 101, 0));
    Expect(engine.ConsumeRawBlock(records.data(), records.size(), 22, emit,
                                  &error),
           "late packet is recoverable after output: " + error);
    Expect(engine.Finish(emit, &error), "classification EOD flushes: " + error);
    Expect(output.size() == 2U, "one full and one compact partial block emit");
    if (output.size() == 2U) {
        Expect(output[0].group_count == 2U && output[1].group_count == 1U,
               "final block uses actual one-group extent");
        Expect(output[1].bytes.size() == 120U,
               "partial ATFP block has no antenna-plane gaps");
    }
    const unpack::VdifAtfpStatistics& stats = engine.statistics();
    Expect(stats.duplicate_packets == 1U, "duplicate is counted");
    Expect(stats.unknown_station_packets == 1U, "unknown Station is counted");
    Expect(stats.invalid_data_packets == 1U, "invalid-data packet is counted");
    Expect(stats.out_of_range_packets == 1U, "exclusive-boundary packet counted");
    Expect(stats.late_packets == 1U, "already emitted packet counted late");
}

void TestMalformedRawBlockDoesNotPublish() {
    unpack::VdifAtfpUnpackEngine engine;
    std::string error;
    Expect(engine.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                            MakeTimeline(2), &error),
           "malformed-input engine configures: " + error);
    std::vector<CollectedBlock> output;
    const unpack::VdifAtfpBlockEmitter emit = Collect(&output);
    std::vector<std::uint8_t> partial = MakeRecord(0, 101, 0);
    partial.pop_back();
    Expect(!engine.ConsumeRawBlock(partial.data(), partial.size(), 0, emit,
                                   &error),
           "partial Project VDIF record is rejected");
    Expect(output.empty(), "malformed raw block publishes no output");
}

void TestExpectedTransferOverflowIsRejected() {
    unpack::VdifAtfpUnpackEngine engine;
    unpack::VdifTimeline timeline =
        MakeTimeline(std::numeric_limits<std::uint64_t>::max());
    std::string error;
    Expect(!engine.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                             timeline, &error),
           "EXPECTED_GROUPS times group bytes overflow is rejected");
}

// Catches pressure publication of accepted descriptors before their worker
// copy.
void TestPressureCopiesAcceptedPrefixBeforePublish() {
    unpack::VdifAtfpUnpackEngine engine;
    std::string error;
    Expect(engine.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                            MakeTimeline(6), &error),
           "pressure engine configures");
    std::vector<CollectedBlock> output;
    std::vector<std::uint8_t> records;
    Append(&records, MakeRecord(0, 101, 0));
    AppendCompleteGroup(&records, 4);
    Expect(engine.ConsumeRawBlock(records.data(), records.size(), 0,
                                  Collect(&output), &error),
           "pressure batch consumes");
    Expect(output.size() == 1U, "pressure publishes exactly the first range");
    if (!output.empty()) {
        Expect(output[0].bytes == ExpectedBlock(0, 2, {{0U, 0U}}),
               "pressure publication includes the copied accepted prefix");
    }
    Expect(engine.Finish(Collect(&output), &error),
           "pressure transfer finishes");
}

template <typename Predicate>
bool WaitUntil(Predicate completed, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!completed()) {
        if (std::chrono::steady_clock::now() >= deadline) return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
}

// External storage models FIFO writable ring leases; all parsing, placement,
// finality, zero-fill and sequencing under test remain the real engine.
class DirectTestStore : public unpack::AtfpDirectBlockStore {
public:
    struct Slot {
        std::vector<std::uint8_t> data;
        std::uint64_t generation;
        bool active;
    };
    std::vector<Slot> slots;
    std::vector<unpack::AtfpDirectBlockLease> pending;
    std::vector<CollectedBlock> output;
    std::uint64_t next_token, next_publish, capacity;
    int fail_reserve, fail_publish, aborts;
    bool stale_generation, bad_sequence, bad_capacity, bad_pointer;
    bool throw_reserve, abort_fails;
    bool throw_after_acquire, fail_after_acquire;
    std::atomic<bool> blocked, entered;
    std::chrono::milliseconds blocked_wait_limit;
    explicit DirectTestStore(std::uint64_t bytes = 240, unsigned blocks = 4)
        : slots(blocks),
          next_token(0),
          next_publish(0),
          capacity(bytes),
          fail_reserve(-1),
          fail_publish(-1),
          aborts(0),
          stale_generation(false),
          bad_sequence(false),
          bad_capacity(false),
          bad_pointer(false),
          throw_reserve(false),
          abort_fails(false),
          throw_after_acquire(false),
          fail_after_acquire(false),
          blocked(false),
          entered(false),
          blocked_wait_limit(2000) {
        for (auto& slot : slots) {
            slot.data.assign(bytes, 0xcd);
            slot.generation = 0;
            slot.active = false;
        }
    }
    bool Reserve(std::uint64_t sequence, std::uint64_t valid_bytes,
                 unpack::AtfpDirectBlockLease* lease,
                 std::string* error) override {
        entered.store(true);
        if (throw_reserve) throw std::runtime_error("external store threw");
        if (!WaitUntil([this] { return !blocked.load(); },
                       blocked_wait_limit)) {
            if (error) *error = "fake store blocked wait deadline";
            return false;
        }
        if (static_cast<int>(sequence) == fail_reserve) {
            if (error) *error = "injected reserve failure";
            return false;
        }
        auto& slot = slots[next_token % slots.size()];
        if (slot.active || valid_bytes == 0 || valid_bytes > capacity) {
            if (error) *error = "invalid or overlapping reservation";
            return false;
        }
        slot.active = true;
        if (!stale_generation || slot.generation == 0) ++slot.generation;
        *lease = unpack::AtfpDirectBlockLease();
        lease->block_sequence = sequence + (bad_sequence ? 1U : 0U);
        lease->token = next_token++ % slots.size();
        lease->generation = slot.generation;
        lease->data = bad_pointer ? NULL : slot.data.data();
        lease->capacity = bad_capacity ? capacity - 1 : capacity;
        pending.push_back(*lease);
        if (throw_after_acquire)
            throw std::runtime_error("store acquired then threw");
        if (fail_after_acquire) {
            if (error) *error = "store acquired then returned failure";
            return false;
        }
        return true;
    }
    bool Publish(const unpack::AtfpDirectBlockLease& lease,
                 std::uint64_t valid_bytes, std::string* error) override {
        if (static_cast<int>(lease.block_sequence) == fail_publish) {
            if (error) *error = "injected publish failure";
            return false;
        }
        if (pending.empty() || lease.block_sequence != next_publish ||
            lease.token != pending.front().token ||
            lease.generation != pending.front().generation) {
            if (error) *error = "out-of-order or stale publication";
            return false;
        }
        CollectedBlock block = {};
        block.first_ordinal = next_publish * (capacity / 120U);
        block.group_count = valid_bytes / 120U;
        block.bytes.assign(lease.data, lease.data + valid_bytes);
        output.push_back(block);
        slots[lease.token].active = false;
        pending.erase(pending.begin());
        ++next_publish;
        return true;
    }
    bool Abort(std::string*) override {
        ++aborts;
        if (abort_fails) return false;
        for (auto& slot : slots) slot.active = false;
        pending.clear();
        return true;
    }
    void NextTransfer() { next_publish = 0; }
};

// Removing mode selection, byte aggregation, or fencing must break this test.
void TestPayloadCopyModeScopeAndAccounting() {
    std::string error;
    unpack::VdifAtfpUnpackEngine scope;
    if (!unpack::PayloadCopyModeSupported(unpack::PayloadCopyMode::NonTemporal)) {
        Expect(!scope.ConfigureCopyMode(unpack::PayloadCopyMode::NonTemporal, &error),
               "unsupported NT rejected before prepare");
    } else {
        Expect(scope.ConfigureCopyMode(unpack::PayloadCopyMode::NonTemporal, &error), "select NT");
        Expect(!scope.Prepare(MakeConfig(), MakePipeline(), MakeLayout(), &error),
               "NT requires direct store");
    }
    for (auto mode : {unpack::PayloadCopyMode::Memcpy, unpack::PayloadCopyMode::NonTemporal}) {
        if (!unpack::PayloadCopyModeSupported(mode)) continue;
        DirectTestStore store;
        unpack::VdifAtfpUnpackEngine engine;
        Expect(engine.ConfigureDirectStore(&store,&error) && engine.ConfigureCopyMode(mode,&error)
            && engine.Prepare(MakeConfig(),MakePipeline(),MakeLayout(),&error), "copy mode prepares");
        Expect(engine.statistics().copy_mode==mode,"prepare retains configured copy mode");
        Expect(!engine.ConfigureCopyMode(mode,&error), "copy mode immutable after prepare");
        for (bool timing : {false,true}) {
            store.NextTransfer(); store.output.clear();
            Expect(engine.BeginTransfer(MakeTimeline(2),false,false,timing,&error), "copy transfer resets");
            std::vector<std::uint8_t> records;
            AppendCompleteGroup(&records,0); AppendCompleteGroup(&records,1);
            Expect(engine.ConsumeRawBlock(records.data(),records.size(),0,{},&error) && engine.Finish({},&error),
                   "copy transfer completes");
            const auto& s=engine.statistics();
            const auto snapshot=s.payload_copy;
            for(unsigned repeat=0;repeat<4;++repeat) {
                const auto& again=engine.statistics().payload_copy;
                Expect(again.nt_bytes==snapshot.nt_bytes && again.cached_bytes==snapshot.cached_bytes
                    && again.store_fence_count==snapshot.store_fence_count,"copy statistics snapshots are idempotent");
            }
            Expect(s.payload_copy.nt_bytes+s.payload_copy.cached_bytes==s.payload_copy_bytes,
                   "copy truth bytes independent of timing");
            Expect(s.payload_copy.nt_bytes==0 && s.payload_copy.cached_bytes==240
                && s.payload_copy.store_fence_count==0, "40-byte spans never stream partial lines");
        }
    }
}

void CompareSemantics(const unpack::VdifAtfpStatistics& a,
                      const unpack::VdifAtfpStatistics& b) {
#define SAME(field) Expect(a.field == b.field, "storage-independent " #field)
    SAME(received_records);
    SAME(accepted_packets);
    SAME(invalid_header_packets);
    SAME(invalid_data_packets);
    SAME(unknown_station_packets);
    SAME(duplicate_packets);
    SAME(late_packets);
    SAME(out_of_range_packets);
    SAME(completed_groups);
    SAME(incomplete_groups);
    SAME(fully_missing_groups);
    SAME(missing_station_packets);
    SAME(expected_station_packets);
    SAME(large_gap_advances);
    SAME(large_gap_advanced_groups);
    SAME(max_station_ordinal_skew);
    SAME(single_station_raw_blocks);
    SAME(mixed_station_raw_blocks);
    SAME(max_station_records_per_raw_block);
    SAME(max_consecutive_station_records);
    SAME(payload_copy_calls);
    SAME(payload_copy_bytes);
    SAME(emitted_blocks);
    SAME(emitted_bytes);
    SAME(station_observed_packets);
    SAME(station_accepted_packets);
    SAME(station_late_packets);
    SAME(station_highest_ordinals);
    SAME(missing_station_packets_per_second);
#undef SAME
}

void TestParallelMissingFillMatchesSerial() {
    struct TailGuardStore : DirectTestStore {
        bool Reserve(std::uint64_t sequence, std::uint64_t valid_bytes,
                     unpack::AtfpDirectBlockLease* lease,
                     std::string* error) override {
            if (!DirectTestStore::Reserve(sequence, valid_bytes, lease, error))
                return false;
            std::fill(lease->data + valid_bytes, lease->data + lease->capacity, 0x5a);
            return true;
        }
        bool Publish(const unpack::AtfpDirectBlockLease& lease,
                     std::uint64_t valid_bytes, std::string* error) override {
            Expect(std::all_of(lease.data + valid_bytes, lease.data + lease.capacity,
                               [](std::uint8_t byte) { return byte == 0x5a; }),
                   "zero fill never writes beyond valid tail bytes");
            return DirectTestStore::Publish(lease, valid_bytes, error);
        }
    } serial_store, parallel_store;
    unpack::VdifAtfpUnpackEngine serial, parallel;
    std::string error;
    Expect(!parallel.ConfigureParallelMissingFill(true, &error),
           "parallel missing fill requires direct storage");
    auto config = MakeConfig();
    config.reorder_horizon_groups = 2;
    if (!(serial.ConfigureDirectStore(&serial_store, &error) &&
          serial.ConfigureParallelMissingFill(false, &error) &&
          parallel.ConfigureDirectStore(&parallel_store, &error) &&
          ConfigureObservedDirectTestWorkers(&serial, &error) &&
          ConfigureObservedDirectTestWorkers(&parallel, &error) &&
          serial.Prepare(config, MakePipeline(), MakeLayout(), &error) &&
          parallel.Prepare(config, MakePipeline(), MakeLayout(), &error) &&
          serial.BeginTransfer(MakeTimeline(11), true, false, true, &error) &&
          parallel.BeginTransfer(MakeTimeline(11), true, false, true, &error))) {
        Expect(false, "serial and parallel missing-fill engines start: " + error);
        return;
    }
    Expect(!parallel.ConfigureParallelMissingFill(false, &error),
           "missing fill policy is fixed before Prepare");
    std::vector<std::pair<std::uint64_t, std::uint32_t>> present;
    for (unsigned g = 0; g < 11; ++g) {
        std::vector<std::uint8_t> records;
        for (unsigned a : {2U, 0U, 1U}) {
            if (g == 3 || (g == 2 && a == 2) || (g == 10 && a != 1)) continue;
            present.push_back({g, a});
            Append(&records, MakeRecord(g, config.antenna_map[a], a));
        }
        if (records.empty()) continue;
        Expect(serial.ConsumeRawBlock(records.data(), records.size(), g, {}, &error) &&
                   parallel.ConsumeRawBlock(records.data(), records.size(), g, {}, &error),
               "both modes consume the same inputs: " + error);
    }
    Expect(serial.Finish({}, &error) && parallel.Finish({}, &error),
           "both missing-fill modes finish: " + error);
    Expect(serial_store.output.size() == 6 && parallel_store.output.size() == 6,
           "both modes publish through ring wrap and a compact tail");
    if (serial_store.output.size() == 6 && parallel_store.output.size() == 6) {
        for (unsigned b = 0; b < 6; ++b) {
            const auto& actual = parallel_store.output[b];
            const auto& control = serial_store.output[b];
            const unsigned groups = b == 5 ? 1 : 2;
            Expect(actual.first_ordinal == 2 * b && actual.group_count == groups &&
                       actual.bytes == control.bytes &&
                       actual.bytes == ExpectedBlock(2 * b, groups, present),
                   "ordered parallel output matches serial and golden bytes at Publish");
        }
    }
    const auto& a = serial.statistics();
    const auto& b = parallel.statistics();
    CompareSemantics(a, b);
    Expect(a.prepare_missing_parallel_blocks == 0 && b.prepare_missing_parallel_blocks == 2 &&
               a.prepare_missing.samples == 6 && b.prepare_missing.samples == 6 &&
               a.prepare_missing_zero_calls == 6 && b.prepare_missing_zero_calls == 6 &&
               a.prepare_missing_zero_bytes == 240 && b.prepare_missing_zero_bytes == 240,
           "direct storage dispatches only missing blocks by default; serial overrides it");
    Expect(a.parse_workers.samples == b.parse_workers.samples &&
               a.copy_workers.samples == b.copy_workers.samples &&
               a.payload_copy.cached_bytes == b.payload_copy.cached_bytes &&
               b.worker_copy_bytes == b.payload_copy_bytes,
           "zero work never contributes to parser or copy accounting");
}

void TestParallelMissingFillDoesNotForceWindowAdvance() {
    DirectTestStore store;
    unpack::VdifAtfpUnpackEngine engine;
    std::string error;
    if (!(engine.ConfigureDirectStore(&store, &error) &&
          engine.ConfigureParallelMissingFill(true, &error) &&
          engine.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                           MakeTimeline(8), &error))) {
        Expect(false, "non-final range test configures: " + error);
        return;
    }
    std::vector<std::uint8_t> batch;
    Append(&batch, MakeRecord(0, 101, 0));
    Append(&batch, MakeRecord(4, 101, 0));
    Expect(!engine.ConsumeRawBlock(batch.data(), batch.size(), 0, {}, &error) &&
               error == "window pressure reached a non-final output range" &&
               store.output.empty() && engine.statistics().prepare_missing_parallel_blocks == 0,
           "full window does not classify late stations as missing ahead of finality");
    Expect(engine.AbortDirectTransfer(&error), "non-final range fail-stop aborts");
}

// Variable payloads, source strides and deliberately misaligned external
// leases expose fixed-4096, partial-line, and full-block-tail-stride bugs.
void TestVariablePayloadCopyDifferential() {
    for (const bool parallel_fill : {false, true})
    for (unsigned size : {8U,24U,64U,72U,128U,4096U,4104U,8192U})
    for (unsigned tail : {1U,13U,26U})
    for (auto mode : {unpack::PayloadCopyMode::Memcpy,unpack::PayloadCopyMode::NonTemporal}) {
        if (!unpack::PayloadCopyModeSupported(mode)) continue;
        auto pipeline=MakePipeline(); pipeline.packet_payload_bytes=size;
        pipeline.packet_samples=size/8; pipeline.records_per_block=78; pipeline.compute_ring_blocks=48;
        auto config=MakeConfig(); config.window_blocks=33; config.reorder_horizon_groups=416;
        config.max_window_bytes=858ULL*3*size;
        auto layout=MakeLayout(); layout.raw_record_bytes=32+size; layout.records_per_raw_block=78;
        layout.group_bytes=3*size; layout.compute_block_bytes=78*size;
        layout.window_capacity_groups=858; layout.window_bytes=858ULL*3*size;
        struct OffsetStore : DirectTestStore {
            unsigned offset;
            OffsetStore(unsigned bytes,unsigned off):DirectTestStore(bytes,48),offset(off) {
                for(auto& slot:slots) slot.data.resize(bytes+64,0xcd);
            }
            bool Reserve(std::uint64_t sequence,std::uint64_t bytes,
                         unpack::AtfpDirectBlockLease* lease,std::string* error) override {
                if(!DirectTestStore::Reserve(sequence,bytes,lease,error)) return false;
                lease->data+=offset; return true;
            }
        } store(layout.compute_block_bytes,tail);
        unpack::VdifAtfpUnpackEngine direct,reference;
        std::string error;
        Expect(ConfigureObservedDirectTestWorkers(&direct,&error),"variable multiworker selection");
        Expect(direct.ConfigureDirectStore(&store,&error) && direct.ConfigureCopyMode(mode,&error)
            && direct.ConfigureParallelMissingFill(parallel_fill, &error)
            && direct.Prepare(config,pipeline,layout,&error) && reference.Prepare(config,pipeline,layout,&error),
            "variable engines prepare: "+error);
        auto timeline=MakeTimeline(26+tail); timeline.group_period_ps=pipeline.packet_samples*1000000ULL;
        const auto missing = [tail](unsigned group, unsigned antenna) {
            return (group == 3 && antenna == 1) ||
                   (group == 26 + tail - 1 && antenna != 0);
        };
        for (bool timing : {false,true}) {
            store.NextTransfer(); store.output.clear();
            Expect(direct.BeginTransfer(timeline,true,false,timing,&error)
                && reference.BeginTransfer(timeline,true,false,timing,&error),"variable transfers begin");
            std::vector<CollectedBlock> output;
            std::vector<std::uint8_t> golden;
            for(unsigned first=0;first<26+tail;first+=26)
                for(unsigned a=0;a<3;++a) for(unsigned g=first;g<std::min(first+26,26+tail);++g)
                    for(unsigned i=0;i<size;++i) golden.push_back(missing(g, a) ? 0 : (g*53+a*41+i+1)&255);
            for(unsigned block=0;block<2;++block) {
                std::vector<std::uint8_t> records;
                for(unsigned g=block*26;g<std::min((block+1)*26,26+tail);++g)
                    for(unsigned a : {2U,0U,1U}) {
                        if (missing(g, a)) continue;
                        auto record=MakeRecord(g,config.antenna_map[a],a);
                        record.resize(32+size); unpack::ProjectVdifHeader header={};
                        Expect(unpack::DecodeProjectVdifV1(record.data(),32,&header,&error),"variable decode");
                        header.nsamp_per_packet=size/8; header.frame_length_units_8_bytes=(32+size)/8;
                        Expect(unpack::EncodeProjectVdifV1(header,record.data(),32,&error),"variable encode");
                        for(unsigned i=0;i<size;++i) record[32+i]=(g*53+a*41+i+1)&255;
                        Append(&records,record);
                        if(g==0 && a==0) Append(&records,record);
                    }
                // Exercise acceptance order without exceeding one raw lease.
                for(std::size_t offset=0;offset<records.size();offset+=layout.raw_record_bytes*78) {
                    auto count=std::min<std::size_t>(layout.raw_record_bytes*78,records.size()-offset);
                    const unsigned sequence=block*2+offset/(layout.raw_record_bytes*78);
                    Expect(direct.ConsumeRawBlock(records.data()+offset,count,sequence,{},&error)
                        && reference.ConsumeRawBlock(records.data()+offset,count,sequence,Collect(&output),&error),
                        "variable consumes: "+error);
                }
            }
            Expect(direct.Finish({},&error) && reference.Finish(Collect(&output),&error),"variable finishes");
            std::vector<std::uint8_t> actual,control;
            for(const auto& b:store.output) actual.insert(actual.end(),b.bytes.begin(),b.bytes.end());
            for(const auto& b:output) control.insert(control.end(),b.bytes.begin(),b.bytes.end());
            Expect(actual==golden && actual==control,"variable independent compact-tail bytes");
            CompareSemantics(direct.statistics(),reference.statistics());
            const auto& s=direct.statistics();
            Expect(s.copy_mode==mode,"variable transfer retains configured copy mode");
            Expect(s.payload_copy.nt_bytes+s.payload_copy.cached_bytes==s.payload_copy_bytes,"variable byte truth");
            if(mode==unpack::PayloadCopyMode::NonTemporal && size>=128)
                Expect(s.payload_copy.nt_bytes>0 && s.payload_copy.cached_bytes>0 && s.payload_copy.store_fence_count>0,
                       "unaligned leases use streamed body plus cached edges");
        }
    }
}

void TestDirectClassificationMatchesReference(unpack::PayloadCopyMode mode=unpack::PayloadCopyMode::Memcpy) {
    unpack::VdifAtfpUnpackEngine direct, reference;
    DirectTestStore store;
    std::string error;
    Expect(direct.ConfigureDirectStore(&store, &error), "direct store selects");
    Expect(direct.ConfigureCopyMode(mode,&error),"classification selects copy policy");
    const bool workers_configured = ConfigureObservedDirectTestWorkers(&direct, &error);
    Expect(workers_configured,
           "direct classification uses three parse/copy workers: " + error);
    if (!workers_configured) return;
    Expect(direct.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                            MakeTimeline(3), &error),
           "direct prepares");
    Expect(reference.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                               MakeTimeline(3), &error),
           "reference prepares");
    std::vector<CollectedBlock> output;
    std::vector<std::vector<std::uint8_t>> batches(3);
    Append(&batches[0], MakeRecord(1, 101, 0));
    Append(&batches[0], MakeRecord(1, 101, 0));
    Append(&batches[0], MakeRecord(1, 999, 0));
    Append(&batches[0], MakeRecord(1, 205, 1, true));
    Append(&batches[0], MakeRecord(1, 409, 2));
    Append(&batches[0], MakeRecord(3, 101, 0));
    AppendCompleteGroup(&batches[1], 2);
    Append(&batches[1], MakeRecord(1, 205, 1));
    auto malformed = MakeRecord(0, 101, 0);
    malformed[0] = 0xff;
    Append(&batches[2], malformed);
    Append(&batches[2], MakeRecord(0, 101, 0));
    for (std::size_t i = 0; i < batches.size(); ++i) {
        Expect(direct.ConsumeRawBlock(batches[i].data(), batches[i].size(), i,
                                      {}, &error),
               "direct consumes classification: " + error);
        Expect(reference.ConsumeRawBlock(batches[i].data(), batches[i].size(),
                                         i, Collect(&output), &error),
               "reference consumes classification");
    }
    Expect(
        direct.Finish({}, &error) && reference.Finish(Collect(&output), &error),
        "classification finishes");
    Expect(store.output.size() == output.size(), "same publication count");
    for (std::size_t i = 0; i < std::min(output.size(), store.output.size());
         ++i)
        Expect(store.output[i].bytes == output[i].bytes,
               "direct classification bytes equal window-copy");
    CompareSemantics(direct.statistics(), reference.statistics());
    Expect(direct.prepared_window_bytes() == 0U &&
               direct.statistics().private_payload_bytes == 0U,
           "direct allocates no private payload window");
    Expect(direct.statistics().payload_storage ==
               unpack::AtfpPayloadStorage::DirectComputeRing,
           "direct mode recorded");
    Expect(reference.statistics().private_payload_bytes == 480U,
           "reference retains private window");
    Expect(direct.statistics().direct_reserved_blocks == 2U &&
               direct.statistics().direct_published_blocks == 2U &&
               direct.statistics().direct_active_reservations == 0U,
           "ownership accounting closes");
}

// Wrong full-block plane stride corrupts every partial tail except the full
// one.
void TestDirectEveryTailAndMultipleTransfers(unpack::PayloadCopyMode mode=unpack::PayloadCopyMode::Memcpy) {
    for (unsigned tail = 1; tail <= 26; ++tail) {
        auto pipeline = MakePipeline();
        pipeline.records_per_block = 78;
        pipeline.compute_ring_blocks = 48;
        auto config = MakeConfig();
        config.window_blocks = 33;
        config.reorder_horizon_groups = 416;
        config.max_window_bytes = 102960;
        auto layout = MakeLayout();
        layout.records_per_raw_block = 78;
        layout.compute_block_bytes = 3120;
        layout.window_capacity_groups = 858;
        layout.window_bytes = 102960;
        DirectTestStore store(3120, 48);
        unpack::VdifAtfpUnpackEngine direct, reference;
        std::string error;
        Expect(direct.ConfigureDirectStore(&store, &error),
               "tail selects store");
        Expect(direct.ConfigureCopyMode(mode,&error),"tail selects copy policy");
        Expect(direct.Prepare(config, pipeline, layout, &error) &&
                   reference.Prepare(config, pipeline, layout, &error),
               "tail engines prepare");
        for (unsigned transfer = 0; transfer < 2; ++transfer) {
            store.NextTransfer();
            store.output.clear();
            Expect(direct.BeginTransfer(MakeTimeline(26 + tail), false, false,
                                        true, &error) &&
                       reference.BeginTransfer(MakeTimeline(26 + tail), false,
                                               false, true, &error),
                   "tail transfers begin");
            std::vector<CollectedBlock> output;
            std::vector<std::pair<std::uint64_t, std::uint32_t>> present;
            for (unsigned b = 0; b < 2; ++b) {
                std::vector<std::uint8_t> records;
                for (unsigned i = b * 26; i < std::min((b + 1) * 26, 26 + tail);
                     ++i) {
                    // Omit a different antenna on the second transfer: stale
                    // ring bytes must be zeroed.
                    for (unsigned a = 0; a < 3; ++a)
                        if (transfer == 0 || a != 1) {
                            Append(&records,
                                   MakeRecord(i, config.antenna_map[a], a));
                            present.push_back({i, a});
                        }
                }
                Expect(direct.ConsumeRawBlock(records.data(), records.size(), b,
                                              {}, &error),
                       "tail direct consumes");
                Expect(reference.ConsumeRawBlock(records.data(), records.size(),
                                                 b, Collect(&output), &error),
                       "tail reference consumes");
            }
            Expect(direct.Finish({}, &error) &&
                       reference.Finish(Collect(&output), &error),
                   "tail EOD flushes");
            Expect(store.output.size() == 2U && output.size() == 2U,
                   "tail emits two compact blocks");
            if (store.output.size() == 2U && output.size() == 2U)
                for (unsigned b = 0; b < 2; ++b) {
                    Expect(store.output[b].bytes == output[b].bytes,
                           "every tail matches window reference");
                    Expect(
                        store.output[b].bytes ==
                            ExpectedBlock(b * 26, b == 0 ? 26 : tail, present),
                        "every tail matches independent golden bytes");
                }
            CompareSemantics(direct.statistics(), reference.statistics());
            Expect(direct.statistics().worker_copy_bytes ==
                       direct.statistics().payload_copy_bytes,
                   "direct timing accounts placement bytes");
        }
    }
}

void TestDirectFutureBlocksAndPressureBarrier(unpack::PayloadCopyMode mode=unpack::PayloadCopyMode::Memcpy) {
    auto config = MakeConfig();
    config.window_blocks = 4;
    config.max_window_bytes = 960;
    auto layout = MakeLayout();
    layout.window_capacity_groups = 8;
    layout.window_bytes = 960;
    auto pipeline = MakePipeline();
    pipeline.compute_ring_blocks = 6;
    DirectTestStore store(240, 6);
    unpack::VdifAtfpUnpackEngine engine;
    std::string error;
    Expect(engine.ConfigureCopyMode(mode,&error),"pressure selects copy policy");
    Expect(
        engine.ConfigureDirectStore(&store, &error) &&
            engine.Configure(config, pipeline, layout, MakeTimeline(6), &error),
        "future test prepares");
    for (unsigned i : {2U, 4U}) {
        std::vector<std::uint8_t> batch;
        AppendCompleteGroup(&batch, i);
        AppendCompleteGroup(&batch, i + 1);
        Expect(
            engine.ConsumeRawBlock(batch.data(), batch.size(), i, {}, &error),
            "future complete block consumes");
        Expect(store.output.empty(),
               "N+1/N+2 completion cannot publish before N");
    }
    std::vector<std::uint8_t> first;
    AppendCompleteGroup(&first, 0);
    AppendCompleteGroup(&first, 1);
    Expect(engine.ConsumeRawBlock(first.data(), first.size(), 5, {}, &error) &&
               engine.Finish({}, &error),
           "N completes and ordered publication drains");
    Expect(store.output.size() == 3U, "all ordered blocks published");
    std::vector<std::pair<std::uint64_t, std::uint32_t>> present;
    for (unsigned i = 0; i < 6; ++i)
        for (unsigned a = 0; a < 3; ++a) present.push_back({i, a});
    for (unsigned b = 0; b < store.output.size(); ++b)
        Expect(store.output[b].bytes == ExpectedBlock(b * 2, 2, present),
               "future blocks preserve ATFP data");
    DirectTestStore pressure;
    unpack::VdifAtfpUnpackEngine e;
    const bool workers_configured = ConfigureObservedDirectTestWorkers(&e, &error);
    Expect(workers_configured,
           "pressure barrier covers three parse/copy workers: " + error);
    if (!workers_configured) return;
    Expect(e.ConfigureDirectStore(&pressure, &error) &&
               e.ConfigureCopyMode(mode, &error) &&
               e.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                           MakeTimeline(6), &error),
           "direct pressure configures");
    std::vector<std::uint8_t> batch;
    Append(&batch, MakeRecord(0, 101, 0));
    AppendCompleteGroup(&batch, 4);
    Expect(e.ConsumeRawBlock(batch.data(), batch.size(), 0, {}, &error),
           "direct pressure consumes");
    Expect(pressure.output.size() == 1U &&
               pressure.output[0].bytes == ExpectedBlock(0, 2, {{0, 0}}),
           "direct pressure publishes copied prefix only after barrier");
    Expect(e.Finish({}, &error), "pressure closes");
}

// Inspect bytes and completed-copy counters at Publish itself. In this batch
// group4 forces EnsureFits to publish group0..1 before group4 is copied, so
// positive NT counters here cannot come from the later copy phase.
void TestStreamingPressurePrefixPublication() {
    for (bool parallel_fill : {false, true})
    for (auto mode : {unpack::PayloadCopyMode::Memcpy,unpack::PayloadCopyMode::NonTemporal}) {
        if (!unpack::PayloadCopyModeSupported(mode)) {
            std::cout << "streaming pressure NT NOT RUN: unsupported platform\n";
            continue;
        }
        const unsigned payload_bytes=128;
        auto pipeline=MakePipeline(); pipeline.packet_payload_bytes=payload_bytes; pipeline.packet_samples=16;
        auto layout=MakeLayout(); layout.raw_record_bytes=160; layout.group_bytes=384;
        layout.compute_block_bytes=768; layout.window_bytes=1536;
        auto config=MakeConfig(); config.max_window_bytes=1536;
        auto timeline=MakeTimeline(6); timeline.group_period_ps=16000000;
        std::vector<std::uint8_t> first_prefix(768,0);
        for(unsigned i=0;i<payload_bytes;++i) first_prefix[i]=static_cast<std::uint8_t>(1+i);
        struct PrefixOracleStore : DirectTestStore {
            const unpack::VdifAtfpStatistics* observed=NULL;
            const std::vector<std::uint8_t>& prefix;
            unpack::PayloadCopyMode mode;
            bool inspected=false;
            PrefixOracleStore(const std::vector<std::uint8_t>& golden,unpack::PayloadCopyMode selected)
                :DirectTestStore(768,4),prefix(golden),mode(selected) {}
            bool Publish(const unpack::AtfpDirectBlockLease& lease,std::uint64_t size,std::string* error) override {
                if(lease.block_sequence==0) {
                    inspected=true;
                    Expect(size==prefix.size() && std::equal(prefix.begin(),prefix.end(),lease.data),
                           "EnsureFits publishes independently checked copied128B prefix and missing zeros");
                    Expect(observed && observed->copy_mode==mode,"pressure publisher observes selected copy mode");
                    if(observed) {
                        const auto& copy=observed->payload_copy;
                        Expect(copy.nt_bytes+copy.cached_bytes==128,"first pressure publication contains only prefix-phase copy evidence");
                        if(mode==unpack::PayloadCopyMode::NonTemporal)
                            Expect(copy.nt_bytes>=64 && copy.store_fence_count>0,
                                   "EnsureFits publication follows positive worker-local NT/fence evidence");
                        else Expect(copy.nt_bytes==0 && copy.cached_bytes==128 && copy.store_fence_count==0,
                                    "pressure memcpy control counts cached prefix");
                    }
                }
                return DirectTestStore::Publish(lease,size,error);
            }
        } store(first_prefix,mode);
        unpack::VdifAtfpUnpackEngine engine;
        std::string error;
        if(!ConfigureObservedDirectTestWorkers(&engine,&error)) {
            Expect(false,"streaming pressure requires observed three workers: "+error); return;
        }
        Expect(engine.ConfigureCopyMode(mode,&error) && engine.ConfigureDirectStore(&store,&error)
            && engine.ConfigureParallelMissingFill(parallel_fill, &error)
            && engine.Configure(config,pipeline,layout,timeline,&error),"streaming pressure configures: "+error);
        // A read-only coordinator-owned reference is captured while quiescent.
        // The store reads it synchronously on that same coordinator at Publish.
        store.observed=&engine.statistics();
        std::vector<std::uint8_t> batch;
        for(const auto& item : std::vector<std::pair<unsigned,unsigned>>{{0,0},{4,0},{4,1},{4,2}}) {
            auto record=MakeRecord(item.first,config.antenna_map[item.second],item.second);
            record.resize(160); unpack::ProjectVdifHeader header={};
            Expect(unpack::DecodeProjectVdifV1(record.data(),32,&header,&error),"pressure128 record decodes");
            header.nsamp_per_packet=16; header.frame_length_units_8_bytes=20;
            Expect(unpack::EncodeProjectVdifV1(header,record.data(),32,&error),"pressure128 record encodes");
            for(unsigned i=0;i<payload_bytes;++i) record[32+i]=static_cast<std::uint8_t>(1+item.first*53+item.second*41+i);
            Append(&batch,record);
        }
        Expect(engine.ConsumeRawBlock(batch.data(),batch.size(),0,{},&error),"streaming pressure consumes: "+error);
        Expect(store.inspected && store.output.size()==1 && store.output[0].bytes==first_prefix,
               "EnsureFits publishes exactly first prefix block before Finish");
        Expect(engine.statistics().prepare_missing_parallel_blocks == (parallel_fill ? 1U : 0U),
               "EnsureFits waits for the configured zero workers before publication");
        Expect(engine.Finish({},&error),"streaming pressure EOD finishes: "+error);
    }
}

void TestDirectFailuresAbortAndStaleReuse() {
    for (unsigned failure = 0; failure < 8; ++failure) {
        DirectTestStore store;
        unpack::VdifAtfpUnpackEngine e;
        std::string error;
        if (failure == 0) store.fail_reserve = 1;
        if (failure == 1) store.fail_publish = 0;
        if (failure == 2) store.bad_sequence = true;
        if (failure == 3) store.bad_capacity = true;
        if (failure == 4) store.bad_pointer = true;
        if (failure == 5) store.stale_generation = true;
        Expect(e.ConfigureDirectStore(&store, &error) &&
                   e.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                               MakeTimeline(20), &error),
               "failure engine configures");
        bool ok = true;
        unsigned sequence = 0;
        if (failure >= 6) {
            std::vector<std::uint8_t> batch;
            Append(&batch, MakeRecord(0, 101, 0));
            Append(&batch, MakeRecord(3, 101, 0));
            ok = e.ConsumeRawBlock(batch.data(), batch.size(), sequence++, {},
                                   &error);
            Expect(ok && store.pending.size() == 2U && store.output.empty(),
                   "several reservations remain unpublished");
            if (failure == 6) {
                batch.clear();
                Append(&batch, MakeRecord(4, 101, 0));
                ok = e.ConsumeRawBlock(batch.data(), batch.size(), sequence++,
                                       {}, &error);
                Expect(!ok, "lagging Station prevents pressure eviction");
            } else {
                Expect(e.AbortDirectTransfer(&error),
                       "explicit abort succeeds");
                ok = false;
            }
        } else {
            for (unsigned i = 0; ok && i < 20; i += 2) {
                std::vector<std::uint8_t> batch;
                AppendCompleteGroup(&batch, i);
                AppendCompleteGroup(&batch, i + 1);
                ok = e.ConsumeRawBlock(batch.data(), batch.size(), sequence++,
                                       {}, &error);
            }
            Expect(!ok, "injected storage/identity failure propagates");
        }
        const auto published = store.output.size();
        Expect(!e.Finish({}, &error),
               "failed direct transfer cannot finalize remaining payload");
        Expect(!e.BeginTransfer(MakeTimeline(2), &error),
               "failed transfer cannot restart same engine");
        Expect(e.AbortDirectTransfer(&error),
               "abort releases unpublished ownership");
        Expect(e.AbortDirectTransfer(&error), "abort is idempotent");
        Expect(store.output.size() == published && store.pending.empty() &&
                   store.aborts == 1,
               "abort never publishes unfinished payload and runs once");
        Expect(e.statistics().direct_active_reservations == 0U,
               "abort ownership accounting closes");
    }
}

// The only hard-stop fallback is in this resource-free native test process.
// Never unwind/detach threads that still refer to the stack-owned engine/store.
bool RunDirectBackpressureScenario(std::chrono::milliseconds wait_limit,
                                   bool reject_before_reserve = false,
                                   bool stall_after_release = false) {
    DirectTestStore store;
    store.blocked.store(true);
    unpack::VdifAtfpUnpackEngine engine;
    std::string error;
    if (!engine.ConfigureDirectStore(&store, &error) ||
        !engine.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                          MakeTimeline(2), &error)) {
        std::cerr << "backpressure setup failed: " << error << '\n';
        return false;
    }
    std::vector<std::uint8_t> batch;
    AppendCompleteGroup(&batch, 0);
    AppendCompleteGroup(&batch, 1);
    std::atomic<bool> done(false);
    bool ok = false;
    std::thread producer([&] {
        ok = engine.ConsumeRawBlock(
            batch.data(), batch.size() - (reject_before_reserve ? 1U : 0U), 0,
            {}, &error);
        // Deliberate fault injection, exercised only in an isolated child.
        // The helper's completion deadline must terminate this child safely.
        if (stall_after_release)
            for (;;) std::this_thread::sleep_for(std::chrono::milliseconds(1));
        done.store(true);
    });
    const bool gate_reached = WaitUntil(
        [&] { return store.entered.load() || done.load(); }, wait_limit);
    const bool entered = gate_reached && store.entered.load();
    if (entered) std::this_thread::sleep_for(std::chrono::milliseconds(20));
    const bool blocked = entered && !done.load();
    const bool unpublished = blocked && store.output.empty();
    // Release on every path, even a missing entry or an early producer error.
    store.blocked.store(false);
    if (!WaitUntil([&] { return done.load(); }, wait_limit)) {
        std::cerr
            << "backpressure completion deadline: producer did not finish "
               "after release; terminating native test without unwinding "
               "live threads\n";
        std::cerr.flush();
        std::_Exit(86);
    }
    producer.join();  // completion observed; CTest TIMEOUT is the final guard.
    if (!entered) {
        std::cerr << "backpressure entry deadline/not reached: " << error
                  << '\n';
        return false;
    }
    return unpublished && ok && engine.Finish({}, &error) &&
           store.output.size() == 1U;
}

void TestDirectDownstreamBackpressureDoesNotPublish() {
    Expect(
        RunDirectBackpressureScenario(std::chrono::milliseconds(500)),
        "blocked downstream publishes only after release and producer joins");
}

void TestBackpressureDeadlineFailurePaths() {
#if defined(__linux__) || defined(__APPLE__)
    for (bool stall_after_release : {false, true}) {
        const pid_t child = fork();
        if (child == 0) {
            const bool ok = RunDirectBackpressureScenario(
                std::chrono::milliseconds(50), !stall_after_release,
                stall_after_release);
            // Missing Reserve entry must return failure promptly. The stalled
            // producer must have exited(86) inside the helper, never get here.
            std::_Exit(!stall_after_release && !ok ? 0 : 87);
        }
        Expect(child > 0, "bounded backpressure child starts");
        if (child < 0) continue;
        int status = 0;
        pid_t waited = 0;
        const bool exited = WaitUntil(
            [&] {
                waited = waitpid(child, &status, WNOHANG);
                return waited == child || (waited < 0 && errno != EINTR);
            },
            std::chrono::milliseconds(3000));
        if (!exited) {
            // Exact test-owned PID; no detached threads or orphaned child.
            kill(child, SIGKILL);
            while (waitpid(child, &status, 0) < 0 && errno == EINTR) {
            }
        }
        const int expected = stall_after_release ? 86 : 0;
        Expect(
            exited && waited == child && WIFEXITED(status) &&
                WEXITSTATUS(status) == expected,
            stall_after_release
                ? "stalled producer exits bounded child with diagnostic, no "
                  "unsafe join"
                : "missing Reserve entry returns bounded diagnostic failure");
    }
#endif
}

void TestDirectExceptionIsFailStopAndAbortFailureRetainsOwnership() {
    DirectTestStore store;
    unpack::VdifAtfpUnpackEngine engine;
    std::string error;
    Expect(engine.ConfigureDirectStore(&store, &error) &&
               engine.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                                MakeTimeline(6), &error),
           "exception test prepares");
    std::vector<std::uint8_t> batch;
    Append(&batch, MakeRecord(0, 101, 0));
    Expect(engine.ConsumeRawBlock(batch.data(), batch.size(), 0, {}, &error),
           "exception prefix reserves first block");
    batch.clear();
    Append(&batch, MakeRecord(2, 101, 0));
    store.throw_reserve = true;
    bool threw = false;
    try {
        engine.ConsumeRawBlock(batch.data(), batch.size(), 1, {}, &error);
    } catch (const std::runtime_error&) {
        threw = true;
    }
    store.throw_reserve = false;
    Expect(threw, "external exception propagates to app failure boundary");
    Expect(!engine.Finish({}, &error),
           "exception cannot leave direct transfer publishable");
    Expect(store.output.empty(), "exception does not expose incomplete blocks");
    store.abort_fails = true;
    Expect(!engine.AbortDirectTransfer(&error),
           "failed cleanup reported independently");
    Expect(engine.statistics().direct_active_reservations == 1U &&
               !store.pending.empty(),
           "failed cleanup retains unresolved ownership");
    store.abort_fails = false;
    Expect(engine.AbortDirectTransfer(&error),
           "owner can retry failed cancellation");
    Expect(engine.statistics().direct_active_reservations == 0U &&
               store.output.empty(),
           "successful cleanup never changes failed test into published data");
}

void TestDirectRecycledBlocksAndMissingObservation() {
    DirectTestStore store;
    unpack::VdifAtfpUnpackEngine engine;
    std::string error;
    Expect(engine.ConfigureDirectStore(&store, &error) &&
               engine.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                                MakeTimeline(24), &error),
           "recycle test prepares");
    std::vector<std::pair<std::uint64_t, std::uint32_t>> present;
    for (unsigned group = 0; group < 24; group += 2) {
        std::vector<std::uint8_t> batch;
        AppendCompleteGroup(&batch, group);
        AppendCompleteGroup(&batch, group + 1);
        Expect(engine.ConsumeRawBlock(batch.data(), batch.size(), group, {},
                                      &error),
               "fresh generation accepts recycled physical block");
        for (unsigned i = group; i < group + 2; ++i)
            for (unsigned antenna = 0; antenna < 3; ++antenna)
                present.push_back({i, antenna});
    }
    Expect(engine.Finish({}, &error) && store.output.size() == 12U,
           "recycled transfer finishes");
    for (unsigned b = 0; b < store.output.size(); ++b)
        Expect(store.output[b].bytes == ExpectedBlock(2 * b, 2, present),
               "recycled generation preserves independent golden data");
    store.NextTransfer();
    store.output.clear();
    Expect(engine.BeginTransfer(MakeTimeline(7), &error) &&
               engine.Finish({}, &error),
           "fully absent observation flushes ordered zero-filled tail");
    Expect(store.output.size() == 4U &&
               engine.statistics().missing_station_packets == 21U &&
               engine.statistics().fully_missing_groups == 7U,
           "all missing groups accounted");
    for (const auto& b : store.output)
        Expect(b.bytes == std::vector<std::uint8_t>(b.bytes.size(), 0),
               "no stale bytes leak from recycled ring");
}

void TestDirectDuplicateAcrossBatchesKeepsFirstPayload() {
    DirectTestStore store;
    unpack::VdifAtfpUnpackEngine engine;
    std::string error;
    Expect(engine.ConfigureDirectStore(&store, &error) &&
               engine.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                                MakeTimeline(2), &error),
           "cross-batch duplicate prepares");
    std::vector<std::uint8_t> batch = MakeRecord(0, 101, 0);
    Expect(engine.ConsumeRawBlock(batch.data(), batch.size(), 0, {}, &error),
           "first packet accepted");
    batch = MakeRecord(0, 101, 0);
    std::fill(batch.begin() + 32, batch.end(), 0xee);
    Append(&batch, MakeRecord(0, 205, 1));
    Append(&batch, MakeRecord(0, 409, 2));
    AppendCompleteGroup(&batch, 1);
    Expect(engine.ConsumeRawBlock(batch.data(), batch.size(), 1, {}, &error) &&
               engine.Finish({}, &error),
           "duplicate plus completion consumes");
    std::vector<std::pair<std::uint64_t, std::uint32_t>> present;
    for (unsigned g = 0; g < 2; ++g)
        for (unsigned a = 0; a < 3; ++a) present.push_back({g, a});
    Expect(
        store.output.size() == 1U &&
            store.output[0].bytes == ExpectedBlock(0, 2, present),
        "duplicate with different payload cannot overwrite first acceptance");
    Expect(engine.statistics().duplicate_packets == 1U &&
               engine.statistics().payload_copy_bytes == 240U,
           "duplicate causes no extra placement copy");
}

void TestDirect33BlockWindowKeeps416GroupWatermark() {
    auto pipeline = MakePipeline();
    pipeline.records_per_block = 78;
    pipeline.compute_ring_blocks = 48;
    auto config = MakeConfig();
    config.window_blocks = 33;
    config.reorder_horizon_groups = 416;
    config.max_window_bytes = 102960;
    auto layout = MakeLayout();
    layout.records_per_raw_block = 78;
    layout.compute_block_bytes = 3120;
    layout.window_capacity_groups = 858;
    layout.window_bytes = 102960;
    DirectTestStore store(3120, 48);
    unpack::VdifAtfpUnpackEngine direct, reference;
    std::string error;
    Expect(direct.ConfigureDirectStore(&store, &error) &&
               direct.Configure(config, pipeline, layout, MakeTimeline(900),
                                &error) &&
               reference.Configure(config, pipeline, layout, MakeTimeline(900),
                                   &error),
           "33-block logical window / physical48 engines prepare");
    std::vector<CollectedBlock> output;
    std::vector<std::uint8_t> batch = MakeRecord(0, 101, 0);
    AppendCompleteGroup(&batch, 440);
    Expect(direct.ConsumeRawBlock(batch.data(), batch.size(), 0, {}, &error) &&
               reference.ConsumeRawBlock(batch.data(), batch.size(), 0,
                                         Collect(&output), &error),
           "watermark at last group plus 415 consumes");
    Expect(store.output.empty() && output.empty(),
           "416-group horizon cannot finalize at 415");
    batch.clear();
    AppendCompleteGroup(&batch, 441);
    Expect(direct.ConsumeRawBlock(batch.data(), batch.size(), 1, {}, &error) &&
               reference.ConsumeRawBlock(batch.data(), batch.size(), 1,
                                         Collect(&output), &error),
           "watermark reaches last group plus 416");
    Expect(store.output.size() == 1U && output.size() == 1U,
           "minimum Station watermark finalizes at exact 416 threshold");
    Expect(
        direct.Finish({}, &error) && reference.Finish(Collect(&output), &error),
        "33-block window missing observation finishes");
    Expect(store.output.size() == output.size(),
           "full finite observation matches reference count");
    for (unsigned i = 0; i < std::min(store.output.size(), output.size()); ++i)
        Expect(store.output[i].bytes == output[i].bytes,
               "33/416/48 output bytes match reference");
    CompareSemantics(direct.statistics(), reference.statistics());
    Expect(direct.statistics().direct_reservations_high_watermark <= 33U,
           "physical48 never expands logical33 reservation lookahead");
}

// A storage operation may fail after acquisition; zero known leases is not
// evidence that no external resource is held.
void TestDirectAcquireThenFailRetainsUncertainOwnership() {
    for (bool throwing : {false, true}) {
        DirectTestStore store;
        store.throw_after_acquire = throwing;
        store.fail_after_acquire = !throwing;
        unpack::VdifAtfpUnpackEngine engine;
        std::string error;
        Expect(engine.ConfigureDirectStore(&store, &error) &&
                   engine.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                                    MakeTimeline(2), &error),
               "post-acquire failure prepares");
        std::vector<std::uint8_t> batch = MakeRecord(0, 101, 0);
        bool ok = false, threw = false;
        try {
            ok = engine.ConsumeRawBlock(batch.data(), batch.size(), 0, {},
                                        &error);
        } catch (const std::runtime_error&) {
            threw = true;
        }
        Expect(!ok && threw == throwing && store.pending.size() == 1U,
               "real engine propagates post-acquire return/exception");
        Expect(engine.statistics().direct_active_reservations == 0U &&
                   engine.statistics().direct_ownership_uncertain,
               "post-acquire failure exposes uncertainty despite zero known "
               "leases");
        Expect(!engine.Finish({}, &error) &&
                   !engine.BeginTransfer(MakeTimeline(2), &error),
               "uncertain transfer remains fail-stop");
        store.abort_fails = true;
        Expect(!engine.AbortDirectTransfer(&error) &&
                   engine.statistics().direct_ownership_uncertain &&
                   store.pending.size() == 1U,
               "failed abort retains uncertain physical ownership");
        store.abort_fails = false;
        Expect(
            engine.AbortDirectTransfer(&error) &&
                !engine.statistics().direct_ownership_uncertain &&
                engine.statistics().direct_active_reservations == 0U &&
                store.pending.empty() && store.output.empty(),
            "successful cleanup clears uncertainty without publishing payload");
    }
}

void TestDirectFakeStoreBlockedWaitIsBounded() {
    DirectTestStore store;
    store.blocked.store(true);
    store.blocked_wait_limit = std::chrono::milliseconds(25);
    unpack::VdifAtfpUnpackEngine engine;
    std::string error;
    Expect(engine.ConfigureDirectStore(&store, &error) &&
               engine.Configure(MakeConfig(), MakePipeline(), MakeLayout(),
                                MakeTimeline(2), &error),
           "bounded fake wait prepares");
    const auto begin = std::chrono::steady_clock::now();
    std::vector<std::uint8_t> batch = MakeRecord(0, 101, 0);
    std::cerr << "BEGIN bounded fake-store wait regression\n";
    Expect(!engine.ConsumeRawBlock(batch.data(), batch.size(), 0, {}, &error),
           "blocked fake store returns failure at its test deadline");
    Expect(error.find("fake store blocked wait deadline") != std::string::npos,
           "fake store deadline emits actionable diagnostic");
    Expect(std::chrono::steady_clock::now() - begin < std::chrono::seconds(1),
           "blocked fake wait has a bounded runtime");
    Expect(engine.AbortDirectTransfer(&error),
           "bounded fake failure cleans up");
}

}  // namespace

int main() {
    TestParallelMissingFillMatchesSerial();
    TestParallelMissingFillDoesNotForceWindowAdvance();
    TestStreamingPressurePrefixPublication();
    if(unpack::PayloadCopyModeSupported(unpack::PayloadCopyMode::NonTemporal)) {
        TestDirectClassificationMatchesReference(unpack::PayloadCopyMode::NonTemporal);
        TestDirectEveryTailAndMultipleTransfers(unpack::PayloadCopyMode::NonTemporal);
        TestDirectFutureBlocksAndPressureBarrier(unpack::PayloadCopyMode::NonTemporal);
    }
    TestVariablePayloadCopyDifferential();
    TestPayloadCopyModeScopeAndAccounting();
    TestNativeMultiworkerCpuSelection();
    TestBackpressureDeadlineFailurePaths();
    TestDirectFakeStoreBlockedWaitIsBounded();
    TestDirectAcquireThenFailRetainsUncertainOwnership();
    TestDirect33BlockWindowKeeps416GroupWatermark();
    TestDirectExceptionIsFailStopAndAbortFailureRetainsOwnership();
    TestDirectRecycledBlocksAndMissingObservation();
    TestDirectDuplicateAcrossBatchesKeepsFirstPayload();
    TestDirectClassificationMatchesReference();
    TestDirectEveryTailAndMultipleTransfers();
    TestDirectFutureBlocksAndPressureBarrier();
    TestDirectFailuresAbortAndStaleReuse();
    TestDirectDownstreamBackpressureDoesNotPublish();
    TestPressureCopiesAcceptedPrefixBeforePublish();
    TestTimingRetainsPartialEvidenceAfterEmitterFailure();
    TestTimingMeasuresOnlyBlockedLeaseAndAsyncReset();
    TestTimingDiagnosticsPreserveOutputAndReset();
    TestFixedLatencyHistogramReportsBoundedQuantiles();
    {
        unpack::VdifAtfpUnpackEngine engine;
        std::string error;
        Expect(!engine.ConfigureThreadCpus(std::vector<int>{14, 15}, &error),
               "thread map requires coordinator, worker and writer");
        Expect(
            !engine.ConfigureThreadCpus(std::vector<int>{14, 15, 15}, &error),
            "thread map rejects duplicate cores");
        Expect(engine.ConfigureThreadCpus(std::vector<int>{14, 15, 16}, &error),
               "thread map accepts one worker between coordinator and writer");
    }
    TestArbitraryArrivalProducesAtfpBlock();
    TestWatermarkZeroFillAndSlotReuse();
    TestStationSkewAndRawBlockCompositionStatistics();
    TestOneLeadingStationCannotEvictLaggingStations();
    TestExplicitMissingWaitLeavesStationSkewReserve();
    TestStaticPrepareThenBeginTransfer();
    TestOptionalMissingPacketsPerSecondStatistics();
    TestPreTimelinePacketsAreExcludedFromFormalStatistics();
    TestPacketClassificationAndPartialEod();
    TestMalformedRawBlockDoesNotPublish();
    TestExpectedTransferOverflowIsRejected();
    if (failures != 0) return 1;
    std::cout << "vdif_atfp_engine_test passed\n";
    return 0;
}
