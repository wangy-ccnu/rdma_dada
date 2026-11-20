#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <sstream>
#include <string>

namespace rdma_dada {
namespace io {
namespace rdma {

constexpr std::size_t kReceiveTimingSeconds = 512;

// No clock access here: the receiver requests timestamps only when enabled.
inline bool SelectReceiveTimingDiagnostics(const char* selector, bool* enabled) {
    if (!selector || !enabled || *enabled || std::strcmp(selector, "timing"))
        return false;
    *enabled = true;
    return true;
}

struct ReceiveCallTiming {
    std::uint64_t samples = 0, total_ns = 0, max_ns = 0;
    std::uint64_t max_begin_ns = 0, max_end_ns = 0;
    void Record(std::uint64_t begin, std::uint64_t end) {
        const std::uint64_t duration = end - begin;
        ++samples;
        total_ns += duration;
        if (samples == 1 || duration > max_ns) {
            max_ns = duration;
            max_begin_ns = begin;
            max_end_ns = end;
        }
    }
};

struct ReceiveLoopTiming : ReceiveCallTiming {
    std::uint64_t raw_acquire_ns_total = 0, raw_acquire_ns_at_max = 0;
    void Record(std::uint64_t begin, std::uint64_t end, std::uint64_t raw) {
        const bool maximum = samples == 0 || end - begin > max_ns;
        ReceiveCallTiming::Record(begin, end);
        raw_acquire_ns_total += raw;
        if (maximum) raw_acquire_ns_at_max = raw;
    }
};

struct ReceiveTimingSecond {
    ReceiveCallTiming raw_acquire, raw_acquire_failed;
    ReceiveLoopTiming sampled_loop;
};

class ReceiveTiming {
public:
    explicit ReceiveTiming(bool enabled)
        : enabled_(enabled), available_(false), origin_set_(false),
          probe_set_(false), origin_(0), last_event_(0), probe_begin_(0),
          raw_at_probe_(0), polls_since_probe_(0) {}

    bool RecordRawAcquire(std::uint64_t begin, std::uint64_t end, bool ok) {
        if (!enabled_) return false;
        if (end < begin || (origin_set_ && begin < last_event_)) {
            ++invalid_timestamps;
            return false;
        }
        if (!AcceptTime(begin)) return false;
        last_event_ = end;
        ReceiveTimingSecond& second = Bucket(end);
        (ok ? raw_acquire : raw_acquire_failed).Record(begin, end);
        (ok ? second.raw_acquire : second.raw_acquire_failed).Record(begin, end);
        return true;
    }

    bool BeginProbe(std::uint64_t now) {
        if (!enabled_ || available_ || !AcceptTime(now)) return false;
        available_ = probe_set_ = true;
        probe_begin_ = now;
        first_probe_begin_ = now;
        raw_at_probe_ = RawTotal();
        polls_since_probe_ = 0;
        return true;
    }

    // Count all CQ polls, including empty/error returns. No timestamp is read.
    bool PollProbeDue() {
        if (!enabled_ || !probe_set_) return false;
        return ++polls_since_probe_ % 1024U == 0;
    }

    bool Probe(std::uint64_t now) {
        if (!enabled_ || !probe_set_ || !AcceptTime(now)) return false;
        const std::uint64_t raw = RawTotal() - raw_at_probe_;
        sampled_loop.Record(probe_begin_, now, raw);
        Bucket(now).sampled_loop.Record(probe_begin_, now, raw);
        probe_begin_ = now;
        raw_at_probe_ = RawTotal();
        polls_since_probe_ = 0;
        return true;
    }

    bool FinishProbe(std::uint64_t now) {
        if (!enabled_ || !probe_set_) return false;
        const std::uint64_t remaining = polls_since_probe_;
        if (!Probe(now)) return false;
        final_partial_polls_ = remaining;
        final_probe_end_ = now;
        probe_finished_ = true;
        probe_set_ = false;
        return true;
    }

    std::string Json() const {
        std::ostringstream out;
        out << "{\"enabled\":" << (enabled_ ? "true" : "false")
            << ",\"available\":" << (available_ ? "true" : "false");
        if (enabled_ && available_) {
            out << ",\"clock\":\"CLOCK_MONOTONIC_RAW\",\"probe_poll_stride\":1024"
                << ",\"interval_semantics\":\"sampled_loop_not_exact_poll_gap\""
                << ",\"raw_semantics\":\"callback_duration_not_blocked_wait\""
                << ",\"second_assignment\":\"sample_end\""
                << ",\"origin_monotonic_raw_ns\":" << origin_
                << ",\"probe_begin_monotonic_raw_ns\":" << first_probe_begin_
                // Zero is an unavailable end, not an observed completion.
                << ",\"probe_end_monotonic_raw_ns\":" << final_probe_end_
                << ",\"probe_finished\":" << (probe_finished_ ? "true" : "false")
                << ",\"unprobed_polls\":" << polls_since_probe_
                << ",\"unprobed_raw_acquire_ns\":" << RawTotal() - raw_at_probe_
                << ",\"final_partial_polls\":" << final_partial_polls_
                << ",\"invalid_timestamps\":" << invalid_timestamps;
            WriteCalls(out, "raw_acquire", raw_acquire);
            WriteCalls(out, "raw_acquire_failed", raw_acquire_failed);
            WriteLoop(out, sampled_loop);
            out << ",\"seconds\":[";
            bool comma = false;
            for (std::size_t index = 0; index < seconds_size; ++index) {
                const auto& second = seconds[index];
                if (!second.raw_acquire.samples && !second.raw_acquire_failed.samples &&
                    !second.sampled_loop.samples) continue;
                if (comma) out << ',';
                comma = true;
                out << "{\"second_index\":" << index;
                WriteSecond(out, second);
                out << '}';
            }
            out << "],\"overflow_from_second\":" << kReceiveTimingSeconds
                << ",\"overflow\":{"
                << "\"endpoint_assignment\":true";
            WriteSecond(out, overflow);
            out << '}';
        }
        out << '}';
        return out.str();
    }

    ReceiveCallTiming raw_acquire, raw_acquire_failed;
    ReceiveLoopTiming sampled_loop;
    std::array<ReceiveTimingSecond, kReceiveTimingSeconds> seconds;
    ReceiveTimingSecond overflow;
    std::size_t seconds_size = 0;
    std::uint64_t invalid_timestamps = 0;

private:
    bool AcceptTime(std::uint64_t now) {
        if (origin_set_ && now < last_event_) {
            ++invalid_timestamps;
            return false;
        }
        if (!origin_set_) {
            origin_ = now;
            origin_set_ = true;
        }
        last_event_ = now;
        return true;
    }
    std::uint64_t RawTotal() const {
        return raw_acquire.total_ns + raw_acquire_failed.total_ns;
    }
    ReceiveTimingSecond& Bucket(std::uint64_t end) {
        const std::uint64_t index = (end - origin_) / UINT64_C(1000000000);
        if (index >= seconds.size()) return overflow;
        if (seconds_size <= index) seconds_size = static_cast<std::size_t>(index + 1);
        return seconds[static_cast<std::size_t>(index)];
    }
    static void WriteCalls(std::ostream& out, const char* name,
                           const ReceiveCallTiming& timing) {
        out << ",\"" << name << "\":{\"samples\":" << timing.samples
            << ",\"total_ns\":" << timing.total_ns << ",\"max_ns\":" << timing.max_ns
            << ",\"max_begin_ns\":" << timing.max_begin_ns
            << ",\"max_end_ns\":" << timing.max_end_ns << '}';
    }
    static void WriteLoop(std::ostream& out, const ReceiveLoopTiming& timing) {
        out << ",\"sampled_loop\":{\"samples\":" << timing.samples
            << ",\"total_ns\":" << timing.total_ns << ",\"max_ns\":" << timing.max_ns
            << ",\"max_begin_ns\":" << timing.max_begin_ns
            << ",\"max_end_ns\":" << timing.max_end_ns
            << ",\"raw_acquire_ns_total\":" << timing.raw_acquire_ns_total
            << ",\"raw_acquire_ns_at_max\":" << timing.raw_acquire_ns_at_max << '}';
    }
    static void WriteSecond(std::ostream& out, const ReceiveTimingSecond& second) {
        WriteCalls(out, "raw_acquire", second.raw_acquire);
        WriteCalls(out, "raw_acquire_failed", second.raw_acquire_failed);
        WriteLoop(out, second.sampled_loop);
    }
    bool enabled_, available_, origin_set_, probe_set_;
    std::uint64_t origin_, last_event_, probe_begin_, raw_at_probe_, polls_since_probe_;
    std::uint64_t final_partial_polls_ = 0;
    std::uint64_t first_probe_begin_ = 0, final_probe_end_ = 0;
    bool probe_finished_ = false;
};

}  // namespace rdma
}  // namespace io
}  // namespace rdma_dada
