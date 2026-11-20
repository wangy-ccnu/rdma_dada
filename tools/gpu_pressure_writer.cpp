#include "rdma_dada/testing/gpu_pressure_plan.h"

#include <cerrno>
#include <cinttypes>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <limits>
#include <set>
#include <sstream>
#include <string>
#include <stdexcept>
#include <vector>

#include <sys/sem.h>
#include <sys/shm.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

extern "C" {
#include <dada_hdu.h>
#include <ipcbuf.h>
#include <ipcio.h>
#include <multilog.h>
}

namespace {

volatile std::sig_atomic_t stop_requested = 0;
volatile std::sig_atomic_t phase_timed_out = 0;

void HandleSignal(int) { stop_requested = 1; }
void HandleTimeout(int) { phase_timed_out = 1; }

struct Options {
    key_t key;
    std::string header_path;
    std::string metrics_path;
    std::uint64_t block_bytes;
    std::uint64_t block_count;
    std::uint64_t blocks_per_second;
    std::string mode;
    key_t output_key;
    std::uint64_t priming_blocks;
    std::uint64_t setup_timeout_ms;
    std::uint64_t drain_timeout_ms;
};

void Usage(const char* program) {
    std::fprintf(
        stderr,
        "usage: %s --key HEX --header PATH --block-bytes N "
        "--block-count N --blocks-per-second N --metrics-json PATH "
        "[--mode blocking|drop-on-full] [--output-key HEX] "
        "[--priming-blocks 0|2] [--setup-timeout-ms N] [--drain-timeout-ms N]\n",
        program);
}

bool ParseUint64(const char* text, std::uint64_t* value) {
    if (!text || !*text || !value || text[0] == '-') return false;
    errno = 0;
    char* end = NULL;
    const unsigned long long parsed = std::strtoull(text, &end, 10);
    if (errno != 0 || !end || *end != '\0') return false;
    *value = static_cast<std::uint64_t>(parsed);
    return true;
}

bool ParseKey(const char* text, key_t* key) {
    if (!text || !*text || !key || text[0] == '-') return false;
    errno = 0;
    char* end = NULL;
    const unsigned long parsed = std::strtoul(text, &end, 16);
    if (errno != 0 || !end || *end != '\0' ||
        parsed > std::numeric_limits<unsigned int>::max()) {
        return false;
    }
    *key = static_cast<key_t>(parsed);
    return true;
}

bool ParseOptions(int argc, char** argv, Options* options) {
    if (!options) return false;
    Options parsed = {};
    parsed.mode = "blocking";
    parsed.priming_blocks = 2U;
    parsed.setup_timeout_ms = 30000U;
    parsed.drain_timeout_ms = 10000U;
    bool drop_options = false;
    for (int index = 1; index < argc; ++index) {
        const std::string name(argv[index]);
        if (name == "--help" || name == "-h") return false;
        if (index + 1 >= argc) return false;
        const char* value = argv[++index];
        if (name == "--key") {
            if (!ParseKey(value, &parsed.key)) return false;
        } else if (name == "--header") {
            parsed.header_path = value;
        } else if (name == "--metrics-json") {
            parsed.metrics_path = value;
        } else if (name == "--block-bytes") {
            if (!ParseUint64(value, &parsed.block_bytes)) return false;
        } else if (name == "--block-count") {
            if (!ParseUint64(value, &parsed.block_count)) return false;
        } else if (name == "--blocks-per-second") {
            if (!ParseUint64(value, &parsed.blocks_per_second)) return false;
        } else if (name == "--mode") {
            parsed.mode = value;
        } else if (name == "--output-key") {
            drop_options = true;
            if (!ParseKey(value, &parsed.output_key)) return false;
        } else if (name == "--priming-blocks") {
            drop_options = true;
            if (!ParseUint64(value, &parsed.priming_blocks)) return false;
        } else if (name == "--setup-timeout-ms") {
            drop_options = true;
            if (!ParseUint64(value, &parsed.setup_timeout_ms)) return false;
        } else if (name == "--drain-timeout-ms") {
            drop_options = true;
            if (!ParseUint64(value, &parsed.drain_timeout_ms)) return false;
        } else {
            return false;
        }
    }
    if (parsed.key == 0 || parsed.header_path.empty() ||
        parsed.metrics_path.empty() || parsed.block_bytes == 0U ||
        parsed.block_count == 0U || parsed.blocks_per_second == 0U) {
        return false;
    }
    if (parsed.mode != "blocking" && parsed.mode != "drop-on-full") return false;
    if (parsed.mode == "blocking" && drop_options) return false;
    if (parsed.mode == "drop-on-full") {
        std::string error;
        if (!rdma_dada::testing::ValidateFixedCadence(parsed.block_count,
                parsed.blocks_per_second, &error) || parsed.block_bytes < sizeof(std::uint64_t) ||
            parsed.block_bytes > std::numeric_limits<std::size_t>::max() ||
            parsed.block_count > std::numeric_limits<std::uint64_t>::max() - 2U ||
            parsed.block_count + 2U > std::numeric_limits<std::uint64_t>::max() / parsed.block_bytes ||
            parsed.key == std::numeric_limits<key_t>::max() ||
            (parsed.priming_blocks != 0U && parsed.priming_blocks != 2U) ||
            (parsed.priming_blocks == 2U && (!parsed.output_key || parsed.output_key == parsed.key ||
                                           parsed.output_key == parsed.key + 1)) ||
            (parsed.priming_blocks == 0U && parsed.output_key) ||
            !parsed.setup_timeout_ms || parsed.setup_timeout_ms > 3600000U ||
            !parsed.drain_timeout_ms || parsed.drain_timeout_ms > 3600000U) return false;
    }
    *options = parsed;
    return true;
}

std::uint64_t MonotonicNs() {
    struct timespec value = {};
    if (clock_gettime(CLOCK_MONOTONIC, &value) != 0) return 0U;
    return static_cast<std::uint64_t>(value.tv_sec) * 1000000000ULL +
           static_cast<std::uint64_t>(value.tv_nsec);
}

bool SleepUntil(std::uint64_t absolute_ns) {
    struct timespec deadline = {};
    deadline.tv_sec = static_cast<time_t>(absolute_ns / 1000000000ULL);
    deadline.tv_nsec = static_cast<long>(absolute_ns % 1000000000ULL);
    while (!stop_requested) {
        const int result = clock_nanosleep(
            CLOCK_MONOTONIC, TIMER_ABSTIME, &deadline, NULL);
        if (result == 0) return true;
        if (result != EINTR) return false;
    }
    return false;
}

std::vector<char> ReadFile(const std::string& path) {
    std::ifstream input(path.c_str(), std::ios::binary);
    if (!input) return std::vector<char>();
    return std::vector<char>(
        (std::istreambuf_iterator<char>(input)),
        std::istreambuf_iterator<char>());
}

bool WriteMetrics(const Options& options, std::uint64_t blocks,
                  std::uint64_t bytes, std::uint64_t elapsed_ns,
                  std::uint64_t acquire_wait_total,
                  std::uint64_t acquire_wait_max,
                  std::uint64_t publish_late_total,
                  std::uint64_t publish_late_max,
                  std::uint64_t initialized_blocks,
                  std::uint64_t initialization_bytes) {
    const double actual_gbps = elapsed_ns == 0U ? 0.0 :
        static_cast<double>(bytes) * 8.0 / static_cast<double>(elapsed_ns);
    std::ofstream output(options.metrics_path.c_str(), std::ios::trunc);
    if (!output) return false;
    output << "{\n"
           << "  \"schema_version\": 1,\n"
           << "  \"writer_mode\": \"blocking\",\n"
           << "  \"blocks_per_second\": " << options.blocks_per_second << ",\n"
           << "  \"planned_blocks\": " << options.block_count << ",\n"
           << "  \"offered_blocks\": " << blocks << ",\n"
           << "  \"attempted_blocks\": " << blocks << ",\n"
           << "  \"ring_full_dropped_blocks\": 0,\n"
           << "  \"missed_deadline_blocks\": 0,\n"
           << "  \"late_commit_blocks\": 0,\n"
           << "  \"priming_blocks\": 0,\n"
           << "  \"priming_requested_blocks\": 0,\n"
           << "  \"total_published_blocks\": " << blocks << ",\n"
           << "  \"total_published_bytes\": " << bytes << ",\n"
           << "  \"published_blocks\": " << blocks << ",\n"
           << "  \"block_bytes\": " << options.block_bytes << ",\n"
           << "  \"published_bytes\": " << bytes << ",\n"
           << "  \"active_elapsed_ns\": " << elapsed_ns << ",\n"
           << "  \"actual_payload_gbps\": " << std::setprecision(17)
           << actual_gbps << ",\n"
           << "  \"ring_acquire_wait_ns_total\": "
           << acquire_wait_total << ",\n"
           << "  \"ring_acquire_wait_ns_max\": " << acquire_wait_max << ",\n"
           << "  \"publish_late_ns_total\": " << publish_late_total << ",\n"
           << "  \"publish_late_ns_max\": " << publish_late_max << ",\n"
           << "  \"initialized_ring_blocks\": " << initialized_blocks << ",\n"
           << "  \"initialization_bytes\": " << initialization_bytes << ",\n"
           << "  \"header_bytes\": 4096,\n"
           << "  \"eod_sent\": true\n"
           << "}\n";
    return static_cast<bool>(output);
}

struct DropMetrics {
    rdma_dada::testing::PressureAccounting counts = {};
    std::uint64_t elapsed = 0, priming = 0, output_ready = 0;
    std::uint64_t setup = 0, initialization = 0, priming_ns = 0, drain = 0;
    std::uint64_t initialized = 0, acquire_total = 0, acquire_max = 0;
    std::uint64_t late_total = 0, late_max = 0;
    bool eod = false, failed = false;
    const char* error = "none";
};

bool WriteDropMetrics(const Options& o, const DropMetrics& m) {
    const auto& c = m.counts;
    const auto bytes = c.published * o.block_bytes;
    const auto total = (c.published + m.priming) * o.block_bytes;
    const double scale = m.elapsed ? 8.0 * static_cast<double>(o.block_bytes) /
        static_cast<double>(m.elapsed) : 0.0;
    const std::string temporary = o.metrics_path + ".tmp." + std::to_string(getpid());
    std::ofstream out(temporary.c_str(), std::ios::trunc);
    if (!out) return false;
    out << std::setprecision(17) << "{\n"
        << "  \"schema_version\": 1,\n  \"writer_mode\": \"drop-on-full\",\n"
        << "  \"blocks_per_second\": " << o.blocks_per_second << ",\n"
        << "  \"block_bytes\": " << o.block_bytes << ",\n"
        << "  \"planned_blocks\": " << c.planned << ",\n"
        << "  \"offered_blocks\": " << c.offered << ",\n"
        << "  \"attempted_blocks\": " << c.attempted << ",\n"
        << "  \"published_blocks\": " << c.published << ",\n"
        << "  \"ring_full_dropped_blocks\": " << c.ring_full_dropped << ",\n"
        << "  \"missed_deadline_blocks\": " << c.missed_deadline << ",\n"
        << "  \"late_commit_blocks\": " << c.late_commit << ",\n"
        << "  \"published_bytes\": " << bytes << ",\n"
        << "  \"active_elapsed_ns\": " << m.elapsed << ",\n"
        << "  \"rate_window_ns\": " << m.elapsed << ",\n"
        << "  \"actual_payload_gbps\": " << c.published * scale << ",\n"
        << "  \"offered_payload_gbps\": " << c.offered * scale << ",\n"
        << "  \"attempted_payload_gbps\": " << c.attempted * scale << ",\n"
        << "  \"priming_requested_blocks\": " << o.priming_blocks << ",\n"
        << "  \"priming_blocks\": " << m.priming << ",\n"
        << "  \"priming_output_ready_threshold\": " << (o.priming_blocks ? 1 : 0) << ",\n"
        << "  \"priming_output_ready_blocks\": " << m.output_ready << ",\n"
        << "  \"total_published_blocks\": " << c.published + m.priming << ",\n"
        << "  \"total_published_bytes\": " << total << ",\n"
        << "  \"setup_elapsed_ns\": " << m.setup << ",\n"
        << "  \"initialization_elapsed_ns\": " << m.initialization << ",\n"
        << "  \"priming_elapsed_ns\": " << m.priming_ns << ",\n"
        << "  \"drain_elapsed_ns\": " << m.drain << ",\n"
        << "  \"initialized_ring_blocks\": " << m.initialized << ",\n"
        << "  \"initialization_bytes\": " << m.initialized * o.block_bytes << ",\n"
        << "  \"ring_acquire_wait_ns_total\": " << m.acquire_total << ",\n"
        << "  \"ring_acquire_wait_ns_max\": " << m.acquire_max << ",\n"
        << "  \"publish_late_ns_total\": " << m.late_total << ",\n"
        << "  \"publish_late_ns_max\": " << m.late_max << ",\n"
        << "  \"header_bytes\": 4096,\n"
        << "  \"accounting_valid\": " << (rdma_dada::testing::ValidPressureAccounting(c) ? "true" : "false") << ",\n"
        << "  \"eod_sent\": " << (m.eod ? "true" : "false") << ",\n"
        << "  \"source_failed\": " << (m.failed ? "true" : "false") << ",\n"
        << "  \"source_error\": \"" << m.error << "\",\n"
        << "  \"supervisor_cleanup_required\": " << (m.failed ? "true" : "false") << "\n}\n";
    out.flush();
    if (!out) return false;
    out.close();
    return static_cast<bool>(out) && std::rename(temporary.c_str(), o.metrics_path.c_str()) == 0;
}

void Require(bool condition, const char* text) {
    if (!condition) throw std::runtime_error(text);
}

// No SA_RESTART: stock ipc_semop returns on EINTR. Repeat after expiry so a
// stock lock entered AFTER the first signal still gets interrupted: a one-shot
// flag/pre-call check cannot close that check-to-semop race. The10ms repeat is
// disarmed during active publication. Normal slot/EOD safety still comes from
// the guards below; this timer defensively bounds contended setup/stop calls.
void PhaseTimer(std::uint64_t timeout_ms) {
    struct itimerval timer = {};
    timer.it_value.tv_sec = timeout_ms / 1000U;
    timer.it_value.tv_usec = (timeout_ms % 1000U) * 1000U;
    timer.it_interval.tv_usec = timeout_ms ? 10000 : 0;
    phase_timed_out = 0;
    Require(setitimer(ITIMER_REAL, &timer, NULL) == 0, "cannot set phase timer");
}

void CheckPhase() {
    Require(!phase_timed_out, "phase deadline exceeded");
    Require(!stop_requested, "source interrupted");
}

void PollPause() {
    CheckPhase();
    struct timespec pause = {0, 1000000};
    (void)nanosleep(&pause, NULL);
    CheckPhase();
}

int DataSemaphore(ipcbuf_t* ring, int number) {
    Require(ring && ring->sync && ring->semid_data && ring->sync->n_readers == 1,
            "drop source requires exactly one reader");
    const int value = semctl(ring->semid_data[0], number, GETVAL);
    Require(value >= 0, "data semaphore observation failed");
    return value;
}

void RequireFresh(ipcbuf_t* ring) {
    Require(ring && ring->sync && ring->count && ring->buffer &&
        ring->sync->n_readers == 1 && ring->sync->nbufs &&
        ring->sync->on_device_id == -1 &&
        ring->sync->w_buf_next == 0 && ring->sync->w_buf_curr == 0 &&
        ring->sync->w_xfer == 0 && ring->sync->w_state == 0 &&
        ring->sync->r_bufs[0] == 0 && ring->sync->r_xfers[0] == 0,
        "drop source requires a fresh host ring, one reader, no prior transfer");
    // w_state=0 is the stock initial DISCON state (no public state constant).
    // Locking must subsequently produce the stock WCHANGE state.
    Require(semctl(ring->semid_connect, IPCBUF_WRITE, GETVAL) == 1,
            "ring already has a writer or invalid writer semaphore");
    Require(DataSemaphore(ring, IPCBUF_FULL) == 0 &&
            DataSemaphore(ring, IPCBUF_CLEAR) == 0 &&
            DataSemaphore(ring, IPCBUF_SODACK) == IPCBUF_XFERS &&
            DataSemaphore(ring, IPCBUF_EODACK) == IPCBUF_XFERS,
            "fresh ring semaphore state invalid");
    for (std::uint64_t i = 0; i < ring->sync->nbufs; ++i)
        Require(ring->count[i] == 0 && ring->buffer[i], "fresh ring has outstanding slot");
    for (unsigned i = 0; i < IPCBUF_XFERS; ++i)
        Require(!ring->sync->eod[i] && !ring->sync->s_buf[i] && !ring->sync->s_byte[i] &&
                !ring->sync->e_buf[i] && !ring->sync->e_byte[i], "ring has prior transfer markers");
}

void RequireIdleWriter(ipcio_t* io) {
    ipcbuf_t* ring = reinterpret_cast<ipcbuf_t*>(io);
    Require(io && io->rdwrt == 'W' && !io->curbuf && io->bytes == 0 &&
        io->bufs_opened == 0 && io->bufs_opened_max >= 1 && io->buf_ptrs &&
        !io->sod_pending && ipcbuf_is_writing(ring) &&
        ring->sync->n_readers == 1 && ring->sync->nbufs &&
        ring->sync->w_xfer == 0 && ring->xfer == 0 &&
        ring->sync->w_buf_curr == ring->sync->w_buf_next &&
        semctl(ring->semid_connect, IPCBUF_WRITE, GETVAL) == 0,
        "unexpected writer/transfer/open-block state");
}

bool NextSlotReady(ipcio_t* io) {
    RequireIdleWriter(io);
    ipcbuf_t* ring = reinterpret_cast<ipcbuf_t*>(io);
    const unsigned pending = static_cast<unsigned char>(
        ring->count[ring->sync->w_buf_next % ring->sync->nbufs]);
    Require(pending <= 1, "next slot has multiple pending transfers");
    const int clear = DataSemaphore(ring, IPCBUF_CLEAR);
    Require(static_cast<std::uint64_t>(clear) <= ring->sync->nbufs,
            "unexpected CLEAR credits");
    // count0: stock get_next_write consumes no CLEAR (including fresh CLEAR0).
    // count1: only this sole writer can decrement CLEAR; the sole reader only
    // increments it. A positive observation cannot race with another consumer.
    // FULL is deliberately absent: a reader-held block has FULL0 but no CLEAR.
    return rdma_dada::testing::SingleReaderSlotReady(pending, clear) == 1;
}

void Publish(ipcio_t* io, std::uint64_t bytes, std::uint64_t index) {
    std::uint64_t block_id = 0;
    char* block = ipcio_open_block_write(io, &block_id);
    Require(block != NULL, "stock open failed after ready gate");
    std::memcpy(block, &index, sizeof(index));
    Require(ipcio_close_block_write(io, bytes) >= 0, "stock commit failed");
}

struct OutputObserver {
    const volatile ipcsync_t* sync = NULL;
    int sem = -1;
    std::uint64_t baseline = 0;
    void Open(key_t key) {
        const int id = shmget(key, sizeof(ipcsync_t), 0);
        Require(id >= 0, "output sync segment unavailable");
        struct shmid_ds info = {};
        Require(shmctl(id, IPC_STAT, &info) == 0 && info.shm_segsz >= sizeof(ipcsync_t),
                "output sync metadata unavailable");
        void* memory = shmat(id, NULL, SHM_RDONLY);
        Require(memory != reinterpret_cast<void*>(-1), "output read-only attach failed");
        sync = static_cast<const volatile ipcsync_t*>(memory);
        Require(sync->nbufs && sync->nbufs <= 65536 && sync->n_readers == 1 &&
            info.shm_segsz == sizeof(ipcsync_t) + sync->nbufs * (1 + sizeof(key_t)) &&
            sync->w_buf_curr == 0 && sync->w_buf_next == 0 && sync->w_xfer == 0,
            "output observer needs fresh stock single-reader ring");
        sem = semget(sync->semkey_data[0], IPCBUF_DATA_NSEM, 0);
        Require(sem >= 0, "output observer semaphore unavailable");
        baseline = sync->w_buf_curr;
    }
    std::uint64_t Committed() const {
        Require(semctl(sem, IPCBUF_FULL, GETVAL) >= 0, "output semaphore removed");
        const auto current = sync->w_buf_curr;
        Require(current >= baseline && sync->w_xfer == 0, "output transfer changed during priming");
        return current - baseline;
    }
    void Close() {
        if (sync) Require(shmdt(const_cast<const ipcsync_t*>(sync)) == 0, "observer detach failed");
        sync = NULL;
    }
};

int RunDropMode(const Options& o, const std::vector<char>& header) {
    DropMetrics m;
    m.counts.planned = o.block_count;
    multilog_t* log = NULL;
    dada_hdu_t* hdu = NULL;
    OutputObserver output;
    const std::uint64_t setup_start = MonotonicNs();
    std::uint64_t active_start = 0, drain_start = 0, priming_start = 0;
    const char* stage = "setup_failed";
    try {
        struct sigaction action = {};
        action.sa_handler = HandleTimeout;
        sigemptyset(&action.sa_mask);
        Require(sigaction(SIGALRM, &action, NULL) == 0, "cannot install phase timer handler");
        PhaseTimer(o.setup_timeout_ms);
        log = multilog_open("gpu_pressure_writer", 0);
        Require(log != NULL, "cannot create writer log");
        multilog_add(log, stderr);
        hdu = dada_hdu_create(log);
        Require(hdu != NULL, "cannot create HDU");
        dada_hdu_set_key(hdu, o.key);
        Require(dada_hdu_connect(hdu) >= 0, "cannot connect HDU");
        ipcio_t* io = hdu->data_block;
        ipcbuf_t* ring = reinterpret_cast<ipcbuf_t*>(io);
        Require(io && !io->rdwrt && !io->curbuf && !io->bufs_opened && !io->bytes,
                "unexpected initial IO state");
        RequireFresh(ring);
        RequireFresh(hdu->header_block);
        Require(ring->sync->bufsz == o.block_bytes &&
                hdu->header_block->sync->bufsz == header.size(), "ring geometry differs from source plan");
        if (o.priming_blocks) output.Open(o.output_key);
        Require(dada_hdu_lock_write(hdu) >= 0, "cannot lock fresh exclusive writer");
        Require(ipcbuf_is_wchange(ring) && ipcbuf_is_wchange(hdu->header_block),
                "lock did not establish fresh transfer state");
        CheckPhase();
        const auto init_start = MonotonicNs();
        Require(ring->sync->nbufs <= std::numeric_limits<std::uint64_t>::max() / o.block_bytes,
                "initialization byte count overflow");
        for (std::uint64_t i = 0; i < ring->sync->nbufs; ++i) {
            CheckPhase();
            Require(ring->count[i] == 0, "outstanding slot before initialization");
            std::memset(ring->buffer[i], 0, static_cast<std::size_t>(o.block_bytes));
            ++m.initialized;
        }
        m.initialization = MonotonicNs() - init_start;
        CheckPhase();
        // Pre-enable data and header SOD while all ACK credits are known fresh.
        Require(DataSemaphore(ring, IPCBUF_SODACK) > 0 && ipcbuf_enable_sod(ring, 0, 0) == 0,
                "cannot pre-enable data SOD");
        Require(DataSemaphore(hdu->header_block, IPCBUF_SODACK) > 0 &&
                DataSemaphore(hdu->header_block, IPCBUF_EODACK) > 0 &&
                ipcbuf_enable_sod(hdu->header_block, 0, 0) == 0, "cannot pre-enable header SOD");
        char* destination = ipcbuf_get_next_write(hdu->header_block);
        Require(destination != NULL, "cannot open fresh header");
        std::memcpy(destination, header.data(), header.size());
        Require(ipcbuf_enable_eod(hdu->header_block) == 0 &&
                ipcbuf_mark_filled(hdu->header_block, header.size()) == 0, "cannot publish unchanged header");
        priming_start = MonotonicNs();
        for (std::uint64_t i = 0; i < o.priming_blocks; ++i) {
            while (!NextSlotReady(io)) PollPause();
            CheckPhase();
            Publish(io, o.block_bytes, std::numeric_limits<std::uint64_t>::max() - i);
            ++m.priming;
        }
        if (o.priming_blocks) {
            do { CheckPhase(); m.output_ready = output.Committed();
                 if (!m.output_ready) PollPause(); } while (!m.output_ready);
        }
        m.priming_ns = MonotonicNs() - priming_start;
        CheckPhase();
        PhaseTimer(0);
        m.setup = MonotonicNs() - setup_start;
        stage = "source_ipc_error";
        active_start = MonotonicNs();
        const auto window = rdma_dada::testing::ScheduledOffsetNs(o.block_count, o.blocks_per_second);
        Require(active_start && window < std::numeric_limits<std::uint64_t>::max() - active_start,
                "absolute active window overflows");
        std::uint64_t cursor = 0;
        while (cursor < o.block_count) {
            Require(!stop_requested, "source interrupted");
            const auto slot = rdma_dada::testing::SelectFixedCadenceSlot(
                cursor, o.block_count, o.blocks_per_second, MonotonicNs() - active_start);
            m.counts.missed_deadline += slot.missed;
            m.counts.offered += slot.missed;
            cursor = slot.index;
            if (slot.done) break;
            const auto deadline = active_start + rdma_dada::testing::ScheduledOffsetNs(cursor, o.blocks_per_second);
            if (MonotonicNs() < deadline) {
                Require(SleepUntil(deadline), "absolute cadence sleep failed");
                continue; // Reselect: a late wake must not replay expired slots.
            }
            const auto acquire_start = MonotonicNs();
            const bool ready = NextSlotReady(io);
            const auto acquire_wait = MonotonicNs() - acquire_start;
            m.acquire_total += acquire_wait;
            if (acquire_wait > m.acquire_max) m.acquire_max = acquire_wait;
            // A slow probe is producer lateness, not a capacity drop. Recheck
            // before opening; never publish an already completely elapsed slot.
            const auto slot_end = active_start + rdma_dada::testing::ScheduledOffsetNs(cursor + 1U, o.blocks_per_second);
            if (MonotonicNs() >= slot_end) continue;
            ++m.counts.offered;
            ++m.counts.attempted;
            if (!ready) ++m.counts.ring_full_dropped;
            else {
                Publish(io, o.block_bytes, cursor);
                ++m.counts.published;
                const auto published = MonotonicNs();
                const auto late = published > deadline ? published - deadline : 0;
                m.late_total += late;
                if (late > m.late_max) m.late_max = late;
                if (published >= slot_end) ++m.counts.late_commit;
            }
            ++cursor;
        }
        if (MonotonicNs() < active_start + window)
            Require(SleepUntil(active_start + window), "active window interrupted");
        m.elapsed = MonotonicNs() - active_start;
        Require(rdma_dada::testing::ValidPressureAccounting(m.counts), "source accounting invalid");
        drain_start = MonotonicNs();
        stage = "eod_failed";
        PhaseTimer(o.drain_timeout_ms);
        // stop(mark_filled0) itself calls get_next_write and consumes EODACK.
        // Both must be ready; never enter stock stop on a full/held slot.
        while (!NextSlotReady(io) || DataSemaphore(ring, IPCBUF_EODACK) == 0) PollPause();
        CheckPhase();
        Require(ipcio_stop(io) == 0, "stock EOD publication failed");
        m.eod = true;
        CheckPhase();
        PhaseTimer(0);
        m.drain = MonotonicNs() - drain_start;
        stage = "cleanup_failed";
        output.Close();
        // stop succeeded and rdwrt is now 'w'; unlock cannot re-enter stop.
        Require(io->rdwrt == 'w' && !io->bufs_opened, "unexpected post-EOD IO state");
        Require(dada_hdu_unlock_write(hdu) == 0, "writer unlock failed");
        Require(dada_hdu_disconnect(hdu) == 0, "writer detach failed");
        dada_hdu_destroy(hdu);
        multilog_close(log);
        Require(WriteDropMetrics(o, m), "cannot persist final pressure metrics");
        return 0;
    } catch (const std::exception& error) {
        m.failed = true;
        m.error = stop_requested ? "source_interrupted" :
            (phase_timed_out ? (drain_start ? "drain_timeout" : "setup_timeout") : stage);
        const auto now = MonotonicNs();
        if (!m.setup) m.setup = now - setup_start;
        if (priming_start && !m.priming_ns) m.priming_ns = now - priming_start;
        if (active_start && !m.elapsed) m.elapsed = now - active_start;
        if (drain_start && !m.drain) m.drain = now - drain_start;
        // Avoid a secondary timer error replacing the first source failure.
        struct itimerval disabled = {};
        (void)setitimer(ITIMER_REAL, &disabled, NULL);
        std::fprintf(stderr, "drop source failed (%s): %s; supervisor owns IPC cleanup\n", m.error, error.what());
        if (!WriteDropMetrics(o, m)) std::fprintf(stderr, "cannot persist failed pressure metrics\n");
        // A failed stop must NOT fall through HDU unlock/disconnect: that close
        // can repeat the blocking stop. OS detach + SEM_UNDO only; supervisor
        // cleans the proven-owned ring after preserving these failure metrics.
        std::fflush(NULL);
        std::_Exit(1);
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 2 &&
        (std::strcmp(argv[1], "--help") == 0 ||
         std::strcmp(argv[1], "-h") == 0)) {
        Usage(argv[0]);
        return 0;
    }
    Options options = {};
    if (!ParseOptions(argc, argv, &options)) {
        Usage(argv[0]);
        return 2;
    }
    const std::vector<char> header = ReadFile(options.header_path);
    if (header.size() != 4096U) {
        std::fprintf(stderr, "input header must be exactly 4096 bytes\n");
        return 2;
    }

    std::signal(SIGINT, HandleSignal);
    std::signal(SIGTERM, HandleSignal);
    if (options.mode == "drop-on-full") return RunDropMode(options, header);
    multilog_t* log = multilog_open("gpu_pressure_writer", 0);
    if (!log) return 1;
    multilog_add(log, stderr);
    dada_hdu_t* hdu = dada_hdu_create(log);
    bool connected = false;
    bool locked = false;
    int exit_code = 1;
    if (!hdu) goto cleanup;
    dada_hdu_set_key(hdu, options.key);
    if (dada_hdu_connect(hdu) < 0) goto cleanup;
    connected = true;
    if (dada_hdu_lock_write(hdu) < 0) goto cleanup;
    locked = true;
    if (ipcbuf_get_bufsz(reinterpret_cast<ipcbuf_t*>(hdu->data_block)) !=
        options.block_bytes) {
        std::fprintf(stderr, "compute ring block size does not match plan\n");
        goto cleanup;
    }
    if (ipcbuf_get_bufsz(hdu->header_block) != header.size()) {
        std::fprintf(stderr, "compute ring header size does not match input\n");
        goto cleanup;
    }
    {
        char* destination = ipcbuf_get_next_write(hdu->header_block);
        if (!destination) goto cleanup;
        std::memcpy(destination, &header[0], header.size());
        if (ipcbuf_enable_eod(hdu->header_block) < 0 ||
            ipcbuf_mark_filled(hdu->header_block, header.size()) < 0) {
            goto cleanup;
        }
    }

    {
        const std::uint64_t start_ns = MonotonicNs();
        std::uint64_t acquire_total = 0U;
        std::uint64_t acquire_max = 0U;
        std::uint64_t late_total = 0U;
        std::uint64_t late_max = 0U;
        std::uint64_t blocks = 0U;
        std::set<void*> initialized;
        for (std::uint64_t index = 0U;
             index < options.block_count && !stop_requested; ++index) {
            const std::uint64_t deadline = start_ns +
                rdma_dada::testing::ScheduledOffsetNs(
                    index, options.blocks_per_second);
            if (!SleepUntil(deadline)) break;
            const std::uint64_t acquire_start = MonotonicNs();
            std::uint64_t block_id = 0U;
            char* block = ipcio_open_block_write(hdu->data_block, &block_id);
            const std::uint64_t acquire_wait = MonotonicNs() - acquire_start;
            acquire_total += acquire_wait;
            if (acquire_wait > acquire_max) acquire_max = acquire_wait;
            if (!block) break;
            if (initialized.insert(block).second) {
                std::memset(block, 0, static_cast<std::size_t>(options.block_bytes));
            }
            std::memcpy(block, &index, sizeof(index));
            if (ipcio_close_block_write(hdu->data_block,
                                        options.block_bytes) < 0) {
                break;
            }
            ++blocks;
            const std::uint64_t published = MonotonicNs();
            const std::uint64_t late = published > deadline ?
                published - deadline : 0U;
            late_total += late;
            if (late > late_max) late_max = late;
        }
        const std::uint64_t end_deadline = start_ns +
            rdma_dada::testing::ScheduledOffsetNs(
                options.block_count, options.blocks_per_second);
        if (!stop_requested) (void)SleepUntil(end_deadline);
        const std::uint64_t end_ns = MonotonicNs();
        if (ipcio_stop(hdu->data_block) < 0) goto cleanup;
        if (blocks != options.block_count || stop_requested) {
            std::fprintf(stderr,
                         "pressure writer stopped after %" PRIu64
                         " of %" PRIu64 " blocks\n",
                         blocks, options.block_count);
            goto cleanup;
        }
        std::uint64_t bytes = 0U;
        if (blocks > std::numeric_limits<std::uint64_t>::max() /
                         options.block_bytes) {
            goto cleanup;
        }
        bytes = blocks * options.block_bytes;
        if (!WriteMetrics(
                options, blocks, bytes, end_ns - start_ns,
                acquire_total, acquire_max, late_total, late_max,
                initialized.size(),
                initialized.size() * options.block_bytes)) {
            std::fprintf(stderr, "cannot write pressure metrics\n");
            goto cleanup;
        }
        exit_code = 0;
    }

cleanup:
    if (locked && dada_hdu_unlock_write(hdu) < 0) exit_code = 1;
    if (connected && dada_hdu_disconnect(hdu) < 0) exit_code = 1;
    if (hdu) dada_hdu_destroy(hdu);
    multilog_close(log);
    return exit_code;
}
