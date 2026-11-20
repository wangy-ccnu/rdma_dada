// Real SysV IPC gate; run only on the shared test server. Owns only IPC IDs
// created here, never shells out to ipcrm/dada_db or cleans by an unknown key.
#ifdef RDMA_DADA_TEST_LOCK_INTERPOSER
// Test-only dynamic interposition establishes the otherwise tiny signal/lock
// ordering race without adding a product flag or replacing the stock lock.
#include <dada_hdu.h>
#include <dlfcn.h>
#include <unistd.h>
#include <time.h>
#include <cerrno>
#include <cstdlib>
#include <cstdint>

extern "C" int dada_hdu_lock_write(dada_hdu_t* hdu) {
    typedef int (*Lock)(dada_hdu_t*);
    Lock stock_lock = reinterpret_cast<Lock>(dlsym(RTLD_NEXT, "dada_hdu_lock_write"));
    if (!stock_lock) _exit(125);
    const char* entered_text = std::getenv("RDMA_DADA_TEST_LOCK_ENTERED_FD");
    const char* proceed_text = std::getenv("RDMA_DADA_TEST_LOCK_PROCEED_FD");
    if (entered_text && proceed_text) {
        const int entered = std::atoi(entered_text), proceed = std::atoi(proceed_text);
        char token = 'L';
        ssize_t result;
        do { result = write(entered, &token, 1); } while (result < 0 && errno == EINTR);
        if (result != 1) _exit(124);
        do { result = read(proceed, &token, 1); } while (result < 0 && errno == EINTR);
        if (result != 1) _exit(123);
        // Parent has acquired the real writer semaphores after the source's
        // freshness observation. Let the source's100ms alarm definitely fire
        // and its handler return before entering the contended stock semop.
        struct timespec start = {};
        if (clock_gettime(CLOCK_MONOTONIC, &start) != 0) _exit(122);
        const std::uint64_t begin = std::uint64_t(start.tv_sec) * 1000000000ULL + start.tv_nsec;
        for (;;) {
            struct timespec now = {};
            if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) _exit(122);
            if (std::uint64_t(now.tv_sec) * 1000000000ULL + now.tv_nsec - begin >= 300000000ULL) break;
            struct timespec pause = {0, 1000000};
            (void)nanosleep(&pause, nullptr); // Recompute after every alarm.
        }
        token = 'X';
        do { result = write(entered, &token, 1); } while (result < 0 && errno == EINTR);
        if (result != 1) _exit(124);
    }
    return stock_lock(hdu);
}
#else
#include <ipcbuf.h>
#include "rdma_dada/testing/gpu_pressure_plan.h"
#include <sys/ipc.h>
#include <sys/sem.h>
#include <sys/shm.h>
#include <sys/wait.h>
#include <unistd.h>
#include <signal.h>
#include <fcntl.h>
#include <chrono>
#include <thread>
#include <cstring>
#include <fstream>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <vector>
#include <cerrno>
#include <cstdint>
#include <sys/stat.h>
#include <poll.h>

namespace {
void Require(bool ok, const char* why) { if (!ok) throw std::runtime_error(why); }
using Clock = std::chrono::steady_clock;
void Pause() { std::this_thread::sleep_for(std::chrono::milliseconds(1)); }
struct Ring {
    ipcbuf_t ring = IPCBUF_INIT;
    bool owned = false;
    void Create(key_t key, unsigned blocks, unsigned bytes) {
        // Stock PSRDADA derives sem/data keys in increments of 0x10000.
        // Refuse any occupied footprint before invoking its create routine.
        for (unsigned i = 0; i < 10U + blocks; ++i) {
            const key_t part = key + i * 0x10000;
            Require(shmget(part, 1, 0) < 0 && errno == ENOENT, "IPC shm key collision");
            Require(semget(part, 0, 0) < 0 && errno == ENOENT, "IPC sem key collision");
        }
        if (ipcbuf_create(&ring, key, blocks, bytes, 1) != 0) {
            // Stock create uses IPC_EXCL. Positive recorded semaphore IDs
            // therefore belong to this attempt, even on partial allocation.
            if (ring.semid_connect >= 0) semctl(ring.semid_connect, 0, IPC_RMID);
            if (ring.semid_data && ring.semid_data[0] >= 0)
                semctl(ring.semid_data[0], 0, IPC_RMID);
            for (unsigned i = 0; i < 10U + blocks; ++i) {
                const int id = shmget(key + i * 0x10000, 1, 0);
                struct shmid_ds info = {};
                if (id >= 0 && shmctl(id, IPC_STAT, &info) == 0 && info.shm_cpid == getpid())
                    shmctl(id, IPC_RMID, nullptr);
            }
            throw std::runtime_error("IPC create failed; partial owned IDs removed");
        }
        owned = true;
    }
    ~Ring() { if (owned && ipcbuf_destroy(&ring) != 0) std::cerr << "IPC destroy failed\n"; }
};
struct Child {
    pid_t pid = -1;
    ~Child() { if (pid > 0) { kill(pid, SIGKILL); waitpid(pid, nullptr, 0); } }
    int Wait(unsigned timeout_ms) {
        const auto end = Clock::now() + std::chrono::milliseconds(timeout_ms);
        int status = 0;
        while (Clock::now() < end) {
            if (waitpid(pid, &status, WNOHANG) == pid) {
                pid = -1;
                return WIFEXITED(status) ? WEXITSTATUS(status) : 128;
            }
            Pause();
        }
        throw std::runtime_error("writer did not exit within fixture deadline");
    }
};
std::string Read(const std::string& path) {
    std::ifstream in(path.c_str(), std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(in), {});
}
std::uint64_t Number(const std::string& json, const std::string& key) {
    const auto pos = json.find("\"" + key + "\"");
    Require(pos != std::string::npos, "missing writer metric");
    return std::stoull(json.substr(json.find(':', pos) + 1));
}
template <class Predicate> void Until(Predicate predicate, unsigned ms = 2500) {
    const auto end = Clock::now() + std::chrono::milliseconds(ms);
    while (!predicate()) { Require(Clock::now() < end, "fixture readiness timed out"); Pause(); }
}

struct Pipe {
    int ends[2] = {-1, -1};
    Pipe() { Require(pipe(ends) == 0, "fixture pipe failed"); }
    ~Pipe() { for (int fd : ends) if (fd >= 0) close(fd); }
};

void ExpiredDeadlineContendedLock(const std::string& executable,
                                  const std::string& directory,
                                  const std::string& interposer) {
    const key_t key = 0x28000000 + ((getpid() & 0x7fff) << 1);
    Ring data, header;
    data.Create(key, 2, 4096);
    header.Create(key + 1, 1, 4096);
    const std::string base = directory + "/expired-contended-lock";
    const std::string metrics = base + ".json", header_path = base + ".header";
    { std::ofstream file(header_path.c_str(), std::ios::binary);
      const std::string bytes(4096, '\0'); file.write(bytes.data(), bytes.size()); }
    std::ostringstream key_text; key_text << std::hex << key;
    std::vector<std::string> args = {executable, "--key", key_text.str(), "--header", header_path,
        "--block-bytes", "4096", "--block-count", "10", "--blocks-per-second", "10",
        "--metrics-json", metrics, "--mode", "drop-on-full", "--priming-blocks", "0",
        "--setup-timeout-ms", "100", "--drain-timeout-ms", "100"};
    std::vector<char*> argv;
    for (auto& arg : args) argv.push_back(&arg[0]);
    argv.push_back(nullptr);
    Pipe entered, proceed;
    Child child;
    child.pid = fork();
    Require(child.pid >= 0, "contention fork failed");
    if (!child.pid) {
        close(entered.ends[0]); close(proceed.ends[1]);
        const std::string entered_fd = std::to_string(entered.ends[1]);
        const std::string proceed_fd = std::to_string(proceed.ends[0]);
        setenv("RDMA_DADA_TEST_LOCK_ENTERED_FD", entered_fd.c_str(), 1);
        setenv("RDMA_DADA_TEST_LOCK_PROCEED_FD", proceed_fd.c_str(), 1);
        const char* previous = std::getenv("LD_PRELOAD");
        const std::string preload = interposer + (previous && *previous ? ":" + std::string(previous) : "");
        setenv("LD_PRELOAD", preload.c_str(), 1);
        const int log = open((base + ".log").c_str(), O_WRONLY | O_CREAT | O_EXCL, 0600);
        if (log >= 0) { dup2(log, STDOUT_FILENO); dup2(log, STDERR_FILENO); close(log); }
        execv(executable.c_str(), argv.data()); _exit(127);
    }
    char token = 0;
    auto receive = [&]() {
        Until([&] { struct pollfd item = {entered.ends[0], POLLIN, 0};
                    return poll(&item, 1, 0) > 0 && (item.revents & POLLIN); });
        Require(read(entered.ends[0], &token, 1) == 1, "interposer handshake missing");
    };
    receive();
    Require(token == 'L', "source did not reach post-freshness writer lock");
    Require(ipcbuf_lock_write(&header.ring) == 0 && ipcbuf_lock_write(&data.ring) == 0,
            "fixture cannot establish contended writer ownership");
    token = 'G';
    Require(write(proceed.ends[1], &token, 1) == 1, "cannot release lock interposer");
    receive();
    Require(token == 'X', "expired-deadline ordering not established");
    // No timeout alarm remains in the old implementation, so its stock lock
    // cannot return while this parent deliberately retains both semaphores.
    Require(child.Wait(800) == 1, "expired setup lock did not fail within bounded exit");
    const auto json = Read(metrics);
    Require(json.find("\"source_error\": \"setup_timeout\"") != std::string::npos &&
            json.find("\"eod_sent\": false") != std::string::npos &&
            json.find("\"source_failed\": true") != std::string::npos &&
            json.find("\"supervisor_cleanup_required\": true") != std::string::npos,
            "contended expired setup did not retain honest timeout evidence");
    Require(Number(json, "active_elapsed_ns") == 0 && Number(json, "total_published_blocks") == 0,
            "failed lock must not create an active epoch or payload");
    Require(ipcbuf_unlock_write(&data.ring) == 0 && ipcbuf_unlock_write(&header.ring) == 0,
            "fixture cannot release owned competing locks");
}

void HeldWithFullZero() {
    // ipcio block API needs >=2 buffers; exercise the actual stock ipcbuf
    // one-buffer state separately against the exact shared readiness policy.
    const key_t key = 0x26000000 + ((getpid() & 0x7fff) << 1);
    Ring writer;
    writer.Create(key, 1, 4096);
    auto& ring = writer.ring;
    using rdma_dada::testing::SingleReaderSlotReady;
    Require(SingleReaderSlotReady(ring.count[0], semctl(ring.semid_data[0], IPCBUF_CLEAR, GETVAL)) == 1,
            "fresh CLEAR0 gate rejected first slot");
    Require(ipcbuf_lock_write(&ring) == 0, "single buffer writer lock");
    char* block = ipcbuf_get_next_write(&ring);
    Require(block != nullptr, "single buffer fresh acquisition");
    std::memset(block, 0x37, 4096);
    Require(ipcbuf_mark_filled(&ring, 4096) == 0, "single buffer publication");
    ipcbuf_t reader = IPCBUF_INIT;
    Require(ipcbuf_connect(&reader, key) == 0 && ipcbuf_lock_read(&reader) == 0,
            "single buffer reader connect");
    std::uint64_t bytes = 0;
    char* held = ipcbuf_get_next_read(&reader, &bytes);
    Require(held && bytes == 4096 && semctl(ring.semid_data[0], IPCBUF_FULL, GETVAL) == 0,
            "fixture did not establish FULL0/reader-held state");
    Require(SingleReaderSlotReady(ring.count[0], semctl(ring.semid_data[0], IPCBUF_CLEAR, GETVAL)) == 0,
            "FULL0 reader-held slot incorrectly reusable");
    for (unsigned i = 0; i < 4096; ++i) Require(held[i] == 0x37, "held payload changed");
    Require(ipcbuf_mark_cleared(&reader) == 0, "single buffer reader release");
    Require(SingleReaderSlotReady(ring.count[0], semctl(ring.semid_data[0], IPCBUF_CLEAR, GETVAL)) == 1,
            "released single buffer gate did not resume");
    Require(ipcbuf_get_next_write(&ring) != nullptr, "released slot stock acquisition");
    Require(ipcbuf_unlock_read(&reader) == 0 && ipcbuf_disconnect(&reader) == 0,
            "single buffer reader cleanup");
    Require(ipcbuf_unlock_write(&ring) == 0, "single buffer writer cleanup");
}
void Run(const std::string& executable, const std::string& directory,
         unsigned index, const std::string& scenario) {
    const key_t key = 0x24000000 + ((getpid() & 0x7fff) << 1) + index * 0x1000;
    const bool primed = scenario == "priming" || scenario == "primed-full" || scenario == "setup-timeout";
    Ring data, header, output;
    data.Create(key, scenario == "priming" ? 8 : 2, 4096);
    header.Create(key + 1, 1, 4096);
    if (primed) output.Create(key + 2, 8, 4096);
    // Detect overwriting all bytes, not just the sequence word.
    std::memset(data.ring.buffer[0], 0x5a, 4096);
    const std::string base = directory + "/" + scenario;
    const std::string header_path = base + ".header", metrics = base + ".json";
    std::string input_header(4096, '\0');
    input_header.replace(0, 25, "HDR_VERSION 1.0\nTEST exact");
    { std::ofstream out(header_path.c_str(), std::ios::binary); out.write(input_header.data(), 4096); }
    std::ostringstream key_text, output_text;
    key_text << std::hex << key; output_text << std::hex << key + 2;
    std::vector<std::string> args = {executable, "--key", key_text.str(), "--header", header_path,
        "--block-bytes", "4096", "--block-count", "10", "--blocks-per-second", "10",
        "--metrics-json", metrics};
    if (scenario != "blocking") {
        const std::vector<std::string> extra = {"--mode", "drop-on-full", "--priming-blocks",
            primed ? "2" : "0", "--setup-timeout-ms", "2000",
            "--drain-timeout-ms", "300"};
        args.insert(args.end(), extra.begin(), extra.end());
        if (primed) { args.push_back("--output-key"); args.push_back(output_text.str()); }
    }
    std::vector<char*> argv;
    for (auto& arg : args) argv.push_back(&arg[0]);
    argv.push_back(nullptr);
    Child child;
    child.pid = fork();
    Require(child.pid >= 0, "fork failed");
    if (!child.pid) {
        int log = open((base + ".log").c_str(), O_WRONLY | O_CREAT | O_EXCL, 0600);
        if (log >= 0) { dup2(log, STDOUT_FILENO); dup2(log, STDERR_FILENO); close(log); }
        execv(executable.c_str(), argv.data()); _exit(127);
    }
    Until([&] { return data.ring.sync->w_buf_curr >= 1; });
    Require(std::memcmp(header.ring.buffer[0], input_header.data(), 4096) == 0,
            "header changed before publication");
    if (scenario == "full" || scenario == "removed") {
        if (scenario == "removed") {
            // Only our recorded semaphore ID; destroy tolerates this removed ID.
            Require(semctl(data.ring.semid_data[0], 0, IPC_RMID) == 0, "remove owned semaphore");
            data.ring.semid_data[0] = -1;
        }
        Require(child.Wait(3000) != 0, "unsent EOD must fail source execution");
        const auto json = Read(metrics);
        Require(json.find("\"eod_sent\": false") != std::string::npos, "false EOD evidence missing");
        if (scenario == "full") {
            Require(Number(json, "published_blocks") == 2, "full ring overwritten");
            Require(Number(json, "ring_full_dropped_blocks") + Number(json, "missed_deadline_blocks") == 8,
                    "finite full-ring accounting mismatch");
        }
        return;
    }
    if (primed) {
        Until([&] { return data.ring.sync->w_buf_curr == 2; });
        if (scenario == "setup-timeout") {
            Require(child.Wait(3000) != 0, "missing output commit must time out setup");
            const auto json = Read(metrics);
            Require(json.find("\"source_error\": \"setup_timeout\"") != std::string::npos &&
                    json.find("\"eod_sent\": false") != std::string::npos,
                    "setup failure must preserve exact error and unsent EOD");
            Require(Number(json, "active_elapsed_ns") == 0 && Number(json, "priming_blocks") == 2,
                    "failed priming setup must not invent an active window");
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        Require(data.ring.sync->w_buf_curr == 2, "active epoch started before output readiness");
        Require(ipcbuf_lock_write(&output.ring) == 0, "output writer lock");
        Require(ipcbuf_get_next_write(&output.ring) != nullptr, "output acquire");
        Require(ipcbuf_mark_filled(&output.ring, 4096) == 0, "output commit");
        Require(ipcbuf_unlock_write(&output.ring) == 0, "output unlock");
        if (scenario == "primed-full")
            std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    }
    Require(ipcbuf_lock_read(&data.ring) == 0, "reader lock");
    std::vector<std::uint64_t> sequences;
    bool first = true;
    for (;;) {
        Until([&] { return semctl(data.ring.semid_data[0], IPCBUF_FULL, GETVAL) > 0; });
        std::uint64_t bytes = 0;
        char* block = ipcbuf_get_next_read(&data.ring, &bytes);
        Require(block != nullptr, "reader acquire failed");
        if (bytes) {
            Require(bytes == 4096, "payload truncated");
            std::uint64_t sequence = 0;
            std::memcpy(&sequence, block, sizeof(sequence));
            for (unsigned i = 8; i < 4096; ++i) Require(block[i] == 0, "payload not initialized/integrity lost");
            sequences.push_back(sequence);
            if (first && !primed) {
                std::this_thread::sleep_for(std::chrono::milliseconds(350));
                std::uint64_t after = 0; std::memcpy(&after, block, 8);
                Require(after == sequence, "producer overwrote reader-held block");
                Require(data.ring.sync->w_buf_curr <= 2, "held slot was reused without CLEAR");
            }
            first = false;
        }
        Require(ipcbuf_mark_cleared(&data.ring) == 0, "reader release failed");
        if (ipcbuf_eod(&data.ring)) break;
    }
    Require(ipcbuf_unlock_read(&data.ring) == 0, "reader unlock");
    Require(child.Wait(2500) == 0, "orderly writer source failed");
    const auto json = Read(metrics);
    Require(json.find("\"eod_sent\": true") != std::string::npos, "successful EOD missing");
    if (scenario == "blocking") {
        Require(sequences.size() == 10, "default blocking must publish every block");
        for (unsigned i = 0; i < 10; ++i) Require(sequences[i] == i, "legacy sequence changed");
    } else {
        const auto priming = Number(json, "priming_blocks");
        Require(Number(json, "published_blocks") + Number(json, "ring_full_dropped_blocks") +
                Number(json, "missed_deadline_blocks") == 10, "source accounting not closed");
        Require(Number(json, "attempted_blocks") == Number(json, "published_blocks") +
                Number(json, "ring_full_dropped_blocks"), "attempt accounting not closed");
        Require(Number(json, "total_published_blocks") == sequences.size(), "GPU total does not include primers");
        Require(Number(json, "published_blocks") + priming == sequences.size(), "active count includes primers");
        Require(Number(json, "published_bytes") == (sequences.size() - priming) * 4096, "active byte count");
        if (scenario == "held") Require(sequences.size() < 10 && sequences.back() >= 9,
                                         "source must retain gaps and resume at next current slot");
        if (primed) Require(priming == 2 && Number(json, "priming_output_ready_blocks") >= 1,
                                            "priming readiness contract not met");
        if (scenario == "primed-full") {
            Require(Number(json, "published_blocks") == 0 && sequences.size() == 2 &&
                    Number(json, "actual_payload_gbps") == 0 &&
                    Number(json, "active_elapsed_ns") >= 1000000000ULL,
                    "zero-active publication must retain finite measured window, primers and EOD");
        }
        for (std::size_t i = priming + 1; i < sequences.size(); ++i)
            Require(sequences[i] > sequences[i - 1], "active source indices lost their gaps/order");
    }
}
} // namespace
int main(int argc, char** argv) {
    if (argc != 4) { std::cerr << "usage: gpu_pressure_writer_ipc_test ABS_WRITER EXISTING_OUTPUT_DIR ABS_LOCK_INTERPOSER\n"; return 2; }
    try {
        std::string pattern = std::string(argv[2]) + "/writer-ipc-XXXXXX";
        std::vector<char> buffer(pattern.begin(), pattern.end()); buffer.push_back('\0');
        char* directory = mkdtemp(buffer.data());
        Require(directory != nullptr, "cannot create unique retained fixture output directory");
        { std::ofstream manifest((std::string(directory) + "/fixture.json").c_str());
          manifest << "{\"task\":\"gpu-fixed-cadence-20261101\",\"purpose\":\"real IPC writer gate\","
                   << "\"creator_pid\":" << getpid() << ",\"retention\":\"retain test evidence; IPC removed by creator\"}\n"; }
        std::cout << "retained_output=" << directory << '\n';
        ExpiredDeadlineContendedLock(argv[1], directory, argv[3]);
        std::cout << "expired-contended-lock passed\n";
        HeldWithFullZero();
        unsigned index = 0;
        for (const auto& scenario : {"held", "full", "removed", "priming", "primed-full", "setup-timeout", "blocking"}) {
            Run(argv[1], directory, index++, scenario);
            std::cout << scenario << " passed\n";
        }
    } catch (const std::exception& e) { std::cerr << e.what() << '\n'; return 1; }
    return 0;
}
#endif
