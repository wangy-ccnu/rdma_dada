// CPU-only real-IPC fixture. Never destroys rings; the retained parent owns
// creator-bound fingerprint cleanup. Failure exits without generic close.
#include <dada_hdu.h>
#include <ipcbuf.h>
#include <ipcio.h>
#include <multilog.h>
#include <algorithm>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <iterator>
#include <thread>
#include <chrono>
#include <vector>
#include <unistd.h>

namespace {
volatile std::sig_atomic_t stopped = 0;
void Stop(int) { stopped = 1; }
void Require(bool value, const char* text) {
    if (!value) {
        std::cerr << text << '\n';
        std::cerr.flush();
        std::_Exit(1);
    }
}
std::vector<char> Read(const char* path) {
    std::ifstream input(path, std::ios::binary);
    Require(static_cast<bool>(input), "cannot open fixture input");
    return std::vector<char>(std::istreambuf_iterator<char>(input), {});
}
}  // namespace

int main(int argc, char** argv) {
    const bool snapshot = argc == 3 && std::string(argv[1]) == "snapshot";
    const bool write = argc == 6 && std::string(argv[1]) == "write";
    if (!snapshot && !write) return 2;
    char* end = NULL;
    const auto key = std::strtoul(argv[2], &end, 16);
    Require(end && !*end && key > 0 && key <= 0xffffffffU,
            "invalid fixture key");
    multilog_t* log = multilog_open("direct-ipc-fixture", 0);
    Require(log != NULL, "cannot open log");
    multilog_add(log, stderr);
    dada_hdu_t* hdu = dada_hdu_create(log);
    Require(hdu != NULL, "cannot create HDU");
    dada_hdu_set_key(hdu, static_cast<key_t>(key));
    Require(dada_hdu_connect(hdu) == 0, "cannot attach exact fixture ring");
    if (snapshot) {
        // Read-only source-verified ABI fields; no reader/writer lock acquired.
        std::cout << "{\"published\":" << hdu->data_block->buf.sync->w_buf_curr
                  << ",\"next\":" << hdu->data_block->buf.sync->w_buf_next
                  << "}\n";
    } else {
        const bool hold = std::string(argv[5]) == "hold";
        Require(hold || std::string(argv[5]) == "eod", "unknown fixture mode");
        const auto header = Read(argv[3]);
        const auto records = Read(argv[4]);
        Require(!records.empty(), "empty fixture payload");
        Require(dada_hdu_lock_write(hdu) == 0, "cannot lock source HDU");
        Require(header.size() == ipcbuf_get_bufsz(hdu->header_block),
                "header capacity mismatch");
        char* block = ipcbuf_get_next_write(hdu->header_block);
        Require(block != NULL, "cannot reserve raw header");
        std::memcpy(block, header.data(), header.size());
        Require(ipcbuf_enable_eod(hdu->header_block) == 0 &&
                    ipcbuf_mark_filled(hdu->header_block, header.size()) == 0,
                "cannot publish raw header");
        const auto capacity =
            ipcbuf_get_bufsz(reinterpret_cast<ipcbuf_t*>(hdu->data_block));
        std::signal(SIGINT, Stop);
        std::signal(SIGTERM, Stop);
        for (std::size_t offset = 0; offset < records.size();) {
            std::uint64_t id = 0;
            char* data = ipcio_open_block_write(hdu->data_block, &id);
            Require(data != NULL, "cannot acquire raw fixture block");
            const auto count =
                std::min<std::size_t>(capacity, records.size() - offset);
            std::memcpy(data, records.data() + offset, count);
            Require(ipcio_close_block_write(hdu->data_block, count) == 0,
                    "cannot commit raw fixture bytes");
            offset += count;
        }
        while (hold && !stopped)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        // Source has no unpublished reservation. Normal EOD is safe here;
        // worker-side failed compute reservations never use this helper path.
        Require(
            ipcio_stop(hdu->data_block) == 0 && dada_hdu_unlock_write(hdu) == 0,
            "cannot close finite source transfer");
    }
    Require(dada_hdu_disconnect(hdu) == 0, "cannot detach fixture HDU");
    dada_hdu_destroy(hdu);
    multilog_close(log);
    return 0;
}
