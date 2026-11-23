#include "rdma_dada/simulation/raw_packet_vdif_sender.h"
#include "rdma_dada/simulation/paced_vdif_transport.h"

#include <infiniband/verbs.h>

#include <array>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <sstream>
#include <thread>
#include <vector>

namespace rdma_dada {
namespace simulation {
namespace {

bool Fail(const std::string& message, std::string* error) {
    if (error) *error=message;
    return false;
}

std::string VerbError(const char* operation, int code=errno) {
    return std::string(operation)+": "+std::strerror(code);
}

class RawPacketTransport final : public PacedVdifTransport {
    static constexpr std::size_t kSlots=8;
    struct Slot {
        VdifSenderBatch batch;
        std::vector<std::uint8_t> headers;
        std::vector<ibv_sge> sges;
        std::vector<ibv_send_wr> requests;
        ibv_mr* records_mr=nullptr;
        ibv_mr* headers_mr=nullptr;
        bool in_flight=false;
        std::uint64_t tail_id=0;
        std::uint32_t count=0;
    };
public:
    explicit RawPacketTransport(const RawPacketVdifOptions& options)
        : options_(options) {}

    ~RawPacketTransport() override {
        // QP destruction stops all DMA, including a partly posted failed list.
        // Never deregister a buffer merely because a Send/Drain call failed.
        if (qp_) {
            const int rc=ibv_destroy_qp(qp_);
            if (rc!=0) {
                // This is a standalone sender. Continuing C++ destruction
                // could free DMA-visible vectors while the QP still exists.
                // Process teardown lets the kernel revoke the uverbs context
                // without exposing freed userspace storage to a live QP.
                std::fprintf(stderr,"RAW_PACKET_CLEANUP_ERROR: ibv_destroy_qp: %s; terminating without freeing DMA buffers\n",
                             std::strerror(rc>0?rc:errno));
                std::fflush(stderr);
                std::_Exit(EXIT_FAILURE);
            }
        }
        for (auto& slot:slots_) {
            if (slot.headers_mr) ibv_dereg_mr(slot.headers_mr);
            if (slot.records_mr) ibv_dereg_mr(slot.records_mr);
        }
        if (cq_) ibv_destroy_cq(cq_);
        if (pd_) ibv_dealloc_pd(pd_);
        if (context_) ibv_close_device(context_);
    }

    const char* Backend() const override { return "RAW_PACKET"; }

    bool Initialize(const VdifSenderSimConfig& config, std::string* error) override {
        if (context_ || ready_)
            return Fail("RAW_PACKET transport can only be initialized once",error);
        if (options_.device.empty() || options_.port==0 || options_.port>255)
            return Fail("RAW_PACKET requires a device and physical port in 1..255",error);
        // Validate the full endpoint before acquiring any verbs resources.
        std::uint8_t prefix[kRawPacketVdifHeaderBytes];
        if (!slots_[0].batch.Initialize(config,error)) return false;
        const std::size_t bytes=slots_[0].batch.packet(0).bytes;
        if (!BuildRawPacketVdifHeader(options_,config,bytes,0,prefix,sizeof(prefix),error))
            return false;
        int device_count=0;
        ibv_device** devices=ibv_get_device_list(&device_count);
        if (!devices) return Fail(VerbError("ibv_get_device_list"),error);
        for (int i=0; i<device_count; ++i)
            if (options_.device==ibv_get_device_name(devices[i])) {
                context_=ibv_open_device(devices[i]); break;
            }
        ibv_free_device_list(devices);
        if (!context_)
            return Fail("cannot open RAW_PACKET device "+options_.device+": "+std::strerror(errno),error);
        ibv_device_attr_ex device = {};
        if (ibv_query_device_ex(context_,nullptr,&device)!=0)
            return Fail(VerbError("ibv_query_device_ex"),error);
        if (!(device.raw_packet_caps&IBV_RAW_PACKET_CAP_IP_CSUM))
            return Fail("RAW_PACKET NIC lacks IPv4/UDP checksum offload",error);
        ibv_port_attr port = {};
        const int port_rc=ibv_query_port(context_,static_cast<std::uint8_t>(options_.port),&port);
        if (port_rc!=0) return Fail(VerbError("ibv_query_port",port_rc),error);
        if (port.state!=IBV_PORT_ACTIVE || port.link_layer!=IBV_LINK_LAYER_ETHERNET)
            return Fail("RAW_PACKET requires an active Ethernet port",error);
        const std::uint32_t capacity=slots_[0].batch.capacity();
        const std::uint32_t queue_depth=capacity*static_cast<std::uint32_t>(kSlots);
        if (device.orig_attr.max_qp_wr<static_cast<int>(queue_depth) ||
            device.orig_attr.max_sge<2 || device.orig_attr.max_cqe<static_cast<int>(queue_depth))
            return Fail("RAW_PACKET NIC cannot hold the bounded TX queue",error);
        pd_=ibv_alloc_pd(context_);
        if (!pd_) return Fail(VerbError("ibv_alloc_pd"),error);
        cq_=ibv_create_cq(context_,static_cast<int>(queue_depth),nullptr,nullptr,0);
        if (!cq_) return Fail(VerbError("ibv_create_cq"),error);
        ibv_qp_init_attr init = {};
        init.send_cq=cq_; init.recv_cq=cq_; init.qp_type=IBV_QPT_RAW_PACKET;
        init.cap.max_send_wr=queue_depth; init.cap.max_send_sge=2;
        init.sq_sig_all=0;
        qp_=ibv_create_qp(pd_,&init);
        if (!qp_) return Fail(VerbError("ibv_create_qp RAW_PACKET (CAP_NET_RAW required)"),error);
        if (init.cap.max_send_wr<queue_depth || init.cap.max_send_sge<2)
            return Fail("RAW_PACKET provider returned insufficient TX queue capacity",error);
        ibv_qp_attr attr = {};
        attr.qp_state=IBV_QPS_INIT; attr.port_num=static_cast<std::uint8_t>(options_.port);
        int rc=ibv_modify_qp(qp_,&attr,IBV_QP_STATE|IBV_QP_PORT);
        if (rc) return Fail(VerbError("ibv_modify_qp INIT",rc),error);
        attr={}; attr.qp_state=IBV_QPS_RTR;
        rc=ibv_modify_qp(qp_,&attr,IBV_QP_STATE);
        if (rc) return Fail(VerbError("ibv_modify_qp RTR",rc),error);
        attr={}; attr.qp_state=IBV_QPS_RTS;
        rc=ibv_modify_qp(qp_,&attr,IBV_QP_STATE);
        if (rc) return Fail(VerbError("ibv_modify_qp RTS",rc),error);
        for (std::size_t i=0; i<kSlots; ++i) {
            Slot& slot=slots_[i];
            if (i!=0 && !slot.batch.Initialize(config,error)) return false;
            slot.headers.resize(capacity*kRawPacketVdifHeaderBytes);
            slot.sges.resize(capacity*2U); slot.requests.resize(capacity);
            for (std::uint32_t n=0; n<capacity; ++n)
                std::memcpy(&slot.headers[n*kRawPacketVdifHeaderBytes],prefix,sizeof(prefix));
            // NIC only reads TX buffers, so local-write access is unnecessary.
            slot.records_mr=ibv_reg_mr(pd_,const_cast<std::uint8_t*>(slot.batch.storage_data()),
                                       slot.batch.storage_size(),0);
            if (!slot.records_mr) return Fail(VerbError("ibv_reg_mr records"),error);
            slot.headers_mr=ibv_reg_mr(pd_,slot.headers.data(),slot.headers.size(),0);
            if (!slot.headers_mr) return Fail(VerbError("ibv_reg_mr headers"),error);
        }
        ready_=true;
        return true;
    }

    VdifSenderBatch* Acquire(std::string* error) override {
        if (!ready_ || failed_ || acquired_)
            return Fail("RAW_PACKET Acquire in invalid transport state",error),nullptr;
        Slot& slot=slots_[next_slot_];
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while (slot.in_flight) {
            if (!Poll(error)) return nullptr;
            if (std::chrono::steady_clock::now()>=deadline) {
                failed_=true;
                return Fail("RAW_PACKET TX completion wait exceeded 5 seconds",error),nullptr;
            }
            if (slot.in_flight) std::this_thread::yield();
        }
        acquired_=true;
        return &slot.batch;
    }

    std::uint32_t Send(VdifSenderBatch& batch, VdifSenderStats* stats,
                       std::string* error) override {
        if (!ready_ || failed_ || !acquired_ || !stats ||
            &batch!=&slots_[next_slot_].batch || batch.size()==0 ||
            (stats_ && stats_!=stats) || pending_count_>=kSlots) {
            Fail("RAW_PACKET Send in invalid transport state",error); return 0;
        }
        if (last_id_==std::numeric_limits<std::uint64_t>::max()) {
            failed_=true;
            Fail("RAW_PACKET completion identity exhausted",error); return 0;
        }
        stats_=stats;
        Slot& slot=slots_[next_slot_];
        const auto count=batch.size();
        slot.tail_id=++last_id_;
        for (std::uint32_t n=0; n<count; ++n) {
            ibv_sge* sg=&slot.sges[n*2];
            sg[0]={reinterpret_cast<std::uintptr_t>(&slot.headers[n*kRawPacketVdifHeaderBytes]),
                   static_cast<std::uint32_t>(kRawPacketVdifHeaderBytes),slot.headers_mr->lkey};
            sg[1]={reinterpret_cast<std::uintptr_t>(batch.packet(n).data),
                   static_cast<std::uint32_t>(batch.packet(n).bytes),slot.records_mr->lkey};
            auto& wr=slot.requests[n]; wr={};
            wr.wr_id=slot.tail_id; wr.next=n+1<count?&slot.requests[n+1]:nullptr;
            wr.sg_list=sg; wr.num_sge=2; wr.opcode=IBV_WR_SEND;
            wr.send_flags=IBV_SEND_IP_CSUM|(n+1==count?IBV_SEND_SIGNALED:0);
        }
        ibv_send_wr* bad=nullptr;
        const int rc=ibv_post_send(qp_,slot.requests.data(),&bad);
        if (rc!=0) {
            // Report only the proven accepted prefix. A failed linked list may
            // have unsignaled in-flight requests: never reuse this slot.
            std::uint32_t posted=0;
            if (bad)
                for (; posted<count && &slot.requests[posted]!=bad; ++posted) {}
            if (!bad || posted==count) posted=0;
            stats->tx_posted_packets+=posted;
            failed_=true; acquired_=false;
            Fail(VerbError("ibv_post_send RAW_PACKET",rc),error);
            return 0;
        }
        stats->tx_posted_packets+=count;
        slot.count=count; slot.in_flight=true;
        pending_[(pending_head_+pending_count_)%kSlots]=next_slot_;
        ++pending_count_;
        acquired_=false; next_slot_=(next_slot_+1)%kSlots;
        return count;
    }

    bool Drain(VdifSenderStats* stats, std::string* error) override {
        if (!ready_ || failed_ || !stats || acquired_ || (stats_ && stats_!=stats))
            return Fail("RAW_PACKET Drain in invalid transport state",error);
        stats_=stats;
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while (pending_count_!=0) {
            if (!Poll(error)) return false;
            if (std::chrono::steady_clock::now()>=deadline) {
                failed_=true;
                return Fail("RAW_PACKET final TX drain exceeded 5 seconds",error);
            }
            if (pending_count_!=0) std::this_thread::yield();
        }
        if (stats->tx_completed_packets!=stats->tx_posted_packets)
            return Fail("RAW_PACKET posted/completed TX counts do not close",error);
        return true;
    }

private:
    bool Poll(std::string* error) {
        ibv_wc completions[16];
        const int count=ibv_poll_cq(cq_,16,completions);
        if (count<0) {
            failed_=true;
            if (stats_) ++stats_->tx_cq_errors;
            return Fail("RAW_PACKET ibv_poll_cq failed",error);
        }
        for (int n=0; n<count; ++n) {
            const auto& wc=completions[n];
            // On a failed WC only wr_id, status, qp_num and vendor_err are
            // defined. In particular, never inspect opcode on that path.
            if (wc.status!=IBV_WC_SUCCESS) {
                failed_=true;
                if (stats_) ++stats_->tx_cq_errors;
                std::ostringstream reason;
                reason<<"RAW_PACKET failed TX completion: status="<<wc.status
                      <<" wr_id="<<wc.wr_id<<" vendor_err="<<wc.vendor_err;
                return Fail(reason.str(),error);
            }
            if (wc.opcode!=IBV_WC_SEND || pending_count_==0 ||
                wc.wr_id!=slots_[pending_[pending_head_]].tail_id) {
                failed_=true;
                if (stats_) ++stats_->tx_cq_errors;
                std::ostringstream reason;
                reason<<"RAW_PACKET invalid TX completion: status="<<wc.status
                      <<" opcode="<<wc.opcode<<" wr_id="<<wc.wr_id
                      <<" vendor_err="<<wc.vendor_err;
                return Fail(reason.str(),error);
            }
            Slot& slot=slots_[pending_[pending_head_]];
            stats_->tx_completed_packets+=slot.count;
            slot.in_flight=false;
            pending_head_=(pending_head_+1)%kSlots;
            --pending_count_;
        }
        return true;
    }

    RawPacketVdifOptions options_;
    std::array<Slot,kSlots> slots_;
    std::array<std::size_t,kSlots> pending_{};
    std::size_t pending_head_=0, pending_count_=0;
    std::size_t next_slot_=0;
    std::uint64_t last_id_=0;
    bool ready_=false, failed_=false, acquired_=false;
    VdifSenderStats* stats_=nullptr;
    ibv_context* context_=nullptr;
    ibv_pd* pd_=nullptr;
    ibv_cq* cq_=nullptr;
    ibv_qp* qp_=nullptr;
};

}  // namespace

std::unique_ptr<PacedVdifTransport> CreateRawPacketVdifTransport(
    const RawPacketVdifOptions& options) {
    return std::unique_ptr<PacedVdifTransport>(new RawPacketTransport(options));
}

}  // namespace simulation
}  // namespace rdma_dada
