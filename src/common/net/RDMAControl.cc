#include "common/net/RDMAControl.h"

#include "common/monitor/Recorder.h"
#include "common/net/Waiter.h"
#include "common/net/MessageHeader.h"
#include "common/net/ib/IBSocket.h"
#include "common/net/ib/RDMABuf.h"
#include "common/serde/ClientContext.h"
#include "common/utils/Duration.h"

namespace hf3fs::net {
namespace {

monitor::ValueRecorder currentRDMATransmission{"common.rdma_control.current", std::nullopt, false};
monitor::LatencyRecorder transmissionPrepareLatency{"common.transmission.prepare_latency"};
monitor::LatencyRecorder transmissionWaitLatency{"common.transmission.wait_latency"};
monitor::LatencyRecorder transmissionNetworkLatency{"common.transmission.network_latency"};

}  // namespace

CoTask<void> RDMATransmissionLimiter::co_wait() {
  co_await semaphore_.co_wait();
  currentRDMATransmission.set(++current_);
}

void RDMATransmissionLimiter::signal(Duration latency) {
  currentRDMATransmission.set(--current_);
  semaphore_.signal();
  transmissionNetworkLatency.addSample(latency);
}

CoTryTask<RDMATransmissionRsp> RDMAControlImpl::apply(serde::CallContext &ctx, const RDMATransmissionReq &req) {
  auto startTime = RelativeTime::now();
  co_await limiter_->co_wait();
  transmissionWaitLatency.addSample(RelativeTime::now() - startTime);
  auto prepareLatency = Waiter::instance().setTransmissionLimiterPtr(req.uuid, limiter_, startTime);
  if (UNLIKELY(!prepareLatency)) {
    limiter_->signal(0_ms);
  } else {
    transmissionPrepareLatency.addSample(*prepareLatency);
  }
  co_return RDMATransmissionRsp{};
}

CoTryTask<RemoteReadRsp> RDMAControlImpl::remoteRead(serde::CallContext &ctx, const RemoteReadReq &req) {
  RemoteReadRsp rsp;
  if (UNLIKELY(req.length > kMessageMaxSize / 2)) {
    co_return makeError(StatusCode::kInvalidArg, fmt::format("remote read too large: {}", req.length));
  }
  bool ok = RDMABufRegistry::withRange(req.addr, req.length, [&] {
    rsp.data.assign(reinterpret_cast<const char *>(req.addr), req.length);
  });
  if (UNLIKELY(!ok)) {
    XLOGF(ERR, "remote read of unregistered range {:#x}+{}, peer {}", req.addr, req.length, ctx.peer());
    co_return makeError(StatusCode::kInvalidArg, "remote read of unregistered range");
  }
  co_return rsp;
}

CoTryTask<RemoteWriteRsp> RDMAControlImpl::remoteWrite(serde::CallContext &ctx, const RemoteWriteReq &req) {
  bool ok = RDMABufRegistry::withRange(req.addr, req.data.size(), [&] {
    std::memcpy(reinterpret_cast<void *>(req.addr), req.data.data(), req.data.size());
  });
  if (UNLIKELY(!ok)) {
    XLOGF(ERR, "remote write of unregistered range {:#x}+{}, peer {}", req.addr, req.data.size(), ctx.peer());
    co_return makeError(StatusCode::kInvalidArg, "remote write of unregistered range");
  }
  co_return RemoteWriteRsp{};
}

}  // namespace hf3fs::net
