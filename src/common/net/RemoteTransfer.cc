#include "common/net/RemoteTransfer.h"

#include <folly/experimental/coro/Collect.h>

#include "common/monitor/Recorder.h"
#include "common/net/RDMAControl.h"
#include "common/serde/ClientContext.h"

namespace hf3fs::net {
namespace {

monitor::OperationRecorder tcpRemoteRead{"common.tcp_remote_read"};
monitor::OperationRecorder tcpRemoteWrite{"common.tcp_remote_write"};
monitor::CountRecorder tcpRemoteBytes{"common.tcp_remote_bytes"};

// The data of one request is at most one chunk or one read buffer; a slow link must not turn into an error at once.
constexpr auto kTcpTransferTimeout = 30_s;

}  // namespace

Result<Void> RemoteTransfer::add(const RDMARemoteBuf &remoteBuf, RDMABuf localBuf) {
  if (ibSocket_ != nullptr) {
    return ibBatch_.add(remoteBuf, std::move(localBuf));
  }
  if (UNLIKELY(!localBuf || !remoteBuf || localBuf.size() > remoteBuf.size())) {
    XLOGF(ERR,
          "RemoteTransfer::add invalid args, {} {} {} {}",
          localBuf.valid(),
          remoteBuf.valid(),
          localBuf.size(),
          remoteBuf.size());
    return makeError(StatusCode::kInvalidArg);
  }
  tcpReqs_.push_back(TcpReq{remoteBuf, std::move(localBuf)});
  return Void{};
}

CoTryTask<void> RemoteTransfer::postOne(TcpReq &req) {
  serde::ClientContext ctx(tr_);
  UserRequestOptions options;
  options.timeout = kTcpTransferTimeout;
  auto length = req.local.size();
  if (opcode_ == IBV_WR_RDMA_READ) {
    // pull the peer's buffer into the local buffer.
    auto recordGuard = tcpRemoteRead.record();
    auto rsp = co_await RDMAControl<>::remoteRead(ctx, RemoteReadReq{req.remote.addr(), length}, &options);
    CO_RETURN_ON_ERROR(rsp);
    if (UNLIKELY(rsp->data.size() != length)) {
      co_return makeError(RPCCode::kRDMAPostFailed,
                          fmt::format("remote read returned {} bytes, expected {}", rsp->data.size(), length));
    }
    std::memcpy(req.local.ptr(), rsp->data.data(), length);
    recordGuard.succ();
  } else {
    // push the local buffer into the peer's buffer.
    auto recordGuard = tcpRemoteWrite.record();
    RemoteWriteReq writeReq{req.remote.addr(), std::string_view{reinterpret_cast<const char *>(req.local.ptr()), length}};
    auto rsp = co_await RDMAControl<>::remoteWrite(ctx, writeReq, &options);
    CO_RETURN_ON_ERROR(rsp);
    recordGuard.succ();
  }
  tcpRemoteBytes.addSample(length);
  co_return Void{};
}

CoTryTask<void> RemoteTransfer::post() {
  if (ibSocket_ != nullptr) {
    co_return co_await ibBatch_.post();
  }
  if (UNLIKELY(tr_ == nullptr)) {
    co_return makeError(StatusCode::kInvalidArg, "remote transfer without transport");
  }
  if (tcpReqs_.size() == 1) {
    co_return co_await postOne(tcpReqs_.front());
  }
  std::vector<CoTryTask<void>> tasks;
  tasks.reserve(tcpReqs_.size());
  for (auto &req : tcpReqs_) {
    tasks.push_back(postOne(req));
  }
  auto results = co_await folly::coro::collectAllRange(std::move(tasks));
  for (auto &result : results) {
    CO_RETURN_ON_ERROR(result);
  }
  co_return Void{};
}

}  // namespace hf3fs::net
