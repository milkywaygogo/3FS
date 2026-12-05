#pragma once

#include <vector>

#include "common/net/Transport.h"
#include "common/net/ib/IBSocket.h"
#include "common/net/ib/RDMABuf.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"

namespace hf3fs::net {

// A batch of transfers between local buffers and buffers owned by the peer of a transport.
//
// On an RDMA transport this is IBSocket::RDMAReqBatch: one-sided RDMA READ/WRITE, the peer's CPU
// is not involved. On a TCP transport the same operation is emulated with a reverse RPC on the
// same connection (RDMAControl::remoteRead / remoteWrite): the peer checks that the address range
// belongs to one of its registered buffers and copies the bytes.
class RemoteTransfer {
 public:
  // Stands in for an IB device id when the transport is TCP (IBDevice::kMaxDeviceCnt is far below it).
  static constexpr uint8_t kTcpDeviceId = 255;

  RemoteTransfer(TransportPtr tr, ibv_wr_opcode opcode)
      : tr_(std::move(tr)),
        ibSocket_(tr_ ? tr_->ibSocket() : nullptr),
        opcode_(opcode),
        ibBatch_(ibSocket_, opcode) {}

  // false if there is no transport to transfer over.
  bool usable() const { return ibSocket_ != nullptr || (tr_ != nullptr && tr_->isTCP()); }
  bool isTCP() const { return ibSocket_ == nullptr; }

  uint8_t deviceId() const { return ibSocket_ ? ibSocket_->device()->id() : kTcpDeviceId; }
  std::string deviceName() const { return ibSocket_ ? ibSocket_->device()->name() : "tcp"; }

  Result<Void> add(const RDMARemoteBuf &remoteBuf, RDMABuf localBuf);

  CoTryTask<void> post();

 private:
  struct TcpReq {
    RDMARemoteBuf remote;
    RDMABuf local;
  };
  CoTryTask<void> postOne(TcpReq &req);

  TransportPtr tr_;
  IBSocket *ibSocket_;
  ibv_wr_opcode opcode_;
  IBSocket::RDMAReqBatch ibBatch_;
  std::vector<TcpReq> tcpReqs_;
};

}  // namespace hf3fs::net
