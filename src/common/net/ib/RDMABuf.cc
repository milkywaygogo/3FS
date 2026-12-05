#include "RDMABuf.h"

#include <cstdint>
#include <folly/experimental/coro/Mutex.h>
#include <folly/experimental/coro/Timeout.h>
#include <folly/logging/xlog.h>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <unistd.h>
#include <utility>

#include "common/monitor/Recorder.h"
#include "common/net/ib/IBDevice.h"
#include "memory/common/GlobalMemoryAllocator.h"

namespace hf3fs::net {

namespace {
monitor::CountRecorder rdmaBufMem("common.ib.rdma_buf_mem", {}, false);
}

/** RDMABufRegistry */
namespace {
struct Registry {
  struct Range {
    size_t len;
    size_t refs;
  };
  std::shared_mutex mutex;
  std::map<uint64_t, Range> ranges;

  static Registry &instance() {
    static auto *registry = new Registry;  // never destroyed: buffers may be freed during exit.
    return *registry;
  }
};
}  // namespace

void RDMABufRegistry::add(const uint8_t *ptr, size_t len) {
  auto &r = Registry::instance();
  std::unique_lock lock(r.mutex);
  auto [it, inserted] = r.ranges.try_emplace((uint64_t)ptr, Registry::Range{len, 1});
  if (!inserted) {
    it->second.len = std::max(it->second.len, len);
    ++it->second.refs;
  }
}

void RDMABufRegistry::remove(const uint8_t *ptr) {
  auto &r = Registry::instance();
  std::unique_lock lock(r.mutex);
  auto it = r.ranges.find((uint64_t)ptr);
  if (it != r.ranges.end() && --it->second.refs == 0) {
    r.ranges.erase(it);
  }
}

bool RDMABufRegistry::withRange(uint64_t addr, size_t len, folly::FunctionRef<void()> f) {
  auto &r = Registry::instance();
  std::shared_lock lock(r.mutex);
  auto it = r.ranges.upper_bound(addr);
  if (it == r.ranges.begin()) {
    return false;
  }
  --it;
  if (addr + len < addr || addr + len > it->first + it->second.len) {
    return false;
  }
  f();
  return true;
}

/** RDMABuf */
void RDMABuf::Inner::deallocate(Inner *ptr) {
  if (ptr) {
    auto pool = ptr->pool_.lock();
    if (pool) {
      pool->deallocate(ptr);
      return;
    }
  }
  delete ptr;
}

RDMABuf RDMABuf::allocate(size_t size, std::weak_ptr<RDMABufPool> pool) {
  RDMABuf::Inner inner(std::move(pool), size);
  if (inner.init() != 0) {
    return RDMABuf();
  }
  return RDMABuf(std::shared_ptr<RDMABuf::Inner>(new RDMABuf::Inner(std::move(inner)), RDMABuf::Inner::deallocate));
}

RDMABuf RDMABuf::createFromUserBuffer(uint8_t *buf, size_t len) {
  RDMABuf::Inner inner(buf, len);
  if (inner.registerMemory() != 0) {
    return RDMABuf();
  }
  return RDMABuf(std::shared_ptr<RDMABuf::Inner>(new RDMABuf::Inner(std::move(inner)), RDMABuf::Inner::deallocate));
}

RDMABuf::Inner::~Inner() {
  XLOGF(DBG, "RDMABuf free and deregister, ptr {}", (void *)ptr_);
  for (auto &dev : IBDevice::all()) {
    XLOGF_IF(FATAL, UNLIKELY(dev->id() >= IBDevice::kMaxDeviceCnt), "{} > {}", dev->id(), IBDevice::kMaxDeviceCnt);
    auto mr = mrs_.at(dev->id());
    if (mr) {
      dev->deregMemory(mr);
    }
  }
  if (ptr_) {
    RDMABufRegistry::remove(ptr_);  // no-op if registerMemory() never completed.
  }
  if (ptr_ && !userBuffer_) {
    rdmaBufMem.addSample(-capacity_);
    hf3fs::memory::deallocate(ptr_);
  }
}

RDMABufMR RDMABuf::Inner::getMR(int dev) const {
  XLOGF_IF(FATAL, UNLIKELY((size_t)dev >= IBDevice::kMaxDeviceCnt), "{} >= {}", dev, IBDevice::kMaxDeviceCnt);
  return mrs_.at(dev);
}

bool RDMABuf::Inner::getRkeys(std::array<RDMARemoteBuf::Rkey, IBDevice::kMaxDeviceCnt> &rkeys) const {
  size_t devs = 0;
  for (auto &dev : IBDevice::all()) {
    XLOGF_IF(FATAL,
             UNLIKELY(dev->id() >= IBDevice::kMaxDeviceCnt || (devs++) >= IBDevice::kMaxDeviceCnt),
             "{} >= {} || {} >= {}, {}",
             dev->id(),
             IBDevice::kMaxDeviceCnt,
             devs,
             IBDevice::kMaxDeviceCnt,
             IBDevice::all().size());
    auto mr = mrs_.at(dev->id());
    if (!mr) {
      return false;
    }
    rkeys[dev->id()] = RDMARemoteBuf::Rkey{
        .rkey = mr->rkey,
        .devId = dev->id(),
    };
  }
  return true;
}

int RDMABuf::Inner::allocateMemory() {
  static size_t kPageSize = sysconf(_SC_PAGESIZE);

  ptr_ = (uint8_t *)hf3fs::memory::memalign(kPageSize, capacity_);
  if (!ptr_) {
    XLOGF(CRITICAL, "RDMABuf failed to allocate memory, len {}.", capacity_);
    return -ENOMEM;
  }
  rdmaBufMem.addSample(capacity_);

  XLOGF(DBG, "RDMABuf allocated, ptr {}, capacity {}", (void *)ptr_, capacity_);
  return 0;
}

int RDMABuf::Inner::registerMemory() {
  size_t devs = 0;
  for (auto &dev : IBDevice::all()) {
    XLOGF_IF(FATAL,
             UNLIKELY(dev->id() >= IBDevice::kMaxDeviceCnt || (devs++) >= IBDevice::kMaxDeviceCnt),
             "{} >= {} || {} >= {}, {}",
             dev->id(),
             IBDevice::kMaxDeviceCnt,
             devs,
             IBDevice::kMaxDeviceCnt,
             IBDevice::all().size());
    auto mr = dev->regMemory(ptr_, capacity_, kAccessFlags);
    if (!mr) {
      return -1;
    }
    mrs_[dev->id()] = mr;
  }
  RDMABufRegistry::add(ptr_, capacity_);

  XLOGF(DBG, "RDMABuf registered, ptr {}, capacity {}", (void *)ptr_, capacity_);
  return 0;
}

int RDMABuf::Inner::init() {
  int ret = 0;
  if ((ret = allocateMemory())) return ret;
  if ((ret = registerMemory())) return ret;
  return 0;
}

/** RDMABufPool */
RDMABufPool::~RDMABufPool() {
  std::lock_guard<std::mutex> lock(mutex_);
  while (!freeList_.empty()) {
    auto *buf = freeList_.front();
    freeList_.pop_front();
    delete buf;
  }
}

CoTask<RDMABuf> RDMABufPool::allocate(std::optional<folly::Duration> timeout) {
  // wait available RDMA buf
  if (UNLIKELY(!sem_.try_wait())) {
    if (timeout.has_value()) {
      auto result = co_await folly::coro::co_awaitTry(folly::coro::timeout(sem_.co_wait(), timeout.value()));
      if (result.hasException()) {
        co_return RDMABuf();
      }
    } else {
      co_await sem_.co_wait();
    }
  }

  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!freeList_.empty()) {
      auto *buf = freeList_.back();
      freeList_.pop_back();
      co_return RDMABuf(buf);
    }
  }

  co_return RDMABuf::allocate(bufSize(), shared_from_this());
}

void RDMABufPool::deallocate(RDMABuf::Inner *buf) {
  std::lock_guard<std::mutex> lock(mutex_);
  freeList_.push_back(buf);
  sem_.signal();
}

}  // namespace hf3fs::net