#include "stream_context.h"

#include "msquic_transport_adapter.h"

#include <spdlog/spdlog.h>

#include <algorithm>
#include <atomic>
#include <limits>
#include <new>
#include <utility>
#include <vector>

namespace moq {
StreamContext::StreamContext(MsQuicTransportAdapter &adapter, HQUIC handle, bool unidirectional)
    : adapter_(adapter), handle_(handle), unidirectional_(unidirectional) {}

bool StreamContext::start_peer_receive() {
  if (!unidirectional_)
    return true;
  // Supplying more than the initial credit would enlarge the advertised window.
  block_size_ = std::min(adapter_.config_.stream_receive_buffer_size,
                         adapter_.config_.unidirectional_stream_receive_window);
  return provide_receive_buffer(block_size_);
}

struct StreamContext::ReceiveSlot {
  explicit ReceiveSlot(uint32_t length) : storage(new uint8_t[length]) {}
  std::unique_ptr<uint8_t[]> storage;
  std::atomic<bool> in_use{false};
};

std::shared_ptr<uint8_t[]> StreamContext::acquire_receive_storage(uint32_t length) {
  if (length == block_size_) {
    for (size_t i = 0; i < receive_ring_.size(); ++i) {
      auto &slot = receive_ring_[next_receive_slot_];
      next_receive_slot_ = (next_receive_slot_ + 1) % receive_ring_.size();
      if (!slot)
        slot = std::make_shared<ReceiveSlot>(length);
      if (slot->in_use.exchange(true, std::memory_order_acquire))
        continue;
      // MsQuic's outstanding range and all parser views share this lease.
      // A parked subgroup can release its last view on another stream's thread.
      return {slot->storage.get(), [slot](uint8_t *) { slot->in_use.store(false, std::memory_order_release); }};
    }
  }
  // Both slots may be pinned by one large object, or MsQuic may need a larger range.
  return std::shared_ptr<uint8_t[]>(new uint8_t[length]);
}

bool StreamContext::provide_receive_buffer(uint64_t minimum) {
  // An out-of-order frame may require more space than one preferred block.
  const uint64_t size = std::max<uint64_t>(minimum, block_size_);
  if (size <= std::numeric_limits<uint32_t>::max()) {
    try {
      const auto length = static_cast<uint32_t>(size);
      receive_blocks_.push_back({acquire_receive_storage(length), length, length});
      QUIC_BUFFER buffer{length, receive_blocks_.back().storage.get()};
      if (QUIC_SUCCEEDED(adapter_.api_->StreamProvideReceiveBuffers(handle_, 1, &buffer))) {
        available_ += length;
        return true;
      }
      receive_blocks_.pop_back();
    } catch (const std::bad_alloc &) {
      // The buffer-needed callback cannot defer recovery to another thread.
    }
  }
  spdlog::error("Cannot provide {} receive bytes for stream {}", size, id_);
  adapter_.api_->StreamShutdown(handle_, QUIC_STREAM_SHUTDOWN_FLAG_ABORT_RECEIVE | QUIC_STREAM_SHUTDOWN_FLAG_INLINE,
                                static_cast<uint64_t>(StreamResetCode::InternalError));
  return false;
}

std::shared_ptr<const uint8_t[]> StreamContext::receive_owner(BytesView bytes) const {
  const auto address = reinterpret_cast<uintptr_t>(bytes.data);
  for (const auto &block : receive_blocks_) {
    const auto base = reinterpret_cast<uintptr_t>(block.storage.get());
    if (address >= base && address - base < block.length && bytes.size <= block.length - (address - base))
      return block.storage;
  }
  return {};
}

void StreamContext::consume_receive_buffers(uint64_t bytes, bool fin) {
  // The sink has returned and we synchronously accept the entire indication.
  // MsQuic can split or coalesce blocks, so retire them by byte count.
  available_ -= bytes;
  while (bytes) {
    auto &front = receive_blocks_.front();
    if (bytes < front.remaining) {
      front.remaining -= static_cast<uint32_t>(bytes);
      break;
    }
    bytes -= front.remaining;
    receive_blocks_.pop_front();
  }
  if (fin)
    receive_ring_ = {};
  else if (available_ <= block_size_ / 4)
    provide_receive_buffer(block_size_);
}

bool StreamContext::send(ByteBuffer bytes, bool fin) {
  if (!handle_) {
    return false;
  }
  PendingSend *pending = new PendingSend(std::move(bytes));
  const QUIC_SEND_FLAGS flags = fin ? QUIC_SEND_FLAG_FIN : QUIC_SEND_FLAG_NONE;
  const QUIC_STATUS status = adapter_.api_->StreamSend(handle_, &pending->buffer, 1, flags, pending);
  if (QUIC_FAILED(status)) {
    delete pending;
    return false;
  }
  return true;
}

void StreamContext::abort_receive(uint64_t error_code) {
  if (handle_) {
    adapter_.api_->StreamShutdown(handle_, QUIC_STREAM_SHUTDOWN_FLAG_ABORT_RECEIVE, error_code);
  }
}

bool StreamContext::finish_send() {
  if (!handle_) {
    return false;
  }
  return !QUIC_FAILED(adapter_.api_->StreamShutdown(handle_, QUIC_STREAM_SHUTDOWN_FLAG_GRACEFUL, 0));
}

void StreamContext::abort_send(uint64_t error_code) {
  if (handle_) {
    adapter_.api_->StreamShutdown(handle_, QUIC_STREAM_SHUTDOWN_FLAG_ABORT_SEND, error_code);
  }
}

QUIC_STATUS QUIC_API StreamContext::stream_callback(HQUIC stream, void *context, QUIC_STREAM_EVENT *event) {
  StreamContext *self = static_cast<StreamContext *>(context);
  // Local copy so the sink can swap the stream over to a new sink mid-call.
  const std::shared_ptr<StreamSink> sink = self->sink_;
  switch (event->Type) {
  case QUIC_STREAM_EVENT_START_COMPLETE:
    self->id_ = event->START_COMPLETE.ID;
    if (QUIC_FAILED(event->START_COMPLETE.Status)) {
      self->adapter_.callbacks_.transport_error("StreamStart failed: " +
                                                quic_status_string(event->START_COMPLETE.Status));
    }
    break;
  case QUIC_STREAM_EVENT_RECEIVE: {
    const bool fin = (event->RECEIVE.Flags & QUIC_RECEIVE_FLAG_FIN) != 0;
    SPDLOG_TRACE("Stream {} received {} bytes fin={}", self->id(), event->RECEIVE.TotalBufferLength, fin);
    BytesView stack_chunks[4];
    std::vector<BytesView> spill;
    const uint32_t count = event->RECEIVE.BufferCount;
    BytesView *chunks = stack_chunks;
    if (count > 4) {
      spill.resize(count);
      chunks = spill.data();
    }
    for (uint32_t index = 0; index < count; ++index) {
      chunks[index] = BytesView{event->RECEIVE.Buffers[index].Buffer, event->RECEIVE.Buffers[index].Length};
    }
    if (sink)
      sink->on_receive(chunks, count, fin);
    if (self->block_size_)
      self->consume_receive_buffers(event->RECEIVE.TotalBufferLength, fin);
    break;
  }
  case QUIC_STREAM_EVENT_RECEIVE_BUFFER_NEEDED:
    self->provide_receive_buffer(event->RECEIVE_BUFFER_NEEDED.BufferLengthNeeded);
    break;
  case QUIC_STREAM_EVENT_PEER_SEND_SHUTDOWN:
    if (sink) {
      sink->on_receive(nullptr, 0, true);
    }
    break;
  case QUIC_STREAM_EVENT_SEND_COMPLETE:
    delete static_cast<PendingSend *>(event->SEND_COMPLETE.ClientContext);
    break;
  case QUIC_STREAM_EVENT_PEER_SEND_ABORTED:
    if (sink) {
      sink->on_peer_send_aborted(event->PEER_SEND_ABORTED.ErrorCode);
    }
    break;
  case QUIC_STREAM_EVENT_PEER_RECEIVE_ABORTED:
    if (sink) {
      sink->on_peer_receive_aborted(event->PEER_RECEIVE_ABORTED.ErrorCode);
    }
    break;
  case QUIC_STREAM_EVENT_SHUTDOWN_COMPLETE:
    if (self->handle_) {
      self->adapter_.api_->StreamClose(stream);
      self->handle_ = nullptr;
    }
    self->receive_blocks_.clear();
    self->receive_ring_ = {};
    self->sink_.reset(); // break the StreamContext <-> sink ownership cycle
    if (sink) {
      sink->on_stream_closed();
    }
    self->adapter_.remove_stream(self);
    break;
  default:
    break;
  }
  return QUIC_STATUS_SUCCESS;
}

} // namespace moq
