#pragma once

#include "codec/codec_internal.h"

#include <array>
#include <cstring>
#include <list>
#include <memory>

namespace moq {

// Bytes still needed by the subgroup parser after a receive callback returns.
class SubgroupInput {
public:
  struct Fragment {
    BytesView bytes;
    std::shared_ptr<const uint8_t[]> owner;
    ByteBuffer copy;
  };
  using Fragments = std::list<Fragment>;

  size_t size() const { return size_; }
  const Fragments &fragments() const { return fragments_; }

  void append_owned(ByteBuffer bytes) {
    if (!bytes.empty()) {
      size_ += bytes.size();
      auto &fragment = fragments_.emplace_back();
      fragment.copy = std::move(bytes);
      fragment.bytes = fragment.copy;
    }
  }

  void append(BytesView bytes, std::shared_ptr<const uint8_t[]> owner, uint64_t missing) {
    if (bytes.empty())
      return;
    size_ += bytes.size;
    if (owner) {
      if (!fragments_.empty() && fragments_.back().owner == owner && fragments_.back().bytes.end() == bytes.begin())
        fragments_.back().bytes.size += bytes.size;
      else
        fragments_.push_back({bytes, std::move(owner), {}});
      return;
    }
    // A transport buffer without a known owner is only valid during this callback.
    if (fragments_.empty() || fragments_.back().owner)
      fragments_.emplace_back();
    auto &tail = fragments_.back();
    auto &copy = tail.copy;
    constexpr size_t limit = 1024 * 1024;
    if (bytes.size > copy.capacity() - copy.size() && missing <= 7 * std::min(size_, limit) && missing <= limit &&
        missing <= copy.max_size() - copy.size())
      copy.reserve(copy.size() + static_cast<size_t>(missing));
    copy.insert(copy.end(), bytes.begin(), bytes.end());
    tail.bytes = copy;
  }

  void consume(size_t count) {
    size_ -= count;
    while (count) {
      auto &front = fragments_.front();
      if (count < front.bytes.size) {
        if (front.owner) {
          front.bytes = {front.bytes.data + count, front.bytes.size - count};
        } else {
          front.copy.erase(front.copy.begin(), front.copy.begin() + count);
          front.bytes = front.copy;
        }
        return;
      }
      count -= front.bytes.size;
      fragments_.pop_front();
    }
  }

private:
  Fragments fragments_;
  size_t size_ = 0;
};

// Only used when an incomplete header or object spans multiple allocations.
// Each wire field is returned as a view if it fits in the current fragment.
class SubgroupCursor {
public:
  explicit SubgroupCursor(const SubgroupInput &input)
      : next_(input.fragments().begin()), end_(input.fragments().end()), remaining_(input.size()) { advance_fragment(); }

  size_t remaining() const { return remaining_; }
  void begin_object() { scratch_count_ = 0; }

  bool read_byte(uint8_t &value) { return take(1, &value); }

  bool read_varint(uint64_t &value) {
    VarintResult parsed = moq::read_varint(current_.data, current_.size, 0);
    if (parsed.status != DecodeStatus::Done && next_ != end_) {
      // Incomplete fields roll back to the start of the header or object in run().
      std::array<uint8_t, 9> prefix;
      for (size_t i = 0; i < prefix.size() && read_byte(prefix[i]); ++i) {
        parsed = moq::read_varint(prefix.data(), i + 1, 0);
        if (parsed.status == DecodeStatus::Done) {
          value = parsed.value;
          return true;
        }
      }
      return false;
    }
    if (parsed.status != DecodeStatus::Done)
      return false;
    value = parsed.value;
    return take(parsed.bytes, nullptr);
  }

  bool read_view(uint64_t length, BytesView &value) {
    if (length > remaining_)
      return false;
    if (length <= current_.size) {
      value = {current_.data, static_cast<size_t>(length)};
      return take(value.size, nullptr);
    }
    // At most two views (properties and payload) must coexist until on_object returns.
    auto &copy = scratch_.at(scratch_count_++);
    copy.resize(static_cast<size_t>(length));
    take(copy.size(), copy.data());
    value = copy;
    return true;
  }

private:
  void advance_fragment() { current_ = next_ == end_ ? BytesView{} : (next_++)->bytes; }

  bool take(size_t count, uint8_t *output) {
    if (count > remaining_)
      return false;
    remaining_ -= count;
    while (count) {
      size_t n = std::min(count, current_.size);
      if (output) {
        std::memcpy(output, current_.data, n);
        output += n;
      }
      current_.data += n;
      current_.size -= n;
      count -= n;
      if (current_.empty())
        advance_fragment();
    }
    return true;
  }

  SubgroupInput::Fragments::const_iterator next_, end_;
  BytesView current_;
  size_t remaining_;
  std::array<ByteBuffer, 2> scratch_;
  size_t scratch_count_ = 0;
};

} // namespace moq
