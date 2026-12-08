// Transport configuration shared by the subscriber and publisher sessions
#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>

namespace moq {

inline constexpr char kAlpn[] = "moqt-18";

struct MsQuicClientConfig {
  std::string host;
  uint16_t port = 0;
  // Optional TLS server name. When set, host is resolved separately and this
  // value is used only for TLS/SNI and certificate identity checks.
  std::string server_name;
  std::string authority;
  std::string path = "/";
  bool disable_certificate_validation = true;
  std::chrono::milliseconds idle_timeout{30000};
  uint16_t peer_unidirectional_stream_count = 1024;
  // Optional per-connection receive window size. Inherit MsQuic's default if not set.
  std::optional<uint32_t> connection_receive_window;
  // Initial flow control credit per peer-initiated unidirectional stream, in bytes.
  // MsQuic requires a power of two covering its initial 4 KiB receive buffer.
  uint32_t unidirectional_stream_receive_window = 2 * 1024 * 1024;
  // Preferred size in bytes of each application-owned receive block.
  uint32_t stream_receive_buffer_size = 2 * 1024 * 1024;
};

} // namespace moq
