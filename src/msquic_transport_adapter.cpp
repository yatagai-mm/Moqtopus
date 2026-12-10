#include "msquic_transport_adapter.h"

#include <cstring>
#include <memory>
#include <spdlog/spdlog.h>
#include <stdexcept>
#include <string>
#include <utility>

#ifdef _WIN32
#include <ws2tcpip.h>
#else
#include <netdb.h>
#endif

#include <msquichelper.h>

namespace moq {

std::string quic_status_string(QUIC_STATUS status) {
  switch (status) {
  case QUIC_STATUS_BAD_CERTIFICATE:
    return "BAD_CERTIFICATE";
  case QUIC_STATUS_UNSUPPORTED_CERTIFICATE:
    return "UNSUPPORTED_CERTIFICATE";
  case QUIC_STATUS_REVOKED_CERTIFICATE:
    return "REVOKED_CERTIFICATE";
  case QUIC_STATUS_EXPIRED_CERTIFICATE:
    return "EXPIRED_CERTIFICATE";
  case QUIC_STATUS_UNKNOWN_CERTIFICATE:
    return "UNKNOWN_CERTIFICATE";
  case QUIC_STATUS_REQUIRED_CERTIFICATE:
    return "REQUIRED_CERTIFICATE";
  default:
    return QuicStatusToString(status);
  }
}

static void throw_if_failed(QUIC_STATUS status, const char *what) {
  if (QUIC_FAILED(status)) {
    throw std::runtime_error(std::string(what) + " failed: " + quic_status_string(status));
  }
}

static QUIC_ADDR resolve_remote_address(const std::string &host, uint16_t port) {
  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_DGRAM;
  hints.ai_flags = AI_NUMERICSERV;

  addrinfo *resolved = nullptr;
  const std::string service = std::to_string(port);
  const int result = getaddrinfo(host.c_str(), service.c_str(), &hints, &resolved);
  if (result != 0) {
#ifdef _WIN32
    throw std::runtime_error("failed to resolve remote host " + host + ": getaddrinfo error " + std::to_string(result));
#else
    throw std::runtime_error("failed to resolve remote host " + host + ": " + gai_strerror(result));
#endif
  }
  const std::unique_ptr<addrinfo, decltype(&freeaddrinfo)> addresses(resolved, freeaddrinfo);

  for (const addrinfo *address = addresses.get(); address; address = address->ai_next) {
    if ((address->ai_family != AF_INET && address->ai_family != AF_INET6) || address->ai_addrlen > sizeof(QUIC_ADDR)) {
      continue;
    }
    QUIC_ADDR remote{};
    std::memcpy(&remote, address->ai_addr, address->ai_addrlen);
    return remote;
  }
  throw std::runtime_error("remote host did not resolve to an IPv4 or IPv6 address: " + host);
}

MsQuicTransportAdapter::MsQuicTransportAdapter(MsQuicClientConfig config, Callbacks callbacks)
    : config_(std::move(config)), callbacks_(std::move(callbacks)) {
  const uint32_t window = config_.unidirectional_stream_receive_window;
  if (window < 4096 || (window & (window - 1)) != 0)
    throw std::invalid_argument("unidirectional_stream_receive_window must be a power of two of at least 4096 bytes");
  if (!config_.stream_receive_buffer_size)
    throw std::invalid_argument("stream_receive_buffer_size must be positive");

  throw_if_failed(MsQuicOpen2(&api_), "MsQuicOpen2");
  // Older v2 libraries can return a shorter API table. Check before reading preview entries.
  uint32_t version[4]{};
  uint32_t length = sizeof(version);
  if (QUIC_FAILED(api_->GetParam(nullptr, QUIC_PARAM_GLOBAL_LIBRARY_VERSION, &length, version)) ||
      version[0] != 2 || version[1] < 6 || !api_->StreamProvideReceiveBuffers) {
    MsQuicClose(api_);
    throw std::runtime_error("Moqtopus requires MsQuic 2.6 or later with app-owned receive buffers");
  }

  QUIC_REGISTRATION_CONFIG registration_config{};
  registration_config.AppName = "moqtopus";
  registration_config.ExecutionProfile = QUIC_EXECUTION_PROFILE_LOW_LATENCY;
  throw_if_failed(api_->RegistrationOpen(&registration_config, &registration_), "RegistrationOpen");

  QUIC_BUFFER alpn{};
  alpn.Length = sizeof(kAlpn) - 1;
  alpn.Buffer = reinterpret_cast<uint8_t *>(const_cast<char *>(kAlpn));

  QUIC_SETTINGS settings{};
  settings.IdleTimeoutMs = static_cast<uint64_t>(config_.idle_timeout.count());
  settings.IsSet.IdleTimeoutMs = TRUE;
  settings.PeerBidiStreamCount = 128;
  settings.IsSet.PeerBidiStreamCount = TRUE;
  settings.PeerUnidiStreamCount = config_.peer_unidirectional_stream_count;
  settings.IsSet.PeerUnidiStreamCount = TRUE;
  settings.StreamRecvWindowUnidiDefault = window;
  settings.IsSet.StreamRecvWindowUnidiDefault = TRUE;
  if (config_.connection_receive_window) {
    settings.ConnFlowControlWindow = *config_.connection_receive_window;
    settings.IsSet.ConnFlowControlWindow = TRUE;
  }
  settings.DatagramReceiveEnabled = TRUE;
  settings.IsSet.DatagramReceiveEnabled = TRUE;

  throw_if_failed(
      api_->ConfigurationOpen(registration_, &alpn, 1, &settings, sizeof(settings), nullptr, &configuration_),
      "ConfigurationOpen");

  QUIC_SETTINGS effective{};
  uint32_t effective_size = sizeof(effective);
  throw_if_failed(api_->GetParam(configuration_, QUIC_PARAM_CONFIGURATION_SETTINGS, &effective_size, &effective),
                  "Get effective QUIC settings");
  spdlog::info("CLUSTER_LIMITS unidi={} bidi={} stream={} connection={}", effective.PeerUnidiStreamCount,
               effective.PeerBidiStreamCount, effective.StreamRecvWindowUnidiDefault, effective.ConnFlowControlWindow);

  QUIC_CREDENTIAL_CONFIG credential{};
  credential.Type = QUIC_CREDENTIAL_TYPE_NONE;
  credential.Flags = QUIC_CREDENTIAL_FLAG_CLIENT;
  if (config_.disable_certificate_validation) {
    credential.Flags |= QUIC_CREDENTIAL_FLAG_NO_CERTIFICATE_VALIDATION;
  }
  throw_if_failed(api_->ConfigurationLoadCredential(configuration_, &credential), "ConfigurationLoadCredential");
  throw_if_failed(api_->ConnectionOpen(registration_, connection_callback, this, &connection_), "ConnectionOpen");
}

MsQuicTransportAdapter::~MsQuicTransportAdapter() {
  {
    std::unique_lock<std::mutex> lock(shutdown_mutex_);
    if (shutdown_requested_) {
      shutdown_cv_.wait_for(lock, config_.idle_timeout, [this] { return shutdown_complete_; });
    }
  }

  std::unordered_map<StreamContext *, std::shared_ptr<StreamContext>> streams;
  {
    std::lock_guard<std::mutex> lock(streams_mutex_);
    streams.swap(streams_);
  }
  // StreamClose may synchronously invoke a shutdown callback that calls
  // remove_stream(), so it must run without streams_mutex_ held.
  for (std::pair<StreamContext *const, std::shared_ptr<StreamContext>> &entry : streams) {
    if (entry.second->handle_) {
      api_->StreamClose(entry.second->handle_);
      entry.second->handle_ = nullptr;
    }
  }
  if (connection_) {
    api_->ConnectionClose(connection_);
  }
  if (configuration_) {
    api_->ConfigurationClose(configuration_);
  }
  if (registration_) {
    api_->RegistrationClose(registration_);
  }
  if (api_) {
    MsQuicClose(api_);
  }
}

void MsQuicTransportAdapter::start() {
  const std::string &server_name = config_.server_name.empty() ? config_.host : config_.server_name;
  if (!config_.server_name.empty()) {
    const QUIC_ADDR remote = resolve_remote_address(config_.host, config_.port);
    throw_if_failed(api_->SetParam(connection_, QUIC_PARAM_CONN_REMOTE_ADDRESS, sizeof(remote), &remote),
                    "SetParam(QUIC_PARAM_CONN_REMOTE_ADDRESS)");
  }
  throw_if_failed(
      api_->ConnectionStart(connection_, configuration_, QUIC_ADDRESS_FAMILY_UNSPEC, server_name.c_str(), config_.port),
      "ConnectionStart");
}

std::shared_ptr<StreamContext> MsQuicTransportAdapter::open_stream(bool unidirectional) {
  HQUIC handle = nullptr;
  const QUIC_STREAM_OPEN_FLAGS open_flags =
      unidirectional ? QUIC_STREAM_OPEN_FLAG_UNIDIRECTIONAL : QUIC_STREAM_OPEN_FLAG_NONE;
  throw_if_failed(api_->StreamOpen(connection_, open_flags, StreamContext::stream_callback, nullptr, &handle),
                  "StreamOpen");

  std::shared_ptr<StreamContext> stream(new StreamContext(*this, handle, unidirectional));
  api_->SetCallbackHandler(handle, reinterpret_cast<void *>(StreamContext::stream_callback), stream.get());
  {
    std::lock_guard<std::mutex> lock(streams_mutex_);
    streams_.emplace(stream.get(), stream);
  }
  const QUIC_STATUS status = api_->StreamStart(handle, QUIC_STREAM_START_FLAG_IMMEDIATE);
  if (QUIC_FAILED(status)) {
    remove_stream(stream.get());
    api_->StreamClose(handle);
    stream->handle_ = nullptr;
    throw std::runtime_error(std::string("StreamStart failed: ") + quic_status_string(status));
  }
  return stream;
}

bool MsQuicTransportAdapter::send_datagram(ByteBuffer bytes) {
  if (!connection_) {
    return false;
  }
  PendingSend *pending = new PendingSend(std::move(bytes));
  const QUIC_STATUS status = api_->DatagramSend(connection_, &pending->buffer, 1, QUIC_SEND_FLAG_NONE, pending);
  if (QUIC_FAILED(status)) {
    delete pending;
    return false;
  }
  return true;
}

void MsQuicTransportAdapter::shutdown(moq::SessionCloseErrorCode error_code) {
  if (connection_) {
    spdlog::debug("MsQuicTransportAdapter shutdown requested: code={}", static_cast<uint64_t>(error_code));
    {
      std::lock_guard<std::mutex> lock(shutdown_mutex_);
      shutdown_requested_ = true;
    }
    api_->ConnectionShutdown(connection_, QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, static_cast<uint64_t>(error_code));
  }
}

QUIC_STATUS QUIC_API MsQuicTransportAdapter::connection_callback(HQUIC, void *context, QUIC_CONNECTION_EVENT *event) {
  MsQuicTransportAdapter *self = static_cast<MsQuicTransportAdapter *>(context);
  switch (event->Type) {
  case QUIC_CONNECTION_EVENT_CONNECTED:
    self->callbacks_.connected();
    break;
  case QUIC_CONNECTION_EVENT_PEER_STREAM_STARTED: {
    const bool unidirectional = (event->PEER_STREAM_STARTED.Flags & QUIC_STREAM_OPEN_FLAG_UNIDIRECTIONAL) != 0;
    std::shared_ptr<StreamContext> stream(new StreamContext(*self, event->PEER_STREAM_STARTED.Stream, unidirectional));
    stream->id_ = GetStreamID(self->api_, event->PEER_STREAM_STARTED.Stream);
    self->api_->SetCallbackHandler(event->PEER_STREAM_STARTED.Stream,
                                   reinterpret_cast<void *>(StreamContext::stream_callback), stream.get());
    {
      std::lock_guard<std::mutex> lock(self->streams_mutex_);
      self->streams_.emplace(stream.get(), stream);
    }
    if (stream->start_peer_receive())
      self->callbacks_.peer_stream_started(stream);
    break;
  }
  case QUIC_CONNECTION_EVENT_DATAGRAM_RECEIVED:
    self->callbacks_.datagram_received(
        BytesView{event->DATAGRAM_RECEIVED.Buffer->Buffer, event->DATAGRAM_RECEIVED.Buffer->Length});
    break;
  case QUIC_CONNECTION_EVENT_DATAGRAM_SEND_STATE_CHANGED:
    if (QUIC_DATAGRAM_SEND_STATE_IS_FINAL(event->DATAGRAM_SEND_STATE_CHANGED.State)) {
      delete static_cast<PendingSend *>(event->DATAGRAM_SEND_STATE_CHANGED.ClientContext);
    }
    break;
  case QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_TRANSPORT: {
    const QUIC_STATUS status = event->SHUTDOWN_INITIATED_BY_TRANSPORT.Status;
    const uint64_t error_code = event->SHUTDOWN_INITIATED_BY_TRANSPORT.ErrorCode;
    const std::string message = "Connection shutdown initiated by transport: status=" + quic_status_string(status) +
                                " (" + std::to_string(status) + "), error_code=" + std::to_string(error_code);
    self->callbacks_.transport_error(message);
    break;
  }
  case QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_PEER:
    self->callbacks_.transport_error("peer shutdown: error_code=" +
                                     std::to_string(event->SHUTDOWN_INITIATED_BY_PEER.ErrorCode));
    break;
  case QUIC_CONNECTION_EVENT_SHUTDOWN_COMPLETE: {
    const bool handshake_completed = event->SHUTDOWN_COMPLETE.HandshakeCompleted != FALSE;
    spdlog::debug("MsQuic connection shutdown complete: handshake_completed={}", handshake_completed);
    self->callbacks_.shutdown_complete(handshake_completed);
    {
      std::lock_guard<std::mutex> lock(self->shutdown_mutex_);
      self->shutdown_complete_ = true;
    }
    self->shutdown_cv_.notify_all();
    break;
  }
  default:
    break;
  }
  return QUIC_STATUS_SUCCESS;
}

void MsQuicTransportAdapter::remove_stream(StreamContext *stream) {
  std::lock_guard<std::mutex> lock(streams_mutex_);
  streams_.erase(stream);
}

} // namespace moq
