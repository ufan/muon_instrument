#pragma once

#include "muon/hal/modbus_client.hh"

#include <cstdint>
#include <memory>
#include <string>

namespace muon::hal {

struct MbusdConfig {
  std::string listen_host{"127.0.0.1"};
  std::uint16_t listen_port{0};  // 0 = OS-assigned ephemeral port
  std::string upstream_uri;
  int command_delay_ms{5};
  int timeout_ms{250};
  int max_consecutive_writes{4};
};

struct MbusdStats {
  std::uint64_t reads_completed{0};
  std::uint64_t writes_completed{0};
  std::uint64_t writes_preempted_reads{0};
  std::uint64_t upstream_errors{0};
  std::uint64_t client_disconnects{0};
};

class MbusdServer {
 public:
  explicit MbusdServer(MbusdConfig config,
                       std::unique_ptr<IModbusClient> upstream = nullptr,
                       std::shared_ptr<SimModbusBus> sim_bus = nullptr);
  ~MbusdServer();

  MbusdServer(const MbusdServer&) = delete;
  MbusdServer& operator=(const MbusdServer&) = delete;

  bool Start(std::string& error_out);
  void Stop();

  [[nodiscard]] bool IsRunning() const noexcept;
  [[nodiscard]] std::uint16_t bound_port() const noexcept;
  [[nodiscard]] MbusdStats GetStats() const noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace muon::hal
