#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "muon/instrument/campaign_state_machine.hh"

namespace muon::instrument {

// Pure C++17 transport-agnostic outer server interface (ADR-016, ADR-017).
// LibhvInstrumentServer implements this for Buildroot edge; a future GrpcInstrumentServer
// binds the exact same callbacks on rich Linux servers.

struct InstrumentCloudEvent {
  std::uint64_t seq{0};
  std::string id{};
  std::string source{};
  std::string type{};
  std::string severity{"info"};
  std::string message{};
  std::string data_json{"{}"};
};

struct InstrumentStatusSnapshot {
  std::string instance_id{"muon-instrument-01"};
  std::string campaign_id{};
  std::string mode{"autonomous"};  // "autonomous" | "manual" | "idle" | "fault"
  CampaignLifecycleState lifecycle{CampaignLifecycleState::kIdle};
  AcousticRegime regime{AcousticRegime::kQuiet};
  std::string health{"ok"};
  bool lease_held{false};
  std::string lease_id{};
  bool manual_auto_revert_armed{false};
  double manual_auto_revert_remaining_s{0.0};

  // Provenance of active & last-known-good thresholds.
  std::string active_threshold_sha256{};
  std::string active_threshold_file{};
  std::string lkg_threshold_sha256{};
  std::string lkg_threshold_file{};
  std::string last_baseline_run_id{};
  std::string last_baseline_sha256{};
  std::string last_error{};

  // Counters & live observability.
  std::uint64_t baselines_completed{0};
  std::uint64_t baselines_deferred_excavating{0};
  std::uint64_t canaries_passed{0};
  std::uint64_t canaries_failed{0};
  std::uint64_t rollbacks_executed{0};
  std::uint64_t hot_strips_masked_runtime{0};
  std::uint64_t transitions_total{0};
  double latest_trigger_rate_1s_hz{0.0};
  double latest_trigger_rate_10s_hz{0.0};
};

struct ModeChangeRequest {
  std::string mode{};             // "autonomous" | "manual"
  std::string reason{};
  bool has_auto_revert_override{false};
  std::uint32_t auto_revert_seconds{0};
};

struct ControlActionResult {
  bool ok{false};
  int status_code{200};
  std::string error_code{};
  std::string detail{};
  InstrumentStatusSnapshot snapshot{};
};

struct InstrumentServerCallbacks {
  std::function<InstrumentStatusSnapshot()> get_status;
  std::function<ControlActionResult()> start_campaign;
  std::function<ControlActionResult()> stop_campaign;
  std::function<ControlActionResult(const ModeChangeRequest&)> set_mode;
  std::function<std::string()> get_openmetrics;
};

struct InstrumentServerConfig {
  std::string bind_host{"127.0.0.1"};
  std::uint16_t bind_port{8082};
  std::string instance_id{"muon-instrument-01"};
};

class IInstrumentServer {
 public:
  virtual ~IInstrumentServer() = default;
  virtual bool Start(std::string& error_out) = 0;
  virtual void Stop() = 0;
  virtual std::uint16_t bound_port() const noexcept = 0;
  virtual void PublishEvent(const InstrumentCloudEvent& ev) = 0;
};

std::unique_ptr<IInstrumentServer> MakeLibhvInstrumentServer(InstrumentServerConfig config,
                                                             InstrumentServerCallbacks callbacks);

}  // namespace muon::instrument
