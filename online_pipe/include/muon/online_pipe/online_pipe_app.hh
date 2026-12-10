#pragma once

#include <csignal>
#include <cstdint>
#include <string>
#include <vector>

#include "muon/backbone/backbone.hh"

namespace muon::online {

struct OnlinePipeConfig {
  std::string config_path{};
  std::vector<std::string> plugins{};
  std::string detector{};
  std::string site_config_dir{};
  std::string conditions_db_dir{};
  std::string qc_profile{"open_sky_bench"};
  std::string pedestal_csv{};
  std::string gain_csv{};
  std::string aux_input_csv{};
  std::string run_id{};
  std::string metrics_mode{};
  std::uint32_t workers{0};
  std::uint32_t telemetry_period_ms{200};

  std::string slab_endpoint{"ipc:///tmp/muon_daq_raw.ipc"};
  muon::bb::SlabTransportPattern pattern{muon::bb::SlabTransportPattern::PubSub};
  int rcvhwm{2048};
  std::size_t max_slab_queue_mb{64U};
  bool stop_on_eos{false};

  std::string state_pub_endpoint{"ipc:///tmp/muon_pipe_state.ipc"};
  std::string rpc_endpoint{"ipc:///tmp/muon_pipe_rpc.ipc"};
  std::string replay_rpc_endpoint{};
  std::string replay_state_endpoint{};
  std::string daq_state_endpoint{};

  std::string tracks_out_path{};
  std::vector<std::string> tracks_out_cols{};
  std::uint64_t tracks_max_segment_bytes{0ULL};
  std::uint32_t tracks_max_segment_seconds{0U};
  std::uint32_t tracks_max_retained_segments{0U};
  bool transform_spacepoints{false};
  std::string metrics_out_path{};
  double tap_default_max_hz{30.0};
  double tap_max_mbps{0.0};
  bool quiet{false};
  std::string log_file{};
  std::string log_level{"INFO"};
};

/// Registers all MuonCore built-in EDM columns and processing stages cleanly.
void RegisterOnlinePipeStages();

/// Executes the online pipeline until EOS (--stop-on-eos) or external stop callback/RPC.
[[nodiscard]] int RunOnlinePipeApp(const OnlinePipeConfig& cfg,
                                   const volatile std::sig_atomic_t* external_stop_flag,
                                   std::string& error_out);

}  // namespace muon::online
