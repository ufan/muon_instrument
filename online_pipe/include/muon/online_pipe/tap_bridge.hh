#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/pipeline/pipeline_compiler.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/telemetry.pb.h"

namespace muon::online_pipe {

struct TapBridgeStats {
  std::uint64_t dynamic_enables{0};
  std::uint64_t dynamic_disables{0};
  std::uint64_t samples_published{0};
  std::uint64_t samples_throttled{0};
  std::vector<std::string> active_stages;
};

/// Connects Backbone StatePublisher XPUB subscription hooks ("tap/pipeline/<stage_id>") and
/// ConfigureTap RPCs dynamically to CompiledPipeline::EnableTap / DisableTap without stalling.
class BackboneTapBridge {
 public:
  BackboneTapBridge(muon::backbone::StatePublisher& state_pub,
                    std::string run_id,
                    double default_max_hz = 30.0,
                    double default_max_mbps = 0.0);
  ~BackboneTapBridge();

  BackboneTapBridge(const BackboneTapBridge&) = delete;
  BackboneTapBridge& operator=(const BackboneTapBridge&) = delete;

  /// Must be called BEFORE state_pub.start() so XPUB subscription events are captured from tick 0.
  void InstallSubscriptionHook();

  /// Attaches a compiled pipeline before Run() and immediately activates any pre-subscribed taps.
  void AttachPipeline(muon::pipeline::CompiledPipeline& pipe);

  /// Detaches and cleanly disables all active taps before CompiledPipeline teardown.
  void DetachPipeline();

  /// Updates the active run identifier stamped into emitted PipelineTapSample messages.
  void SetRunId(std::string run_id);

  /// Handles ConfigureTap RPC dynamically enabling/disabling/throttling a stage tap.
  bool ConfigureTap(const muon::v1::ConfigureTapRequest& req,
                    muon::v1::CommandResponse& rep);

  /// Directly inspects an XPUB subscription event (also wired by InstallSubscriptionHook).
  void OnSubscriptionChanged(std::string_view topic_prefix, bool subscribed);

  /// Pins a pipeline stage tap at unthrottled cadence while stage recording is active
  /// so ITelemetrySink::OnTapFrame receives every batch without interrupting pubsub taps.
  [[nodiscard]] bool AcquireRecordingPin(std::string_view requested_stage_id,
                                         std::string& resolved_stage_id_out,
                                         std::string& error_out);
  void ReleaseRecordingPin(std::string_view resolved_stage_id);

  [[nodiscard]] TapBridgeStats Stats() const;

 private:
  struct Impl;
  std::shared_ptr<Impl> impl_;
};

}  // namespace muon::online_pipe
