#include "muon/online_pipe/online_pipe_app.hh"

#include <dlfcn.h>
#include <link.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <queue>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/backbone/logging.hh"
#include <nlohmann/json.hpp>
#include "muon/backbone/sd_notify.hh"
#include "muon/calibration/calibration_stages.hh"
#include "muon/conditions/v3/builtin_types.hh"
#include "muon/conditions/v3/provider.hh"
#include "muon/conditions/v3/types.hh"
#include "muon/edm/column_schema.hh"
#include "muon/io/data_sources.hh"
#include "muon/monitoring/monitoring_stages.hh"
#include "muon/online_pipe/frame_proto.hh"
#include "muon/online_pipe/slab_source.hh"
#include "muon/online_pipe/tap_bridge.hh"
#include "muon/online_pipe/telemetry_sink.hh"
#include "muon/online_pipe/track_sink.hh"
#include "muon/pipeline/pipeline_compiler.hh"
#include "muon/pipeline/stage_registry.hh"
#include "muon/preprocess/preprocess_stages.hh"
#include "muon/recon/recon_stages.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/telemetry.pb.h"

namespace muon::online_pipe {

namespace {

std::vector<std::filesystem::path> CollectRuntimeAnchorDirs(const void* sym_addr = nullptr) {
  std::vector<std::filesystem::path> anchors;
  auto push_unique = [&](const std::filesystem::path& p) {
    if (p.empty()) return;
    std::error_code ec;
    const auto norm = std::filesystem::weakly_canonical(p, ec);
    const auto& eff = ec ? p : norm;
    if (std::find(anchors.begin(), anchors.end(), eff) == anchors.end()) {
      anchors.push_back(eff);
    }
  };

  auto probe_dladdr = [&](const void* addr) {
    if (addr == nullptr) return;
    Dl_info dli{};
    if (::dladdr(addr, &dli) != 0 && dli.dli_fname != nullptr && dli.dli_fname[0] != '\0') {
      push_unique(std::filesystem::path(dli.dli_fname).parent_path());
    }
  };

  probe_dladdr(sym_addr);
  probe_dladdr(reinterpret_cast<const void*>(&RegisterOnlinePipeStages));
  probe_dladdr(reinterpret_cast<const void*>(&muon::qc::LoadQcProfile));

  // Also inspect loaded shared libraries via dl_iterate_phdr (immune to PLT stubs in callers)
  // so split-prefix or relocated libmuon_core_*.so / libmuon_online_pipe.so are always found.
  ::dl_iterate_phdr(
      [](struct ::dl_phdr_info* info, std::size_t /*size*/, void* data) -> int {
        if (info != nullptr && info->dlpi_name != nullptr && info->dlpi_name[0] != '\0') {
          const std::string_view sv(info->dlpi_name);
          if (sv.find("libmuon_") != std::string_view::npos) {
            auto* out = static_cast<std::vector<std::filesystem::path>*>(data);
            std::error_code ec;
            const auto dir = std::filesystem::path(sv).parent_path();
            if (!dir.empty()) {
              const auto norm = std::filesystem::weakly_canonical(dir, ec);
              const auto& eff = ec ? dir : norm;
              if (std::find(out->begin(), out->end(), eff) == out->end()) {
                out->push_back(eff);
              }
            }
          }
        }
        return 0;
      },
      &anchors);

  std::error_code ec;
  const auto exe_path = std::filesystem::read_symlink("/proc/self/exe", ec);
  if (!ec && !exe_path.empty()) {
    push_unique(exe_path.parent_path());
  }
  return anchors;
}

std::string ResolveInstalledCoreSubdir(std::string_view subdir,
                                       std::string_view env_var_name,
                                       std::string_view fallback_compile_dir = {}) {
  namespace fs = std::filesystem;
  std::error_code ec;
  if (!env_var_name.empty()) {
    if (const char* env_val = std::getenv(std::string(env_var_name).c_str());
        env_val != nullptr && env_val[0] != '\0') {
      if (fs::is_directory(env_val, ec)) {
        return std::string(env_val);
      }
    }
  }

  for (fs::path root : CollectRuntimeAnchorDirs()) {
    for (int d = 0; d < 6 && !root.empty(); ++d) {
      const fs::path cand = root / "share" / "muon_core" / std::string(subdir);
      if (fs::is_directory(cand, ec)) {
        const auto norm = fs::weakly_canonical(cand, ec);
        return (ec ? cand : norm).string();
      }
      const fs::path parent = root.parent_path();
      if (parent == root) break;
      root = parent;
    }
  }

  if (!fallback_compile_dir.empty() && fs::is_directory(fallback_compile_dir, ec)) {
    return std::string(fallback_compile_dir);
  }
  return std::string(fallback_compile_dir);
}

std::string ResolveEffectiveQcConfigsDir(const OnlinePipeConfig& cfg,
                                         std::string_view fallback_compile_dir) {
  if (!cfg.qc_configs_dir.empty()) {
    return cfg.qc_configs_dir;
  }
  return ResolveInstalledCoreSubdir("qc", "MUON_QC_CONFIGS_DIR", fallback_compile_dir);
}

#ifndef MUON_DEFAULT_TOPOLOGIES_DIR
#define MUON_DEFAULT_TOPOLOGIES_DIR ""
#endif

std::string ResolvePipelineConfigPath(const std::string& requested_path) {
  if (requested_path.empty()) {
    return {};
  }
  namespace fs = std::filesystem;
  std::error_code ec;
  const fs::path req(requested_path);
  if (fs::is_regular_file(req, ec)) {
    return requested_path;
  }
  // Bare topology filename (e.g. "T1_standard_muon.toml" or "T1_standard_muon"):
  // check MUON_TOPOLOGIES_DIR and <prefix>/share/muon_core/topologies/ before compile-time fallback.
  if (!req.has_parent_path()) {
    const std::string topo_dir = ResolveInstalledCoreSubdir(
        "topologies", "MUON_TOPOLOGIES_DIR", MUON_DEFAULT_TOPOLOGIES_DIR);
    if (!topo_dir.empty()) {
      const fs::path cand = fs::path(topo_dir) / req;
      if (fs::is_regular_file(cand, ec)) {
        return cand.string();
      }
      if (req.extension() != ".toml") {
        const fs::path cand_toml = fs::path(topo_dir) / (requested_path + ".toml");
        if (fs::is_regular_file(cand_toml, ec)) {
          return cand_toml.string();
        }
      }
    }
  }
  return requested_path;
}

std::string NormalizeRecFormat(std::string fmt, const std::string& path) {
  if (fmt.empty()) {
    fmt = std::filesystem::path(path).extension().string();
  }
  std::string out;
  out.reserve(fmt.size());
  for (const char ch : fmt) {
    if (ch != '.') {
      out.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(ch))));
    }
  }
  if (out.empty()) {
    out = "edm";
  }
  return out;
}

std::string ResolveCompiledStageId(const muon::pipeline::CompiledPipeline& pipe,
                                   std::string_view requested) {
  const auto& order = pipe.execution_order();
  for (const auto& id : order) {
    if (id == requested) {
      return id;
    }
  }
  if (requested == "cluster_finder" || requested == "cluster") {
    for (const auto& st : pipe.config().stages) {
      if (st.type == "StripClusterFinder" &&
          std::find(order.begin(), order.end(), st.id) != order.end()) {
        return st.id;
      }
    }
    for (const auto& id : order) {
      if (id == "strip_cluster") {
        return id;
      }
    }
  }
  return {};
}

std::uint64_t FileByteSizeOrZero(const std::string& path) {
  std::error_code ec;
  if (!path.empty() && std::filesystem::exists(path, ec)) {
    const auto sz = std::filesystem::file_size(path, ec);
    if (!ec) {
      return static_cast<std::uint64_t>(sz);
    }
  }
  return 0ULL;
}

struct StageRecordingSession {
  std::mutex mu;
  muon::v1::RecordStageStatus status;
  std::string compiled_stage_id;
  bool has_max_frames{false};
  std::uint64_t max_frames{0};
  std::shared_ptr<muon::pipeline::IDataSink> sink;
  bool opened{false};
};

class StageRecordingManager {
 public:
  StageRecordingManager(muon::pipeline::CompiledPipeline& pipe,
                        std::string run_id,
                        BackboneTapBridge* tap_bridge,
                        BackboneTelemetrySink* telemetry_sink,
                        muon::backbone::StatePublisher* state_pub)
      : pipe_(pipe),
        run_id_(std::move(run_id)),
        tap_bridge_(tap_bridge),
        telemetry_sink_(telemetry_sink),
        state_pub_(state_pub) {}

  ~StageRecordingManager() { ShutdownAll(); }

  void OnTapFrame(std::string_view stage_id, const muon::edm::FrameLease& lease) {
    if (!lease.valid()) {
      return;
    }
    std::vector<std::shared_ptr<StageRecordingSession>> matched;
    {
      std::lock_guard<std::mutex> lk(mu_);
      for (const auto& id : session_order_) {
        auto it = sessions_.find(id);
        if (it != sessions_.end() && it->second &&
            it->second->compiled_stage_id == stage_id &&
            it->second->status.active()) {
          matched.push_back(it->second);
        }
      }
    }
    for (const auto& sess : matched) {
      bool became_inactive = false;
      {
        std::lock_guard<std::mutex> slk(sess->mu);
        if (!sess->status.active() || !sess->sink || !sess->opened) {
          continue;
        }
        std::string err;
        if (!sess->sink->Consume(*lease, err)) {
          sess->status.set_ok(false);
          sess->status.set_active(false);
          sess->status.set_message(err.empty() ? "Consume failed" : err);
          std::string cerr;
          (void)sess->sink->Close(cerr);
          sess->opened = false;
          sess->sink.reset();
          became_inactive = true;
        } else {
          const auto fw = sess->status.frames_written() + 1ULL;
          sess->status.set_frames_written(fw);
          sess->status.set_bytes_written(
              std::max(sess->status.bytes_written(),
                       FileByteSizeOrZero(sess->status.output_path())));
          if (sess->has_max_frames && fw >= sess->max_frames) {
            std::string cerr;
            if (!sess->sink->Close(cerr)) {
              sess->status.set_ok(false);
              sess->status.set_message(cerr);
            } else {
              sess->status.set_message("completed max_frames");
            }
            sess->opened = false;
            sess->sink.reset();
            sess->status.set_active(false);
            sess->status.set_bytes_written(
                std::max(sess->status.bytes_written(),
                         FileByteSizeOrZero(sess->status.output_path())));
            became_inactive = true;
          }
        }
      }
      if (became_inactive) {
        {
          std::lock_guard<std::mutex> lk(mu_);
          pending_unpins_.push_back(sess->compiled_stage_id);
        }
        SyncActiveGauge();
        status_dirty_.store(true, std::memory_order_release);
      }
    }
  }

  muon::v1::RecordStageStatus HandleRecordStage(const muon::v1::RecordStageRequest& req) {
    muon::v1::RecordStageStatus out;
    if (!req.enable()) {
      std::shared_ptr<StageRecordingSession> target;
      std::string unpin_stage;
      {
        std::lock_guard<std::mutex> lk(mu_);
        if (!req.recording_id().empty()) {
          auto it = sessions_.find(req.recording_id());
          if (it != sessions_.end()) {
            target = it->second;
          }
        } else if (!req.stage_id().empty()) {
          const std::string cid = ResolveCompiledStageId(pipe_, req.stage_id());
          for (const auto& id : session_order_) {
            auto it = sessions_.find(id);
            if (it != sessions_.end() && it->second &&
                it->second->status.active() &&
                (it->second->status.stage_id() == req.stage_id() ||
                 (!cid.empty() && it->second->compiled_stage_id == cid))) {
              target = it->second;
              break;
            }
          }
        }
      }
      if (!target) {
        out.set_ok(false);
        out.set_message("recording not found");
        out.set_recording_id(req.recording_id());
        out.set_stage_id(req.stage_id());
        out.set_active(false);
        return out;
      }
      {
        std::lock_guard<std::mutex> slk(target->mu);
        if (target->status.active()) {
          target->status.set_active(false);
          if (target->sink && target->opened) {
            std::string cerr;
            if (!target->sink->Close(cerr)) {
              target->status.set_ok(false);
              target->status.set_message(cerr);
            } else {
              target->status.set_message("stopped");
            }
          }
          target->opened = false;
          target->sink.reset();
          target->status.set_bytes_written(
              std::max(target->status.bytes_written(),
                       FileByteSizeOrZero(target->status.output_path())));
          unpin_stage = target->compiled_stage_id;
        }
        out = target->status;
      }
      if (!unpin_stage.empty()) {
        ReleasePin(unpin_stage);
        SyncActiveGauge();
        PublishRecordingsSnapshot();
      }
      return out;
    }

    const std::string compiled_stage = ResolveCompiledStageId(pipe_, req.stage_id());
    if (compiled_stage.empty()) {
      out.set_ok(false);
      out.set_message("unknown or pruned stage '" + req.stage_id() + "'");
      out.set_recording_id(req.recording_id());
      out.set_stage_id(req.stage_id());
      return out;
    }
    if (req.output_path().empty()) {
      out.set_ok(false);
      out.set_message("output_path is required when enable=true");
      out.set_recording_id(req.recording_id());
      out.set_stage_id(req.stage_id());
      return out;
    }
    const std::string fmt = NormalizeRecFormat(req.format(), req.output_path());
    if (fmt != "edm" && fmt != "mcap" && fmt != "jsonl") {
      out.set_ok(false);
      out.set_message("unsupported recording format '" + fmt + "' (expected edm|mcap|jsonl)");
      out.set_recording_id(req.recording_id());
      out.set_stage_id(req.stage_id());
      return out;
    }

    std::vector<std::string> cols(req.columns().begin(), req.columns().end());
    std::error_code fs_ec;
    const auto parent = std::filesystem::path(req.output_path()).parent_path();
    if (!parent.empty()) {
      std::filesystem::create_directories(parent, fs_ec);
    }
    auto sink = MakePipelineFileSink(req.output_path(), fmt, run_id_, cols);
    std::string open_err;
    if (!sink || !sink->Open(pipe_.schema(), open_err)) {
      out.set_ok(false);
      out.set_message(open_err.empty() ? "failed to open stage recording sink" : open_err);
      out.set_recording_id(req.recording_id());
      out.set_stage_id(compiled_stage);
      out.set_output_path(req.output_path());
      out.set_format(fmt);
      return out;
    }

    std::string rec_id = req.recording_id();
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (rec_id.empty()) {
        rec_id = "rec_" + compiled_stage + "_" + std::to_string(next_seq_++);
      } else {
        auto existing = sessions_.find(rec_id);
        if (existing != sessions_.end() && existing->second &&
            existing->second->status.active()) {
          std::string cerr;
          (void)sink->Close(cerr);
          out.set_ok(false);
          out.set_message("recording_id '" + rec_id + "' is already active");
          out.set_recording_id(rec_id);
          out.set_stage_id(compiled_stage);
          return out;
        }
      }
    }

    std::string pin_err;
    if (!AcquirePin(compiled_stage, pin_err)) {
      std::string cerr;
      (void)sink->Close(cerr);
      out.set_ok(false);
      out.set_message(pin_err.empty() ? "failed to pin pipeline stage tap" : pin_err);
      out.set_recording_id(rec_id);
      out.set_stage_id(compiled_stage);
      return out;
    }

    auto sess = std::make_shared<StageRecordingSession>();
    sess->compiled_stage_id = compiled_stage;
    sess->has_max_frames = req.has_max_frames() && req.max_frames() > 0U;
    sess->max_frames = req.has_max_frames() ? req.max_frames() : 0U;
    sess->sink = std::move(sink);
    sess->opened = true;
    sess->status.set_ok(true);
    sess->status.set_message("recording");
    sess->status.set_recording_id(rec_id);
    sess->status.set_stage_id(compiled_stage);
    sess->status.set_output_path(req.output_path());
    sess->status.set_format(fmt);
    sess->status.set_active(true);
    sess->status.set_frames_written(0ULL);
    sess->status.set_bytes_written(FileByteSizeOrZero(req.output_path()));

    {
      std::lock_guard<std::mutex> lk(mu_);
      if (sessions_.find(rec_id) == sessions_.end()) {
        session_order_.push_back(rec_id);
      }
      sessions_[rec_id] = sess;
      out = sess->status;
    }

    SyncActiveGauge();
    PublishRecordingsSnapshot();
    return out;
  }

  muon::v1::GetRecordingsResponse SnapshotRecordings() const {
    muon::v1::GetRecordingsResponse rep;
    std::vector<std::shared_ptr<StageRecordingSession>> ordered;
    {
      std::lock_guard<std::mutex> lk(mu_);
      ordered.reserve(session_order_.size());
      for (const auto& id : session_order_) {
        auto it = sessions_.find(id);
        if (it != sessions_.end() && it->second) {
          ordered.push_back(it->second);
        }
      }
    }
    for (const auto& sess : ordered) {
      std::lock_guard<std::mutex> slk(sess->mu);
      if (sess->status.active()) {
        sess->status.set_bytes_written(
            std::max(sess->status.bytes_written(),
                     FileByteSizeOrZero(sess->status.output_path())));
      }
      *rep.add_recordings() = sess->status;
    }
    return rep;
  }

  void ServicePeriodic() {
    std::vector<std::string> to_unpin;
    {
      std::lock_guard<std::mutex> lk(mu_);
      to_unpin.swap(pending_unpins_);
    }
    for (const auto& st : to_unpin) {
      ReleasePin(st);
    }
    if (!to_unpin.empty()) {
      SyncActiveGauge();
    }
    if (status_dirty_.exchange(false, std::memory_order_acq_rel)) {
      PublishRecordingsSnapshot();
    }
  }

  void ShutdownAll() {
    std::vector<std::shared_ptr<StageRecordingSession>> ordered;
    std::vector<std::string> unpins;
    {
      std::lock_guard<std::mutex> lk(mu_);
      for (const auto& id : session_order_) {
        auto it = sessions_.find(id);
        if (it != sessions_.end() && it->second) {
          ordered.push_back(it->second);
        }
      }
      unpins.swap(pending_unpins_);
    }
    bool changed = false;
    for (const auto& sess : ordered) {
      std::lock_guard<std::mutex> slk(sess->mu);
      if (sess->status.active()) {
        sess->status.set_active(false);
        if (sess->sink && sess->opened) {
          std::string cerr;
          if (!sess->sink->Close(cerr)) {
            sess->status.set_ok(false);
            sess->status.set_message(cerr);
          }
        }
        sess->opened = false;
        sess->sink.reset();
        sess->status.set_bytes_written(
            std::max(sess->status.bytes_written(),
                     FileByteSizeOrZero(sess->status.output_path())));
        unpins.push_back(sess->compiled_stage_id);
        changed = true;
      }
    }
    for (const auto& st : unpins) {
      ReleasePin(st);
    }
    if (telemetry_sink_ != nullptr) {
      telemetry_sink_->SetActiveRecordings(0U);
    }
    if (changed) {
      PublishRecordingsSnapshot();
    }
  }

 private:
  bool AcquirePin(const std::string& compiled_stage, std::string& error_out) {
    if (tap_bridge_ != nullptr) {
      std::string unused;
      return tap_bridge_->AcquireRecordingPin(compiled_stage, unused, error_out);
    }
    std::lock_guard<std::mutex> plk(pin_mu_);
    auto& cnt = fallback_pins_[compiled_stage];
    if (cnt == 0U) {
      if (!pipe_.EnableTap(
              compiled_stage, 1.0e7,
              [](std::string_view, const muon::edm::FrameLease&) {},
              error_out)) {
        return false;
      }
    }
    ++cnt;
    return true;
  }

  void ReleasePin(const std::string& compiled_stage) {
    if (tap_bridge_ != nullptr) {
      tap_bridge_->ReleaseRecordingPin(compiled_stage);
      return;
    }
    std::lock_guard<std::mutex> plk(pin_mu_);
    auto it = fallback_pins_.find(compiled_stage);
    if (it != fallback_pins_.end()) {
      if (it->second <= 1U) {
        fallback_pins_.erase(it);
        (void)pipe_.DisableTap(compiled_stage);
      } else {
        --it->second;
      }
    }
  }

  void SyncActiveGauge() {
    if (telemetry_sink_ == nullptr) {
      return;
    }
    std::uint32_t cnt = 0U;
    std::lock_guard<std::mutex> lk(mu_);
    for (const auto& kv : sessions_) {
      if (kv.second && kv.second->status.active()) {
        ++cnt;
      }
    }
    telemetry_sink_->SetActiveRecordings(cnt);
  }

  void PublishRecordingsSnapshot() {
    if (state_pub_ == nullptr || !state_pub_->is_running()) {
      return;
    }
    (void)state_pub_->publish_proto("state/pipeline/recordings", SnapshotRecordings());
  }

  muon::pipeline::CompiledPipeline& pipe_;
  std::string run_id_;
  BackboneTapBridge* tap_bridge_{nullptr};
  BackboneTelemetrySink* telemetry_sink_{nullptr};
  muon::backbone::StatePublisher* state_pub_{nullptr};

  mutable std::mutex mu_;
  std::vector<std::string> session_order_;
  std::unordered_map<std::string, std::shared_ptr<StageRecordingSession>> sessions_;
  std::vector<std::string> pending_unpins_;
  std::uint64_t next_seq_{1};
  std::atomic<bool> status_dirty_{false};

  std::mutex pin_mu_;
  std::unordered_map<std::string, std::uint32_t> fallback_pins_;
};

struct BuiltinCategoryMap {
  std::mutex mu;
  std::unordered_map<std::string, std::string> categories;
};

BuiltinCategoryMap& BuiltinStageCategories() {
  static BuiltinCategoryMap inst;
  return inst;
}

std::string EscapeTomlBasicString(std::string_view s) {
  std::string out;
  out.reserve(s.size() + 2U);
  for (char ch : s) {
    if (ch == '\\') {
      out += "\\\\";
    } else if (ch == '"') {
      out += "\\\"";
    } else if (ch == '\n') {
      out += "\\n";
    } else if (ch == '\r') {
      out += "\\r";
    } else if (ch == '\t') {
      out += "\\t";
    } else {
      out.push_back(ch);
    }
  }
  return out;
}

std::string FormatParamsToml(const muon::pipeline::StageParamMap& params) {
  const auto& raw = params.raw();
  if (raw.empty()) {
    return {};
  }
  std::map<std::string, std::string> sorted(raw.begin(), raw.end());
  std::ostringstream oss;
  for (const auto& kv : sorted) {
    oss << kv.first << " = ";
    const std::string& v = kv.second;
    if (v == "true" || v == "false") {
      oss << v;
    } else if (!v.empty()) {
      char* end_int = nullptr;
      (void)std::strtoll(v.c_str(), &end_int, 10);
      if (end_int != v.c_str() && *end_int == '\0') {
        oss << v;
      } else {
        char* end_flt = nullptr;
        const double dv = std::strtod(v.c_str(), &end_flt);
        if (end_flt != v.c_str() && *end_flt == '\0' && std::isfinite(dv)) {
          oss << v;
        } else {
          oss << "\"" << EscapeTomlBasicString(v) << "\"";
        }
      }
    } else {
      oss << "\"\"";
    }
    oss << "\n";
  }
  return oss.str();
}

void PopulateStagePortProto(const muon::pipeline::StagePortSpec& src,
                            muon::v1::StagePortSpecProto& dst) {
  dst.set_port_name(src.port);
  dst.set_edm_type(src.type_name);
  dst.set_direction(src.is_output ? "out" : "in");
  dst.set_optional(!src.required);
}

std::vector<std::string> ComputeEffectiveOut0Cols(const OnlinePipeConfig& cfg,
                                                  const muon::pipeline::PipelineConfig& pcfg) {
  std::vector<std::string> effective_out0_cols;
  if (!cfg.tracks_out_cols.empty()) {
    if (!(cfg.tracks_out_cols.size() == 1U && cfg.tracks_out_cols[0] == "all")) {
      effective_out0_cols = cfg.tracks_out_cols;
    }
  } else if (!pcfg.outputs.empty() && !pcfg.outputs[0].columns.empty()) {
    effective_out0_cols = pcfg.outputs[0].columns;
  } else {
    effective_out0_cols = {"events", "tracks", "tracks.world"};
  }
  return effective_out0_cols;
}

bool PreparePipelineConfigAndOptions(const OnlinePipeConfig& cfg,
                                     muon::pipeline::PipelineConfig& pcfg,
                                     muon::pipeline::CompileOptions& opts,
                                     std::vector<std::string>& effective_out0_cols_out,
                                     std::string& error_out) {
  if (pcfg.sources.empty()) {
    error_out = "pipeline TOML has zero [[sources]]";
    return false;
  }

  if (!cfg.aux_input_csv.empty()) {
    bool updated = false;
    for (auto& s : pcfg.sources) {
      if (s.kind == "aux_csv" || s.id == "aux") {
        s.path = cfg.aux_input_csv;
        updated = true;
      }
    }
    if (!updated) {
      muon::pipeline::SourceSpec aux_sp;
      aux_sp.id = "aux";
      aux_sp.kind = "aux_csv";
      aux_sp.path = cfg.aux_input_csv;
      aux_sp.loop = true;
      pcfg.sources.push_back(std::move(aux_sp));
    }
  }

  opts = muon::pipeline::CompileOptions{};
  opts.extra_plugins = cfg.plugins;
  if (cfg.workers > 0U) {
    opts.override_workers = cfg.workers;
  }
  if (!cfg.metrics_mode.empty()) {
    muon::pipeline::MetricsMode mode{};
    if (!muon::pipeline::ParseMetricsMode(cfg.metrics_mode, mode)) {
      error_out = "invalid --metrics mode '" + cfg.metrics_mode + "'";
      return false;
    }
    opts.override_metrics = mode;
  }

  auto resolve_pkg_dir = [&](std::string_view det_name) -> std::string {
    std::error_code ec;
    auto probe = [&](std::filesystem::path root) -> std::string {
      for (int d = 0; d < 8 && !root.empty(); ++d) {
        for (const char* rel : {"share/muon_core/conditions",
                                "sysroot/usr/share/muon_core/conditions",
                                "core/configs/conditions",
                                "src/core/configs/conditions"}) {
          const auto cand = root / rel / std::string(det_name);
          if (std::filesystem::is_regular_file(cand / "condition_package.toml", ec)) {
            return cand.string();
          }
        }
        const auto parent = root.parent_path();
        if (parent == root) break;
        root = parent;
      }
      return {};
    };
    if (!cfg.topology_base_dir.empty()) {
      auto p = probe(cfg.topology_base_dir);
      if (!p.empty()) return p;
    }
    if (!cfg.config_path.empty()) {
      auto p = probe(std::filesystem::path(cfg.config_path).parent_path());
      if (!p.empty()) return p;
    }
    for (const auto& anchor : CollectRuntimeAnchorDirs()) {
      auto p = probe(anchor);
      if (!p.empty()) return p;
    }
    return probe(std::filesystem::current_path(ec));
  };

  {
    auto binding = pcfg.conditions.binding;
    if (cfg.allow_replay_conditions_mode) {
      binding.mode = muon::conditions::v3::ConditionsRuntimeMode::kImmutableSnapshot;
      binding.live_lock_to_online = false;
      if (!cfg.replay_condition_set.empty()) {
        binding.spec.defaults.condition_set = cfg.replay_condition_set;
        binding.spec.defaults.timeline.clear();
      }
      if (!cfg.replay_eval_mode.empty()) {
        muon::conditions::v3::ConditionsEvalMode em{};
        if (muon::conditions::v3::ParseConditionsEvalMode(cfg.replay_eval_mode, em)) {
          binding.spec.defaults.eval_mode = em;
        }
      }
      for (const auto& ov : cfg.replay_overlay_db_paths) {
        if (!ov.empty()) binding.candidate_overlay_paths.push_back(ov);
      }
    } else {
      binding.mode = muon::conditions::v3::ConditionsRuntimeMode::kLiveWalWatch;
      binding.live_lock_to_online = true;
      binding.spec.defaults.condition_set = muon::conditions::v3::kConditionSetLiveOnline;
      binding.spec.defaults.timeline.clear();
      binding.spec.defaults.eval_mode = muon::conditions::v3::ConditionsEvalMode::kStepHold;
    }

    auto clear_default_sources = [&]() {
      if (!binding.spec.defaults.source.empty()) {
        binding.spec.sources.erase(binding.spec.defaults.source);
        binding.spec.defaults.source.clear();
      }
      binding.spec.sources.erase("base");
    };

    if (!cfg.conditions_db_dir.empty()) {
      const std::filesystem::path p(cfg.conditions_db_dir);
      if (p.extension() == ".db") {
        binding.db_path = p.string();
      } else {
        binding.db_path = (p / "conditions.db").string();
      }
      binding.package_dir.reset();
      clear_default_sources();
    } else if (!cfg.detector.empty()) {
      const auto pdir = resolve_pkg_dir(cfg.detector);
      if (!pdir.empty()) {
        binding.package_dir = pdir;
        binding.db_path.reset();
        clear_default_sources();
      }
    } else if (!cfg.site_config_dir.empty()) {
      const auto base_name = std::filesystem::path(cfg.site_config_dir).filename().string();
      const auto pdir = resolve_pkg_dir(base_name.empty() ? std::string_view("shentie")
                                                          : std::string_view(base_name));
      if (!pdir.empty()) {
        binding.package_dir = pdir;
        binding.db_path.reset();
        clear_default_sources();
      }
    }
    if (!cfg.pedestal_csv.empty()) {
      binding.cli_overrides.push_back(std::string(muon::conditions::v3::PlanarPedestal::kTypeId) +
                                      "=" + cfg.pedestal_csv);
    }
    if (!cfg.run_id.empty()) {
      binding.run_id = cfg.run_id;
    }
    opts.override_conditions_binding = std::move(binding);
  }
  if (!cfg.run_id.empty()) {
    auto cb = pcfg.conditions;
    cb.run_id = cfg.run_id;
    opts.override_conditions = std::move(cb);
  }

  effective_out0_cols_out = ComputeEffectiveOut0Cols(cfg, pcfg);

  auto has_col = [](const std::vector<std::string>& cols, std::string_view target) {
    return std::find(cols.begin(), cols.end(), target) != cols.end();
  };
  bool need_sp_world = cfg.transform_spacepoints || effective_out0_cols_out.empty() ||
                       has_col(effective_out0_cols_out, "spacepoints.world");
  if (!need_sp_world) {
    for (std::size_t oi = 1U; oi < pcfg.outputs.size(); ++oi) {
      if (pcfg.outputs[oi].kind != "memory" && !pcfg.outputs[oi].path.empty() &&
          (pcfg.outputs[oi].columns.empty() ||
           has_col(pcfg.outputs[oi].columns, "spacepoints.world"))) {
        need_sp_world = true;
        break;
      }
    }
  }
  if (!need_sp_world) {
    for (auto& st : pcfg.stages) {
      if (st.type == "SiteFrameTransformer" && !st.params.Has("transform_spacepoints")) {
        st.params.Set("transform_spacepoints", "false");
      }
    }
  }
  return true;
}

std::string FindCycleParticipantStageId(const muon::pipeline::PipelineConfig& pcfg) {
  std::unordered_map<std::string, std::size_t> stage_idx;
  for (std::size_t i = 0; i < pcfg.stages.size(); ++i) {
    if (!pcfg.stages[i].id.empty()) {
      stage_idx.emplace(pcfg.stages[i].id, i);
    }
  }
  std::vector<std::vector<std::size_t>> succs(pcfg.stages.size());
  std::vector<std::size_t> indeg(pcfg.stages.size(), 0U);
  for (std::size_t i = 0; i < pcfg.stages.size(); ++i) {
    std::vector<std::string> from_list = pcfg.stages[i].from;
    if (from_list.empty() && i > 0U) {
      from_list = {pcfg.stages[i - 1U].id};
    }
    for (const auto& up : from_list) {
      auto it = stage_idx.find(up);
      if (it != stage_idx.end()) {
        succs[it->second].push_back(i);
        ++indeg[i];
      }
    }
  }
  std::queue<std::size_t> q;
  for (std::size_t i = 0; i < pcfg.stages.size(); ++i) {
    if (indeg[i] == 0U) q.push(i);
  }
  while (!q.empty()) {
    const std::size_t cur = q.front();
    q.pop();
    for (std::size_t nxt : succs[cur]) {
      if (--indeg[nxt] == 0U) q.push(nxt);
    }
  }
  for (std::size_t i = 0; i < pcfg.stages.size(); ++i) {
    if (indeg[i] > 0U) {
      return pcfg.stages[i].id;
    }
  }
  return {};
}

std::string ExtractDiagnosticStageId(const muon::pipeline::PipelineConfig& pcfg,
                                     std::string_view err_msg) {
  for (const auto& sc : pcfg.stages) {
    if (sc.id.empty()) continue;
    const std::string p1 = "stage '" + sc.id + "'";
    const std::string p2 = "Stage '" + sc.id + "'";
    const std::string p3 = "writer '" + sc.id + "'";
    if (err_msg.find(p1) != std::string_view::npos ||
        err_msg.find(p2) != std::string_view::npos ||
        err_msg.find(p3) != std::string_view::npos) {
      return sc.id;
    }
  }
  if (err_msg.find("cycle") != std::string_view::npos ||
      err_msg.find("Cycle") != std::string_view::npos) {
    const std::string cyc = FindCycleParticipantStageId(pcfg);
    if (!cyc.empty()) return cyc;
  }
  for (const auto& sc : pcfg.stages) {
    if (!sc.id.empty() && err_msg.find("'" + sc.id + "'") != std::string_view::npos) {
      return sc.id;
    }
  }
  return {};
}

bool IsConfigPathWritable(const std::string& path_str) {
  if (path_str.empty()) {
    return false;
  }
  namespace fs = std::filesystem;
  std::error_code ec;
  const fs::path p(path_str);
  if (fs::exists(p, ec)) {
    return ::access(p.c_str(), W_OK) == 0;
  }
  fs::path parent = p.parent_path();
  if (parent.empty()) {
    parent = ".";
  }
  return fs::exists(parent, ec) && (::access(parent.c_str(), W_OK) == 0);
}

bool AtomicWriteTextFile(const std::string& path_str,
                         std::string_view content,
                         std::string& error_out) {
  namespace fs = std::filesystem;
  const fs::path target(path_str);
  const fs::path tmp = target.string() + ".reload." + std::to_string(::getpid()) + ".tmp";
  {
    std::ofstream ofs(tmp, std::ios::binary | std::ios::trunc);
    if (!ofs.is_open()) {
      error_out = "failed to open temp file for writing: " + tmp.string();
      return false;
    }
    ofs.write(content.data(), static_cast<std::streamsize>(content.size()));
    ofs.flush();
    if (!ofs.good()) {
      ofs.close();
      std::error_code rm_ec;
      fs::remove(tmp, rm_ec);
      error_out = "failed while writing temp topology file: " + tmp.string();
      return false;
    }
  }
  std::error_code ren_ec;
  fs::rename(tmp, target, ren_ec);
  if (ren_ec) {
    std::error_code rm_ec;
    fs::remove(tmp, rm_ec);
    error_out = "failed to rename temp topology file onto '" + path_str + "': " + ren_ec.message();
    return false;
  }
  return true;
}

}  // namespace

void RegisterOnlinePipeStages() {
  static const bool kRegistered = []() {
    auto& cmap = BuiltinStageCategories();
    std::lock_guard<std::mutex> lk(cmap.mu);
    for (const char* t : {
             "Fx3PacketFramer", "Adas1128Decoder", "PedestalSubtractor", "CommonModeFilter",
             "GasGainNormalizer", "ZeroSuppressor", "DirectChannelMapper", "MuxStripResolver",
             "HitCombiner"}) {
      cmap.categories.emplace(t, "preprocess");
    }
    for (const char* t : {
             "StripClusterFinder", "ClusterCentroidFitter", "TriggerEventBuilder",
             "LayerSpacePointBuilder", "PlanarSpacePointBuilder", "LinearTrackFitter",
             "RansacWeightedTrackFitter", "SiteFrameTransformer", "MultiSourceSynchronizer"}) {
      cmap.categories.emplace(t, "recon");
    }
    cmap.categories.emplace("PedestalCalibrator", "calibration");
    cmap.categories.emplace("DqmMonitorStage", "monitoring");

    auto record_new = [&](const char* cat) {
      for (const auto& d : muon::pipeline::StageRegistry::Instance().ListDescriptors()) {
        if (cmap.categories.find(d.type) == cmap.categories.end()) {
          cmap.categories.emplace(d.type, cat);
        }
      }
    };

    muon::edm::RegisterBuiltinEdmColumns();
    muon::preprocess::RegisterPreprocessStages();
    record_new("preprocess");
    muon::recon::RegisterReconStages();
    record_new("recon");
    muon::calibration::RegisterCalibrationStages();
    record_new("calibration");
    muon::monitoring::RegisterMonitoringStages();
    record_new("monitoring");
    return true;
  }();
  (void)kRegistered;
}

void PopulateStageCatalog(
    google::protobuf::RepeatedPtrField<muon::v1::StageCatalogEntryProto>* out) {
  if (out == nullptr) {
    return;
  }
  RegisterOnlinePipeStages();
  out->Clear();

  std::unordered_map<std::string, std::string> known_cats;
  {
    auto& cmap = BuiltinStageCategories();
    std::lock_guard<std::mutex> lk(cmap.mu);
    known_cats = cmap.categories;
  }

  const auto descs = muon::pipeline::StageRegistry::Instance().ListDescriptors();
  for (const auto& d : descs) {
    auto* entry = out->Add();
    entry->set_stage_type(d.type);
    const auto cit = known_cats.find(d.type);
    if (cit != known_cats.end()) {
      entry->set_category(cit->second);
      entry->set_is_plugin(false);
    } else {
      entry->set_category("plugin");
      entry->set_is_plugin(true);
    }
    entry->set_description(d.description);
    entry->set_default_params_toml("");
    if (!d.param_schema.json_schema.empty() || !d.param_schema.defaults_json.empty()) {
      auto* ps = entry->mutable_param_schema();
      ps->set_schema_json(d.param_schema.json_schema);
      ps->set_default_json(d.param_schema.defaults_json);
      ps->set_default_toml(d.param_schema.ui_schema_json);
    }
    for (const auto& p : d.ports) {
      PopulateStagePortProto(p, *entry->add_ports());
    }
  }
}

void ExtractCompiledTopologyGraph(
    const muon::pipeline::CompiledPipeline& pipe,
    google::protobuf::RepeatedPtrField<muon::v1::TopologyNodeProto>* nodes_out,
    google::protobuf::RepeatedPtrField<muon::v1::TopologyEdgeProto>* edges_out) {
  if (nodes_out != nullptr) nodes_out->Clear();
  if (edges_out != nullptr) edges_out->Clear();

  const auto& pcfg = pipe.config();
  const auto& order = pipe.execution_order();
  auto& reg = muon::pipeline::StageRegistry::Instance();

  std::unordered_map<std::string, std::size_t> cfg_idx_by_id;
  for (std::size_t i = 0; i < pcfg.stages.size(); ++i) {
    cfg_idx_by_id[pcfg.stages[i].id] = i;
  }

  struct StageNodeMeta {
    muon::pipeline::StageConfig cfg;
    muon::pipeline::StageDescriptor desc;
    std::vector<std::string> resolved_from;
  };
  std::unordered_map<std::string, StageNodeMeta> kept_meta;
  kept_meta.reserve(order.size());

  struct TagWriter {
    std::string stage_id;
    std::string port_name;
    std::string edm_type;
  };
  std::unordered_map<std::string, TagWriter> tag_writers;

  for (const auto& sid : order) {
    const auto it = cfg_idx_by_id.find(sid);
    if (it == cfg_idx_by_id.end()) continue;
    const std::size_t raw_i = it->second;
    const auto& sc = pcfg.stages[raw_i];
    muon::pipeline::StageDescriptor desc{};
    if (auto inst = reg.Create(sc.type)) {
      desc = inst->Describe();
    }

    if (nodes_out != nullptr) {
      auto* node = nodes_out->Add();
      node->set_stage_id(sc.id);
      node->set_stage_type(sc.type);
      node->set_params_toml(FormatParamsToml(sc.params));
      for (const auto& p : desc.ports) {
        PopulateStagePortProto(p, *node->add_ports());
      }
    }

    for (const auto& p : desc.ports) {
      if (p.is_output) {
        const std::string tag = muon::pipeline::ResolveEffectivePortTag(sc, desc, p.port);
        tag_writers[tag] = TagWriter{sc.id, p.port, p.type_name};
      }
    }

    StageNodeMeta meta{};
    meta.cfg = sc;
    meta.desc = std::move(desc);
    if (!sc.from.empty()) {
      meta.resolved_from = sc.from;
    } else if (raw_i == 0U && !pcfg.sources.empty()) {
      meta.resolved_from = {pcfg.sources[0].id};
    } else if (raw_i > 0U) {
      meta.resolved_from = {pcfg.stages[raw_i - 1U].id};
    }
    kept_meta.emplace(sid, std::move(meta));
  }

  if (edges_out == nullptr) {
    return;
  }

  for (const auto& sid : order) {
    const auto mit = kept_meta.find(sid);
    if (mit == kept_meta.end()) continue;
    const auto& sc = mit->second.cfg;
    const auto& desc = mit->second.desc;

    std::unordered_set<std::string> connected_upstreams;
    for (const auto& p : desc.ports) {
      if (p.is_output) continue;
      const std::string tag = muon::pipeline::ResolveEffectivePortTag(sc, desc, p.port);
      const auto wit = tag_writers.find(tag);
      if (wit != tag_writers.end() && wit->second.stage_id != sid) {
        auto* edge = edges_out->Add();
        edge->set_from_stage(wit->second.stage_id);
        edge->set_from_port(wit->second.port_name);
        edge->set_to_stage(sid);
        edge->set_to_port(p.port);
        edge->set_column_tag(tag);
        edge->set_edm_type(!p.type_name.empty() ? p.type_name : wit->second.edm_type);
        connected_upstreams.insert(wit->second.stage_id);
      }
    }

    // Preserve explicit DAG ordering edges when an upstream stage has no direct typed port into sid.
    for (const auto& up : mit->second.resolved_from) {
      if (kept_meta.count(up) > 0U && connected_upstreams.count(up) == 0U && up != sid) {
        auto* edge = edges_out->Add();
        edge->set_from_stage(up);
        edge->set_from_port("");
        edge->set_to_stage(sid);
        edge->set_to_port("");
        edge->set_column_tag("");
        edge->set_edm_type("");
      }
    }
  }
}

void BuildPipelineTopologySnapshot(const muon::pipeline::CompiledPipeline& pipe,
                                   std::string_view raw_topology_toml,
                                   bool active_run,
                                   std::string_view active_mode,
                                   muon::v1::PipelineTopologySnapshot& out) {
  out.Clear();
  out.set_pipeline_name(pipe.config().name);
  out.set_topology_toml(std::string(raw_topology_toml));
  out.set_active_run(active_run);
  out.set_active_mode(active_mode.empty() ? (active_run ? "live_daq" : "idle")
                                          : std::string(active_mode));
  ExtractCompiledTopologyGraph(pipe, out.mutable_nodes(), out.mutable_edges());
  PopulateStageCatalog(out.mutable_catalog());
}

bool ValidatePipelineTopologyToml(
    std::string_view topology_toml,
    const OnlinePipeConfig& app_cfg,
    const std::string& base_dir,
    muon::v1::ValidateTopologyResponse& out,
    std::unique_ptr<muon::pipeline::CompiledPipeline>* compiled_out) {
  RegisterOnlinePipeStages();
  out.Clear();

  const bool all_ws = std::all_of(topology_toml.begin(), topology_toml.end(), [](char c) {
    return std::isspace(static_cast<unsigned char>(c)) != 0;
  });
  if (all_ws) {
    out.set_valid(false);
    auto* d = out.add_diagnostics();
    d->set_severity("ERROR");
    d->set_message("topology_toml is empty");
    auto* sd = out.add_structured_diagnostics();
    sd->set_severity(muon::v1::DIAGNOSTIC_SEVERITY_ERROR);
    sd->set_code("EMPTY_TOPOLOGY");
    sd->set_field_path("topology_toml");
    sd->set_message(d->message());
    return false;
  }

  muon::pipeline::PipelineConfig pcfg;
  std::string err;
  if (!muon::pipeline::LoadPipelineConfigFromTomlString(topology_toml, base_dir, pcfg, err)) {
    out.set_valid(false);
    auto* d = out.add_diagnostics();
    d->set_severity("ERROR");
    d->set_message(err);
    auto* sd = out.add_structured_diagnostics();
    sd->set_severity(muon::v1::DIAGNOSTIC_SEVERITY_ERROR);
    sd->set_code("TOPOLOGY_PARSE_ERROR");
    sd->set_field_path("topology_toml");
    sd->set_message(err);
    return false;
  }
  out.set_pipeline_name(pcfg.name);

  if (pcfg.stages.empty()) {
    out.set_valid(false);
    auto* d = out.add_diagnostics();
    d->set_severity("ERROR");
    d->set_message("PipelineConfig has no [[stages]]");
    auto* sd = out.add_structured_diagnostics();
    sd->set_severity(muon::v1::DIAGNOSTIC_SEVERITY_ERROR);
    sd->set_code("NO_STAGES");
    sd->set_field_path("stages");
    sd->set_message(d->message());
    return false;
  }

  // Validate individual stage parameter schemas via Muon::Component StageRegistry.
  {
    auto& reg = muon::pipeline::StageRegistry::Instance();
    bool schema_err = false;
    for (const auto& sc : pcfg.stages) {
      std::vector<muon::component::Diagnostic> pdiags;
      (void)reg.ValidateStageParams(sc.type, sc.params, sc.id, pdiags);
      for (const auto& pd : pdiags) {
        auto* sd = out.add_structured_diagnostics();
        sd->set_severity(pd.severity == muon::component::DiagnosticSeverity::kError
                             ? muon::v1::DIAGNOSTIC_SEVERITY_ERROR
                             : (pd.severity == muon::component::DiagnosticSeverity::kWarning
                                    ? muon::v1::DIAGNOSTIC_SEVERITY_WARNING
                                    : muon::v1::DIAGNOSTIC_SEVERITY_INFO));
        sd->set_code(pd.code);
        sd->set_component_id(pd.subject_id.empty() ? sc.id : pd.subject_id);
        sd->set_field_path(pd.field_path);
        sd->set_message(pd.message);
        if (pd.severity == muon::component::DiagnosticSeverity::kError) {
          schema_err = true;
          auto* d = out.add_diagnostics();
          d->set_severity("ERROR");
          d->set_stage_id(sc.id);
          d->set_message(pd.message);
        }
      }
    }
    if (schema_err) {
      out.set_valid(false);
      return false;
    }
  }

  muon::pipeline::CompileOptions opts;
  std::vector<std::string> effective_out0_cols;
  if (!PreparePipelineConfigAndOptions(app_cfg, pcfg, opts, effective_out0_cols, err)) {
    out.set_valid(false);
    auto* d = out.add_diagnostics();
    d->set_severity("ERROR");
    d->set_message(err);
    auto* sd = out.add_structured_diagnostics();
    sd->set_severity(muon::v1::DIAGNOSTIC_SEVERITY_ERROR);
    sd->set_code("PIPELINE_OPTIONS_ERROR");
    sd->set_message(err);
    return false;
  }

  std::unique_ptr<muon::pipeline::CompiledPipeline> compiled;
  if (!muon::pipeline::PipelineCompiler::Compile(pcfg, opts, compiled, err) || !compiled) {
    out.set_valid(false);
    auto* d = out.add_diagnostics();
    d->set_severity("ERROR");
    const std::string sid = ExtractDiagnosticStageId(pcfg, err);
    d->set_stage_id(sid);
    d->set_message(err.empty() ? "PipelineCompiler::Compile failed" : err);
    auto* sd = out.add_structured_diagnostics();
    sd->set_severity(muon::v1::DIAGNOSTIC_SEVERITY_ERROR);
    sd->set_code("PIPELINE_COMPILE_ERROR");
    sd->set_component_id(sid);
    sd->set_message(d->message());
    return false;
  }

  out.set_valid(true);
  out.set_pipeline_name(compiled->config().name);
  ExtractCompiledTopologyGraph(
      *compiled, out.mutable_resolved_nodes(), out.mutable_resolved_edges());

  // Non-fatal warnings: leaf stages whose outputs are not referenced by any [[outputs]] sink.
  if (compiled->active_output_stages().size() > 1U && !compiled->config().outputs.empty()) {
    std::unordered_set<std::string> output_targets;
    for (const auto& os : compiled->config().outputs) {
      if (!os.from.empty()) {
        output_targets.insert(os.from);
      }
    }
    auto& reg = muon::pipeline::StageRegistry::Instance();
    for (const auto& leaf_id : compiled->active_output_stages()) {
      if (output_targets.count(leaf_id) > 0U) continue;
      for (const auto& sc : compiled->config().stages) {
        if (sc.id == leaf_id) {
          if (auto inst = reg.Create(sc.type)) {
            const auto desc = inst->Describe();
            const bool has_out_port =
                std::any_of(desc.ports.begin(), desc.ports.end(),
                            [](const muon::pipeline::StagePortSpec& p) { return p.is_output; });
            if (has_out_port && desc.kind != muon::pipeline::NodeKind::kRunReducer) {
              auto* warn = out.add_diagnostics();
              warn->set_severity("WARN");
              warn->set_stage_id(leaf_id);
              warn->set_message("Leaf stage '" + leaf_id +
                                "' output is not consumed by any downstream stage or [[outputs]]");
              auto* sd = out.add_structured_diagnostics();
              sd->set_severity(muon::v1::DIAGNOSTIC_SEVERITY_WARNING);
              sd->set_code("UNCONNECTED_LEAF_STAGE");
              sd->set_component_id(leaf_id);
              sd->set_message(warn->message());
            }
          }
          break;
        }
      }
    }
  }

  if (compiled_out != nullptr) {
    *compiled_out = std::move(compiled);
  }
  return true;
}

#ifndef MUON_DEFAULT_QC_CONFIGS_DIR
#define MUON_DEFAULT_QC_CONFIGS_DIR ""
#endif

struct OnlinePipeApp::Impl {
  struct GenerationRuntime {
    std::unique_ptr<muon::pipeline::CompiledPipeline> pipe;
    std::string topology_toml;
    std::shared_ptr<BackboneSlabSource> slab_source;
    std::shared_ptr<BackboneTrackSink> track_sink;
    std::vector<std::shared_ptr<muon::pipeline::IDataSink>> extra_sinks;
    std::shared_ptr<muon::qc::QcEngine> qc_engine;
    std::unique_ptr<BackboneTelemetrySink> telemetry_sink;
    std::unique_ptr<StageRecordingManager> recording_mgr;
    std::size_t frames_per_batch{64U};
  };

  OnlinePipeConfig cfg_;
  const std::atomic<std::sig_atomic_t>* external_stop_flag_{nullptr};
  std::string base_dir_;

  std::unique_ptr<muon::backbone::BackboneContext> owned_ctx_;
  muon::backbone::BackboneContext* ctx_{nullptr};
  std::unique_ptr<muon::backbone::StatePublisher> state_pub_;
  std::shared_ptr<BackboneTapBridge> tap_bridge_;
  std::unique_ptr<muon::backbone::ControlNodeHost> rpc_host_;
  std::unique_ptr<muon::backbone::StateSubscriber> replay_state_sub_;
  std::unique_ptr<muon::backbone::StateSubscriber> daq_state_sub_;
  quill::Logger* logger_{nullptr};

  std::atomic<bool> running_{false};
  std::atomic<bool> stop_bg_{false};
  std::atomic<bool> shutting_down_{false};
  std::atomic<bool> user_stop_requested_{false};
  std::atomic<bool> reload_requested_{false};

  mutable std::mutex pipe_mu_;
  std::mutex reload_rpc_mu_;
  std::mutex teardown_mu_;
  std::condition_variable reload_cv_;
  std::condition_variable lifecycle_cv_;

  std::unique_ptr<GenerationRuntime> gen_;
  GenerationRuntime* active_gen_{nullptr};
  std::optional<muon::v1::PipelineMetricsSnapshot> last_metrics_snapshot_;
  std::unique_ptr<muon::pipeline::CompiledPipeline> pending_reload_pipe_;
  std::string pending_reload_toml_;
  bool reload_in_progress_{false};
  std::string reload_error_;

  bool started_{false};
  bool torn_down_{true};
  bool initial_opened_{false};
  bool run_finished_{false};
  bool run_ok_{true};
  std::string run_error_;

  bool lvc_state_seen_{false};
  bool lvc_daq_running_{false};
  bool lvc_replay_running_{false};
  std::string observed_daq_run_id_;

  std::thread bg_thread_;
  std::thread run_thread_;

  explicit Impl(OnlinePipeConfig cfg) : cfg_(std::move(cfg)) {}

  ~Impl() { Stop(); }

  bool BuildGeneration(std::unique_ptr<muon::pipeline::CompiledPipeline> compiled_pipe,
                       std::string raw_toml,
                       std::unique_ptr<GenerationRuntime>& out_gen,
                       std::string& err_out) {
    auto g = std::make_unique<GenerationRuntime>();
    g->pipe = std::move(compiled_pipe);
    g->topology_toml = std::move(raw_toml);
    const std::string eff_run_id = g->pipe->resolved_conditions().run_id;
    const std::vector<std::string> eff_out0_cols = ComputeEffectiveOut0Cols(cfg_, g->pipe->config());

    SlabSourceConfig scfg{};
    scfg.endpoint = cfg_.slab_endpoint;
    scfg.pattern = cfg_.pattern;
    scfg.rcvhwm = cfg_.rcvhwm;
    scfg.frames_per_batch = g->pipe->config().sources[0].batch_frames;
    scfg.stop_on_eos = cfg_.stop_on_eos;
    scfg.max_queued_bytes = cfg_.max_slab_queue_mb * 1024ULL * 1024ULL;
    scfg.drop_oldest_on_overflow = (cfg_.pattern == muon::backbone::DataTransportPattern::PubSub);
    scfg.run_id = eff_run_id;
    if (!g->pipe->config().sources[0].column_tag.empty()) {
      scfg.column_tag = g->pipe->config().sources[0].column_tag;
    }
    g->frames_per_batch = scfg.frames_per_batch;

    g->slab_source = std::make_shared<BackboneSlabSource>(*ctx_, scfg);
    if (!g->pipe->AttachSource(g->pipe->config().sources[0].id, g->slab_source, err_out)) {
      return false;
    }

    for (std::size_t i = 1; i < g->pipe->config().sources.size(); ++i) {
      const auto& s = g->pipe->config().sources[i];
      auto aux_src = muon::io::CreateDataSourceFromSpec(s, err_out);
      if (!aux_src) {
        err_out = "source error (" + s.id + "): " + err_out;
        return false;
      }
      if (!g->pipe->AttachSource(s.id, aux_src, err_out)) {
        return false;
      }
    }

    const auto& poutputs = g->pipe->config().outputs;
    const std::string out_id = poutputs.empty() ? std::string("default") : poutputs[0].id;
    const std::string out_stage =
        poutputs.empty()
            ? (g->pipe->execution_order().empty() ? std::string("pipeline")
                                                  : g->pipe->execution_order().back())
            : poutputs[0].from;
    std::string out0_path = cfg_.tracks_out_path;
    std::string out0_fmt;
    if (!poutputs.empty()) {
      if (out0_path.empty() && poutputs[0].kind != "memory" && !poutputs[0].path.empty()) {
        out0_path = poutputs[0].path;
        out0_fmt = poutputs[0].kind;
      }
    }
    if (!out0_path.empty()) {
      std::error_code fs_ec;
      const auto parent = std::filesystem::path(out0_path).parent_path();
      if (!parent.empty()) {
        std::filesystem::create_directories(parent, fs_ec);
      }
    }
    g->track_sink = std::make_shared<BackboneTrackSink>(
        state_pub_.get(), out_stage, eff_run_id, out0_path, eff_out0_cols, out0_fmt);
    if (cfg_.tracks_max_segment_bytes > 0ULL || cfg_.tracks_max_segment_seconds > 0U ||
        cfg_.tracks_max_retained_segments > 0U) {
      TrackRotationPolicy rot{};
      rot.max_segment_bytes = cfg_.tracks_max_segment_bytes;
      rot.max_segment_seconds = cfg_.tracks_max_segment_seconds;
      rot.max_retained_segments = cfg_.tracks_max_retained_segments;
      g->track_sink->SetRotationPolicy(rot);
    }
    g->track_sink->SetPublishMinIntervalMs(cfg_.telemetry_period_ms);
    {
      bool dual_wp = false;
      {
        const auto& sm = g->pipe->resolved_conditions().tuning.scorer_mode;
        if (sm == "dual_working_points" || sm == "dual") {
          dual_wp = true;
        }
      }
      for (const auto& st : g->pipe->config().stages) {
        const std::string qs = st.params.GetString("quality_scorer", "");
        const std::string tp = st.params.GetString("tier2_policy", "");
        if (qs == "dual_working_points" || qs == "dual" ||
            tp == "dual_working_points" || tp == "dual") {
          dual_wp = true;
          break;
        }
        if (!qs.empty() && qs != "dual_working_points" && qs != "dual") {
          dual_wp = false;
        }
      }
      g->track_sink->SetDualCategoryPublishing(dual_wp);
    }
    if (!g->pipe->AttachSink(out_id, g->track_sink, err_out)) {
      return false;
    }

    for (std::size_t oi = 1U; oi < poutputs.size(); ++oi) {
      const auto& os = poutputs[oi];
      if (os.kind == "memory" || os.path.empty()) {
        continue;
      }
      std::error_code fs_ec;
      const auto parent = std::filesystem::path(os.path).parent_path();
      if (!parent.empty()) {
        std::filesystem::create_directories(parent, fs_ec);
      }
      auto sink = MakePipelineFileSink(os.path, os.kind, eff_run_id, os.columns);
      if (!g->pipe->AttachSink(os.id, sink, err_out)) {
        return false;
      }
      g->extra_sinks.push_back(std::move(sink));
    }

    const auto init_slice = g->pipe->initial_conditions_slice();
    const auto eff_geom =
        init_slice
            ? init_slice->GetDerived<muon::conditions::v3::PlanarEffectiveGeometry>()
            : nullptr;
    const std::size_t n_layers =
        (eff_geom && !eff_geom->chambers.empty()) ? eff_geom->chambers.size() : 3U;

    g->qc_engine = std::make_shared<muon::qc::QcEngine>();
    {
      muon::qc::QcProfile qprof{};
      std::string qerr;
      const std::string qc_dir =
          ResolveEffectiveQcConfigsDir(cfg_, MUON_DEFAULT_QC_CONFIGS_DIR);
      if (!muon::qc::LoadQcProfile(cfg_.qc_profile, qprof, qerr, qc_dir)) {
        qprof = muon::qc::QcProfile{};
      }
      if (g->qc_engine->Configure(qprof, g->pipe->resolved_conditions(), g->pipe->schema(), qerr)) {
        const std::uint64_t geom_epoch = ResolveActiveGeometryEpoch(*g->pipe);
        g->qc_engine->SetRunMetadata(eff_run_id, "", 0U, geom_epoch);
      } else {
        g->qc_engine.reset();
      }
    }

    g->telemetry_sink = std::make_unique<BackboneTelemetrySink>(
        state_pub_.get(), g->pipe->config().name, eff_run_id, cfg_.metrics_out_path);
    g->telemetry_sink->SetGeometryEpochId(ResolveActiveGeometryEpoch(*g->pipe));
    g->telemetry_sink->SetLayerCount(n_layers);
    g->telemetry_sink->SetQcEngine(g->qc_engine);
    auto slab_src_copy = g->slab_source;
    g->telemetry_sink->SetSlabStatsCallback(
        [slab_src_copy]() { return slab_src_copy ? slab_src_copy->Stats() : SlabSourceStats{}; });
    g->track_sink->SetExpectedLayers(n_layers);
    g->track_sink->SetQcEngine(g->qc_engine);

    BackboneTelemetrySink* ts_raw = g->telemetry_sink.get();
    g->track_sink->SetCleanTrackCallback(
        [ts_raw](std::uint64_t clean) { ts_raw->AddCleanTracks(clean); });
    g->track_sink->SetSixPlaneTrackCallback(
        [ts_raw](std::uint64_t six_p) { ts_raw->AddSixPlaneTracks(six_p); });
    g->track_sink->SetWorkingPointTrackCallback(
        [ts_raw](std::uint64_t t1, std::uint64_t t2, std::uint64_t t2_guard) {
          ts_raw->AddWorkingPointTracks(t1, t2, t2_guard);
        });
    g->track_sink->SetLayerClusterVecCallback(
        [ts_raw](const std::vector<std::uint64_t>& counts) {
          ts_raw->AddLayerClustersVec(counts);
        });
    g->recording_mgr = std::make_unique<StageRecordingManager>(
        *g->pipe, eff_run_id, tap_bridge_.get(), g->telemetry_sink.get(), state_pub_.get());
    StageRecordingManager* rec_raw = g->recording_mgr.get();
    g->telemetry_sink->SetTapFrameHook(
        [rec_raw](std::string_view stage_id, const muon::edm::FrameLease& lease) {
          if (rec_raw != nullptr) {
            rec_raw->OnTapFrame(stage_id, lease);
          }
        });
    g->pipe->SetTelemetrySink(g->telemetry_sink.get());

    out_gen = std::move(g);
    return true;
  }

  std::pair<bool, std::string> QueryRunActivityLocked() const {
    if (lvc_daq_running_) {
      return {true, "live_daq"};
    }
    if (lvc_replay_running_) {
      return {true, "replay"};
    }
    if (active_gen_ != nullptr) {
      const auto sstats =
          active_gen_->slab_source ? active_gen_->slab_source->Stats() : SlabSourceStats{};
      const auto dstats = active_gen_->pipe ? active_gen_->pipe->DepotStats()
                                            : muon::pipeline::DepotStatsSnapshot{};
      const std::uint32_t active_recs =
          active_gen_->telemetry_sink ? active_gen_->telemetry_sink->active_recordings() : 0U;
      std::size_t parked_source_leases = 0U;
      if (active_gen_->pipe) {
        for (const auto& s : active_gen_->pipe->config().sources) {
          if (!s.loop) {
            ++parked_source_leases;
          }
        }
      }
      const bool inflight = (sstats.queued_slab_bytes > 0U) ||
                            (dstats.readout_active > parked_source_leases) ||
                            (dstats.event_active > 0U) || (active_recs > 0U);
      bool recent_slab_stream = false;
      if (!lvc_state_seen_ && !sstats.eos_reached && sstats.last_data_slab_mono_ns > 0U) {
        const auto now_ns = static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now().time_since_epoch())
                .count());
        if (now_ns >= sstats.last_data_slab_mono_ns &&
            (now_ns - sstats.last_data_slab_mono_ns) < 1'500'000'000ULL) {
          recent_slab_stream = true;
        }
      }
      if (inflight || recent_slab_stream) {
        const bool is_rep =
            !cfg_.replay_rpc_endpoint.empty() || !cfg_.replay_state_endpoint.empty();
        return {true, is_rep ? "replay" : "live_daq"};
      }
    }
    return {false, "idle"};
  }

  void HandleStateBusMsg(bool from_replay_ep,
                         std::string_view topic,
                         std::string_view payload) {
    if (topic == "state/daq/status" ||
        (topic.rfind("state/daq/", 0U) == 0U && topic.size() > 17U &&
         topic.substr(topic.size() - 7U) == "/status")) {
      muon::v1::DaqStatus ds;
      if (!muon::backbone::StateSubscriber::parse_proto(payload, ds)) return;
      const bool is_running = (ds.state() == muon::v1::DAQ_STATE_RUNNING ||
                               ds.state() == muon::v1::DAQ_STATE_STARTING);
      const bool is_replay_dom = from_replay_ep || (ds.identity().domain() == "replay");
      std::lock_guard<std::mutex> lk(pipe_mu_);
      lvc_state_seen_ = true;
      if (is_replay_dom) {
        lvc_replay_running_ = is_running;
      } else {
        lvc_daq_running_ = is_running;
      }
      const bool is_baseline =
          (ds.mode() == muon::v1::DAQ_MODE_BASELINE || ds.run_type() == "baseline");
      if (!ds.run_id().empty() && cfg_.run_id.empty()) {
        const bool run_changed =
            !observed_daq_run_id_.empty() && observed_daq_run_id_ != ds.run_id();
        observed_daq_run_id_ = ds.run_id();
        if (active_gen_ != nullptr) {
          if (active_gen_->slab_source) {
            active_gen_->slab_source->SetActiveRunContext(ds.run_id(), is_baseline);
          }
          if (run_changed && !is_baseline) {
            if (active_gen_->telemetry_sink) {
              active_gen_->telemetry_sink->ResetQcAndWindows(ds.run_id());
            }
          } else if (!is_baseline) {
            if (active_gen_->telemetry_sink) active_gen_->telemetry_sink->SetRunId(ds.run_id());
          }
          if (active_gen_->track_sink && !is_baseline) active_gen_->track_sink->SetRunId(ds.run_id());
          if (tap_bridge_ && !is_baseline) tap_bridge_->SetRunId(ds.run_id());
        }
      } else if (active_gen_ != nullptr && active_gen_->slab_source) {
        active_gen_->slab_source->SetActiveRunContext(ds.run_id(), is_baseline);
      }
    } else if (topic == "state/daq_replay/status") {
      muon::v1::ReplayStatus rs;
      if (!muon::backbone::StateSubscriber::parse_proto(payload, rs)) return;
      std::lock_guard<std::mutex> lk(pipe_mu_);
      lvc_state_seen_ = true;
      lvc_replay_running_ = (rs.state() == muon::v1::DAQ_STATE_RUNNING);
    }
  }

  void NotifyActiveRunContext(std::string_view run_id, bool is_baseline) {
    std::lock_guard<std::mutex> lk(pipe_mu_);
    const std::string rid(run_id);
    if (!rid.empty() && cfg_.run_id.empty()) {
      const bool run_changed = !observed_daq_run_id_.empty() && observed_daq_run_id_ != rid;
      observed_daq_run_id_ = rid;
      if (active_gen_ != nullptr) {
        if (active_gen_->slab_source) {
          active_gen_->slab_source->SetActiveRunContext(rid, is_baseline);
        }
        if (run_changed && !is_baseline) {
          if (active_gen_->telemetry_sink) {
            active_gen_->telemetry_sink->ResetQcAndWindows(rid);
          }
        } else if (!is_baseline) {
          if (active_gen_->telemetry_sink) active_gen_->telemetry_sink->SetRunId(rid);
        }
        if (active_gen_->track_sink && !is_baseline) active_gen_->track_sink->SetRunId(rid);
        if (tap_bridge_ && !is_baseline) tap_bridge_->SetRunId(rid);
      }
    } else if (active_gen_ != nullptr && active_gen_->slab_source) {
      active_gen_->slab_source->SetActiveRunContext(rid, is_baseline);
    }
  }

  bool GetStatusSnapshot(muon::v1::PipelineMetricsSnapshot& rep) const {
    std::lock_guard<std::mutex> lk(pipe_mu_);
    if (shutting_down_.load(std::memory_order_acquire) || active_gen_ == nullptr ||
        !active_gen_->telemetry_sink || !active_gen_->pipe) {
      if (last_metrics_snapshot_.has_value()) {
        rep = *last_metrics_snapshot_;
        return true;
      }
      return false;
    }
    rep = active_gen_->telemetry_sink->BuildSnapshot(*active_gen_->pipe);
    return true;
  }

  bool GetTopologySnapshot(muon::v1::PipelineTopologySnapshot& rep) const {
    std::lock_guard<std::mutex> lk(pipe_mu_);
    if (shutting_down_.load(std::memory_order_acquire) || active_gen_ == nullptr ||
        !active_gen_->pipe) {
      return false;
    }
    const auto [is_active, mode_str] = QueryRunActivityLocked();
    BuildPipelineTopologySnapshot(
        *active_gen_->pipe, active_gen_->topology_toml, is_active, mode_str, rep);
    return true;
  }

  bool ConfigureTap(const muon::v1::ConfigureTapRequest& req,
                    muon::v1::CommandResponse& rep) {
    if (shutting_down_.load(std::memory_order_acquire) || !tap_bridge_) {
      rep.set_accepted(false);
      rep.set_error_code("STATE_BUS_DISABLED");
      rep.set_message("state-pub is disabled or shutting down");
      return false;
    }
    return tap_bridge_->ConfigureTap(req, rep);
  }

  bool ResetQc(const muon::v1::ResetQcRequest& req,
               muon::v1::CommandResponse& rep) {
    std::lock_guard<std::mutex> lk(pipe_mu_);
    if (shutting_down_.load(std::memory_order_acquire) || active_gen_ == nullptr ||
        !active_gen_->telemetry_sink) {
      rep.set_accepted(false);
      rep.set_error_code("SHUTTING_DOWN");
      rep.set_message("online_pipe shutting down");
      rep.set_health(muon::v1::HEALTH_FAULT);
      return false;
    }
    if (req.has_qc_profile() && !req.qc_profile().empty()) {
      muon::qc::QcProfile next_prof{};
      std::string qerr;
      const std::string qc_dir =
          ResolveEffectiveQcConfigsDir(cfg_, MUON_DEFAULT_QC_CONFIGS_DIR);
      if (!muon::qc::LoadQcProfile(req.qc_profile(), next_prof, qerr, qc_dir)) {
        rep.set_accepted(false);
        rep.set_error_code("INVALID_QC_PROFILE");
        rep.set_message(qerr.empty() ? "Unknown QC profile" : qerr);
        rep.set_health(muon::v1::HEALTH_DEGRADED);
        return false;
      }
      cfg_.qc_profile = next_prof.profile_id;
      if (active_gen_->qc_engine) {
        active_gen_->qc_engine->SetProfile(next_prof);
      }
    }
    const bool preserve = req.has_preserve_accumulators() && req.preserve_accumulators();
    if (!preserve) {
      active_gen_->telemetry_sink->ResetQcAndWindows();
    }
    if (active_gen_->pipe) {
      active_gen_->telemetry_sink->PublishSnapshot(*active_gen_->pipe);
    }
    if (logger_ != nullptr) {
      LOG_INFO(logger_, "ResetQc applied profile={} preserve={} issued_by={} reason={}",
               cfg_.qc_profile, preserve, req.issued_by(), req.reason());
    }
    rep.set_accepted(true);
    rep.set_state(preserve ? "qc_profile_updated" : "qc_reset");
    rep.set_action_summary(req.reason().empty()
                               ? (preserve ? ("QC profile set to " + cfg_.qc_profile)
                                           : "QC accumulators reset")
                               : req.reason());
    rep.set_health(muon::v1::HEALTH_OK);
    return true;
  }

  static std::uint64_t ResolveActiveGeometryEpoch(const muon::pipeline::CompiledPipeline& pipe) {
    const auto check_receipt = [&](const muon::conditions::v3::ConditionsReceipt& rec) {
      for (const auto& entry : rec.entries) {
        if ((entry.condition_type == muon::conditions::v3::PlanarAlignment::kTypeId ||
             entry.condition_type == muon::conditions::v3::PlanarChannelMap::kTypeId) &&
            entry.active_window.has_value() && entry.active_window->epoch_id > 0U) {
          return entry.active_window->epoch_id;
        }
      }
      return std::uint64_t{0};
    };
    if (const auto s = pipe.initial_conditions_slice()) {
      const auto ep = check_receipt(s->receipt);
      if (ep > 0U) return ep;
    }
    const auto ep = check_receipt(pipe.conditions_receipt());
    return (ep > 0U) ? ep : 1U;
  }

  void RefreshLiveQcTiltLocked(
      const std::shared_ptr<const muon::conditions::v3::ConditionsSlice>& override_slice = nullptr) {
    if (active_gen_ == nullptr || !active_gen_->pipe || !active_gen_->qc_engine) return;
    const auto slice =
        override_slice ? override_slice : active_gen_->pipe->initial_conditions_slice();
    if (!slice) return;
    const auto chain = slice->GetDerived<muon::conditions::v3::StationFrameChain>();
    std::array<double, 4> q{{0.0, 0.0, 0.0, 1.0}};
    bool have_q = false;
    if (chain && chain->has_extrinsics) {
      q = chain->T_level_from_det.q_xyzw;
      have_q = true;
    } else if (auto* prov = active_gen_->pipe->conditions_provider()) {
      const auto slot = prov->ResolveSlot(muon::conditions::v3::StationAttitude::kTypeId);
      if (const auto att = slice->Get<muon::conditions::v3::StationAttitude>(slot)) {
        q = att->q_xyzw;
        have_q = true;
      }
    }
    if (!have_q) return;
    constexpr double kRadToDeg = 180.0 / 3.14159265358979323846;
    const double x = q[0], y = q[1], z = q[2], w = q[3];
    const double sinr_cosp = 2.0 * (w * x + y * z);
    const double cosr_cosp = 1.0 - 2.0 * (x * x + y * y);
    const double roll_deg = std::atan2(sinr_cosp, cosr_cosp) * kRadToDeg;
    const double sinp = std::clamp(2.0 * (w * y - z * x), -1.0, 1.0);
    const double pitch_deg = std::asin(sinp) * kRadToDeg;
    if (std::isfinite(roll_deg) && std::isfinite(pitch_deg)) {
      active_gen_->qc_engine->SetLiveTiltOverrideDeg(roll_deg, pitch_deg);
    }
  }

  bool ReloadConditions(const muon::v1::ReloadConditionsRequest& req,
                        muon::v1::CommandResponse& rep) {
    std::lock_guard<std::mutex> lk(pipe_mu_);
    if (shutting_down_.load(std::memory_order_acquire) || active_gen_ == nullptr ||
        !active_gen_->pipe) {
      rep.set_accepted(false);
      rep.set_error_code("SHUTTING_DOWN");
      rep.set_message("online_pipe shutting down");
      rep.set_health(muon::v1::HEALTH_FAULT);
      return false;
    }
    std::string rerr;
    std::shared_ptr<const muon::conditions::v3::ConditionsSlice> refreshed_slice;
    if (auto* prov = active_gen_->pipe->conditions_provider()) {
      if (!prov->ProbeNow(rerr)) {
        rep.set_accepted(false);
        rep.set_error_code("CONDITIONS_RELOAD_FAILED");
        rep.set_message(rerr.empty() ? "ProbeNow failed" : rerr);
        rep.set_health(muon::v1::HEALTH_DEGRADED);
        return false;
      }
      const std::int64_t now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                      std::chrono::system_clock::now().time_since_epoch())
                                      .count();
      if (!prov->AcquireSlice(now_ns, refreshed_slice, rerr)) {
        rep.set_accepted(false);
        rep.set_error_code("CONDITIONS_RELOAD_FAILED");
        rep.set_message(rerr.empty() ? "AcquireSlice after ProbeNow failed" : rerr);
        rep.set_health(muon::v1::HEALTH_DEGRADED);
        return false;
      }
    }
    RefreshLiveQcTiltLocked(refreshed_slice);
    std::uint64_t geom_epoch = ResolveActiveGeometryEpoch(*active_gen_->pipe);
    if (refreshed_slice) {
      for (const auto& e : refreshed_slice->receipt.entries) {
        if ((e.condition_type == muon::conditions::v3::PlanarAlignment::kTypeId ||
             e.condition_type == muon::conditions::v3::PlanarChannelMap::kTypeId) &&
            e.active_window.has_value() && e.active_window->epoch_id > 0U) {
          geom_epoch = e.active_window->epoch_id;
          break;
        }
      }
    }
    if (active_gen_->telemetry_sink) {
      active_gen_->telemetry_sink->SetGeometryEpochId(geom_epoch);
    }
    if (active_gen_->qc_engine) {
      active_gen_->qc_engine->SetRunMetadata(
          observed_daq_run_id_.empty() ? std::string("online") : observed_daq_run_id_, "", 0U,
          geom_epoch);
    }
    if (logger_ != nullptr) {
      LOG_INFO(logger_, "ReloadConditions succeeded reason={}", req.reason());
    }
    rep.set_accepted(true);
    rep.set_state("conditions_reloaded");
    rep.set_action_summary(req.reason().empty() ? "Reloaded conditions.db IOVs" : req.reason());
    rep.set_health(muon::v1::HEALTH_OK);
    return true;
  }

  muon::v1::RecordStageStatus RecordStage(const muon::v1::RecordStageRequest& req) {
    std::lock_guard<std::mutex> lk(pipe_mu_);
    if (shutting_down_.load(std::memory_order_acquire) || active_gen_ == nullptr ||
        !active_gen_->recording_mgr) {
      muon::v1::RecordStageStatus rep;
      rep.set_ok(false);
      rep.set_message("online_pipe shutting down");
      return rep;
    }
    return active_gen_->recording_mgr->HandleRecordStage(req);
  }

  bool SnapshotRecordings(muon::v1::GetRecordingsResponse& rep) const {
    std::lock_guard<std::mutex> lk(pipe_mu_);
    if (shutting_down_.load(std::memory_order_acquire) || active_gen_ == nullptr ||
        !active_gen_->recording_mgr) {
      return false;
    }
    rep = active_gen_->recording_mgr->SnapshotRecordings();
    return true;
  }

  bool ReloadTopology(std::string_view topology_toml,
                      bool persist_to_active_path,
                      muon::v1::ReloadTopologyResponse& rep) {
    rep.Clear();
    std::lock_guard<std::mutex> rlk(reload_rpc_mu_);
    if (shutting_down_.load(std::memory_order_acquire) ||
        user_stop_requested_.load(std::memory_order_acquire)) {
      rep.set_ok(false);
      rep.set_message("online_pipe is shutting down");
      return false;
    }

    {
      std::lock_guard<std::mutex> lk(pipe_mu_);
      const auto [is_active, mode_str] = QueryRunActivityLocked();
      if (is_active) {
        const std::string msg =
            "Rejected ReloadTopology: acquisition/replay run is active (mode=" +
            mode_str + "); stop the active run before reloading topology";
        rep.set_ok(false);
        rep.set_message(msg);
        auto* val = rep.mutable_validation();
        val->set_valid(false);
        if (active_gen_ != nullptr && active_gen_->pipe) {
          val->set_pipeline_name(active_gen_->pipe->config().name);
        }
        auto* d = val->add_diagnostics();
        d->set_severity("ERROR");
        d->set_message(msg);
        return false;
      }
    }

    std::unique_ptr<muon::pipeline::CompiledPipeline> next_pipe;
    if (!ValidatePipelineTopologyToml(
            topology_toml, cfg_, base_dir_, *rep.mutable_validation(), &next_pipe) ||
        !next_pipe) {
      rep.set_ok(false);
      rep.set_message(
          rep.validation().diagnostics_size() > 0
              ? rep.validation().diagnostics(0).message()
              : "Pipeline topology validation failed");
      return false;
    }

    std::unique_lock<std::mutex> lk(pipe_mu_);
    if (shutting_down_.load(std::memory_order_acquire) ||
        user_stop_requested_.load(std::memory_order_acquire) || active_gen_ == nullptr) {
      rep.set_ok(false);
      rep.set_message("online_pipe is shutting down");
      return false;
    }
    const auto [still_active, mode_now] = QueryRunActivityLocked();
    if (still_active) {
      const std::string msg =
          "Rejected ReloadTopology: acquisition/replay run became active (mode=" +
          mode_now + "); running pipeline was not modified";
      rep.set_ok(false);
      rep.set_message(msg);
      auto* d = rep.mutable_validation()->add_diagnostics();
      d->set_severity("ERROR");
      d->set_message(msg);
      return false;
    }

    bool persisted = false;
    if (persist_to_active_path && IsConfigPathWritable(cfg_.config_path)) {
      std::string perr;
      if (!AtomicWriteTextFile(cfg_.config_path, topology_toml, perr)) {
        rep.set_ok(false);
        rep.set_message(perr);
        auto* d = rep.mutable_validation()->add_diagnostics();
        d->set_severity("ERROR");
        d->set_message(perr);
        return false;
      }
      persisted = true;
    }

    const std::string new_name = next_pipe->config().name;
    pending_reload_pipe_ = std::move(next_pipe);
    pending_reload_toml_ = std::string(topology_toml);
    reload_error_.clear();
    reload_in_progress_ = true;
    reload_requested_.store(true, std::memory_order_release);
    if (active_gen_->slab_source) {
      active_gen_->slab_source->RequestStop();
    }

    // Use system_clock wait_until (pthread_cond_timedwait) rather than steady_clock wait_for
    // (pthread_cond_clockwait), which GCC 11 libtsan does not intercept cleanly.
    const bool finished = reload_cv_.wait_until(
        lk, std::chrono::system_clock::now() + std::chrono::milliseconds(5000), [&]() {
          return !reload_in_progress_ ||
                 shutting_down_.load(std::memory_order_acquire) ||
                 user_stop_requested_.load(std::memory_order_acquire);
        });

    if (!finished) {
      rep.set_ok(false);
      rep.set_message("Timed out waiting for idle pipeline reload swap");
      return false;
    }
    if (!reload_error_.empty()) {
      rep.set_ok(false);
      rep.set_message(reload_error_);
      auto* d = rep.mutable_validation()->add_diagnostics();
      d->set_severity("ERROR");
      d->set_message(reload_error_);
      return false;
    }

    rep.set_ok(true);
    rep.set_message("Reloaded pipeline topology '" + new_name + "'" +
                    (persisted ? " (persisted)" : ""));
    return true;
  }

  void RegisterRpcHandlers(muon::backbone::ControlServer& ep) {
    auto register_pipe_rpc = [&](const char* method, auto handler) {
      using HandlerT = decltype(handler);
      for (const char* svc : {"pipeline", "PipelineService", "muon.v1.PipelineService"}) {
        ep.register_handler(svc, method, HandlerT(handler));
      }
    };

    register_pipe_rpc(
        "GetStatus",
        muon::backbone::ControlServer::TypedHandler<muon::v1::GetStatusRequest,
                                                muon::v1::PipelineMetricsSnapshot>(
            [this](const muon::backbone::ControlContext&,
                   const muon::v1::GetStatusRequest&,
                   muon::v1::PipelineMetricsSnapshot& rep) {
              if (!GetStatusSnapshot(rep)) {
                return muon::backbone::ControlStatus::Error(
                    503, "SHUTTING_DOWN", "online_pipe shutting down");
              }
              return muon::backbone::ControlStatus::Ok();
            }));

    register_pipe_rpc(
        "ConfigureTap",
        muon::backbone::ControlServer::TypedHandler<muon::v1::ConfigureTapRequest,
                                                muon::v1::CommandResponse>(
            [this](const muon::backbone::ControlContext&,
                   const muon::v1::ConfigureTapRequest& req,
                   muon::v1::CommandResponse& rep) {
              (void)ConfigureTap(req, rep);
              return muon::backbone::ControlStatus::Ok();
            }));

    register_pipe_rpc(
        "RecordStage",
        muon::backbone::ControlServer::TypedHandler<muon::v1::RecordStageRequest,
                                                muon::v1::RecordStageStatus>(
            [this](const muon::backbone::ControlContext&,
                   const muon::v1::RecordStageRequest& req,
                   muon::v1::RecordStageStatus& rep) {
              rep = RecordStage(req);
              return muon::backbone::ControlStatus::Ok();
            }));

    register_pipe_rpc(
        "GetRecordings",
        muon::backbone::ControlServer::TypedHandler<muon::v1::GetStatusRequest,
                                                muon::v1::GetRecordingsResponse>(
            [this](const muon::backbone::ControlContext&,
                   const muon::v1::GetStatusRequest&,
                   muon::v1::GetRecordingsResponse& rep) {
              if (!SnapshotRecordings(rep)) {
                return muon::backbone::ControlStatus::Error(
                    503, "SHUTTING_DOWN", "online_pipe shutting down");
              }
              return muon::backbone::ControlStatus::Ok();
            }));

    register_pipe_rpc(
        "Stop",
        muon::backbone::ControlServer::TypedHandler<muon::v1::PipelineStopRequest,
                                                muon::v1::CommandResponse>(
            [this](const muon::backbone::ControlContext&,
                   const muon::v1::PipelineStopRequest& req,
                   muon::v1::CommandResponse& rep) {
              user_stop_requested_.store(true, std::memory_order_release);
              stop_bg_.store(true, std::memory_order_release);
              {
                std::lock_guard<std::mutex> lk(pipe_mu_);
                if (active_gen_ != nullptr && active_gen_->slab_source) {
                  active_gen_->slab_source->RequestStop();
                }
              }
              reload_cv_.notify_all();
              lifecycle_cv_.notify_all();
              rep.set_accepted(true);
              rep.set_state("stopping");
              rep.set_action_summary(
                  req.has_reason() ? req.reason() : std::string("stop requested"));
              rep.set_health(muon::v1::HEALTH_OK);
              return muon::backbone::ControlStatus::Ok();
            }));

    register_pipe_rpc(
        "GetTopology",
        muon::backbone::ControlServer::TypedHandler<muon::v1::GetStatusRequest,
                                                muon::v1::PipelineTopologySnapshot>(
            [this](const muon::backbone::ControlContext&,
                   const muon::v1::GetStatusRequest&,
                   muon::v1::PipelineTopologySnapshot& rep) {
              if (!GetTopologySnapshot(rep)) {
                return muon::backbone::ControlStatus::Error(
                    503, "SHUTTING_DOWN", "online_pipe shutting down");
              }
              return muon::backbone::ControlStatus::Ok();
            }));

    register_pipe_rpc(
        "ValidateTopology",
        muon::backbone::ControlServer::TypedHandler<muon::v1::ValidateTopologyRequest,
                                                muon::v1::ValidateTopologyResponse>(
            [this](const muon::backbone::ControlContext&,
                   const muon::v1::ValidateTopologyRequest& req,
                   muon::v1::ValidateTopologyResponse& rep) {
              if (shutting_down_.load(std::memory_order_acquire)) {
                return muon::backbone::ControlStatus::Error(
                    503, "SHUTTING_DOWN", "online_pipe shutting down");
              }
              (void)ValidatePipelineTopologyToml(
                  req.topology_toml(), cfg_, base_dir_, rep, nullptr);
              return muon::backbone::ControlStatus::Ok();
            }));

    register_pipe_rpc(
        "ReloadTopology",
        muon::backbone::ControlServer::TypedHandler<muon::v1::ReloadTopologyRequest,
                                                muon::v1::ReloadTopologyResponse>(
            [this](const muon::backbone::ControlContext&,
                   const muon::v1::ReloadTopologyRequest& req,
                   muon::v1::ReloadTopologyResponse& rep) {
              (void)ReloadTopology(req.topology_toml(), req.persist_to_active_path(), rep);
              return muon::backbone::ControlStatus::Ok();
            }));

    register_pipe_rpc(
        "ResetQc",
        muon::backbone::ControlServer::TypedHandler<muon::v1::ResetQcRequest,
                                                muon::v1::CommandResponse>(
            [this](const muon::backbone::ControlContext&,
                   const muon::v1::ResetQcRequest& req,
                   muon::v1::CommandResponse& rep) {
              (void)ResetQc(req, rep);
              return muon::backbone::ControlStatus::Ok();
            }));

    register_pipe_rpc(
        "ReloadConditions",
        muon::backbone::ControlServer::TypedHandler<muon::v1::ReloadConditionsRequest,
                                                muon::v1::CommandResponse>(
            [this](const muon::backbone::ControlContext&,
                   const muon::v1::ReloadConditionsRequest& req,
                   muon::v1::CommandResponse& rep) {
              (void)ReloadConditions(req, rep);
              return muon::backbone::ControlStatus::Ok();
            }));
  }

  void BgLoop(long ping_every_ms) {
    auto last_wd_ping = std::chrono::steady_clock::now();
    auto next_pub = std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(std::max<std::uint32_t>(cfg_.telemetry_period_ms, 50U));
    auto next_tilt_refresh = std::chrono::steady_clock::now();
    bool stop_dispatched = false;
    while (!stop_bg_.load(std::memory_order_acquire)) {
      if (!stop_dispatched && external_stop_flag_ != nullptr &&
          external_stop_flag_->load(std::memory_order_acquire) != 0) {
        user_stop_requested_.store(true, std::memory_order_release);
        {
          std::lock_guard<std::mutex> lk(pipe_mu_);
          if (active_gen_ != nullptr && active_gen_->slab_source) {
            active_gen_->slab_source->RequestStop();
          }
        }
        reload_cv_.notify_all();
        lifecycle_cv_.notify_all();
        stop_dispatched = true;
      }
      const auto now = std::chrono::steady_clock::now();
      if (!stop_dispatched) {
        std::lock_guard<std::mutex> lk(pipe_mu_);
        if (active_gen_ != nullptr) {
          if (active_gen_->recording_mgr) {
            active_gen_->recording_mgr->ServicePeriodic();
          }
          if (now >= next_tilt_refresh) {
            RefreshLiveQcTiltLocked();
            next_tilt_refresh = now + std::chrono::seconds(5);
          }
          if (now >= next_pub && active_gen_->telemetry_sink && active_gen_->pipe) {
            active_gen_->telemetry_sink->PublishSnapshot(*active_gen_->pipe);
            next_pub = now + std::chrono::milliseconds(
                                 std::max<std::uint32_t>(cfg_.telemetry_period_ms, 50U));
          }
        }
      }
      if (ping_every_ms > 0L &&
          std::chrono::duration_cast<std::chrono::milliseconds>(now - last_wd_ping).count() >=
              ping_every_ms) {
        (void)muon::backbone::SdNotifyWatchdog();
        last_wd_ping = now;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
  }

  void RunLoop() {
    bool run_ok = true;
    std::string final_err;

    while (true) {
      std::string run_err;
      const bool cur_ok = gen_->pipe->Run(run_err);

      {
        std::lock_guard<std::mutex> lk(pipe_mu_);
        if (reload_in_progress_ && !reload_requested_.load(std::memory_order_acquire)) {
          reload_error_ =
              run_err.empty() ? "reloaded pipeline terminated before opening" : run_err;
          reload_in_progress_ = false;
          reload_cv_.notify_all();
        }
      }

      if (reload_requested_.exchange(false, std::memory_order_acq_rel) &&
          !user_stop_requested_.load(std::memory_order_acquire) &&
          !shutting_down_.load(std::memory_order_acquire)) {
        std::unique_ptr<muon::pipeline::CompiledPipeline> next_pipe;
        std::string next_toml;
        {
          std::lock_guard<std::mutex> lk(pipe_mu_);
          next_pipe = std::move(pending_reload_pipe_);
          next_toml = std::move(pending_reload_toml_);
        }

        std::unique_ptr<GenerationRuntime> next_gen;
        std::string build_err;
        if (!next_pipe ||
            !BuildGeneration(std::move(next_pipe), std::move(next_toml), next_gen, build_err)) {
          {
            std::lock_guard<std::mutex> lk(pipe_mu_);
            reload_error_ = build_err.empty() ? "failed to build reloaded generation" : build_err;
            reload_in_progress_ = false;
          }
          reload_cv_.notify_all();
          // Re-open the existing generation's slab source by continuing into Run().
          continue;
        }

        next_gen->slab_source->SetOnOpenCallback([this]() {
          std::lock_guard<std::mutex> lk(pipe_mu_);
          if (reload_in_progress_) {
            reload_error_.clear();
            reload_in_progress_ = false;
            reload_cv_.notify_all();
          }
        });

        if (gen_->telemetry_sink) {
          gen_->telemetry_sink->SetTapFrameHook({});
        }
        if (gen_->recording_mgr) {
          gen_->recording_mgr->ShutdownAll();
        }
        if (tap_bridge_) {
          tap_bridge_->DetachPipeline();
        }

        {
          std::lock_guard<std::mutex> lk(pipe_mu_);
          if (!observed_daq_run_id_.empty() && cfg_.run_id.empty()) {
            if (next_gen->telemetry_sink) next_gen->telemetry_sink->SetRunId(observed_daq_run_id_);
            if (next_gen->track_sink) next_gen->track_sink->SetRunId(observed_daq_run_id_);
            if (tap_bridge_) tap_bridge_->SetRunId(observed_daq_run_id_);
          }
          if (tap_bridge_) {
            tap_bridge_->AttachPipeline(*next_gen->pipe);
          }
          gen_ = std::move(next_gen);
          active_gen_ = gen_.get();
          if (active_gen_->telemetry_sink && active_gen_->pipe) {
            active_gen_->telemetry_sink->PublishSnapshot(*active_gen_->pipe);
          }
        }

        if (logger_ != nullptr) {
          LOG_INFO(logger_, "muon-piped reloaded topology={}", gen_->pipe->config().name);
        }
        continue;
      }

      run_ok = cur_ok;
      if (!cur_ok) {
        final_err = run_err;
      }
      break;
    }

    if (logger_ != nullptr) {
      LOG_INFO(logger_, "muon-piped stopping run_ok={}", run_ok);
    }
    (void)muon::backbone::SdNotifyStopping("stopping");

    stop_bg_.store(true, std::memory_order_release);

    std::unique_ptr<GenerationRuntime> final_gen;
    if (tap_bridge_) {
      tap_bridge_->DetachPipeline();
    }
    {
      std::lock_guard<std::mutex> lk(pipe_mu_);
      if (gen_) {
        if (gen_->telemetry_sink) {
          gen_->telemetry_sink->SetTapFrameHook({});
        }
        if (gen_->recording_mgr) {
          gen_->recording_mgr->ShutdownAll();
        }
        if (gen_->telemetry_sink && gen_->pipe) {
          last_metrics_snapshot_ = gen_->telemetry_sink->BuildSnapshot(*gen_->pipe);
          gen_->telemetry_sink->PublishSnapshot(*gen_->pipe);
        }
      }
      active_gen_ = nullptr;
      final_gen = std::move(gen_);
    }
    if (state_pub_ && state_pub_->is_running()) {
      // Allow Backbone actor thread to flush final LVC metrics/tracks over ZMQ before teardown.
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    if (final_gen && final_gen->telemetry_sink) {
      std::string flush_err;
      if (!final_gen->telemetry_sink->Flush(final_gen->pipe.get(), flush_err) && run_ok) {
        run_ok = false;
        final_err = flush_err;
      }
    }

    {
      std::lock_guard<std::mutex> lk(pipe_mu_);
      run_ok_ = run_ok;
      if (!run_ok) {
        run_error_ = final_err;
      }
      run_finished_ = true;
      running_.store(false, std::memory_order_release);
    }
    lifecycle_cv_.notify_all();
  }

  void TeardownTransport() noexcept {
    if (rpc_host_) {
      rpc_host_->stop_all();
      rpc_host_.reset();
    }
    if (tap_bridge_) {
      tap_bridge_->DetachPipeline();
      tap_bridge_.reset();
    }
    {
      std::lock_guard<std::mutex> lk(pipe_mu_);
      if (gen_) {
        if (gen_->telemetry_sink) {
          gen_->telemetry_sink->SetTapFrameHook({});
        }
        if (gen_->recording_mgr) {
          gen_->recording_mgr->ShutdownAll();
        }
        gen_.reset();
      }
      active_gen_ = nullptr;
      pending_reload_pipe_.reset();
      pending_reload_toml_.clear();
      reload_in_progress_ = false;
    }
    if (replay_state_sub_) {
      replay_state_sub_->stop();
      replay_state_sub_.reset();
    }
    if (daq_state_sub_) {
      daq_state_sub_->stop();
      daq_state_sub_.reset();
    }
    if (state_pub_) {
      state_pub_->stop();
      state_pub_.reset();
    }
    if (owned_ctx_) {
      owned_ctx_->shutdown();
      owned_ctx_.reset();
    }
    ctx_ = nullptr;
  }

  bool Start(std::string& error_out) {
    RegisterOnlinePipeStages();

    std::unique_lock<std::mutex> tlk(teardown_mu_);
    {
      std::lock_guard<std::mutex> lk(pipe_mu_);
      if (started_) {
        error_out = "OnlinePipeApp is already running";
        return false;
      }
    }

    std::string resolved_cfg_path = cfg_.config_path;
    std::string initial_toml;
    if (!cfg_.topology_toml.empty()) {
      initial_toml = cfg_.topology_toml;
    } else {
      if (cfg_.config_path.empty()) {
        error_out = "OnlinePipeConfig requires either config_path or topology_toml";
        return false;
      }
      resolved_cfg_path = ResolvePipelineConfigPath(cfg_.config_path);
      std::ifstream ifs(resolved_cfg_path, std::ios::binary);
      if (!ifs.is_open()) {
        error_out = "Failed to open pipeline TOML: " + cfg_.config_path;
        return false;
      }
      std::ostringstream oss;
      oss << ifs.rdbuf();
      initial_toml = oss.str();
    }

    if (!cfg_.topology_base_dir.empty()) {
      base_dir_ = cfg_.topology_base_dir;
    } else if (!resolved_cfg_path.empty()) {
      base_dir_ = std::filesystem::path(resolved_cfg_path).parent_path().string();
    } else {
      base_dir_ = ".";
    }

    muon::pipeline::PipelineConfig pcfg;
    if (!muon::pipeline::LoadPipelineConfigFromTomlString(
            initial_toml, base_dir_, pcfg, error_out)) {
      return false;
    }

    muon::pipeline::CompileOptions opts;
    std::vector<std::string> initial_out0_cols;
    if (!PreparePipelineConfigAndOptions(cfg_, pcfg, opts, initial_out0_cols, error_out)) {
      return false;
    }

    std::unique_ptr<muon::pipeline::CompiledPipeline> initial_pipe;
    if (!muon::pipeline::PipelineCompiler::Compile(pcfg, opts, initial_pipe, error_out)) {
      return false;
    }

    const std::string initial_run_id = initial_pipe->resolved_conditions().run_id;

    stop_bg_.store(false, std::memory_order_release);
    shutting_down_.store(false, std::memory_order_release);
    user_stop_requested_.store(false, std::memory_order_release);
    reload_requested_.store(false, std::memory_order_release);
    {
      std::lock_guard<std::mutex> lk(pipe_mu_);
      initial_opened_ = false;
      run_finished_ = false;
      run_ok_ = true;
      run_error_.clear();
      reload_in_progress_ = false;
      reload_error_.clear();
      lvc_state_seen_ = false;
      lvc_daq_running_ = false;
      lvc_replay_running_ = false;
      observed_daq_run_id_.clear();
    }
    torn_down_ = false;

    if (cfg_.shared_context != nullptr) {
      ctx_ = cfg_.shared_context;
    } else {
      owned_ctx_ =
          std::make_unique<muon::backbone::BackboneContext>(std::max(0, cfg_.backbone_io_threads));
      ctx_ = owned_ctx_.get();
    }

    // Start StatePublisher + BackboneTapBridge BEFORE Run() so XPUB catches early subscribers.
    if (!cfg_.state_pub_endpoint.empty() && cfg_.state_pub_endpoint != "none") {
      state_pub_ = std::make_unique<muon::backbone::StatePublisher>(*ctx_, cfg_.state_pub_endpoint);
      tap_bridge_ = std::make_shared<BackboneTapBridge>(
          *state_pub_, initial_run_id, cfg_.tap_default_max_hz, cfg_.tap_max_mbps);
      tap_bridge_->InstallSubscriptionHook();
      state_pub_->start();
    }

    if (!BuildGeneration(std::move(initial_pipe), std::move(initial_toml), gen_, error_out)) {
      TeardownTransport();
      torn_down_ = true;
      {
        std::lock_guard<std::mutex> lk(pipe_mu_);
        run_ok_ = false;
        run_error_ = error_out;
      }
      return false;
    }
    active_gen_ = gen_.get();

    if (tap_bridge_) {
      tap_bridge_->AttachPipeline(*gen_->pipe);
    }

    if (!cfg_.rpc_endpoint.empty() && cfg_.rpc_endpoint != "none") {
      rpc_host_ = std::make_unique<muon::backbone::ControlNodeHost>(*ctx_);
      auto& ep = rpc_host_->add_endpoint("online_pipe_rpc", cfg_.rpc_endpoint);
      RegisterRpcHandlers(ep);
      rpc_host_->start_all();
    }

    // Optional replay handshake (for --pattern pubsub + muon-daq-replayd --wait-subscribers).
    if (!cfg_.replay_state_endpoint.empty() && cfg_.replay_state_endpoint != "none") {
      replay_state_sub_ =
          std::make_unique<muon::backbone::StateSubscriber>(*ctx_, cfg_.replay_state_endpoint);
      replay_state_sub_->subscribe("state/daq/");
      replay_state_sub_->subscribe("state/daq_replay/status");
      replay_state_sub_->set_handler([this](std::string_view topic, std::string_view payload) {
        HandleStateBusMsg(/*from_replay_ep=*/true, topic, payload);
      });
      replay_state_sub_->start();
      std::this_thread::sleep_for(std::chrono::milliseconds(40));
    }

    std::string daq_state_ep = cfg_.daq_state_endpoint;
    if (daq_state_ep.empty() && cfg_.slab_endpoint == "ipc:///tmp/muon-daq.data.ipc") {
      daq_state_ep = "ipc:///tmp/muon-daq.state.ipc";
    }
    if (!daq_state_ep.empty() && daq_state_ep != "none") {
      daq_state_sub_ = std::make_unique<muon::backbone::StateSubscriber>(*ctx_, daq_state_ep);
      daq_state_sub_->subscribe("state/daq/");
      daq_state_sub_->subscribe("state/daq_replay/status");
      daq_state_sub_->set_handler([this](std::string_view topic, std::string_view payload) {
        HandleStateBusMsg(/*from_replay_ep=*/false, topic, payload);
      });
      daq_state_sub_->start();
    }

    if (!cfg_.replay_rpc_endpoint.empty()) {
      muon::backbone::ControlClient cli(*ctx_, cfg_.replay_rpc_endpoint);
      muon::v1::ReplaySimpleRequest req;
      req.set_reason("muon-piped");
      muon::backbone::ControlCallOptions ropts{};
      ropts.timeout = std::chrono::milliseconds(1000);
      (void)cli.call<muon::v1::ReplaySimpleRequest, muon::v1::CommandResponse>(
          "replay", "SubscribeReady", req, ropts);
    }

    muon::backbone::DaemonLogOptions log_opts{};
    log_opts.log_file = cfg_.log_file;
    log_opts.level = cfg_.log_level;
    log_opts.quiet = cfg_.quiet;
    logger_ = muon::backbone::InitDaemonLogging("muon-piped", log_opts);
    LOG_INFO(logger_, "muon-piped running topology={} data={} run_id={}",
             gen_->pipe->config().name, cfg_.slab_endpoint, initial_run_id);
    (void)muon::backbone::SdNotifyReady("running");
    const long wd_ms = muon::backbone::SdWatchdogIntervalMs();
    const long ping_every_ms = (wd_ms > 0L) ? std::max(500L, wd_ms / 2L) : 0L;

    if (!cfg_.quiet) {
      std::cerr << "muon-piped running topology=" << gen_->pipe->config().name
                << " data=" << cfg_.slab_endpoint
                << " batch_frames=" << gen_->frames_per_batch
                << " stop_on_eos=" << (cfg_.stop_on_eos ? "true" : "false")
                << std::endl;
    }

    gen_->slab_source->SetOnOpenCallback([this]() {
      std::lock_guard<std::mutex> lk(pipe_mu_);
      initial_opened_ = true;
      if (user_stop_requested_.load(std::memory_order_acquire) &&
          active_gen_ != nullptr && active_gen_->slab_source) {
        active_gen_->slab_source->RequestStop();
      }
      lifecycle_cv_.notify_all();
    });

    {
      std::lock_guard<std::mutex> lk(pipe_mu_);
      started_ = true;
      running_.store(true, std::memory_order_release);
    }

    bg_thread_ = std::thread([this, ping_every_ms]() { BgLoop(ping_every_ms); });
    run_thread_ = std::thread([this]() { RunLoop(); });
    tlk.unlock();

    bool failed_before_open = false;
    {
      std::unique_lock<std::mutex> lk(pipe_mu_);
      lifecycle_cv_.wait(lk, [this]() { return initial_opened_ || run_finished_; });
      if (run_finished_ && !run_ok_) {
        failed_before_open = true;
        error_out = run_error_;
      }
    }
    if (failed_before_open) {
      Stop();
      return false;
    }
    return true;
  }

  void Stop() noexcept {
    shutting_down_.store(true, std::memory_order_release);
    user_stop_requested_.store(true, std::memory_order_release);
    stop_bg_.store(true, std::memory_order_release);
    {
      std::lock_guard<std::mutex> lk(pipe_mu_);
      if (active_gen_ != nullptr && active_gen_->slab_source) {
        active_gen_->slab_source->RequestStop();
      }
    }
    reload_cv_.notify_all();
    lifecycle_cv_.notify_all();

    std::lock_guard<std::mutex> tlk(teardown_mu_);
    if (run_thread_.joinable()) {
      run_thread_.join();
    }
    if (bg_thread_.joinable()) {
      bg_thread_.join();
    }
    if (!torn_down_) {
      TeardownTransport();
      torn_down_ = true;
    }
    {
      std::lock_guard<std::mutex> lk(pipe_mu_);
      started_ = false;
      running_.store(false, std::memory_order_release);
    }
    lifecycle_cv_.notify_all();
  }

  int Wait(std::string& error_out) {
    {
      std::unique_lock<std::mutex> lk(pipe_mu_);
      lifecycle_cv_.wait(lk, [this]() { return run_finished_ || !started_; });
    }
    Stop();
    std::lock_guard<std::mutex> lk(pipe_mu_);
    if (!run_ok_ && !run_error_.empty()) {
      error_out = run_error_;
    }
    return run_ok_ ? 0 : 1;
  }
};

OnlinePipeApp::OnlinePipeApp(OnlinePipeConfig config)
    : impl_(std::make_unique<Impl>(std::move(config))) {}

OnlinePipeApp::~OnlinePipeApp() = default;

void OnlinePipeApp::SetExternalStopFlag(
    const std::atomic<std::sig_atomic_t>* external_stop_flag) noexcept {
  impl_->external_stop_flag_ = external_stop_flag;
}

bool OnlinePipeApp::Start(std::string& error_out) {
  return impl_->Start(error_out);
}

bool OnlinePipeApp::Start() {
  std::string ignored;
  return Start(ignored);
}

void OnlinePipeApp::Stop() noexcept {
  impl_->Stop();
}

int OnlinePipeApp::Wait(std::string& error_out) {
  return impl_->Wait(error_out);
}

int OnlinePipeApp::Wait() {
  std::string ignored;
  return Wait(ignored);
}

bool OnlinePipeApp::is_running() const noexcept {
  return impl_->running_.load(std::memory_order_acquire);
}

const OnlinePipeConfig& OnlinePipeApp::config() const noexcept {
  return impl_->cfg_;
}

const std::string& OnlinePipeApp::rpc_endpoint() const noexcept {
  return impl_->cfg_.rpc_endpoint;
}

const std::string& OnlinePipeApp::state_pub_endpoint() const noexcept {
  return impl_->cfg_.state_pub_endpoint;
}

const std::string& OnlinePipeApp::slab_endpoint() const noexcept {
  return impl_->cfg_.slab_endpoint;
}

std::string OnlinePipeApp::last_error() const {
  std::lock_guard<std::mutex> lk(impl_->pipe_mu_);
  return impl_->run_error_;
}

void OnlinePipeApp::NotifyActiveRunContext(std::string_view run_id, bool is_baseline_mode) {
  impl_->NotifyActiveRunContext(run_id, is_baseline_mode);
}

bool OnlinePipeApp::GetStatusSnapshot(muon::v1::PipelineMetricsSnapshot& out) const {
  return impl_->GetStatusSnapshot(out);
}

bool OnlinePipeApp::GetTopologySnapshot(muon::v1::PipelineTopologySnapshot& out) const {
  return impl_->GetTopologySnapshot(out);
}

bool OnlinePipeApp::ReloadTopology(std::string_view topology_toml,
                                   bool persist_to_active_path,
                                   muon::v1::ReloadTopologyResponse& out) {
  return impl_->ReloadTopology(topology_toml, persist_to_active_path, out);
}

bool OnlinePipeApp::ConfigureTap(const muon::v1::ConfigureTapRequest& req,
                                 muon::v1::CommandResponse& out) {
  return impl_->ConfigureTap(req, out);
}

bool OnlinePipeApp::ResetQc(const muon::v1::ResetQcRequest& req,
                            muon::v1::CommandResponse& out) {
  return impl_->ResetQc(req, out);
}

muon::v1::RecordStageStatus OnlinePipeApp::RecordStage(const muon::v1::RecordStageRequest& req) {
  return impl_->RecordStage(req);
}

muon::v1::GetRecordingsResponse OnlinePipeApp::GetRecordings() const {
  muon::v1::GetRecordingsResponse out;
  (void)impl_->SnapshotRecordings(out);
  return out;
}

int RunOnlinePipeApp(const OnlinePipeConfig& cfg,
                     const std::atomic<std::sig_atomic_t>* external_stop_flag,
                     std::string& error_out) {
  OnlinePipeApp app(cfg);
  app.SetExternalStopFlag(external_stop_flag);
  if (!app.Start(error_out)) {
    return 1;
  }
  return app.Wait(error_out);
}

}  // namespace muon::online_pipe
