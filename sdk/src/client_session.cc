#include "muon/sdk/client_session.hh"

#include "sdk_internal.hh"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstring>
#include <deque>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>
#include <google/protobuf/util/json_util.h>

#include "muon/backbone/backbone.hh"
#include "../../include/muon/instrument/overview_helpers.hh"
#include "muon/sdk/instrument_runtime.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/env.pb.h"
#include "muon/v1/gas.pb.h"
#include "muon/v1/hv.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/lv.pb.h"
#include "muon/v1/pose.pb.h"
#include "muon/v1/regime.pb.h"
#include "muon/v1/telemetry.pb.h"
#include "muon/v1/vibration.pb.h"

namespace muon::sdk {

namespace detail {

namespace {

std::string ToLowerAscii(std::string_view sv) {
  std::string out;
  out.reserve(sv.size());
  for (char c : sv) {
    out.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
  }
  return out;
}

std::uint64_t NowUtcMs() noexcept {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
}

bool IsInprocEndpoint(std::string_view ep) noexcept {
  return ep.rfind("inproc://", 0U) == 0U;
}

void TouchAllCompiledContractDescriptors() {
  (void)muon::v1::InstrumentStatus::descriptor();
  (void)muon::v1::CapabilityDescriptor::descriptor();
  (void)muon::v1::StationOverview::descriptor();
  (void)muon::v1::StationConfigSnapshot::descriptor();
  (void)muon::v1::ScenarioReplayStatus::descriptor();
  (void)muon::v1::DaqStatus::descriptor();
  (void)muon::v1::PipelineMetricsSnapshot::descriptor();
  (void)muon::v1::ReplaySessionSnapshot::descriptor();
  (void)muon::v1::HvStatus::descriptor();
  (void)muon::v1::LvStatus::descriptor();
  (void)muon::v1::GasStatus::descriptor();
  (void)muon::v1::EnvStatus::descriptor();
  (void)muon::v1::VibrationStatus::descriptor();
  (void)muon::v1::PoseStatus::descriptor();
  (void)muon::v1::RegimeStatus::descriptor();
}

}  // namespace

bool ResolveGeneratedProtoRpc(std::string_view service_in,
                              std::string_view method_in,
                              ResolvedRpcProtoBinding& out) {
  out = ResolvedRpcProtoBinding{};
  const std::string low = ToLowerAscii(service_in);

  if (low == "instrument" || low == "instrumentcontrolservice" ||
      low == "muon.v1.instrumentcontrolservice") {
    out.proto_svc_full = "muon.v1.InstrumentControlService";
    out.wire_service = "instrument";
    out.group_key = "station";
  } else if (low == "scenario_replay" || low == "scenarioreplayservice" ||
             low == "muon.v1.scenarioreplayservice") {
    out.proto_svc_full = "muon.v1.ScenarioReplayService";
    out.wire_service = "scenario_replay";
    out.group_key = "scenario_replay";
  } else if (low == "config" || low == "configservice" || low == "muon.v1.configservice") {
    out.proto_svc_full = "muon.v1.ConfigService";
    out.wire_service = "config";
    out.group_key = "config";
  } else if (low == "daq" || low == "daqservice" || low == "muon.v1.daqservice") {
    out.proto_svc_full = "muon.v1.DaqService";
    out.wire_service = "daq";
    out.group_key = "daq";
  } else if (low == "replay" || low == "replayservice" || low == "muon.v1.replayservice") {
    out.proto_svc_full = "muon.v1.ReplayService";
    out.wire_service = "replay";
    out.group_key = "daq";
  } else if (low == "pipeline" || low == "dqm" || low == "pipelineservice" ||
             low == "muon.v1.pipelineservice") {
    out.proto_svc_full = "muon.v1.PipelineService";
    out.wire_service = "pipeline";
    out.group_key = "pipeline";
  } else if (low == "workbench_replay" || low == "workbenchreplayservice" ||
             low == "muon.v1.workbenchreplayservice") {
    out.proto_svc_full = "muon.v1.WorkbenchReplayService";
    out.wire_service = "workbench_replay";
    out.group_key = "workbench_replay";
  } else if (low == "telemetry_history" || low == "telem_historian" || low == "telem" ||
             low == "telem_tap" || low == "history" || low == "telemetryhistoryservice" ||
             low == "muon.v1.telemetryhistoryservice") {
    out.proto_svc_full = "muon.v1.TelemetryHistoryService";
    out.wire_service = "telemetry_history";
    out.group_key = "history";
  } else if (low == "hv" || low == "hvservice" || low == "muon.v1.hvservice") {
    out.proto_svc_full = "muon.v1.HvService";
    out.wire_service = "hv";
    out.group_key = "hv";
  } else if (low == "lv" || low == "lvservice" || low == "muon.v1.lvservice") {
    out.proto_svc_full = "muon.v1.LvService";
    out.wire_service = "lv";
    out.group_key = "lv";
  } else if (low == "gas" || low == "gasservice" || low == "muon.v1.gasservice") {
    out.proto_svc_full = "muon.v1.GasService";
    out.wire_service = "gas";
    out.group_key = "gas";
  } else if (low == "env" || low == "env/internal" || low == "env_internal" ||
             low == "env/external" || low == "env_external" || low == "envservice" ||
             low == "muon.v1.envservice") {
    out.proto_svc_full = "muon.v1.EnvService";
    out.wire_service = (low.rfind("env", 0U) == 0U && low != "envservice") ? low : "env";
    out.group_key = "env";
  } else if (low == "vibration" || low == "vibration/internal" || low == "vib_internal" ||
             low == "vibration/external" || low == "vib_external" ||
             low == "vibrationservice" || low == "muon.v1.vibrationservice") {
    out.proto_svc_full = "muon.v1.VibrationService";
    out.wire_service =
        (low != "vibrationservice" && low.rfind("muon.", 0U) != 0U) ? low : "vibration";
    out.group_key = "vibration";
  } else if (low == "pose" || low == "poseservice" || low == "muon.v1.poseservice") {
    out.proto_svc_full = "muon.v1.PoseService";
    out.wire_service = "pose";
    out.group_key = "pose";
  } else if (low == "regime" || low == "regimed" || low == "regimeservice" ||
             low == "muon.v1.regimeservice") {
    out.proto_svc_full = "muon.v1.RegimeService";
    out.wire_service = "regime";
    out.group_key = "regime";
  } else {
    out.proto_svc_full = std::string(service_in);
    out.wire_service = std::string(service_in);
    out.group_key = low;
  }

  TouchAllCompiledContractDescriptors();

  const auto* pool = google::protobuf::DescriptorPool::generated_pool();
  out.svc = pool->FindServiceByName(out.proto_svc_full);
  if (out.svc == nullptr) {
    out.canonical_method = std::string(method_in);
    return false;
  }
  const std::string in_mlow = ToLowerAscii(method_in);
  for (int i = 0; i < out.svc->method_count(); ++i) {
    const auto* md = out.svc->method(i);
    if (ToLowerAscii(md->name()) == in_mlow) {
      out.method = md;
      out.canonical_method = md->name();
      return true;
    }
  }
  return false;
}

std::string InferProtoTypeForTopic(std::string_view topic, std::string_view payload) {
  static constexpr std::string_view kStatusSfx = "/status";
  auto ends_with_status = [](std::string_view s) noexcept {
    return s.size() >= kStatusSfx.size() &&
           s.compare(s.size() - kStatusSfx.size(), kStatusSfx.size(), kStatusSfx) == 0;
  };
  if (topic == "state/daq/status" ||
      (topic.rfind("state/daq/", 0U) == 0U && ends_with_status(topic))) {
    return "muon.v1.DaqStatus";
  }
  if (topic == "state/daq_replay/status") {
    return "muon.v1.ReplayStatus";
  }
  if (topic == "state/pipeline/metrics") {
    return "muon.v1.PipelineMetricsSnapshot";
  }
  if (topic == "state/pipeline/recordings") {
    return "muon.v1.GetRecordingsResponse";
  }
  if (topic == "state/pipeline/tracks" || topic.rfind("state/pipeline/tracks/", 0U) == 0U ||
      topic == "tap" || topic.rfind("tap/pipeline/", 0U) == 0U) {
    return "muon.v1.PipelineTapSample";
  }
  if (topic == "state/workbench_replay/session" ||
      topic.rfind("state/workbench_replay/", 0U) == 0U) {
    return "muon.v1.ReplaySessionSnapshot";
  }
  if (topic == "state/hil_sim/status") {
    return "muon.v1.ScenarioReplayStatus";
  }
  if (topic == "state/instrument/status") {
    return "muon.v1.InstrumentStatus";
  }
  if (topic == "event/instrument/journal") {
    return "muon.v1.JournalEntry";
  }
  if (topic == "state/instrument/capabilities") {
    return "muon.v1.CapabilityDescriptor";
  }
  if (topic == "state/instrument/overview") {
    return "muon.v1.StationOverview";
  }
  if (topic == "state/regime/status") {
    return "muon.v1.RegimeStatus";
  }
  if ((topic == "state/domain/hv/status" || topic.rfind("state/domain/hv/", 0U) == 0U) &&
      ends_with_status(topic)) {
    return "muon.v1.HvStatus";
  }
  if ((topic == "state/domain/lv/status" || topic.rfind("state/domain/lv/", 0U) == 0U) &&
      ends_with_status(topic)) {
    return "muon.v1.LvStatus";
  }
  if ((topic == "state/domain/gas/status" || topic.rfind("state/domain/gas/", 0U) == 0U) &&
      ends_with_status(topic)) {
    return "muon.v1.GasStatus";
  }
  if ((topic == "state/domain/env/status" || topic.rfind("state/domain/env/", 0U) == 0U) &&
      ends_with_status(topic)) {
    return "muon.v1.EnvStatus";
  }
  if ((topic == "state/domain/vibration/status" ||
       topic.rfind("state/domain/vibration/", 0U) == 0U) &&
      ends_with_status(topic)) {
    return "muon.v1.VibrationStatus";
  }
  if ((topic == "state/domain/pose/status" || topic.rfind("state/domain/pose/", 0U) == 0U) &&
      ends_with_status(topic)) {
    return "muon.v1.PoseStatus";
  }
  if (topic == "state/telemetry/metrics" || topic == "event/telemetry/metrics") {
    return "muon.v1.MetricBatch";
  }
  if (!payload.empty() && payload.front() == '{') {
    return "application/json";
  }
  return {};
}

namespace {

/// Deadlock-free shared subscription, LVC cache, edge-triggered wakeup, GUI-thread drain,
/// and Protobuf/JSON RPC engine backing both `InprocClientSession` and `BackboneClientSession`.
class ClientSessionEngine {
 public:
  using EndpointResolver =
      std::function<std::string(std::string_view raw_service, const ResolvedRpcProtoBinding&)>;

  explicit ClientSessionEngine(std::size_t max_pending_queue = 4096U,
                               std::uint32_t rpc_timeout_ms = 3000U)
      : max_pending_queue_(std::max<std::size_t>(16U, max_pending_queue)),
        rpc_timeout_ms_(std::max<std::uint32_t>(50U, rpc_timeout_ms)) {}

  ~ClientSessionEngine() { StopTransport(); }

  bool StartTransport(muon::backbone::BackboneContext& ctx,
                      const std::vector<std::string>& state_endpoints,
                      EndpointResolver rpc_resolver,
                      std::string& error_out) {
    std::lock_guard<std::mutex> tlk(transport_mu_);
    if (running_.load(std::memory_order_acquire)) {
      return true;
    }

    std::vector<std::string> unique_state_eps;
    for (const auto& ep : state_endpoints) {
      if (!ep.empty() && ep != "none" &&
          std::find(unique_state_eps.begin(), unique_state_eps.end(), ep) ==
              unique_state_eps.end()) {
        unique_state_eps.push_back(ep);
      }
    }

    std::vector<std::string> initial_prefixes;
    {
      std::lock_guard<std::mutex> slk(state_mu_);
      initial_prefixes.reserve(prefix_refcounts_.size());
      for (const auto& kv : prefix_refcounts_) {
        if (kv.second > 0U) {
          initial_prefixes.push_back(kv.first);
        }
      }
    }

    try {
      ctx_ = &ctx;
      rpc_resolver_ = std::move(rpc_resolver);
      subscribers_.clear();
      subscribers_.reserve(unique_state_eps.size());

      for (const auto& ep : unique_state_eps) {
        auto sub = std::make_unique<muon::backbone::StateSubscriber>(ctx, ep);
        sub->set_handler([this](std::string_view topic, std::string_view payload) {
          OnIncomingMessage(topic, payload);
        });
        for (const auto& pfx : initial_prefixes) {
          sub->subscribe(pfx);
        }
        sub->start();
        subscribers_.push_back(std::move(sub));
      }
      running_.store(true, std::memory_order_release);
      return true;
    } catch (const std::exception& ex) {
      error_out = ex.what();
      StopTransportLocked();
      return false;
    }
  }

  void StopTransport() noexcept {
    std::vector<SubscriptionEntry> dead_subs;
    std::deque<PendingItem> dead_pending;
    WakeupNotifier dead_wakeup;
    {
      std::lock_guard<std::mutex> tlk(transport_mu_);
      StopTransportLocked();
      std::lock_guard<std::mutex> slk(state_mu_);
      dead_subs.swap(subs_);
      dead_pending.swap(pending_queue_);
      active_sub_ids_.clear();
      prefix_refcounts_.clear();
      wakeup_pending_ = false;
      dead_wakeup = std::move(wakeup_notifier_);
    }
  }

  bool is_running() const noexcept { return running_.load(std::memory_order_acquire); }

  void SetWakeupNotifier(WakeupNotifier on_wakeup) {
    WakeupNotifier old_wakeup;
    WakeupNotifier fire_now;
    {
      std::lock_guard<std::mutex> slk(state_mu_);
      old_wakeup = std::move(wakeup_notifier_);
      wakeup_notifier_ = std::move(on_wakeup);
      if (wakeup_notifier_ && !pending_queue_.empty() && !wakeup_pending_) {
        wakeup_pending_ = true;
        fire_now = wakeup_notifier_;
      }
    }
    old_wakeup = nullptr;
    if (fire_now) {
      fire_now();
    }
  }

  std::uint64_t Subscribe(std::string_view topic_prefix,
                          TopicCallback cb,
                          bool deliver_on_drain) {
    if (!cb) {
      return 0ULL;
    }
    const std::string prefix(topic_prefix);
    const std::uint64_t sub_id = next_sub_id_.fetch_add(1ULL, std::memory_order_relaxed);
    auto cancelled = std::make_shared<std::atomic<bool>>(false);

    bool need_zmq_subscribe = false;
    std::vector<std::shared_ptr<const RawTopicSample>> cached_matches;
    WakeupNotifier fire_now;

    {
      std::lock_guard<std::mutex> slk(state_mu_);
      const std::size_t prev_refs = prefix_refcounts_[prefix]++;
      need_zmq_subscribe = (prev_refs == 0U);
      subs_.push_back(SubscriptionEntry{sub_id, prefix, cb, deliver_on_drain, cancelled});
      active_sub_ids_.insert(sub_id);

      // If this prefix was already active on the underlying StateSubscriber, hydrate the new
      // subscriber from our in-memory topic LVC cache immediately.
      if (!need_zmq_subscribe && running_.load(std::memory_order_acquire)) {
        for (const auto& kv : topic_lvc_) {
          if (prefix.empty() || kv.first.compare(0U, prefix.size(), prefix) == 0) {
            cached_matches.push_back(kv.second);
          }
        }
        if (deliver_on_drain && !cached_matches.empty()) {
          std::vector<PendingItem> evicted;
          for (const auto& s : cached_matches) {
            EnqueueLocked(PendingItem{sub_id, cb, s, cancelled}, evicted);
          }
          if (!wakeup_pending_ && wakeup_notifier_) {
            wakeup_pending_ = true;
            fire_now = wakeup_notifier_;
          }
          cached_matches.clear();
        }
      }
    }

    if (need_zmq_subscribe) {
      std::lock_guard<std::mutex> tlk(transport_mu_);
      if (running_.load(std::memory_order_acquire)) {
        for (auto& sub : subscribers_) {
          sub->subscribe(prefix);
        }
      }
    }

    for (const auto& s : cached_matches) {
      cb(*s);
    }
    if (fire_now) {
      fire_now();
    }
    return sub_id;
  }

  void Unsubscribe(std::uint64_t sub_id) {
    if (sub_id == 0ULL) {
      return;
    }
    std::string prefix_to_unsub;
    bool need_zmq_unsubscribe = false;
    std::vector<SubscriptionEntry> dead_subs;
    std::vector<PendingItem> dead_items;

    {
      std::lock_guard<std::mutex> slk(state_mu_);
      active_sub_ids_.erase(sub_id);
      for (auto it = subs_.begin(); it != subs_.end(); ++it) {
        if (it->id == sub_id) {
          it->cancelled->store(true, std::memory_order_release);
          auto ref_it = prefix_refcounts_.find(it->prefix);
          if (ref_it != prefix_refcounts_.end()) {
            if (ref_it->second <= 1U) {
              prefix_to_unsub = ref_it->first;
              prefix_refcounts_.erase(ref_it);
              need_zmq_unsubscribe = true;
            } else {
              --ref_it->second;
            }
          }
          dead_subs.push_back(std::move(*it));
          subs_.erase(it);
          break;
        }
      }

      if (!pending_queue_.empty()) {
        std::deque<PendingItem> kept;
        while (!pending_queue_.empty()) {
          PendingItem item = std::move(pending_queue_.front());
          pending_queue_.pop_front();
          if (item.sub_id == sub_id) {
            dead_items.push_back(std::move(item));
          } else {
            kept.push_back(std::move(item));
          }
        }
        pending_queue_.swap(kept);
        if (pending_queue_.empty()) {
          wakeup_pending_ = false;
        }
      }
    }

    dead_subs.clear();
    dead_items.clear();

    if (need_zmq_unsubscribe) {
      std::lock_guard<std::mutex> tlk(transport_mu_);
      if (running_.load(std::memory_order_acquire)) {
        for (auto& sub : subscribers_) {
          sub->unsubscribe(prefix_to_unsub);
        }
      }
    }
  }

  std::size_t DrainPendingCallbacks(std::size_t max_items) {
    const std::size_t limit = (max_items == 0U) ? 256U : max_items;
    std::vector<PendingItem> batch;
    std::vector<PendingItem> discarded;
    {
      std::lock_guard<std::mutex> slk(state_mu_);
      if (pending_queue_.empty()) {
        wakeup_pending_ = false;
        return 0U;
      }
      batch.reserve(std::min(limit, pending_queue_.size()));
      while (batch.size() < limit && !pending_queue_.empty()) {
        PendingItem item = std::move(pending_queue_.front());
        pending_queue_.pop_front();
        if (!item.cancelled->load(std::memory_order_acquire) &&
            active_sub_ids_.count(item.sub_id) != 0U) {
          batch.push_back(std::move(item));
        } else {
          discarded.push_back(std::move(item));
        }
      }
      if (pending_queue_.empty()) {
        // Disarm edge atomically BEFORE running callbacks so any background frame arriving
        // while callbacks run triggers a fresh edge wakeup.
        wakeup_pending_ = false;
      }
    }
    discarded.clear();

    std::size_t invoked = 0U;
    for (const auto& item : batch) {
      if (item.cancelled->load(std::memory_order_acquire)) {
        continue;
      }
      item.cb(*item.sample);
      ++invoked;
    }

    // If `max_items` budget left additional items queued, schedule a continuation wakeup
    // so the GUI event loop processes the next slice without starving UI input/paint events.
    WakeupNotifier continuation_wakeup;
    {
      std::lock_guard<std::mutex> slk(state_mu_);
      if (!pending_queue_.empty()) {
        wakeup_pending_ = true;
        continuation_wakeup = wakeup_notifier_;
      }
    }
    if (continuation_wakeup) {
      continuation_wakeup();
    }
    return invoked;
  }

  bool CallRpcProto(std::string_view service,
                    std::string_view method,
                    const void* req_bytes,
                    std::size_t req_size,
                    std::vector<std::uint8_t>& resp_bytes_out,
                    std::string* error_out) {
    resp_bytes_out.clear();
    if (req_size > 0U && req_bytes == nullptr) {
      if (error_out != nullptr) {
        *error_out = "CallRpcProto: req_bytes is null with req_size > 0";
      }
      return false;
    }

    ResolvedRpcProtoBinding binding{};
    const bool known_proto = ResolveGeneratedProtoRpc(service, method, binding);
    if (!known_proto && binding.svc != nullptr) {
      if (error_out != nullptr) {
        *error_out = "Unknown RPC method '" + std::string(method) + "' on service '" +
                     binding.proto_svc_full + "'";
      }
      return false;
    }

    std::shared_ptr<muon::backbone::ControlClient> cli;
    {
      std::lock_guard<std::mutex> tlk(transport_mu_);
      if (!running_.load(std::memory_order_acquire) || ctx_ == nullptr || !rpc_resolver_) {
        if (error_out != nullptr) {
          *error_out = "IClientSession is not started";
        }
        return false;
      }
      const std::string target_ep = rpc_resolver_(service, binding);
      if (target_ep.empty()) {
        if (error_out != nullptr) {
          *error_out = "No RPC endpoint configured for service '" + std::string(service) + "'";
        }
        return false;
      }
      auto it = rpc_clients_.find(target_ep);
      if (it == rpc_clients_.end()) {
        muon::backbone::ControlClientOptions copts{};
        copts.default_timeout = std::chrono::milliseconds(rpc_timeout_ms_);
        auto created = std::make_shared<muon::backbone::ControlClient>(*ctx_, target_ep, copts);
        it = rpc_clients_.emplace(target_ep, std::move(created)).first;
      }
      cli = it->second;
    }

    std::string req_payload;
    if (req_size > 0U) {
      req_payload.assign(static_cast<const char*>(req_bytes), req_size);
    }

    muon::backbone::ControlCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(rpc_timeout_ms_);
    ropts.caller = "muon_sdk_session";

    const std::string& method_wire =
        !binding.canonical_method.empty() ? binding.canonical_method : std::string(method);
    auto raw = cli->call_raw(binding.wire_service, method_wire, req_payload, ropts);
    if (!raw.status.ok && raw.status.status == 404 && !binding.proto_svc_full.empty() &&
        binding.proto_svc_full != binding.wire_service) {
      raw = cli->call_raw(binding.proto_svc_full, method_wire, req_payload, ropts);
    }

    if (!raw.status.ok) {
      if (error_out != nullptr) {
        *error_out = raw.status.error_code.empty()
                         ? raw.status.detail
                         : (raw.status.error_code + ": " + raw.status.detail);
      }
      return false;
    }

    const auto* out_ptr = reinterpret_cast<const std::uint8_t*>(raw.payload.data());
    resp_bytes_out.assign(out_ptr, out_ptr + raw.payload.size());
    return true;
  }

  bool CallRpcJson(std::string_view service,
                   std::string_view method,
                   std::string_view req_json,
                   std::string& resp_json_out,
                   std::string* error_out) {
    resp_json_out.clear();
    ResolvedRpcProtoBinding binding{};
    if (!ResolveGeneratedProtoRpc(service, method, binding) || binding.method == nullptr) {
      if (error_out != nullptr) {
        *error_out =
            "Unknown RPC service/method: " + std::string(service) + "/" + std::string(method);
      }
      return false;
    }

    auto* factory = google::protobuf::MessageFactory::generated_factory();
    const auto* in_proto = factory->GetPrototype(binding.method->input_type());
    const auto* out_proto = factory->GetPrototype(binding.method->output_type());
    if (in_proto == nullptr || out_proto == nullptr) {
      if (error_out != nullptr) {
        *error_out = "Failed to resolve compiled Protobuf prototype for " +
                     binding.method->full_name();
      }
      return false;
    }

    std::unique_ptr<google::protobuf::Message> req_msg(in_proto->New());
    const std::string eff_req = req_json.empty() ? "{}" : std::string(req_json);
    google::protobuf::util::JsonParseOptions parse_opts;
    parse_opts.ignore_unknown_fields = true;
    const auto jst =
        google::protobuf::util::JsonStringToMessage(eff_req, req_msg.get(), parse_opts);
    if (!jst.ok()) {
      if (error_out != nullptr) {
        *error_out = "Invalid JSON request for " + binding.method->input_type()->full_name() +
                     ": " + std::string(jst.message());
      }
      return false;
    }

    std::string req_bytes;
    if (!req_msg->SerializeToString(&req_bytes)) {
      if (error_out != nullptr) {
        *error_out = "Failed to serialize request Protobuf";
      }
      return false;
    }

    std::vector<std::uint8_t> resp_bytes;
    if (!CallRpcProto(service, method, req_bytes.data(), req_bytes.size(), resp_bytes,
                      error_out)) {
      return false;
    }

    std::unique_ptr<google::protobuf::Message> rep_msg(out_proto->New());
    if (!rep_msg->ParseFromArray(resp_bytes.data(), static_cast<int>(resp_bytes.size()))) {
      if (error_out != nullptr) {
        *error_out = "Failed to parse binary RPC response for " +
                     binding.method->output_type()->full_name();
      }
      return false;
    }

    google::protobuf::util::JsonPrintOptions print_opts;
    print_opts.always_print_primitive_fields = true;
    print_opts.preserve_proto_field_names = true;
    const auto pst =
        google::protobuf::util::MessageToJsonString(*rep_msg, &resp_json_out, print_opts);
    if (!pst.ok()) {
      if (error_out != nullptr) {
        *error_out = "Failed to encode RPC response to JSON: " + std::string(pst.message());
      }
      return false;
    }
    return true;
  }

  void GetObservedRemoteSafety(bool& run_active_out, double& max_hv_abs_v_out) const {
    run_active_out = observed_run_active_.load(std::memory_order_acquire);
    max_hv_abs_v_out = observed_max_hv_abs_v_.load(std::memory_order_acquire);
  }

 private:
  struct SubscriptionEntry {
    std::uint64_t id{0};
    std::string prefix;
    TopicCallback cb;
    bool deliver_on_drain{true};
    std::shared_ptr<std::atomic<bool>> cancelled;
  };

  struct PendingItem {
    std::uint64_t sub_id{0};
    TopicCallback cb;
    std::shared_ptr<const RawTopicSample> sample;
    std::shared_ptr<std::atomic<bool>> cancelled;
  };

  void StopTransportLocked() noexcept {
    running_.store(false, std::memory_order_release);
    for (auto& sub : subscribers_) {
      if (sub) {
        sub->stop();
      }
    }
    subscribers_.clear();
    for (auto& kv : rpc_clients_) {
      if (kv.second) {
        kv.second->stop();
      }
    }
    rpc_clients_.clear();
    ctx_ = nullptr;
  }

  void EnqueueLocked(PendingItem item, std::vector<PendingItem>& evicted_out) {
    if (pending_queue_.size() >= max_pending_queue_) {
      evicted_out.push_back(std::move(pending_queue_.front()));
      pending_queue_.pop_front();
    }
    pending_queue_.push_back(std::move(item));
  }

  void UpdateObservedSafetyTelemetry(std::string_view topic, std::string_view payload) {
    if (topic == "state/daq/status" ||
        (topic.rfind("state/daq/", 0U) == 0U && topic.size() > 17U &&
         topic.substr(topic.size() - 7U) == "/status")) {
      muon::v1::DaqStatus ds;
      if (ds.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
        observed_run_active_.store(ds.state() == muon::v1::DAQ_STATE_RUNNING ||
                                       ds.state() == muon::v1::DAQ_STATE_STARTING,
                                   std::memory_order_release);
      }
    } else if (topic == "state/domain/hv/status" ||
               (topic.rfind("state/domain/hv/", 0U) == 0U && topic.size() > 23U &&
                topic.substr(topic.size() - 7U) == "/status")) {
      muon::v1::HvStatus hs;
      if (hs.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
        double vmax = 0.0;
        for (const auto& ch : hs.channels()) {
          vmax = std::max(vmax, std::abs(ch.voltage_v()));
          if (ch.state() == muon::v1::HV_STATE_ON ||
              ch.state() == muon::v1::HV_STATE_RAMPING_UP) {
            vmax = std::max(vmax, std::abs(ch.setpoint_v()));
          }
        }
        observed_max_hv_abs_v_.store(vmax, std::memory_order_release);
      }
    } else if (topic == "state/instrument/overview") {
      muon::v1::StationOverview ov;
      if (ov.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
        if (const auto* ds = muon::instrument::FindSnapshotDaq(ov)) {
          observed_run_active_.store(ds->state() == muon::v1::DAQ_STATE_RUNNING ||
                                         ds->state() == muon::v1::DAQ_STATE_STARTING,
                                     std::memory_order_release);
        }
        if (const auto* hv = muon::instrument::FindSnapshotHv(ov)) {
          double vmax = 0.0;
          for (const auto& ch : hv->channels()) {
            vmax = std::max(vmax, std::abs(ch.voltage_v()));
            if (ch.state() == muon::v1::HV_STATE_ON ||
                ch.state() == muon::v1::HV_STATE_RAMPING_UP) {
              vmax = std::max(vmax, std::abs(ch.setpoint_v()));
            }
          }
          observed_max_hv_abs_v_.store(vmax, std::memory_order_release);
        }
      }
    }
  }

  void OnIncomingMessage(std::string_view topic, std::string_view payload) {
    UpdateObservedSafetyTelemetry(topic, payload);

    auto sample = std::make_shared<RawTopicSample>();
    sample->topic.assign(topic.data(), topic.size());
    sample->proto_type = InferProtoTypeForTopic(topic, payload);
    const auto* raw_ptr = reinterpret_cast<const std::uint8_t*>(payload.data());
    sample->proto_bytes.assign(raw_ptr, raw_ptr + payload.size());
    sample->received_utc_ms = NowUtcMs();

    std::vector<SubscriptionEntry> immediate_targets;
    std::vector<PendingItem> evicted_items;
    WakeupNotifier fire_now;

    {
      std::lock_guard<std::mutex> slk(state_mu_);
      if (topic_lvc_.size() >= 256U && topic_lvc_.find(sample->topic) == topic_lvc_.end()) {
        topic_lvc_.erase(topic_lvc_.begin());
      }
      topic_lvc_[sample->topic] = sample;

      bool queued_any = false;
      for (const auto& entry : subs_) {
        if (entry.cancelled->load(std::memory_order_acquire)) {
          continue;
        }
        if (!entry.prefix.empty() &&
            sample->topic.compare(0U, entry.prefix.size(), entry.prefix) != 0) {
          continue;
        }
        if (entry.deliver_on_drain) {
          EnqueueLocked(PendingItem{entry.id, entry.cb, sample, entry.cancelled}, evicted_items);
          queued_any = true;
        } else {
          immediate_targets.push_back(entry);
        }
      }

      if (queued_any && !wakeup_pending_ && wakeup_notifier_) {
        wakeup_pending_ = true;
        fire_now = wakeup_notifier_;
      }
    }

    evicted_items.clear();

    for (const auto& entry : immediate_targets) {
      if (!entry.cancelled->load(std::memory_order_acquire)) {
        entry.cb(*sample);
      }
    }
    if (fire_now) {
      fire_now();
    }
  }

  const std::size_t max_pending_queue_;
  const std::uint32_t rpc_timeout_ms_;

  std::mutex transport_mu_;
  muon::backbone::BackboneContext* ctx_{nullptr};
  EndpointResolver rpc_resolver_;
  std::vector<std::unique_ptr<muon::backbone::StateSubscriber>> subscribers_;
  std::unordered_map<std::string, std::shared_ptr<muon::backbone::ControlClient>> rpc_clients_;
  std::atomic<bool> running_{false};

  // Leaf lock: NEVER held across user callbacks or ZMQ actor calls.
  std::mutex state_mu_;
  std::vector<SubscriptionEntry> subs_;
  std::set<std::uint64_t> active_sub_ids_;
  std::map<std::string, std::size_t> prefix_refcounts_;
  std::map<std::string, std::shared_ptr<const RawTopicSample>> topic_lvc_;
  std::deque<PendingItem> pending_queue_;
  WakeupNotifier wakeup_notifier_;
  bool wakeup_pending_{false};
  std::atomic<std::uint64_t> next_sub_id_{1ULL};

  std::atomic<bool> observed_run_active_{false};
  std::atomic<double> observed_max_hv_abs_v_{0.0};
};

// -----------------------------------------------------------------------------
// 1. In-Process (`inproc://`) Client Session attached to InstrumentRuntime
// -----------------------------------------------------------------------------

class InprocClientSession final : public IClientSession {
 public:
  class AttachmentHandle final : public IAttachedInprocSession {
   public:
    explicit AttachmentHandle(ClientSessionEngine& eng) : eng_(eng) {}
    void OnRuntimeStopping() noexcept override { eng_.StopTransport(); }

   private:
    ClientSessionEngine& eng_;
  };

  explicit InprocClientSession(std::shared_ptr<RuntimeSessionBridge> bridge)
      : bridge_(std::move(bridge)),
        engine_(4096U, 3000U),
        attachment_(std::make_shared<AttachmentHandle>(engine_)) {
    if (bridge_) {
      std::lock_guard<std::mutex> lk(bridge_->mu);
      bridge_->sessions.push_back(attachment_);
    }
  }

  ~InprocClientSession() override { Stop(); }

  bool Start(std::string& error_out) override {
    if (engine_.is_running()) {
      return true;
    }
    if (!bridge_) {
      error_out = "InprocClientSession: null InstrumentRuntime bridge";
      return false;
    }

    muon::backbone::BackboneContext* ctx = nullptr;
    std::string rpc_ep;
    std::string pipe_rpc_ep;
    std::string state_ep;
    std::string pipe_state_ep;
    {
      std::lock_guard<std::mutex> lk(bridge_->mu);
      if (bridge_->runtime == nullptr || bridge_->bb_ctx == nullptr ||
          !bridge_->runtime->is_running()) {
        error_out = "Cannot Start InprocClientSession: InstrumentRuntime is not started";
        return false;
      }
      ctx = bridge_->bb_ctx;
      rpc_ep = bridge_->rpc_ep;
      pipe_rpc_ep = bridge_->pipe_rpc_ep;
      state_ep = bridge_->state_ep;
      pipe_state_ep = bridge_->pipe_state_ep;
    }

    return engine_.StartTransport(
        *ctx, {state_ep, pipe_state_ep},
        [rpc_ep, pipe_rpc_ep](std::string_view, const ResolvedRpcProtoBinding& b) {
          return (b.group_key == "pipeline") ? pipe_rpc_ep : rpc_ep;
        },
        error_out);
  }

  void Stop() noexcept override { engine_.StopTransport(); }

  void SetWakeupNotifier(WakeupNotifier on_wakeup) override {
    engine_.SetWakeupNotifier(std::move(on_wakeup));
  }

  std::uint64_t Subscribe(std::string_view topic_prefix,
                          TopicCallback cb,
                          bool deliver_on_drain) override {
    return engine_.Subscribe(topic_prefix, std::move(cb), deliver_on_drain);
  }

  void Unsubscribe(std::uint64_t sub_id) override { engine_.Unsubscribe(sub_id); }

  std::size_t DrainPendingCallbacks(std::size_t max_items) override {
    return engine_.DrainPendingCallbacks(max_items);
  }

  bool CallRpcProto(std::string_view service,
                    std::string_view method,
                    const void* req_bytes,
                    std::size_t req_size,
                    std::vector<std::uint8_t>& resp_bytes_out,
                    std::string* error_out) override {
    return engine_.CallRpcProto(service, method, req_bytes, req_size, resp_bytes_out, error_out);
  }

  bool CallRpcJson(std::string_view service,
                   std::string_view method,
                   std::string_view req_json,
                   std::string& resp_json_out,
                   std::string* error_out) override {
    return engine_.CallRpcJson(service, method, req_json, resp_json_out, error_out);
  }

  bool CanCloseSafely(SafetyCloseCheck* detail_out) const override {
    InstrumentRuntime* rt = nullptr;
    if (bridge_) {
      std::lock_guard<std::mutex> lk(bridge_->mu);
      rt = bridge_->runtime;
    }
    if (rt == nullptr) {
      if (detail_out != nullptr) {
        SafetyCloseCheck chk{};
        chk.can_close_safely = true;
        chk.reason = "stopped";
        *detail_out = std::move(chk);
      }
      return true;
    }
    return rt->CanCloseSafely(detail_out);
  }

 private:
  std::shared_ptr<RuntimeSessionBridge> bridge_;
  ClientSessionEngine engine_;
  std::shared_ptr<AttachmentHandle> attachment_;
};

// -----------------------------------------------------------------------------
// 2. Remote ZMQ Backbone (`ipc://` / `tcp://`) Client Session
// -----------------------------------------------------------------------------

class BackboneClientSession final : public IClientSession {
 public:
  explicit BackboneClientSession(RemoteSessionEndpoints endpoints)
      : cfg_(std::move(endpoints)), engine_(cfg_.max_pending_queue, cfg_.rpc_timeout_ms) {}

  ~BackboneClientSession() override { Stop(); }

  bool Start(std::string& error_out) override {
    if (engine_.is_running()) {
      return true;
    }

    std::vector<std::string> state_eps;
    if (!cfg_.state_endpoint.empty()) state_eps.push_back(cfg_.state_endpoint);
    if (!cfg_.pipe_state_endpoint.empty()) state_eps.push_back(cfg_.pipe_state_endpoint);
    for (const auto& ep : cfg_.extra_state_endpoints) {
      if (!ep.empty()) state_eps.push_back(ep);
    }

    const bool has_any_rpc =
        !cfg_.rpc_endpoint.empty() || !cfg_.daq_rpc_endpoint.empty() ||
        !cfg_.pipe_rpc_endpoint.empty() || !cfg_.replay_rpc_endpoint.empty() ||
        !cfg_.history_rpc_endpoint.empty() || !cfg_.service_rpc_overrides.empty();
    if (!has_any_rpc && state_eps.empty()) {
      error_out = "RemoteSessionEndpoints has neither RPC nor StateBus endpoints configured";
      return false;
    }

    bool all_inproc = true;
    auto check_ep = [&](const std::string& ep) {
      if (!ep.empty() && ep != "none" && !IsInprocEndpoint(ep)) {
        all_inproc = false;
      }
    };
    check_ep(cfg_.rpc_endpoint);
    check_ep(cfg_.daq_rpc_endpoint);
    check_ep(cfg_.pipe_rpc_endpoint);
    check_ep(cfg_.replay_rpc_endpoint);
    check_ep(cfg_.history_rpc_endpoint);
    for (const auto& kv : cfg_.service_rpc_overrides) {
      check_ep(kv.second);
    }
    for (const auto& ep : state_eps) {
      check_ep(ep);
    }

    owned_ctx_ = std::make_unique<muon::backbone::BackboneContext>(all_inproc ? 0 : 1);

    if (!engine_.StartTransport(
            *owned_ctx_, state_eps,
            [this](std::string_view raw_svc, const ResolvedRpcProtoBinding& b) {
              return ResolveRpcEndpoint(raw_svc, b);
            },
            error_out)) {
      owned_ctx_->shutdown();
      owned_ctx_.reset();
      return false;
    }
    return true;
  }

  void Stop() noexcept override {
    engine_.StopTransport();
    if (owned_ctx_) {
      owned_ctx_->shutdown();
      owned_ctx_.reset();
    }
  }

  void SetWakeupNotifier(WakeupNotifier on_wakeup) override {
    engine_.SetWakeupNotifier(std::move(on_wakeup));
  }

  std::uint64_t Subscribe(std::string_view topic_prefix,
                          TopicCallback cb,
                          bool deliver_on_drain) override {
    return engine_.Subscribe(topic_prefix, std::move(cb), deliver_on_drain);
  }

  void Unsubscribe(std::uint64_t sub_id) override { engine_.Unsubscribe(sub_id); }

  std::size_t DrainPendingCallbacks(std::size_t max_items) override {
    return engine_.DrainPendingCallbacks(max_items);
  }

  bool CallRpcProto(std::string_view service,
                    std::string_view method,
                    const void* req_bytes,
                    std::size_t req_size,
                    std::vector<std::uint8_t>& resp_bytes_out,
                    std::string* error_out) override {
    return engine_.CallRpcProto(service, method, req_bytes, req_size, resp_bytes_out, error_out);
  }

  bool CallRpcJson(std::string_view service,
                   std::string_view method,
                   std::string_view req_json,
                   std::string& resp_json_out,
                   std::string* error_out) override {
    return engine_.CallRpcJson(service, method, req_json, resp_json_out, error_out);
  }

  bool CanCloseSafely(SafetyCloseCheck* detail_out) const override {
    SafetyCloseCheck chk{};
    if (!engine_.is_running()) {
      chk.can_close_safely = true;
      chk.reason = "disconnected";
      if (detail_out != nullptr) *detail_out = std::move(chk);
      return true;
    }

    engine_.GetObservedRemoteSafety(chk.run_active, chk.max_hv_abs_v);
    chk.hv_energized = (chk.max_hv_abs_v > 50.0);
    if (!cfg_.enforce_remote_close_guard) {
      chk.can_close_safely = true;
      chk.reason = "remote_session_detach_safe";
    } else {
      chk.can_close_safely = (!chk.run_active && !chk.hv_energized);
      if (!chk.can_close_safely) {
        chk.reason = chk.run_active
                         ? "Remote station acquisition run is active"
                         : "Remote station HV channels energized above 50 V";
      } else {
        chk.reason = "remote_idle_and_hv_safe";
      }
    }
    const bool ok = chk.can_close_safely;
    if (detail_out != nullptr) {
      *detail_out = std::move(chk);
    }
    return ok;
  }

 private:
  std::string ResolveRpcEndpoint(std::string_view raw_svc,
                                 const ResolvedRpcProtoBinding& b) const {
    const std::string raw_low = ToLowerAscii(raw_svc);
    for (const auto& kv : cfg_.service_rpc_overrides) {
      const std::string klow = ToLowerAscii(kv.first);
      if (!kv.second.empty() &&
          (klow == raw_low || klow == b.group_key || klow == ToLowerAscii(b.proto_svc_full) ||
           klow == ToLowerAscii(b.wire_service))) {
        return kv.second;
      }
    }
    if (b.group_key == "pipeline" && !cfg_.pipe_rpc_endpoint.empty()) {
      return cfg_.pipe_rpc_endpoint;
    }
    if (b.group_key == "daq" && !cfg_.daq_rpc_endpoint.empty()) {
      return cfg_.daq_rpc_endpoint;
    }
    if (b.group_key == "workbench_replay" && !cfg_.replay_rpc_endpoint.empty()) {
      return cfg_.replay_rpc_endpoint;
    }
    if (b.group_key == "history" && !cfg_.history_rpc_endpoint.empty()) {
      return cfg_.history_rpc_endpoint;
    }
    if (!cfg_.rpc_endpoint.empty()) {
      return cfg_.rpc_endpoint;
    }
    if (!cfg_.replay_rpc_endpoint.empty()) {
      return cfg_.replay_rpc_endpoint;
    }
    if (!cfg_.pipe_rpc_endpoint.empty()) {
      return cfg_.pipe_rpc_endpoint;
    }
    if (!cfg_.daq_rpc_endpoint.empty()) {
      return cfg_.daq_rpc_endpoint;
    }
    return cfg_.history_rpc_endpoint;
  }

  RemoteSessionEndpoints cfg_;
  std::unique_ptr<muon::backbone::BackboneContext> owned_ctx_;
  ClientSessionEngine engine_;
};

std::mutex& GatewayFactoryMutex() {
  static std::mutex s_mu;
  return s_mu;
}

GatewaySessionFactory& RegisteredGatewayFactorySlot() {
  static GatewaySessionFactory s_factory;
  return s_factory;
}

}  // namespace

std::unique_ptr<IClientSession> MakeInprocClientSession(
    std::shared_ptr<RuntimeSessionBridge> bridge) {
  return std::make_unique<InprocClientSession>(std::move(bridge));
}

}  // namespace detail

std::unique_ptr<IClientSession> CreateBackboneClientSession(
    const RemoteSessionEndpoints& endpoints) {
  return std::make_unique<detail::BackboneClientSession>(endpoints);
}

void RegisterGatewayClientSessionFactory(GatewaySessionFactory factory) {
  std::lock_guard<std::mutex> lk(detail::GatewayFactoryMutex());
  detail::RegisteredGatewayFactorySlot() = std::move(factory);
}

std::unique_ptr<IClientSession> CreateGatewayClientSession(const GatewaySessionConfig& config,
                                                           std::string* error_out) {
  GatewaySessionFactory factory;
  {
    std::lock_guard<std::mutex> lk(detail::GatewayFactoryMutex());
    factory = detail::RegisteredGatewayFactorySlot();
  }
  if (!factory) {
    if (error_out != nullptr) {
      *error_out =
          "No HTTP/WS GatewaySessionFactory registered (Muon::InstrumentSdk stays HTTP-free per "
          "ADR-019; register a QtNetwork/Gateway adapter via RegisterGatewayClientSessionFactory)";
    }
    return nullptr;
  }
  auto session = factory(config);
  if (!session && error_out != nullptr && error_out->empty()) {
    *error_out = "Registered GatewaySessionFactory returned nullptr";
  }
  return session;
}

}  // namespace muon::sdk
