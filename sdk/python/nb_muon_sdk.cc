#include <nanobind/nanobind.h>
#include <nanobind/stl/function.h>
#include <nanobind/stl/pair.h>
#include <nanobind/stl/shared_ptr.h>
#include <nanobind/stl/string.h>
#include <nanobind/stl/string_view.h>
#include <nanobind/stl/unique_ptr.h>
#include <nanobind/stl/vector.h>

#include <stdexcept>
#include <utility>

#include "muon/sdk/client_session.hh"
#include "muon/sdk/instrument_client.hh"
#include "muon/sdk/instrument_runtime.hh"
#include "muon/sdk/instrument_sdk.h"

namespace nb = nanobind;
using namespace muon::sdk;

namespace {

/// GIL-safe Python wrapper over `IClientSession` (`ADR-023` §4, `IC-9`).
/// Releases the CPython GIL across every locking/blocking operation and destructor so background
/// ZMQ/Asio wakeup callbacks acquiring the GIL can NEVER AB-BA deadlock with `stop()` / `__del__`.
class PyClientSession {
 public:
  explicit PyClientSession(std::shared_ptr<IClientSession> sess) : sess_(std::move(sess)) {}

  ~PyClientSession() {
    if (sess_) {
      nb::gil_scoped_release rel;
      sess_->Stop();
      sess_.reset();
    }
  }

  std::shared_ptr<IClientSession> shared() const noexcept { return sess_; }

  bool Start() {
    std::string err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = sess_->Start(err);
    }
    if (!ok) {
      throw std::runtime_error(err.empty() ? "ClientSession::Start failed" : err);
    }
    return true;
  }

  void Stop() {
    if (sess_) {
      nb::gil_scoped_release rel;
      sess_->Stop();
    }
  }

  void SetWakeupNotifier(nb::object cb) {
    if (cb.is_none()) {
      nb::gil_scoped_release rel;
      sess_->SetWakeupNotifier({});
      return;
    }
    auto fn = nb::cast<WakeupNotifier>(cb);
    nb::gil_scoped_release rel;
    sess_->SetWakeupNotifier(std::move(fn));
  }

  std::uint64_t Subscribe(std::string_view topic_prefix,
                          nb::object cb,
                          bool deliver_on_drain = true) {
    auto fn = nb::cast<TopicCallback>(cb);
    nb::gil_scoped_release rel;
    return sess_->Subscribe(topic_prefix, std::move(fn), deliver_on_drain);
  }

  void Unsubscribe(std::uint64_t sub_id) {
    nb::gil_scoped_release rel;
    sess_->Unsubscribe(sub_id);
  }

  std::size_t DrainPendingCallbacks(std::size_t max_items = 256) {
    // Release GIL while popping queued items; each invoked nanobind callback reacquires the GIL
    // strictly around its Python call without holding any C++ session mutex.
    nb::gil_scoped_release rel;
    return sess_->DrainPendingCallbacks(max_items);
  }

  nb::bytes CallRpcProto(std::string_view service, std::string_view method, nb::bytes req) {
    const void* ptr = req.data();
    const std::size_t sz = req.size();
    std::vector<std::uint8_t> resp;
    std::string err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = sess_->CallRpcProto(service, method, ptr, sz, resp, &err);
    }
    if (!ok) {
      throw std::runtime_error(err.empty() ? "CallRpcProto failed" : err);
    }
    return nb::bytes(resp.data(), resp.size());
  }

  std::string CallRpcJson(std::string_view service,
                          std::string_view method,
                          std::string_view req_json = "{}") {
    std::string resp;
    std::string err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = sess_->CallRpcJson(service, method, req_json, resp, &err);
    }
    if (!ok) {
      throw std::runtime_error(err.empty() ? "CallRpcJson failed" : err);
    }
    return resp;
  }

  SafetyCloseCheck CanCloseSafely() const {
    SafetyCloseCheck chk{};
    nb::gil_scoped_release rel;
    (void)sess_->CanCloseSafely(&chk);
    return chk;
  }

 private:
  std::shared_ptr<IClientSession> sess_;
};

class PyInstrumentRuntime {
 public:
  explicit PyInstrumentRuntime(InstrumentRuntimeConfig cfg = {})
      : rt_(std::make_unique<InstrumentRuntime>(std::move(cfg))) {}

  ~PyInstrumentRuntime() {
    if (rt_) {
      nb::gil_scoped_release rel;
      rt_->Stop();
      rt_.reset();
    }
  }

  bool Start() {
    std::string err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = rt_->Start(err);
    }
    if (!ok) {
      throw std::runtime_error(err.empty() ? "InstrumentRuntime::Start failed" : err);
    }
    return true;
  }

  void Stop() {
    if (rt_) {
      nb::gil_scoped_release rel;
      rt_->Stop();
    }
  }

  bool is_running() const { return rt_->is_running(); }
  bool is_run_active() const { return rt_->is_run_active(); }
  std::string rpc_endpoint() const { return rt_->rpc_endpoint(); }
  std::string state_endpoint() const { return rt_->state_endpoint(); }
  std::string pipe_rpc_endpoint() const { return rt_->pipe_rpc_endpoint(); }
  std::string pipe_state_endpoint() const { return rt_->pipe_state_endpoint(); }
  std::string slab_endpoint() const { return rt_->slab_endpoint(); }

  bool StartRun(std::string_view run_id = {}, std::string_view mode = "cosmic") {
    std::string err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = rt_->StartRun(run_id, mode, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return true;
  }

  bool StopRun() {
    std::string err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = rt_->StopRun(&err);
    }
    if (!ok) throw std::runtime_error(err);
    return true;
  }

  bool RunPedestal(std::uint32_t duration_ms = 300U) {
    std::string err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = rt_->RunPedestal(duration_ms, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return true;
  }

  bool SetHv(std::string_view channel_id, double setpoint_v, bool enable) {
    std::string err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = rt_->SetHv(channel_id, setpoint_v, enable, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return true;
  }

  bool PushWireFx3(nb::bytes data, std::uint64_t timestamp_ns = 0ULL) {
    const void* ptr = data.data();
    const std::size_t sz = data.size();
    std::string err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = rt_->PushWireFx3(ptr, sz, timestamp_ns, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return true;
  }

  SafetyCloseCheck CanCloseSafely() const {
    SafetyCloseCheck chk{};
    nb::gil_scoped_release rel;
    (void)rt_->CanCloseSafely(&chk);
    return chk;
  }

  std::string GetStatusJson() const {
    nb::gil_scoped_release rel;
    return rt_->GetStatusJson();
  }

  std::string CallRpcJson(std::string_view service,
                          std::string_view method,
                          std::string_view req_json = "{}") {
    std::string resp;
    std::string err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = rt_->CallRpcJson(service, method, req_json, resp, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return resp;
  }

  std::shared_ptr<PyClientSession> CreateClientSession() {
    std::shared_ptr<IClientSession> s;
    {
      nb::gil_scoped_release rel;
      s = std::shared_ptr<IClientSession>(rt_->CreateClientSession());
    }
    return std::make_shared<PyClientSession>(std::move(s));
  }

 private:
  std::unique_ptr<InstrumentRuntime> rt_;
};

class PyInstrumentClient {
 public:
  explicit PyInstrumentClient(std::shared_ptr<PyClientSession> sess)
      : cli_(sess->shared()) {}

  ~PyInstrumentClient() {
    nb::gil_scoped_release rel;
    cli_.Stop();
  }

  bool Start() {
    std::string err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = cli_.Start(err);
    }
    if (!ok) throw std::runtime_error(err);
    return true;
  }

  void Stop() {
    nb::gil_scoped_release rel;
    cli_.Stop();
  }

  std::string authority_token() const { return cli_.authority_token(); }
  void set_authority_token(std::string tok) { cli_.SetAuthorityToken(std::move(tok)); }

  std::string GetStatusJson() {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = cli_.GetStatusJson(out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string GetOverviewJson() {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = cli_.GetOverviewJson(out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string GetCapabilitiesJson() {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = cli_.GetCapabilitiesJson(out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string ListActionsJson() {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = cli_.ListActionsJson(out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string ListRecipesJson() {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = cli_.ListRecipesJson(out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string RequestAuthority(std::string_view kind,
                               std::string_view principal,
                               std::uint32_t ttl_seconds = 120U,
                               std::string_view reason = {},
                               bool preempt_existing = false,
                               std::vector<std::string> scopes = {}) {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = cli_.RequestAuthority(kind, principal, ttl_seconds, reason, preempt_existing, scopes,
                                 &out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string ReleaseAuthority(std::string_view reason = {}) {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = cli_.ReleaseAuthority(reason, &out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string StartRecipe(std::string_view recipe_id, std::string_view reason = {}) {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = cli_.StartRecipe(recipe_id, reason, &out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string StopRecipe(std::string_view reason = {}) {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = cli_.StopRecipe(reason, &out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string PauseRecipe(std::string_view reason = {}) {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = cli_.PauseRecipe(reason, &out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string ResumeRecipe(std::string_view reason = {}) {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = cli_.ResumeRecipe(reason, &out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string SafetyPreempt(std::string_view verb = "SAFETY_PREEMPTION_SAFE_STANDBY",
                            std::string_view reason = {}) {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = cli_.SafetyPreempt(verb, reason, &out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string SafetyAck(std::string_view reason = {}) {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = cli_.SafetyAck(reason, &out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string FaultReset(std::string_view reason = {}) {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = cli_.FaultReset(reason, &out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string QueryJournalJson(std::uint32_t limit = 50U) {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = cli_.QueryJournalJson(limit, &out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

 private:
  InstrumentClient cli_;
};

class PyDomainClient {
 public:
  PyDomainClient(std::shared_ptr<PyClientSession> sess, std::string domain_instance)
      : dom_(sess->shared(), std::move(domain_instance)) {}

  void set_authority_token(std::string tok) { dom_.SetAuthorityToken(std::move(tok)); }

  std::string GetStatusJson() {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = dom_.GetStatusJson(out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string GetCapabilitiesJson() {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = dom_.GetCapabilitiesJson(out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string SetHvChannel(std::string_view channel_id,
                           double setpoint_v,
                           bool enable,
                           std::string_view reason = {}) {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = dom_.SetHvChannel(channel_id, setpoint_v, enable, reason, &out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string RampAllHvOff(std::string_view reason = {}) {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = dom_.RampAllHvOff(reason, &out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

  std::string CustomCommand(std::string_view action_name,
                            std::string_view params_json = "{}",
                            std::string_view reason = {}) {
    std::string out, err;
    bool ok = false;
    {
      nb::gil_scoped_release rel;
      ok = dom_.CustomCommand(action_name, params_json, reason, &out, &err);
    }
    if (!ok) throw std::runtime_error(err);
    return out;
  }

 private:
  DomainClient dom_;
};

}  // namespace

NB_MODULE(_muon_sdk, m) {
  m.doc() = "Muon::InstrumentSdk GIL-safe nanobind abi3 Python bindings (ADR-023 §4)";

  nb::class_<SafetyCloseCheck>(m, "SafetyCloseCheck")
      .def_ro("can_close_safely", &SafetyCloseCheck::can_close_safely)
      .def_ro("run_active", &SafetyCloseCheck::run_active)
      .def_ro("hv_energized", &SafetyCloseCheck::hv_energized)
      .def_ro("max_hv_abs_v", &SafetyCloseCheck::max_hv_abs_v)
      .def_ro("reason", &SafetyCloseCheck::reason);

  nb::class_<RawTopicSample>(m, "RawTopicSample")
      .def_ro("topic", &RawTopicSample::topic)
      .def_ro("proto_type", &RawTopicSample::proto_type)
      .def_prop_ro("proto_bytes",
                   [](const RawTopicSample& s) {
                     return nb::bytes(s.proto_bytes.data(), s.proto_bytes.size());
                   })
      .def_ro("received_utc_ms", &RawTopicSample::received_utc_ms);

  nb::class_<InstrumentRuntimeConfig>(m, "InstrumentRuntimeConfig")
      .def(nb::init<>())
      .def_rw("station_id", &InstrumentRuntimeConfig::station_id)
      .def_rw("config_dir", &InstrumentRuntimeConfig::config_dir)
      .def_rw("conditions_dir", &InstrumentRuntimeConfig::conditions_dir)
      .def_rw("daq_output_dir", &InstrumentRuntimeConfig::daq_output_dir)
      .def_rw("deployment_profile", &InstrumentRuntimeConfig::deployment_profile)
      .def_rw("frame_source_mode", &InstrumentRuntimeConfig::frame_source_mode)
      .def_rw("replay_file_path", &InstrumentRuntimeConfig::replay_file_path)
      .def_rw("synthetic_rate_hz", &InstrumentRuntimeConfig::synthetic_rate_hz)
      .def_rw("enable_hv_controller", &InstrumentRuntimeConfig::enable_hv_controller)
      .def_rw("bench_hv_limit_v", &InstrumentRuntimeConfig::bench_hv_limit_v)
      .def_rw("pipeline_workers", &InstrumentRuntimeConfig::pipeline_workers)
      .def_rw("telemetry_period_ms", &InstrumentRuntimeConfig::telemetry_period_ms);

  nb::class_<RemoteSessionEndpoints>(m, "RemoteSessionEndpoints")
      .def(nb::init<>())
      .def_rw("station_id", &RemoteSessionEndpoints::station_id)
      .def_rw("rpc_endpoint", &RemoteSessionEndpoints::rpc_endpoint)
      .def_rw("daq_rpc_endpoint", &RemoteSessionEndpoints::daq_rpc_endpoint)
      .def_rw("pipe_rpc_endpoint", &RemoteSessionEndpoints::pipe_rpc_endpoint)
      .def_rw("state_endpoint", &RemoteSessionEndpoints::state_endpoint)
      .def_rw("pipe_state_endpoint", &RemoteSessionEndpoints::pipe_state_endpoint)
      .def_rw("rpc_timeout_ms", &RemoteSessionEndpoints::rpc_timeout_ms)
      .def_rw("enforce_remote_close_guard", &RemoteSessionEndpoints::enforce_remote_close_guard);

  nb::class_<PyClientSession>(m, "ClientSession")
      .def("start", &PyClientSession::Start)
      .def("stop", &PyClientSession::Stop)
      .def("set_wakeup_notifier", &PyClientSession::SetWakeupNotifier,
           nb::arg("on_wakeup").none())
      .def("subscribe", &PyClientSession::Subscribe, nb::arg("topic_prefix"), nb::arg("cb"),
           nb::arg("deliver_on_drain") = true)
      .def("unsubscribe", &PyClientSession::Unsubscribe)
      .def("drain_pending_callbacks", &PyClientSession::DrainPendingCallbacks,
           nb::arg("max_items") = 256)
      .def("call_rpc_proto", &PyClientSession::CallRpcProto)
      .def("call_rpc_json", &PyClientSession::CallRpcJson, nb::arg("service"), nb::arg("method"),
           nb::arg("req_json") = "{}")
      .def("can_close_safely", &PyClientSession::CanCloseSafely);

  nb::class_<PyInstrumentRuntime>(m, "InstrumentRuntime")
      .def(nb::init<InstrumentRuntimeConfig>(), nb::arg("config") = InstrumentRuntimeConfig{})
      .def("start", &PyInstrumentRuntime::Start)
      .def("stop", &PyInstrumentRuntime::Stop)
      .def_prop_ro("is_running", &PyInstrumentRuntime::is_running)
      .def_prop_ro("is_run_active", &PyInstrumentRuntime::is_run_active)
      .def_prop_ro("rpc_endpoint", &PyInstrumentRuntime::rpc_endpoint)
      .def_prop_ro("state_endpoint", &PyInstrumentRuntime::state_endpoint)
      .def_prop_ro("pipe_rpc_endpoint", &PyInstrumentRuntime::pipe_rpc_endpoint)
      .def_prop_ro("pipe_state_endpoint", &PyInstrumentRuntime::pipe_state_endpoint)
      .def_prop_ro("slab_endpoint", &PyInstrumentRuntime::slab_endpoint)
      .def("start_run", &PyInstrumentRuntime::StartRun, nb::arg("run_id") = "",
           nb::arg("mode") = "cosmic")
      .def("stop_run", &PyInstrumentRuntime::StopRun)
      .def("run_pedestal", &PyInstrumentRuntime::RunPedestal, nb::arg("duration_ms") = 300U)
      .def("set_hv", &PyInstrumentRuntime::SetHv)
      .def("push_wire_fx3", &PyInstrumentRuntime::PushWireFx3, nb::arg("data"),
           nb::arg("timestamp_ns") = 0ULL)
      .def("can_close_safely", &PyInstrumentRuntime::CanCloseSafely)
      .def("get_status_json", &PyInstrumentRuntime::GetStatusJson)
      .def("call_rpc_json", &PyInstrumentRuntime::CallRpcJson, nb::arg("service"),
           nb::arg("method"), nb::arg("req_json") = "{}")
      .def("create_client_session", &PyInstrumentRuntime::CreateClientSession);

  nb::class_<PyInstrumentClient>(m, "InstrumentClient")
      .def(nb::init<std::shared_ptr<PyClientSession>>())
      .def("start", &PyInstrumentClient::Start)
      .def("stop", &PyInstrumentClient::Stop)
      .def_prop_rw("authority_token", &PyInstrumentClient::authority_token,
                   &PyInstrumentClient::set_authority_token)
      .def("get_status_json", &PyInstrumentClient::GetStatusJson)
      .def("get_overview_json", &PyInstrumentClient::GetOverviewJson)
      .def("get_capabilities_json", &PyInstrumentClient::GetCapabilitiesJson)
      .def("list_actions_json", &PyInstrumentClient::ListActionsJson)
      .def("list_recipes_json", &PyInstrumentClient::ListRecipesJson)
      .def("request_authority", &PyInstrumentClient::RequestAuthority, nb::arg("kind"),
           nb::arg("principal"), nb::arg("ttl_seconds") = 120U, nb::arg("reason") = "",
           nb::arg("preempt_existing") = false,
           nb::arg("scopes") = std::vector<std::string>{})
      .def("release_authority", &PyInstrumentClient::ReleaseAuthority, nb::arg("reason") = "")
      .def("start_recipe", &PyInstrumentClient::StartRecipe, nb::arg("recipe_id"),
           nb::arg("reason") = "")
      .def("stop_recipe", &PyInstrumentClient::StopRecipe, nb::arg("reason") = "")
      .def("pause_recipe", &PyInstrumentClient::PauseRecipe, nb::arg("reason") = "")
      .def("resume_recipe", &PyInstrumentClient::ResumeRecipe, nb::arg("reason") = "")
      .def("safety_preempt", &PyInstrumentClient::SafetyPreempt,
           nb::arg("verb") = "SAFETY_PREEMPTION_SAFE_STANDBY", nb::arg("reason") = "")
      .def("safety_ack", &PyInstrumentClient::SafetyAck, nb::arg("reason") = "")
      .def("fault_reset", &PyInstrumentClient::FaultReset, nb::arg("reason") = "")
      .def("query_journal_json", &PyInstrumentClient::QueryJournalJson, nb::arg("limit") = 50U);

  nb::class_<PyDomainClient>(m, "DomainClient")
      .def(nb::init<std::shared_ptr<PyClientSession>, std::string>())
      .def("set_authority_token", &PyDomainClient::set_authority_token)
      .def("get_status_json", &PyDomainClient::GetStatusJson)
      .def("get_capabilities_json", &PyDomainClient::GetCapabilitiesJson)
      .def("set_hv_channel", &PyDomainClient::SetHvChannel, nb::arg("channel_id"),
           nb::arg("setpoint_v"), nb::arg("enable"), nb::arg("reason") = "")
      .def("ramp_all_hv_off", &PyDomainClient::RampAllHvOff, nb::arg("reason") = "")
      .def("custom_command", &PyDomainClient::CustomCommand, nb::arg("action_name"),
           nb::arg("params_json") = "{}", nb::arg("reason") = "");

  m.attr("ABI_VERSION") = static_cast<std::uint32_t>(MUON_SDK_ABI_VERSION);
  m.def("abi_version", []() -> std::uint32_t { return muon_sdk_abi_version(); });

  m.def("create_backbone_client_session", [](const RemoteSessionEndpoints& eps) {
    std::shared_ptr<IClientSession> s;
    {
      nb::gil_scoped_release rel;
      s = std::shared_ptr<IClientSession>(CreateBackboneClientSession(eps));
    }
    return std::make_shared<PyClientSession>(std::move(s));
  });
}
