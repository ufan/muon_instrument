#include "muon/domains/domain_backend.hh"

#include <cmath>
#include <string>

#include <nlohmann/json.hpp>

namespace {

using Json = nlohmann::json;

// Mock COTS RS-485/SCPI Mass-Flow-Controller dynamic plugin verifying ADR-030 §2 ABI-checked
// Muon::Component (.so) loading for third-party/future hardware domain backends.
class MockCotsGasBackend final : public muon::domains::IGasBackend {
 public:
  static std::unique_ptr<muon::domains::IDomainBackend> Create(
      const muon::domains::BackendBuildContext& ctx,
      std::string& error_out) {
    const Json p = Json::parse(ctx.params_json.empty() ? "{}" : ctx.params_json, nullptr, false);
    if (!p.is_object()) {
      error_out = "mock_cots_gas params must be a JSON object";
      return nullptr;
    }
    const double max_sccm = p.value("max_flow_sccm", 200.0);
    const std::string model = p.value("model", std::string{"alicat-mc-200sccm"});
    return std::unique_ptr<muon::domains::IDomainBackend>(
        new MockCotsGasBackend(ctx.domain_instance, ctx.target_id, ctx.read_only, model, max_sccm));
  }

  [[nodiscard]] std::string backend_id() const override { return "mock_cots_gas"; }
  [[nodiscard]] std::string backend_version() const override { return model_ + "@1.2.0"; }

  bool Step(double /*dt_s*/,
            bool /*maintenance_bypass_active*/,
            const muon::domains::LocalEnvFeed* /*local_env*/,
            std::string& /*error_out*/) override {
    observed_at_ = muon::domains::MakeCurrentHostTimestamp();
    flow_in_sccm_ = valve_open_ ? flow_set_sccm_ : 0.0;
    flow_out_sccm_ = valve_open_ ? (flow_set_sccm_ * 0.985) : 0.0;
    return true;
  }

  bool SafetyPreempt(muon::v1::SafetyPreemptionVerb /*verb*/,
                     std::string_view /*reason*/,
                     std::string& /*error_out*/) override {
    mode_ = "CLOSED";
    valve_open_ = false;
    flow_set_sccm_ = 0.0;
    flow_in_sccm_ = 0.0;
    flow_out_sccm_ = 0.0;
    observed_at_ = muon::domains::MakeCurrentHostTimestamp();
    return true;
  }

  [[nodiscard]] std::string state_summary() const override { return mode_; }
  [[nodiscard]] muon::domains::DomainHealth health() const noexcept override {
    return muon::domains::DomainHealth::kOk;
  }

  void FillStatus(muon::v1::GasStatus& out) const override {
    muon::domains::FillDomainProtoIdentity(
        identity_, backend_id(), backend_version(), out.mutable_identity());
    out.set_health(muon::v1::HEALTH_OK);
    muon::domains::FillDomainProtoTimestamp(observed_at_, out.mutable_observed_at());
    out.set_mode(mode_ == "CONTINUOUS" ? muon::v1::GAS_MODE_CONTINUOUS
                                       : muon::v1::GAS_MODE_CLOSED);
    out.set_flow_set_sccm(flow_set_sccm_);
    out.set_flow_in_sccm(flow_in_sccm_);
    out.set_flow_out_sccm(flow_out_sccm_);
    out.set_flow_leak_diff_sccm(flow_in_sccm_ - flow_out_sccm_);
    out.set_box_pressure_kpa(101.325);
    out.set_mfc_open(valve_open_);
    out.set_outlet_valve_open(valve_open_);
    out.set_pressure_protection_state(muon::v1::PRESSURE_PROT_NORMAL);
  }

  bool SetMode(std::string_view mode,
               std::optional<double> /*cycle_on_minutes*/,
               std::optional<double> /*cycle_off_minutes*/,
               std::string& error_code,
               std::string& error_msg) override {
    if (read_only_) {
      error_code = "READ_ONLY_MODE";
      error_msg = "mock_cots_gas is read_only";
      return false;
    }
    if (mode != "CONTINUOUS" && mode != "CLOSED" && mode != "continuous" && mode != "closed") {
      error_code = "UNSUPPORTED_MODE";
      error_msg = "mock_cots_gas supports CONTINUOUS or CLOSED";
      return false;
    }
    mode_ = (mode == "CONTINUOUS" || mode == "continuous") ? "CONTINUOUS" : "CLOSED";
    valve_open_ = (mode_ == "CONTINUOUS" && flow_set_sccm_ > 0.0);
    return true;
  }

  bool SetFlow(double flow_set_sccm,
               std::string& error_code,
               std::string& error_msg) override {
    if (read_only_) {
      error_code = "READ_ONLY_MODE";
      error_msg = "mock_cots_gas is read_only";
      return false;
    }
    if (!std::isfinite(flow_set_sccm) || flow_set_sccm < 0.0 || flow_set_sccm > max_flow_sccm_) {
      error_code = "FLOW_OUT_OF_RANGE";
      error_msg = "requested flow exceeds COTS MFC range";
      return false;
    }
    flow_set_sccm_ = flow_set_sccm;
    mode_ = (flow_set_sccm_ > 0.0) ? "CONTINUOUS" : "CLOSED";
    valve_open_ = (flow_set_sccm_ > 0.0);
    flow_in_sccm_ = flow_set_sccm_;
    flow_out_sccm_ = flow_set_sccm_ * 0.985;
    observed_at_ = muon::domains::MakeCurrentHostTimestamp();
    return true;
  }

  bool StopFlow(std::string_view /*reason*/,
                std::string& error_code,
                std::string& error_msg) override {
    return SetFlow(0.0, error_code, error_msg);
  }

 private:
  MockCotsGasBackend(std::string domain_instance,
                     std::string target_id,
                     bool read_only,
                     std::string model,
                     double max_flow_sccm)
      : read_only_(read_only),
        model_(std::move(model)),
        max_flow_sccm_(max_flow_sccm) {
    identity_.domain = "gas";
    identity_.instance_id = std::move(domain_instance);
    identity_.target_id = std::move(target_id);
  }

  muon::domains::ServiceIdentity identity_;
  bool read_only_{false};
  std::string model_;
  double max_flow_sccm_{200.0};
  std::string mode_{"CLOSED"};
  double flow_set_sccm_{0.0};
  double flow_in_sccm_{0.0};
  double flow_out_sccm_{0.0};
  bool valve_open_{false};
  muon::domains::HostTimestamp observed_at_{};
};

}  // namespace

MUON_DEFINE_DOMAIN_BACKEND_PLUGIN("mock.cots_gas_plugin")

extern "C" MUON_PLUGIN_EXPORT void MuonRegisterDomainBackends(
    muon::domains::DomainBackendRegistry& registry) {
  muon::component::ComponentMeta meta{};
  meta.kind = muon::component::ComponentKind::kDomainBackend;
  meta.type_id = "mock_cots_gas";
  meta.display_name = "Mock COTS Gas MFC Backend";
  meta.category = "gas";
  meta.description = "Mock COTS mass-flow-controller plugin backend (ADR-030 test)";
  meta.param_schema.json_schema = R"json({
    "type": "object",
    "additionalProperties": false,
    "required": ["model"],
    "properties": {
      "model": { "type": "string", "minLength": 1 },
      "max_flow_sccm": { "type": "number", "minimum": 1.0, "maximum": 5000.0 }
    }
  })json";
  meta.param_schema.defaults_json = R"({"model":"alicat-mc-200sccm","max_flow_sccm":200.0})";
  (void)registry.Register(std::move(meta), &MockCotsGasBackend::Create);
}
