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
  [[nodiscard]] std::string hardware_model() const override { return model_; }
  [[nodiscard]] bool is_read_only() const noexcept override { return read_only_; }

  void DescribeCapabilities(muon::v1::DomainBackendCapabilities& out) const override {
    IDomainBackend::DescribeCapabilities(out);
    out.set_instance_id(identity_.instance_id);
    out.set_channel_count(1U);
    out.add_channel_ids("mfc0");
    for (const char* f : {"set_flow", "stop_flow", "outlet_flow_meter", "gas_species_table",
                          "safe_standby", "abort"}) {
      out.add_features(f);
    }
    out.add_supported_modes("CONTINUOUS");
    out.add_supported_modes("CLOSED");
    for (const char* mf : {"flow_in_sccm", "flow_set_sccm", "flow_out_sccm",
                           "flow_leak_diff_sccm", "box_pressure_kpa", "mfc_open"}) {
      out.add_measured_fields(mf);
    }
    if (!read_only_) {
      out.add_writable_fields("mode");
      out.add_writable_fields("flow_set_sccm");
    }
    auto* lim = out.add_numeric_limits();
    lim->set_key("flow_set_sccm");
    lim->set_min_value(0.0);
    lim->set_max_value(max_flow_sccm_);
    lim->set_step(0.05);
    lim->set_unit("sccm");

    auto* sel_sp = out.add_custom_actions();
    sel_sp->set_name("select_gas_species");
    sel_sp->set_title("Select COTS MFC Gas Calibration Table");
    sel_sp->set_summary("Switch onboard gas viscosity/density table without schema recompilation");
    sel_sp->set_mutating(true);
    sel_sp->set_required_role(muon::v1::ROLE_KIND_OPERATOR);
    sel_sp->set_confirmation_level(muon::v1::CONFIRMATION_LEVEL_CONFIRM);
    sel_sp->set_params_schema_json(R"json({
      "type": "object",
      "additionalProperties": false,
      "required": ["species"],
      "properties": {
        "species": { "type": "string", "enum": ["Ar/CO2-93/7", "Ar", "N2", "CO2"] }
      }
    })json");

    auto* diag = out.add_custom_actions();
    diag->set_name("read_mfc_diagnostics");
    diag->set_title("Read COTS MFC Valve & Species Diagnostics");
    diag->set_summary("Read vendor-specific MFC gas table, gas factor, and valve drive %");
    diag->set_mutating(false);
    diag->set_required_role(muon::v1::ROLE_KIND_MONITOR_RO);
    diag->set_confirmation_level(muon::v1::CONFIRMATION_LEVEL_NONE);
    diag->set_params_schema_json(R"({"type":"object","additionalProperties":false})");

    out.set_custom_telemetry_schema_json(R"json({
      "type": "object",
      "properties": {
        "gas_species": { "type": "string" },
        "gas_factor": { "type": "number" },
        "valve_drive_pct": { "type": "number" }
      }
    })json");
  }

  [[nodiscard]] std::string ReadCustomTelemetryJson() const override {
    const double drive_pct =
        (valve_open_ && max_flow_sccm_ > 0.0) ? (100.0 * flow_set_sccm_ / max_flow_sccm_) : 0.0;
    return Json{
        {"gas_species", gas_species_},
        {"gas_factor", gas_factor_},
        {"valve_drive_pct", drive_pct},
    }
        .dump();
  }

  bool ExecuteCustomCommand(std::string_view command,
                            std::string_view json_params,
                            std::string& result_json_out,
                            std::string& error_code,
                            std::string& error_msg) override {
    if (command == "read_mfc_diagnostics") {
      result_json_out = ReadCustomTelemetryJson();
      return true;
    }
    if (command == "select_gas_species") {
      if (read_only_) {
        error_code = "READ_ONLY_MODE";
        error_msg = "mock_cots_gas is read_only";
        return false;
      }
      const Json p = Json::parse(json_params.empty() ? "{}" : std::string(json_params), nullptr,
                                 false);
      if (!p.is_object() || !p.contains("species") || !p["species"].is_string()) {
        error_code = "INVALID_PARAMETERS";
        error_msg = "select_gas_species requires string 'species'";
        return false;
      }
      const std::string sp = p["species"].get<std::string>();
      if (sp == "Ar/CO2-93/7") gas_factor_ = 1.39;
      else if (sp == "Ar") gas_factor_ = 1.45;
      else if (sp == "N2") gas_factor_ = 1.00;
      else if (sp == "CO2") gas_factor_ = 0.74;
      else {
        error_code = "UNSUPPORTED_GAS_SPECIES";
        error_msg = "unsupported species '" + sp + "'";
        return false;
      }
      gas_species_ = sp;
      observed_at_ = muon::domains::MakeCurrentHostTimestamp();
      result_json_out = ReadCustomTelemetryJson();
      return true;
    }
    return IDomainBackend::ExecuteCustomCommand(command, json_params, result_json_out, error_code,
                                                error_msg);
  }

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
  std::string gas_species_{"Ar/CO2-93/7"};
  double gas_factor_{1.39};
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
