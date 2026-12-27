#include "muon/sdk/instrument_client.hh"

#include <chrono>
#include <cmath>
#include <thread>
#include <utility>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <nlohmann/json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::sdk {

namespace {
using Json = nlohmann::json;

bool CallRpcRetryBusy(IClientSession& session,
                      std::string_view service_name,
                      std::string_view method_name,
                      std::string_view request_json,
                      std::string& response_json_out,
                      std::string* error_out) {
  std::string local_err;
  for (int attempt = 0; attempt < 40; ++attempt) {
    local_err.clear();
    if (session.CallRpcJson(service_name, method_name, request_json, response_json_out,
                            &local_err)) {
      return true;
    }
    if (local_err.rfind("ERROR_CODE_BUSY_RETRYABLE", 0U) != 0U) {
      if (error_out != nullptr) *error_out = std::move(local_err);
      return false;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
  }
  if (error_out != nullptr) *error_out = std::move(local_err);
  return false;
}

}  // namespace

InstrumentClient::InstrumentClient(std::shared_ptr<IClientSession> session)
    : session_(std::move(session)) {}

InstrumentClient::InstrumentClient(std::unique_ptr<IClientSession> session)
    : session_(std::shared_ptr<IClientSession>(std::move(session))) {}

InstrumentClient::~InstrumentClient() = default;

bool InstrumentClient::Start(std::string& error_out) {
  if (!session_) {
    error_out = "InstrumentClient has null IClientSession";
    return false;
  }
  return session_->Start(error_out);
}

void InstrumentClient::Stop() noexcept {
  if (session_) {
    session_->Stop();
  }
}

bool InstrumentClient::GetStatusJson(std::string& json_out, std::string* error_out) {
  if (!session_) return false;
  return session_->CallRpcJson("instrument", "GetStatus", "{}", json_out, error_out);
}

bool InstrumentClient::GetOverviewJson(std::string& json_out, std::string* error_out) {
  if (!session_) return false;
  return session_->CallRpcJson("instrument", "GetOverview", "{}", json_out, error_out);
}

bool InstrumentClient::GetCapabilitiesJson(std::string& json_out, std::string* error_out) {
  if (!session_) return false;
  return session_->CallRpcJson("instrument", "GetCapabilities", "{}", json_out, error_out);
}

bool InstrumentClient::ListActionsJson(std::string& json_out, std::string* error_out) {
  if (!session_) return false;
  return session_->CallRpcJson("instrument", "ListActions", "{}", json_out, error_out);
}

bool InstrumentClient::ListRecipesJson(std::string& json_out, std::string* error_out) {
  if (!session_) return false;
  return session_->CallRpcJson("instrument", "ListRecipes", "{}", json_out, error_out);
}

bool InstrumentClient::RequestAuthority(std::string_view kind,
                                        std::string_view principal,
                                        std::uint32_t ttl_seconds,
                                        std::string_view reason,
                                        bool preempt_existing,
                                        const std::vector<std::string>& scopes,
                                        std::string* response_json_out,
                                        std::string* error_out) {
  if (!session_) return false;
  std::string norm_kind(kind);
  if (norm_kind == "operator" || norm_kind == "exclusive" ||
      norm_kind == "AUTHORITY_KIND_EXCLUSIVE") {
    norm_kind = "AUTHORITY_KIND_OPERATOR";
  } else if (norm_kind == "maintenance") {
    norm_kind = "AUTHORITY_KIND_MAINTENANCE";
  } else if (norm_kind == "external") {
    norm_kind = "AUTHORITY_KIND_EXTERNAL";
  } else if (norm_kind == "break_glass") {
    norm_kind = "AUTHORITY_KIND_BREAK_GLASS";
  }
  Json req = {
      {"kind", norm_kind},
      {"principal", std::string(principal)},
      {"ttl_seconds", ttl_seconds},
      {"reason", std::string(reason)},
      {"preempt_existing", preempt_existing},
      {"scopes", scopes},
  };
  if (!authority_token_.empty()) {
    req["authority_token"] = authority_token_;
  }
  std::string resp;
  if (!session_->CallRpcJson("instrument", "RequestAuthority", req.dump(), resp, error_out)) {
    return false;
  }
  const auto parsed = Json::parse(resp, nullptr, false);
  if (parsed.is_object()) {
    if (parsed.contains("authority_token") && parsed["authority_token"].is_string()) {
      const auto tok = parsed["authority_token"].get<std::string>();
      if (!tok.empty()) {
        authority_token_ = tok;
      }
    }
    if (parsed.contains("granted") && parsed["granted"].is_boolean() &&
        !parsed["granted"].get<bool>()) {
      if (error_out != nullptr) {
        *error_out = parsed.value("message", std::string("RequestAuthority denied"));
      }
      if (response_json_out != nullptr) *response_json_out = std::move(resp);
      return false;
    }
  }
  if (response_json_out != nullptr) {
    *response_json_out = std::move(resp);
  }
  return true;
}

bool InstrumentClient::ReleaseAuthority(std::string_view reason,
                                        std::string* response_json_out,
                                        std::string* error_out) {
  if (!session_) return false;
  Json req = {
      {"authority_token", authority_token_},
      {"reason", std::string(reason)},
  };
  std::string resp;
  if (!session_->CallRpcJson("instrument", "ReleaseAuthority", req.dump(), resp, error_out)) {
    return false;
  }
  authority_token_.clear();
  if (response_json_out != nullptr) {
    *response_json_out = std::move(resp);
  }
  return true;
}

bool InstrumentClient::StartRecipe(std::string_view recipe_id,
                                   std::string_view reason,
                                   std::string* response_json_out,
                                   std::string* error_out) {
  if (!session_) return false;
  Json req = {
      {"recipe_id", std::string(recipe_id)},
      {"reason", std::string(reason)},
  };
  if (!authority_token_.empty()) {
    req["authority_token"] = authority_token_;
  }
  std::string resp;
  if (!session_->CallRpcJson("instrument", "StartRecipe", req.dump(), resp, error_out)) {
    return false;
  }
  if (response_json_out != nullptr) *response_json_out = std::move(resp);
  return true;
}

bool InstrumentClient::StopRecipe(std::string_view reason,
                                  std::string* response_json_out,
                                  std::string* error_out) {
  if (!session_) return false;
  Json req = {{"reason", std::string(reason)}};
  if (!authority_token_.empty()) {
    req["authority_token"] = authority_token_;
  }
  std::string resp;
  if (!CallRpcRetryBusy(*session_, "instrument", "StopRecipe", req.dump(), resp, error_out)) {
    return false;
  }
  if (response_json_out != nullptr) *response_json_out = std::move(resp);
  return true;
}

bool InstrumentClient::PauseRecipe(std::string_view reason,
                                   std::string* response_json_out,
                                   std::string* error_out) {
  if (!session_) return false;
  Json req = {{"reason", std::string(reason)}};
  if (!authority_token_.empty()) {
    req["authority_token"] = authority_token_;
  }
  std::string resp;
  if (!CallRpcRetryBusy(*session_, "instrument", "PauseRecipe", req.dump(), resp, error_out)) {
    return false;
  }
  if (response_json_out != nullptr) *response_json_out = std::move(resp);
  return true;
}

bool InstrumentClient::ResumeRecipe(std::string_view reason,
                                    std::string* response_json_out,
                                    std::string* error_out) {
  if (!session_) return false;
  Json req = {{"reason", std::string(reason)}};
  if (!authority_token_.empty()) {
    req["authority_token"] = authority_token_;
  }
  std::string resp;
  if (!CallRpcRetryBusy(*session_, "instrument", "ResumeRecipe", req.dump(), resp, error_out)) {
    return false;
  }
  if (response_json_out != nullptr) *response_json_out = std::move(resp);
  return true;
}

bool InstrumentClient::SafetyPreempt(std::string_view verb,
                                     std::string_view reason,
                                     std::string* response_json_out,
                                     std::string* error_out) {
  if (!session_) return false;
  Json req = {
      {"verb", std::string(verb)},
      {"reason", std::string(reason)},
  };
  std::string resp;
  if (!session_->CallRpcJson("instrument", "SafetyPreempt", req.dump(), resp, error_out)) {
    return false;
  }
  if (response_json_out != nullptr) *response_json_out = std::move(resp);
  return true;
}

bool InstrumentClient::SafetyAck(std::string_view reason,
                                 std::string* response_json_out,
                                 std::string* error_out) {
  if (!session_) return false;
  Json req = {{"reason", std::string(reason)}};
  if (!authority_token_.empty()) {
    req["authority_token"] = authority_token_;
  }
  std::string resp;
  if (!session_->CallRpcJson("instrument", "SafetyAck", req.dump(), resp, error_out)) {
    return false;
  }
  if (response_json_out != nullptr) *response_json_out = std::move(resp);
  return true;
}

bool InstrumentClient::FaultReset(std::string_view reason,
                                  std::string* response_json_out,
                                  std::string* error_out) {
  if (!session_) return false;
  Json req = {{"reason", std::string(reason)}};
  if (!authority_token_.empty()) {
    req["authority_token"] = authority_token_;
  }
  std::string resp;
  if (!session_->CallRpcJson("instrument", "FaultReset", req.dump(), resp, error_out)) {
    return false;
  }
  if (response_json_out != nullptr) *response_json_out = std::move(resp);
  return true;
}

bool InstrumentClient::QueryJournalJson(std::uint32_t limit,
                                        std::string* json_out,
                                        std::string* error_out) {
  if (!session_) return false;
  Json req = {{"limit", limit}};
  std::string resp;
  if (!session_->CallRpcJson("instrument", "QueryJournal", req.dump(), resp, error_out)) {
    return false;
  }
  if (json_out != nullptr) *json_out = std::move(resp);
  return true;
}

bool InstrumentClient::AckAlarm(std::string_view alarm_id,
                                std::string_view note,
                                std::string* response_json_out,
                                std::string* error_out) {
  if (!session_) return false;
  Json req = {
      {"alarm_id", std::string(alarm_id)},
      {"note", std::string(note)},
  };
  if (!authority_token_.empty()) {
    req["authority_token"] = authority_token_;
  }
  std::string resp;
  if (!session_->CallRpcJson("instrument", "AckAlarm", req.dump(), resp, error_out)) {
    return false;
  }
  if (response_json_out != nullptr) *response_json_out = std::move(resp);
  return true;
}

DomainClient::DomainClient(std::shared_ptr<IClientSession> session, std::string domain_instance)
    : session_(std::move(session)), domain_instance_(std::move(domain_instance)) {}

bool DomainClient::GetStatusJson(std::string& json_out, std::string* error_out) {
  if (!session_) return false;
  return session_->CallRpcJson(domain_instance_, "GetStatus", "{}", json_out, error_out);
}

bool DomainClient::GetCapabilitiesJson(std::string& json_out, std::string* error_out) {
  if (!session_) return false;
  return session_->CallRpcJson(domain_instance_, "GetCapabilities", "{}", json_out, error_out);
}

bool DomainClient::SetHvChannel(std::string_view channel_id,
                                double setpoint_v,
                                bool enable,
                                std::string_view reason,
                                std::string* response_json_out,
                                std::string* error_out) {
  if (!session_) return false;
  Json req = {
      {"instance_id", domain_instance_},
      {"authority_token", authority_token_},
      {"reason", std::string(reason)},
      {"hv_set_channel",
       {
           {"channel_id", std::string(channel_id)},
           {"setpoint_v", std::abs(setpoint_v)},
           {"enable", enable},
           {"ramp_up_v_per_s", 500.0},
           {"ramp_down_v_per_s", 500.0},
       }},
  };
  std::string resp;
  if (!session_->CallRpcJson("instrument", "DomainCommand", req.dump(), resp, error_out)) {
    return false;
  }
  if (response_json_out != nullptr) *response_json_out = std::move(resp);
  return true;
}

bool DomainClient::RampAllHvOff(std::string_view reason,
                                std::string* response_json_out,
                                std::string* error_out) {
  if (!session_) return false;
  Json req = {
      {"instance_id", domain_instance_},
      {"authority_token", authority_token_},
      {"reason", std::string(reason)},
      {"hv_ramp_all_off", {{"reason", std::string(reason)}}},
  };
  std::string resp;
  if (!session_->CallRpcJson("instrument", "DomainCommand", req.dump(), resp, error_out)) {
    return false;
  }
  if (response_json_out != nullptr) *response_json_out = std::move(resp);
  return true;
}

bool DomainClient::SetLvRail(std::string_view rail_id,
                             bool enable,
                             std::string_view reason,
                             std::string* response_json_out,
                             std::string* error_out) {
  if (!session_) return false;
  Json req = {
      {"instance_id", domain_instance_},
      {"authority_token", authority_token_},
      {"reason", std::string(reason)},
      {"lv_set_rail", {{"rail_id", std::string(rail_id)}, {"enable", enable}}},
  };
  std::string resp;
  if (!session_->CallRpcJson("instrument", "DomainCommand", req.dump(), resp, error_out)) {
    return false;
  }
  if (response_json_out != nullptr) *response_json_out = std::move(resp);
  return true;
}

bool DomainClient::SetGasFlow(double flow_sccm,
                              bool purge,
                              std::string_view reason,
                              std::string* response_json_out,
                              std::string* error_out) {
  if (!session_) return false;
  Json req = {
      {"instance_id", domain_instance_},
      {"authority_token", authority_token_},
      {"reason", std::string(reason)},
      {"gas_set_flow", {{"flow_set_sccm", flow_sccm}, {"purge", purge}}},
  };
  std::string resp;
  if (!session_->CallRpcJson("instrument", "DomainCommand", req.dump(), resp, error_out)) {
    return false;
  }
  if (response_json_out != nullptr) *response_json_out = std::move(resp);
  return true;
}

bool DomainClient::CustomCommand(std::string_view action_name,
                                 std::string_view params_json,
                                 std::string_view reason,
                                 std::string* response_json_out,
                                 std::string* error_out) {
  if (!session_) return false;
  Json req = {
      {"instance_id", domain_instance_},
      {"authority_token", authority_token_},
      {"reason", std::string(reason)},
      {"generic",
       {
           {"command", std::string(action_name)},
           {"json_params", params_json.empty() ? std::string("{}") : std::string(params_json)},
       }},
  };
  std::string resp;
  if (!session_->CallRpcJson("instrument", "DomainCommand", req.dump(), resp, error_out)) {
    return false;
  }
  if (response_json_out != nullptr) *response_json_out = std::move(resp);
  return true;
}

}  // namespace muon::sdk
