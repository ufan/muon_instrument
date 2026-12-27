#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "muon/sdk/client_session.hh"

namespace muon::sdk {

/// Typed, moc-clean C++17 facade over `IClientSession` for `muon.v1.InstrumentControlService`
/// (`ADR-023` §4, `instrument:FR-009`). Runs identically over `inproc://` (`InstrumentRuntime`)
/// and `ipc://` / `tcp://` (`CreateBackboneClientSession` against `muon_stationd`).
/// Keeps `authority_token` strictly in client memory (never reading redacted tokens from StateBus).
class InstrumentClient {
 public:
  explicit InstrumentClient(std::shared_ptr<IClientSession> session);
  explicit InstrumentClient(std::unique_ptr<IClientSession> session);
  ~InstrumentClient();

  [[nodiscard]] IClientSession* session() const noexcept { return session_.get(); }
  [[nodiscard]] const std::string& authority_token() const noexcept { return authority_token_; }
  void SetAuthorityToken(std::string token) { authority_token_ = std::move(token); }

  [[nodiscard]] bool Start(std::string& error_out);
  void Stop() noexcept;

  [[nodiscard]] bool GetStatusJson(std::string& json_out, std::string* error_out = nullptr);
  [[nodiscard]] bool GetOverviewJson(std::string& json_out, std::string* error_out = nullptr);
  [[nodiscard]] bool GetCapabilitiesJson(std::string& json_out, std::string* error_out = nullptr);
  [[nodiscard]] bool ListActionsJson(std::string& json_out, std::string* error_out = nullptr);
  [[nodiscard]] bool ListRecipesJson(std::string& json_out, std::string* error_out = nullptr);

  [[nodiscard]] bool RequestAuthority(std::string_view kind,
                                      std::string_view principal,
                                      std::uint32_t ttl_seconds = 120U,
                                      std::string_view reason = {},
                                      bool preempt_existing = false,
                                      const std::vector<std::string>& scopes = {},
                                      std::string* response_json_out = nullptr,
                                      std::string* error_out = nullptr);

  [[nodiscard]] bool ReleaseAuthority(std::string_view reason = {},
                                      std::string* response_json_out = nullptr,
                                      std::string* error_out = nullptr);

  [[nodiscard]] bool StartRecipe(std::string_view recipe_id,
                                 std::string_view reason = {},
                                 std::string* response_json_out = nullptr,
                                 std::string* error_out = nullptr);

  [[nodiscard]] bool StopRecipe(std::string_view reason = {},
                                std::string* response_json_out = nullptr,
                                std::string* error_out = nullptr);

  [[nodiscard]] bool PauseRecipe(std::string_view reason = {},
                                 std::string* response_json_out = nullptr,
                                 std::string* error_out = nullptr);

  [[nodiscard]] bool ResumeRecipe(std::string_view reason = {},
                                  std::string* response_json_out = nullptr,
                                  std::string* error_out = nullptr);

  [[nodiscard]] bool SafetyPreempt(std::string_view verb = "SAFETY_PREEMPTION_SAFE_STANDBY",
                                   std::string_view reason = {},
                                   std::string* response_json_out = nullptr,
                                   std::string* error_out = nullptr);

  [[nodiscard]] bool SafetyAck(std::string_view reason = {},
                               std::string* response_json_out = nullptr,
                               std::string* error_out = nullptr);

  [[nodiscard]] bool FaultReset(std::string_view reason = {},
                                std::string* response_json_out = nullptr,
                                std::string* error_out = nullptr);

  [[nodiscard]] bool QueryJournalJson(std::uint32_t limit = 50U,
                                      std::string* json_out = nullptr,
                                      std::string* error_out = nullptr);

  [[nodiscard]] bool AckAlarm(std::string_view alarm_id,
                              std::string_view note = {},
                              std::string* response_json_out = nullptr,
                              std::string* error_out = nullptr);

 private:
  std::shared_ptr<IClientSession> session_;
  std::string authority_token_;
};

/// Proxy-only domain command & status facade routing all mutating commands through
/// `muon.v1.InstrumentControlService/DomainCommand` (`ADR-023` §4, `ADR-030`).
class DomainClient {
 public:
  DomainClient(std::shared_ptr<IClientSession> session, std::string domain_instance);

  [[nodiscard]] const std::string& domain_instance() const noexcept { return domain_instance_; }
  void SetAuthorityToken(std::string token) { authority_token_ = std::move(token); }

  [[nodiscard]] bool GetStatusJson(std::string& json_out, std::string* error_out = nullptr);
  [[nodiscard]] bool GetCapabilitiesJson(std::string& json_out, std::string* error_out = nullptr);

  [[nodiscard]] bool SetHvChannel(std::string_view channel_id,
                                  double setpoint_v,
                                  bool enable,
                                  std::string_view reason = {},
                                  std::string* response_json_out = nullptr,
                                  std::string* error_out = nullptr);

  [[nodiscard]] bool RampAllHvOff(std::string_view reason = {},
                                  std::string* response_json_out = nullptr,
                                  std::string* error_out = nullptr);

  [[nodiscard]] bool SetLvRail(std::string_view rail_id,
                               bool enable,
                               std::string_view reason = {},
                               std::string* response_json_out = nullptr,
                               std::string* error_out = nullptr);

  [[nodiscard]] bool SetGasFlow(double flow_sccm,
                                bool purge = false,
                                std::string_view reason = {},
                                std::string* response_json_out = nullptr,
                                std::string* error_out = nullptr);

  [[nodiscard]] bool CustomCommand(std::string_view action_name,
                                   std::string_view params_json = "{}",
                                   std::string_view reason = {},
                                   std::string* response_json_out = nullptr,
                                   std::string* error_out = nullptr);

 private:
  std::shared_ptr<IClientSession> session_;
  std::string domain_instance_;
  std::string authority_token_;
};

}  // namespace muon::sdk
