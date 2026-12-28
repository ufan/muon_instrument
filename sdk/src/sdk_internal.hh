#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

#include <google/protobuf/descriptor.h>

#include "muon/backbone/backbone.hh"
#include "muon/sdk/client_session.hh"

namespace muon::sdk {
class InstrumentRuntime;
}  // namespace muon::sdk

namespace muon::sdk::detail {

struct ResolvedRpcProtoBinding {
  const google::protobuf::ServiceDescriptor* svc{nullptr};
  const google::protobuf::MethodDescriptor* method{nullptr};
  std::string proto_svc_full{};
  std::string wire_service{};
  std::string canonical_method{};
  std::string group_key{};
};

/// Resolves a service alias (e.g. `"station"`, `"pipeline"`, `"workbench_replay"`, `"config"`)
/// or full `muon.v1.*Service` name and case-insensitive method name against compiled contracts.
bool ResolveGeneratedProtoRpc(std::string_view service_in,
                              std::string_view method_in,
                              ResolvedRpcProtoBinding& out);

/// Maps canonical Muon StateBus topic names to their compiled `muon.v1.*` Protobuf message name.
std::string InferProtoTypeForTopic(std::string_view topic, std::string_view payload);

class IAttachedInprocSession {
 public:
  virtual ~IAttachedInprocSession() = default;
  virtual void OnRuntimeStopping() noexcept = 0;
};

/// Shared lifetime bridge between `InstrumentRuntime` and any `InprocClientSession` created via
/// `InstrumentRuntime::CreateClientSession()` so teardown in either order is 100% hang-free.
struct RuntimeSessionBridge {
  mutable std::mutex mu;
  InstrumentRuntime* runtime{nullptr};
  muon::backbone::BackboneContext* bb_ctx{nullptr};
  std::string rpc_ep;
  std::string pipe_rpc_ep;
  std::string state_ep;
  std::string pipe_state_ep;
  std::vector<std::weak_ptr<IAttachedInprocSession>> sessions;
};

std::unique_ptr<IClientSession> MakeInprocClientSession(
    std::shared_ptr<RuntimeSessionBridge> bridge);

}  // namespace muon::sdk::detail
