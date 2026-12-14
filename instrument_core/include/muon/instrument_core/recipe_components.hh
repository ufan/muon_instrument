#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "muon/component/component_registry.hh"
#include "muon/component/types.hh"
#include "muon/v1/component.pb.h"
#include "muon/v1/instrument_control.pb.h"

namespace muon::instrument_core {

struct PolicySpec {
  std::string type_id{};
  bool enabled{true};
  std::string params_json{"{}"};
};

struct RecipeStepConfig {
  std::string step_id{};
  std::string step_type{};
  std::string on_failure{"fault"};  // "fault" | "abort" | "retry" | "skip" | "rollback"
  bool optional{false};
  std::string params_json{"{}"};
};

struct RecipeDefinition {
  std::string recipe_id{};
  std::string revision_id{"v1"};
  std::string label{};
  std::string description{};
  bool continuous{false};
  std::vector<muon::v1::ProductProfile> supported_products{};
  std::vector<RecipeStepConfig> steps{};
  std::vector<PolicySpec> policies{};
  std::string definition_toml{};
};

struct DeploymentProfileDefinition {
  std::string profile_id{};
  std::string label{};
  std::string description{};
  muon::v1::ProductProfile product{muon::v1::PRODUCT_PROFILE_FIELD};
  std::string default_app{"operator"};
  std::vector<std::string> enabled_apps{"monitor", "operator", "workbench", "lab"};
  std::string default_recipe{"continuous_campaign"};
  std::vector<std::string> allowed_recipes{};
  bool require_domain_leases{true};
  bool startup_baseline{true};
  bool adopt_if_running{false};
  std::set<std::string> enabled_domains{};
  std::set<std::string> disabled_hazards{};
  std::set<std::string> enabled_policies{};
  std::string content_toml{};
};

/// Interface implemented by all policy plug-ins registered in PolicyPluginRegistry().
class IPolicyPlugin {
 public:
  virtual ~IPolicyPlugin() = default;
  [[nodiscard]] virtual muon::component::ComponentMeta Describe() const = 0;
};

/// Interface implemented by all recipe steps registered in RecipeStepRegistry().
class IRecipeStep {
 public:
  virtual ~IRecipeStep() = default;
  [[nodiscard]] virtual muon::component::ComponentMeta Describe() const = 0;
};

/// Global process-lifetime ComponentRegistry for PolicyPlugin types.
[[nodiscard]] muon::component::ComponentRegistry<IPolicyPlugin>& PolicyPluginRegistry();

/// Global process-lifetime ComponentRegistry for RecipeStep types.
[[nodiscard]] muon::component::ComponentRegistry<IRecipeStep>& RecipeStepRegistry();

/// Registers all 7 built-in policy plug-ins and 10 built-in recipe step types (idempotent).
void RegisterBuiltinRecipeComponents();

/// Returns all 5 built-in approved deployment profiles (`field_tbm`, `field_open_sky`,
/// `lab`, `qc_bench`, `daq_only`).
[[nodiscard]] std::vector<DeploymentProfileDefinition> BuiltinDeploymentProfiles();

/// Resolves a deployment profile ID cleanly (returns std::nullopt semantics via bool).
bool FindBuiltinDeploymentProfile(std::string_view profile_id,
                                  DeploymentProfileDefinition& out);

/// Parses and validates a deployment profile TOML document.
bool ValidateDeploymentProfileToml(std::string_view toml_str,
                                   DeploymentProfileDefinition& out_profile,
                                   std::vector<muon::component::Diagnostic>& out_diags);

/// Returns all 5 built-in approved recipes (`continuous_campaign`, `cosmic_run`, `pedestal`,
/// `hv_scan`, `hv_plateau_scan`).
[[nodiscard]] std::vector<RecipeDefinition> BuiltinRecipes();

/// Finds a built-in recipe by ID.
bool FindBuiltinRecipe(std::string_view recipe_id, RecipeDefinition& out);

/// Parses and validates a TOML recipe against RecipeStepRegistry + PolicyPluginRegistry
/// Draft 2020-12 JSON schemas and product profile constraints.
bool ValidateRecipeToml(std::string_view definition_toml,
                        muon::v1::ProductProfile target_product,
                        RecipeDefinition* out_parsed,
                        muon::v1::ValidateRecipeResponse& out_response);

/// Converts a RecipeDefinition to protobuf RecipeDescriptor.
[[nodiscard]] muon::v1::RecipeDescriptor ToProtoRecipeDescriptor(
    const RecipeDefinition& def);

/// Populates ComponentDescriptor entries for all registered policy plug-ins and recipe steps.
void CollectRegisteredControlComponents(
    std::vector<muon::v1::ComponentDescriptor>& out);

}  // namespace muon::instrument_core
