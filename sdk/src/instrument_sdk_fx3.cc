#include "muon/sdk/instrument_sdk_fx3.hh"

#include "muon/daq/hardware/board_variant_registry.hh"
#include "muon/daq/hardware/fx3_board_adapter.hh"

extern "C" void muon_daq_fx3_link_anchor() noexcept;

namespace muon::sdk::fx3 {

bool EnsureFx3UsbRegistered(std::string* error_out) {
  muon_daq_fx3_link_anchor();
  auto& reg = muon::daq::BoardVariantRegistry::Instance();
  if (reg.HasVariant("fx3_adas1128")) {
    return true;
  }
  if (error_out != nullptr) {
    *error_out = "fx3_adas1128 variant not registered after linking Muon::DaqFx3";
  }
  return false;
}

bool IsFx3UsbAvailable() noexcept {
  muon_daq_fx3_link_anchor();
  return muon::daq::BoardVariantRegistry::Instance().HasVariant("fx3_adas1128");
}

}  // namespace muon::sdk::fx3
