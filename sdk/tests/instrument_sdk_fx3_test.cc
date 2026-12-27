#include "muon/sdk/instrument_sdk_fx3.hh"

#include <cstdlib>
#include <iostream>
#include <string>

#include "muon/daq/hardware/board_variant_registry.hh"
#include "muon/sdk/instrument_sdk.h"

#define EXPECT_FX3(cond)                                                           \
  do {                                                                             \
    if (!(cond)) {                                                                 \
      std::cerr << "FAIL [" << __FILE__ << ":" << __LINE__ << "]: " #cond << "\n"; \
      std::exit(1);                                                                \
    }                                                                              \
  } while (0)

int main() {
  EXPECT_FX3(muon_sdk_abi_version() == MUON_SDK_ABI_VERSION);
  std::string err;
  EXPECT_FX3(muon::sdk::fx3::EnsureFx3UsbRegistered(&err));
  EXPECT_FX3(muon::sdk::fx3::IsFx3UsbAvailable());
  EXPECT_FX3(muon::daq::BoardVariantRegistry::Instance().HasVariant("fx3_adas1128"));
  std::cout << "instrument.sdk_fx3_test PASS\n";
  return 0;
}
